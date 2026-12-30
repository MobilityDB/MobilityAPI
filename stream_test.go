package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// fakeEngine is a pure-Go test double for the StreamEngine seam: it transforms
// each record by adding spec.Arg, so the control plane can be exercised without
// cgo, MEOS, or a database.
type fakeEngine struct{}

func (fakeEngine) Name() string { return "fake" }

func (fakeEngine) Submit(ctx context.Context, spec QuerySpec, source <-chan Instant) (QueryHandle, error) {
	h := &fakeHandle{results: make(chan Event, 16), status: "running"}
	go func() {
		defer close(h.results)
		for {
			select {
			case <-ctx.Done():
				return
			case in, ok := <-source:
				if !ok {
					return
				}
				ev := Event{"datetime": in.T, "value": in.V + spec.Arg, "property": spec.Pname, "operation": spec.Op}
				select {
				case h.results <- ev:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return h, nil
}

type fakeHandle struct {
	results chan Event
	status  string
}

func (h *fakeHandle) Results() <-chan Event { return h.results }
func (h *fakeHandle) Status() string        { return h.status }
func (h *fakeHandle) Stop() error           { return nil }

// liftedOps marks the operations needing a scalar operand; the rest are unary.
// TestEngineForRouting measures per-query engine switching: a single tier routes
// distinct engine names to distinct engines, fails loudly when a cluster engine
// is unconfigured, rejects unknown names, and caches each engine.
func TestEngineForRouting(t *testing.T) {
	t.Setenv("MFAPI_FLINK_CMD", "/bin/echo flink-bridge")
	t.Setenv("MFAPI_KAFKA_CMD", "/bin/echo kafka-bridge")
	t.Setenv("MFAPI_NEBULA_CMD", "/bin/echo nebula-bridge")

	fl, err := engineFor("flink")
	if err != nil || fl.Name() != "flink" {
		t.Fatalf("engineFor(flink) = %v, %v; want a flink engine", fl, err)
	}
	ka, err := engineFor("kafka")
	if err != nil || ka.Name() != "kafka" {
		t.Fatalf("engineFor(kafka) = %v, %v; want a kafka engine", ka, err)
	}
	ne, err := engineFor("nebula")
	if err != nil || ne.Name() != "nebula" {
		t.Fatalf("engineFor(nebula) = %v, %v; want a nebula engine", ne, err)
	}
	if fl == ka || fl == ne || ka == ne {
		t.Fatal("two of flink, kafka and nebula resolved to the same engine instance")
	}
	if again, _ := engineFor("flink"); again != fl {
		t.Fatal("engineFor(flink) is not cached (returned a new instance)")
	}
	if _, err := engineFor("bogus"); err == nil {
		t.Fatal("engineFor(bogus) should reject an unknown engine name")
	}
}

func TestEngineForFailsLoudWhenUnconfigured(t *testing.T) {
	delete(engCache, "kafka")
	t.Setenv("MFAPI_KAFKA_CMD", "")
	if _, err := engineFor("kafka"); err == nil {
		t.Fatal("engineFor(kafka) without MFAPI_KAFKA_CMD should fail loudly, not fall back")
	}
}

func TestLiftedOpsCatalogue(t *testing.T) {
	for _, op := range []string{"ln", "exp", "abs", "degrees"} {
		if info, ok := liftedOps[op]; !ok || info.needsArg {
			t.Errorf("%s should be a known unary op", op)
		}
	}
	for _, op := range []string{"add", "sub", "mul", "div"} {
		if info, ok := liftedOps[op]; !ok || !info.needsArg {
			t.Errorf("%s should be a known scalar-arg op", op)
		}
	}
	for _, op := range []string{"sin", "cos", "tan"} {
		if info, ok := liftedOps[op]; !ok || info.needsArg {
			t.Errorf("%s should be a known unary op", op)
		}
	}
}

// parseInstantsMFJSON reads instants from both the flat and the sequence-set
// MF-JSON forms.
func TestParseInstantsMFJSON(t *testing.T) {
	flat := `{"type":"MovingFloat","datetimes":["2026-01-01T00:00:00Z","2026-01-02T00:00:00Z"],"values":[1.5,2.5]}`
	got, err := parseInstantsMFJSON([]byte(flat))
	if err != nil || len(got) != 2 || got[0].V != 1.5 || got[1].V != 2.5 {
		t.Fatalf("flat parse = %+v, %v", got, err)
	}
	seqset := `{"type":"MovingFloat","sequences":[
	  {"datetimes":["2026-01-01T00:00:00Z"],"values":[10]},
	  {"datetimes":["2026-01-02T00:00:00Z"],"values":[20]}]}`
	got, err = parseInstantsMFJSON([]byte(seqset))
	if err != nil || len(got) != 2 || got[0].V != 10 || got[1].V != 20 {
		t.Fatalf("sequence-set parse = %+v, %v", got, err)
	}
	if _, err := parseInstantsMFJSON([]byte(`{"type":"MovingFloat"}`)); err == nil {
		t.Error("expected an error for a document with no instants")
	}
}

// submit runs a query on the engine and fans its results out to subscribers;
// stop ends it and closes the subscriber channels.
func TestRegistrySubmitBroadcastStop(t *testing.T) {
	src := make(chan Instant, 4)
	ctx, cancel := context.WithCancel(context.Background())
	spec := QuerySpec{CID: "ships", FID: 1, Pname: "speed", Op: "add", Arg: 1}
	cq, err := streamReg.submit(ctx, cancel, fakeEngine{}, spec, src)
	if err != nil {
		t.Fatal(err)
	}
	defer streamReg.remove(cq.id)

	sub := cq.subscribe()
	src <- Instant{T: "2026-01-01T00:00:00Z", V: 10}
	select {
	case got := <-sub:
		if got["value"] != 11.0 {
			t.Fatalf("transform: want 11 got %v", got["value"])
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no event delivered")
	}

	if cq.status() != "running" {
		t.Errorf("status = %q, want running", cq.status())
	}
	cq.stop()
	select {
	case _, ok := <-sub:
		for ok {
			_, ok = <-sub
		}
	case <-time.After(2 * time.Second):
		t.Fatal("subscriber not closed after stop")
	}
	if cq.status() != "stopped" {
		t.Errorf("status after stop = %q, want stopped", cq.status())
	}
}

// a subscriber that arrives after the query has stopped gets a closed channel.
func TestSubscribeAfterStop(t *testing.T) {
	src := make(chan Instant)
	ctx, cancel := context.WithCancel(context.Background())
	cq, err := streamReg.submit(ctx, cancel, fakeEngine{}, QuerySpec{CID: "c", FID: 2, Pname: "p", Op: "abs"}, src)
	if err != nil {
		t.Fatal(err)
	}
	defer streamReg.remove(cq.id)
	cq.stop()
	// allow the pump to observe the closed result channel
	deadline := time.Now().Add(2 * time.Second)
	for cq.status() != "stopped" && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	sub := cq.subscribe()
	if _, ok := <-sub; ok {
		t.Error("subscriber after stop should receive a closed channel")
	}
}

// A watermark is the greatest time read in the pass: a late record and one whose
// time cannot be read leave it, and a replay that starts again starts it again.
var watermarkCases = []struct {
	in   Instant
	want any
}{
	{Instant{T: "no time", V: 1}, nil},
	{Instant{T: "1969-12-31T23:59:58.5Z", V: 2}, "1969-12-31T23:59:58.5+00:00"},
	{Instant{T: "2026-01-01 10:00:00+02", V: 3}, "2026-01-01T08:00:00+00:00"},
	{Instant{T: "2026-01-01T07:00:00Z", V: 4}, "2026-01-01T08:00:00+00:00"},
	{Instant{T: "no time", V: 5}, "2026-01-01T08:00:00+00:00"},
	{Instant{T: "1969-12-31T23:59:58.5Z", V: 6, Restart: true}, "1969-12-31T23:59:58.5+00:00"},
	{Instant{T: "2026-01-01T08:00:00.000001Z", V: 7}, "2026-01-01T08:00:00.000001+00:00"},
	{Instant{T: "2025-01-01T00:00:00Z", V: 8, Restart: true}, "2025-01-01T00:00:00+00:00"},
}

// checkWatermarks runs a query over the records of watermarkCases on the engine
// and checks the value and the watermark of each event.
func checkWatermarks(t *testing.T, e StreamEngine) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	src := make(chan Instant, len(watermarkCases))
	for _, c := range watermarkCases {
		src <- c.in
	}
	h, err := e.Submit(ctx, QuerySpec{Pname: "speed", Op: "mul", Arg: 2}, src)
	if err != nil {
		t.Fatal(err)
	}
	for i, c := range watermarkCases {
		select {
		case ev := <-h.Results():
			if ev["datetime"] != c.in.T || ev["value"] != 2*c.in.V || ev["watermark"] != c.want {
				t.Errorf("event %d = %v, want %v at %q with watermark %v", i, ev, 2*c.in.V, c.in.T, c.want)
			}
		case <-time.After(60 * time.Second):
			t.Fatalf("only %d of %d events", i, len(watermarkCases))
		}
	}
}

// The tier gives a bridge job event times that never move back over a new pass,
// and writes the watermark the job answers as a time of the pass. The job here
// keeps the line protocol without a stream runtime.
func TestBridgeWatermark(t *testing.T) {
	awk, err := exec.LookPath("awk")
	if err != nil {
		t.Fatal(err)
	}
	// ARGC keeps awk from reading the operation and its argument as file names
	program := `BEGIN { ARGC = 1 } NR == 1 || $2 + 0 > w + 0 { w = $2 } { print $1 * 2, w; fflush() }`
	job := filepath.Join(t.TempDir(), "job.awk")
	if err := os.WriteFile(job, []byte(program), 0o600); err != nil {
		t.Fatal(err)
	}
	checkWatermarks(t, &bridgeEngine{name: "awk", argv: []string{awk, "-f", job, "--"}})
}

// A query on a bridge job ends as the job does: failed when the job ends with an
// error, as a query of the in-process engine whose value MEOS refuses, and stopped
// when the job ends well or the query is cancelled. The tier collects the exit of
// the job in each case, so none is left as a zombie process.
func TestBridgeJobStatus(t *testing.T) {
	for _, c := range []struct {
		name, script string
		cancel       bool
		want         string
	}{
		{"error", "read v t; echo $v $t; exit 3", false, "failed"},
		{"end", "read v t; echo $v $t", false, "stopped"},
		{"cancel", "read v t; echo $v $t; read v t", true, "stopped"},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			src := make(chan Instant, 1)
			src <- Instant{T: "2020-01-01T00:00:00Z", V: 1}
			e := &bridgeEngine{name: "sh", argv: []string{"sh", "-c", c.script}}
			h, err := e.Submit(ctx, QuerySpec{Op: "abs"}, src)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := <-h.Results(); !ok {
				t.Fatal("the job answered no value")
			}
			if c.cancel {
				cancel()
			}
			for range h.Results() {
			}
			if got := h.Status(); got != c.want {
				t.Errorf("status = %q, want %q", got, c.want)
			}
			out, err := exec.Command("ps", "-o", "stat=,comm=", "--ppid", strconv.Itoa(os.Getpid())).Output()
			if err != nil {
				t.Fatal(err)
			}
			for _, child := range strings.Split(string(out), "\n") {
				if strings.HasPrefix(child, "Z") && strings.Contains(child, "sh") {
					t.Errorf("the job is left as a zombie process: %s", child)
				}
			}
		})
	}
}
