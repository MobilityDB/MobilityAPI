package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

// positionCases are positions of two features in the order of a replay that starts
// again, beside #watermarkCases: one with a height, one west and south, and two of one
// time. Each result is the position itself, whose watermark is its own time.
func positionCases() []Event {
	at := func(id int, ts string, sequence int, coordinates ...any) Event {
		return Event{"id": id, "datetime": ts, "sequence": sequence, "coordinates": coordinates, "watermark": ts}
	}
	return []Event{
		at(7, "2026-01-01T08:00:00+00:00", 1, 4.35171, 50.846557),
		at(12, "2026-01-01T08:00:00+00:00", 1, -70.123456789012, -33.5, 12.25),
		at(7, "2026-01-01T08:00:01.5+00:00", 2, 0.00001, 50.846558),
		at(7, "2026-01-01T08:00:00+00:00", 1, 4.35171, 50.846557),
		at(12, "2026-01-01T08:00:00+00:00", 1, -70.123456789012, -33.5, 12.25),
	}
}

// checkPositions holds the engine to the positions given: a query over a collection
// answers each as the service streams it, and one over a feature the same without the
// identifier, which its events do not carry.
func checkPositions(t *testing.T, e *bridgeEngine) {
	t.Helper()
	for kind, spec := range map[string]QuerySpec{"collection": {Kind: "collection"}, "geometry": {Kind: "geometry", FID: 7}} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			cases := positionCases()
			src := make(chan Event, len(cases))
			for _, ev := range cases {
				if kind == "geometry" {
					delete(ev, "id")
				}
				src <- ev
			}
			h, err := e.SubmitPositions(ctx, spec, src)
			if err != nil {
				t.Fatal(err)
			}
			for i, want := range cases {
				select {
				case ev := <-h.Results():
					if !reflect.DeepEqual(ev, want) {
						t.Errorf("position %d = %v, want %v", i, ev, want)
					}
				case <-time.After(60 * time.Second):
					t.Fatalf("only %d of %d positions", i, len(cases))
				}
			}
		})
	}
}

// The tier hands a bridge job the positions and reads its answers. The job here keeps
// the line protocol without a stream runtime, as that of TestBridgeWatermark.
func TestBridgePositions(t *testing.T) {
	awk, err := exec.LookPath("awk")
	if err != nil {
		t.Fatal(err)
	}
	program := `BEGIN { if (ARGV[1] != "positions") exit 1; ARGC = 1 }
NR == 1 || $NF + 0 > w + 0 { w = $NF }
{ xy = $2; for (i = 3; i < NF; i++) xy = xy "," $i
  print $1 " {\"type\":\"MovingPoint\",\"coordinates\":[[" xy "]],\"datetimes\":[\"2000-01-01T00:00:00Z\"]} " w; fflush() }`
	job := filepath.Join(t.TempDir(), "job.awk")
	if err := os.WriteFile(job, []byte(program), 0o600); err != nil {
		t.Fatal(err)
	}
	checkPositions(t, &bridgeEngine{name: "awk", argv: []string{awk, "-f", job, "--"}})
}

// A line of a job that states no position is no result.
func TestParsePositionAnswer(t *testing.T) {
	for _, answer := range []string{"", "7", "x {}", "7 {}", "INFO started",
		`7 {"coordinates":[[1,2],[3,4]],"datetimes":["2000-01-01T00:00:00Z","2000-01-02T00:00:00Z"]}`} {
		if p, ok := parsePositionAnswer(answer); ok {
			t.Errorf("parsePositionAnswer(%q) = %v, want none", answer, p)
		}
	}
}

// The positions of a query run on the engine it names, or on that of the service when
// it names none, and the service streams them itself when neither runs jobs.
func TestPositionEngine(t *testing.T) {
	jobs := []string{"flink", "kafka", "nebula"}
	for _, name := range jobs {
		delete(engCache, name)
		defer delete(engCache, name)
	}
	t.Setenv("MFAPI_FLINK_CMD", "/bin/echo")
	t.Setenv("MFAPI_KAFKA_CMD", "/bin/echo")
	t.Setenv("MFAPI_NEBULA_CMD", "")
	for _, c := range []struct{ service, query, want string }{
		{"", "", ""}, {"", "flink", "flink"}, {"", " Kafka ", "kafka"}, {"flink", "", "flink"},
		{"flink", "kafka", "kafka"}, {"flink", "meos-local", ""},
		{"", "nebula", "error"}, {"nebula", "", "error"}, {"", "bogus", "error"},
	} {
		t.Setenv("MFAPI_STREAM_ENGINE", c.service)
		e, err := positionEngine(c.query)
		got := ""
		if err != nil {
			got = "error"
		} else if e != nil {
			got = e.Name()
		}
		if got != c.want {
			t.Errorf("service %q, query %q: engine %q (%v), want %q", c.service, c.query, got, err, c.want)
		}
	}
}
