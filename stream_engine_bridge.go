// bridgeEngine is the cluster-engine realization of the StreamEngine seam shared
// by every external streaming runtime (Flink, Kafka Streams, Nebula, …): it runs each
// continuous query as a job in that runtime and bridges the job's output back
// into the control plane's SSE delivery. The control plane is unchanged —
// register, lifecycle and SSE are identical to the in-process meos-local engine;
// only the per-record execution moves to the runtime, where MEOS runs as a JMEOS
// UDF (no SQL) or, in Nebula, as the functions of its queries.
//
// The engine is pure Go (it spawns the bridge job and pipes through it), so it
// builds without cgo. The job command is configured by <RUNTIME>_CMD (the command
// prefix; the operation and its scalar argument are appended) and <RUNTIME>_LIBPATH
// (the libmeos path passed as LD_LIBRARY_PATH): MFAPI_FLINK_CMD/MFAPI_FLINK_LIBPATH
// for Flink (MFAPI_STREAM_ENGINE=flink), MFAPI_KAFKA_CMD/MFAPI_KAFKA_LIBPATH for
// Kafka Streams (MFAPI_STREAM_ENGINE=kafka), MFAPI_NEBULA_CMD/MFAPI_NEBULA_LIBPATH
// for Nebula (MFAPI_STREAM_ENGINE=nebula).
//
// Each line of the job's stdin holds a float and its event time (#eventClock), in
// microseconds since 1970; each line of its stdout holds the transformed float and
// the watermark of the job, an event time as well, once the watermark reaches the
// record. The lines come back in order (the job runs at parallelism 1), so each
// output is paired with its source instant's timestamp through a FIFO.
package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
)

func newBridgeEngine(name, cmdEnv, libEnv string) (StreamEngine, error) {
	cmd := os.Getenv(cmdEnv)
	if strings.TrimSpace(cmd) == "" {
		return nil, fmt.Errorf("%s engine requires %s (the bridge-job command prefix)", name, cmdEnv)
	}
	return &bridgeEngine{name: name, argv: strings.Fields(cmd), libPath: os.Getenv(libEnv)}, nil
}

func newFlinkEngine() (StreamEngine, error) {
	return newBridgeEngine("flink", "MFAPI_FLINK_CMD", "MFAPI_FLINK_LIBPATH")
}

func newKafkaEngine() (StreamEngine, error) {
	return newBridgeEngine("kafka", "MFAPI_KAFKA_CMD", "MFAPI_KAFKA_LIBPATH")
}

func newNebulaEngine() (StreamEngine, error) {
	return newBridgeEngine("nebula", "MFAPI_NEBULA_CMD", "MFAPI_NEBULA_LIBPATH")
}

type bridgeEngine struct {
	name    string
	argv    []string
	libPath string
}

func (e *bridgeEngine) Name() string { return e.name }

func (e *bridgeEngine) Submit(ctx context.Context, spec QuerySpec, source <-chan Instant) (QueryHandle, error) {
	if spec.Agg != "" {
		return nil, fmt.Errorf("the %s engine runs transforms; windowed aggregation is served by the in-process engine", e.name)
	}
	info, ok := liftedOps[spec.Op]
	if !ok {
		return nil, fmt.Errorf("unknown operation %q", spec.Op)
	}
	args := append([]string{}, e.argv[1:]...)
	args = append(args, spec.Op)
	if info.needsArg {
		args = append(args, strconv.FormatFloat(spec.Arg, 'g', -1, 64))
	}
	cmd := exec.CommandContext(ctx, e.argv[0], args...)
	cmd.Env = os.Environ()
	if e.libPath != "" {
		cmd.Env = append(cmd.Env, "LD_LIBRARY_PATH="+e.libPath)
	}
	cmd.Stderr = io.Discard
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start %s bridge job: %w", e.name, err)
	}

	h := &bridgeHandle{results: make(chan Event, 64), status: "running"}
	// source timestamps and the shift of their pass, paired with outputs by order
	type sent struct {
		t     string
		shift int64
	}
	ts := make(chan sent, 1024)

	// feeder: source instants → the job's stdin, one line each (#bridgeLine).
	go func() {
		defer stdin.Close()
		w := bufio.NewWriter(stdin)
		var clock eventClock
		for {
			select {
			case <-ctx.Done():
				return
			case in, ok := <-source:
				if !ok {
					return
				}
				event := clock.read(in)
				select {
				case ts <- sent{in.T, clock.shift}:
				case <-ctx.Done():
					return
				}
				if _, err := w.WriteString(bridgeLine(in.V, event)); err != nil {
					return
				}
				if err := w.Flush(); err != nil {
					return
				}
			}
		}
	}()

	// reader: the job's stdout (#parseBridgeLine) → result instants, each carrying
	// its source instant's timestamp and the job's watermark.
	go func() {
		defer close(h.results)
		// The exit of the job is the end of the query, save when the query is
		// cancelled, which kills the job
		defer func() {
			if err := cmd.Wait(); err != nil && ctx.Err() == nil {
				h.setStatus("failed")
				return
			}
			h.setStatus("stopped")
		}()
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			v, event, ok := parseBridgeLine(sc.Text())
			if !ok {
				continue
			}
			var from sent
			select {
			case from = <-ts:
			case <-ctx.Done():
				return
			}
			ev := Event{"datetime": from.t, "value": v, "property": spec.Pname, "operation": spec.Op}
			stampWatermark(ev, event, from.shift)
			select {
			case h.results <- ev:
			case <-ctx.Done():
				return
			}
		}
	}()

	return h, nil
}

// bridgeHandle exposes the result channel and the live status of a query running
// on a bridge-job runtime (Flink, Kafka Streams, Nebula, …).
type bridgeHandle struct {
	results chan Event
	mu      sync.Mutex
	status  string
}

func (h *bridgeHandle) Results() <-chan Event { return h.results }

func (h *bridgeHandle) Status() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.status
}

func (h *bridgeHandle) setStatus(s string) {
	h.mu.Lock()
	h.status = s
	h.mu.Unlock()
}

// Stop is a no-op: the control plane cancels the context, which kills the bridge
// job subprocess (exec.CommandContext) and ends the feeder/reader goroutines.
func (h *bridgeHandle) Stop() error { return nil }
