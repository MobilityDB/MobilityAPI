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
// Each line of the job's stdin holds a record and its event time (#eventClock), in
// microseconds since 1970; each line of its stdout holds the answer and the
// watermark of the job, an event time as well, once the watermark reaches the
// record. The record is a float and its answer the transformed float, or, for the
// operation #positionsOp, the position of a feature (#positionRecord) and its answer
// that position as MF-JSON. The lines come back in order (the job runs at
// parallelism 1), so each output is paired with its source record through a FIFO.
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

// bridgeInFlight is the most records a job has read and not answered.
const bridgeInFlight = 1024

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
	args := []string{spec.Op}
	if info.needsArg {
		args = append(args, strconv.FormatFloat(spec.Arg, 'g', -1, 64))
	}
	return runBridge(ctx, e, args, source, bridgeCodec[Instant, float64]{
		write: func(in Instant) (Instant, string) { return in, strconv.FormatFloat(in.V, 'g', -1, 64) },
		read: func(answer string) (float64, bool) {
			v, err := strconv.ParseFloat(answer, 64)
			return v, err == nil
		},
		event: func(in Instant, v float64) Event {
			return Event{"datetime": in.T, "value": v, "property": spec.Pname, "operation": spec.Op}
		},
	})
}

// bridgeCodec states how the records R of a query travel through a bridge job and
// how its answers, read as V, become the results of the query.
type bridgeCodec[R, V any] struct {
	write func(R) (Instant, string)     // the time of a record and its text in the line
	read  func(answer string) (V, bool) // the answer of a line, false for a line that is none
	event func(R, V) Event              // the result of a record given its answer
}

// runBridge starts the job of the engine with the arguments and runs the records of
// source through it: the feeder writes one line a record, the reader pairs each
// answer with its record by order and stamps the watermark of the job.
func runBridge[R, V any](ctx context.Context, e *bridgeEngine, args []string, source <-chan R,
	codec bridgeCodec[R, V]) (QueryHandle, error) {
	cmd := exec.CommandContext(ctx, e.argv[0], append(append([]string{}, e.argv[1:]...), args...)...)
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
	// source records and the shift of their pass, paired with outputs by order
	type sent struct {
		record R
		shift  int64
	}
	inFlight := make(chan sent, bridgeInFlight)

	// feeder: source records → the job's stdin, one line each (#bridgeLine).
	go func() {
		defer stdin.Close()
		w := bufio.NewWriter(stdin)
		var clock eventClock
		for {
			select {
			case <-ctx.Done():
				return
			case record, ok := <-source:
				if !ok {
					return
				}
				at, text := codec.write(record)
				event := clock.read(at)
				select {
				case inFlight <- sent{record, clock.shift}:
				case <-ctx.Done():
					return
				}
				if _, err := w.WriteString(bridgeLine(text, event)); err != nil {
					return
				}
				if err := w.Flush(); err != nil {
					return
				}
			}
		}
	}()

	// reader: the job's stdout (#parseBridgeLine) → results, each carrying
	// its source record's timestamp and the job's watermark.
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
			answer, event, ok := parseBridgeLine(sc.Text())
			if !ok {
				continue
			}
			v, ok := codec.read(answer)
			if !ok {
				continue
			}
			var from sent
			select {
			case from = <-inFlight:
			case <-ctx.Done():
				return
			}
			ev := codec.event(from.record, v)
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
