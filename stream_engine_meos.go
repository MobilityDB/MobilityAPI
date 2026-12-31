//go:build meos

// meosEngine is the default streaming engine: it runs MEOS in process through
// GoMEOS, applying each lifted operation to a stream record the way a Flink/Spark
// operator would call a JMEOS UDF — no SQL, no database in the loop. It is
// built only under `-tags meos` (GoMEOS links libmeos via cgo), so the default
// build stays cgo-free; the cluster engines (Flink/Kafka/Spark) plug into the
// same StreamEngine seam.
//
// The MEOS lifecycle has two levels and this engine drives both. meos_initialize
// installs the process-global allocator and error handler, and meos_finalize
// tears down process-global caches (PROJ and its SRS cache, the PRNGs), so the
// pair runs once for the process. The caches a query's own calls read -- the
// session timezone and the collation -- are thread-local, so each query
// initialises those on its own OS-locked thread; PROJ and the RNGs are created
// lazily per thread inside MEOS. A stream record is an instant, on
// which every lifted function is exact (discrete interpolation applies it
// pointwise), so a continuous transform introduces no approximation.
package main

import (
	"context"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/MobilityDB/GoMEOS/functions"
	"github.com/MobilityDB/GoMEOS/types"
)

// defaultStreamEngine returns the in-process engine. MEOS is initialised on the
// query's own worker thread, not here, per the two-level lifecycle above.
func defaultStreamEngine() (StreamEngine, error) {
	return &meosEngine{}, nil
}

// meosProcess guards the process-global half of the lifecycle, and
// meosProcessErr is what it answered.
var (
	meosProcess    sync.Once
	meosProcessErr error
)

// initMEOSProcess installs the allocator and the process-global error handler
// once for the tier. meos_initialize installs the default handler, which ends
// the process on a MEOS error, so the no-exit handler is installed after it: a
// malformed record must fail its query, not the tier.
func initMEOSProcess() error {
	meosProcess.Do(func() {
		if meosProcessErr = functions.MeosInitialize(); meosProcessErr == nil {
			meosProcessErr = functions.MeosInitializeNoexitErrorHandler()
		}
	})
	return meosProcessErr
}

// initMEOSThread initialises the thread-local caches of the calling locked OS
// thread, and finalizeMEOSThread releases them. Each runs exactly once per
// thread: the query's goroutine never unlocks its thread, so the thread ends
// with the query and serves no second one.
func initMEOSThread() error {
	utc := "UTC"
	if err := functions.MeosInitializeTimezone(&utc); err != nil {
		return err
	}
	return functions.MeosInitializeCollation()
}

func finalizeMEOSThread() {
	_ = functions.MeosFinalizeCollation()
	_ = functions.MeosFinalizeTimezone()
}

type meosEngine struct{}

func (e *meosEngine) Name() string { return "meos-local" }

func (e *meosEngine) Submit(ctx context.Context, spec QuerySpec, source <-chan Instant) (QueryHandle, error) {
	// A geometry aggregation reads its value on the query's own thread, which
	// reports whether it could before the query is answered
	if spec.Kind == "geometry" {
		h := &meosHandle{results: make(chan Event, 64), status: "running"}
		ready := make(chan error, 1)
		go h.run(ctx, spec, source, ready)
		if err := <-ready; err != nil {
			return nil, err
		}
		return h, nil
	}
	if spec.Agg != "" {
		if !aggregations[spec.Agg] {
			return nil, fmt.Errorf("unknown aggregation %q", spec.Agg)
		}
	} else if _, ok := liftedOps[spec.Op]; !ok {
		return nil, fmt.Errorf("unknown operation %q", spec.Op)
	}
	h := &meosHandle{results: make(chan Event, 64), status: "running"}
	go h.run(ctx, spec, source, nil)
	return h, nil
}

// run pins the query to one OS thread, initialises that thread's MEOS caches,
// processes each record, and releases the caches when the query ends. The
// thread is deliberately never unlocked: the goroutine's exit ends the OS
// thread, so the caches are initialised and released exactly once on it.
func (h *meosHandle) run(ctx context.Context, spec QuerySpec, source <-chan Instant, ready chan<- error) {
	runtime.LockOSThread()
	defer close(h.results)
	err := initMEOSProcess()
	if err == nil {
		defer finalizeMEOSThread()
		err = initMEOSThread()
	}
	if err != nil {
		h.setStatus("failed")
		if ready != nil {
			ready <- err
		}
		return
	}
	if spec.Kind == "geometry" {
		h.runGeometry(ctx, spec, ready)
		return
	}
	if spec.Agg != "" {
		h.runAggregate(ctx, spec, source)
		return
	}
	h.runTransform(ctx, spec, source)
}

// runTransform applies a lifted operation to each record and emits the result.
func (h *meosHandle) runTransform(ctx context.Context, spec QuerySpec, source <-chan Instant) {
	for {
		select {
		case <-ctx.Done():
			h.setStatus("stopped")
			return
		case in, ok := <-source:
			if !ok {
				h.setStatus("stopped")
				return
			}
			out, err := liftInstant(spec.Op, spec.Arg, in)
			if err != nil {
				h.setStatus("failed")
				return
			}
			h.clock.read(in)
			ev := h.clock.stamp(Event{"datetime": out.T, "value": out.V, "property": spec.Pname, "operation": spec.Op})
			if !h.emit(ctx, ev) {
				return
			}
		}
	}
}

// runAggregate groups records into windows and emits one aggregate per window.
// COUNT windows close every spec.Window.Size records; TUMBLING windows close
// when a record's timestamp crosses the next span boundary. A replay that starts
// again has given every record of its pass: the open TUMBLING window closes and
// a COUNT window that lacks records is dropped, as #geometryWindows does.
func (h *meosHandle) runAggregate(ctx context.Context, spec QuerySpec, source <-chan Instant) {
	if spec.Window.Type == "HOPPING" {
		h.runHopping(ctx, spec, source)
		return
	}
	var win []Instant
	tumblingSpan := tumblingSpanSeconds(spec.Window)
	var winEndUnix int64 // exclusive upper bound for the open TUMBLING window
	for {
		select {
		case <-ctx.Done():
			h.setStatus("stopped")
			return
		case in, ok := <-source:
			if !ok {
				h.setStatus("stopped")
				return
			}
			if in.Restart {
				if spec.Window.Type == "TUMBLING" && len(win) > 0 &&
					!h.emitWindow(ctx, spec, win, unixRFC3339(winEndUnix-tumblingSpan), unixRFC3339(winEndUnix)) {
					return
				}
				win = win[:0]
			}
			h.clock.read(in)
			if spec.Window.Type == "TUMBLING" {
				ts := instantUnix(in, len(win)) // best-effort event time
				if len(win) > 0 && ts >= winEndUnix {
					if !h.emitWindow(ctx, spec, win, unixRFC3339(winEndUnix-tumblingSpan), unixRFC3339(winEndUnix)) {
						return
					}
					win = win[:0]
				}
				if len(win) == 0 {
					winEndUnix = nextMultiple(ts, tumblingSpan)
				}
				win = append(win, in)
			} else { // COUNT
				win = append(win, in)
				if len(win) >= spec.Window.Size {
					if !h.emitWindow(ctx, spec, win, rfc3339(win[0].T), rfc3339(win[len(win)-1].T)) {
						return
					}
					win = win[:0]
				}
			}
		}
	}
}

// runHopping emits one aggregate every hop over the records of the last span —
// overlapping windows. It keeps a buffer of recent records, advances the emit
// boundary by the hop, and evicts records that can no longer fall in any window.
// A replay that starts again has given every record of its pass, so the windows
// that hold its last records are emitted, as #geometryWindows does.
func (h *meosHandle) runHopping(ctx context.Context, spec QuerySpec, source <-chan Instant) {
	span := tumblingSpanSeconds(spec.Window)
	hop := hopSeconds(spec.Window)
	var buf []Instant
	var bufT []int64
	idx := 0
	var nextEmit int64
	// emitNext emits the window that ends at nextEmit, if it holds a record, and
	// moves to the next one
	emitNext := func() bool {
		lo := nextEmit - span
		var win []Instant
		for i, bt := range bufT {
			if bt >= lo && bt < nextEmit {
				win = append(win, buf[i])
			}
		}
		if len(win) > 0 {
			if !h.emitWindow(ctx, spec, win, unixRFC3339(lo), unixRFC3339(nextEmit)) {
				return false
			}
		}
		nextEmit += hop
		k := 0
		for k < len(bufT) && bufT[k] < nextEmit-span {
			k++
		}
		buf = buf[k:]
		bufT = bufT[k:]
		return true
	}
	for {
		select {
		case <-ctx.Done():
			h.setStatus("stopped")
			return
		case in, ok := <-source:
			if !ok {
				h.setStatus("stopped")
				return
			}
			if in.Restart {
				for len(buf) > 0 {
					if !emitNext() {
						return
					}
				}
				idx = 0
			}
			h.clock.read(in)
			t := instantUnix(in, idx)
			if idx == 0 {
				nextEmit = nextMultiple(t, hop)
			}
			idx++
			buf = append(buf, in)
			bufT = append(bufT, t)
			for t >= nextEmit {
				if !emitNext() {
					return
				}
			}
		}
	}
}

// nextMultiple is the least multiple of step after t, before 1970 as after it.
func nextMultiple(t, step int64) int64 {
	r := t % step
	if r < 0 {
		r += step
	}
	return t - r + step
}

// unixRFC3339 writes a window bound, in Unix seconds, as an RFC 3339 UTC time.
func unixRFC3339(sec int64) string { return time.Unix(sec, 0).UTC().Format(rfc3339Layout) }

// hopSeconds converts a HOPPING window hop+unit into seconds.
func hopSeconds(w Window) int64 {
	hop := int64(w.Hop)
	switch w.HopUnit {
	case "MINUTES":
		hop *= 60
	case "HOURS":
		hop *= 3600
	}
	if hop <= 0 {
		hop = 1
	}
	return hop
}

// emitWindow computes the aggregate over a closed window and emits it, with the
// bounds of the window: [start, end) for a time window (TUMBLING, HOPPING), the
// span boundaries the window covers, and [start, end] for a COUNT window, the
// times of its first and last record.
func (h *meosHandle) emitWindow(ctx context.Context, spec QuerySpec, win []Instant, start, end string) bool {
	val, count, err := windowAggregate(spec.Ptype, spec.Agg, win)
	if err != nil {
		h.setStatus("failed")
		return false
	}
	ev := Event{
		"windowStart": start,
		"windowEnd":   end,
		"property":    spec.Pname,
		"aggregation": spec.Agg,
		"value":       val,
		"count":       count,
	}
	return h.emit(ctx, h.clock.stamp(ev))
}

func (h *meosHandle) emit(ctx context.Context, ev Event) bool {
	select {
	case h.results <- ev:
		return true
	case <-ctx.Done():
		h.setStatus("stopped")
		return false
	}
}

// liftInstant applies one lifted scalar operation to a single tfloat instant,
// in process through MEOS. It must be called on a thread that has called
// meos_initialize(). The operation is pointwise and time-invariant, so the
// value is computed on a one-instant tfloat at a fixed canonical time and the
// record's own timestamp is carried through verbatim, independent of how the
// source serialises it.
func liftInstant(op string, arg float64, in Instant) (Instant, error) {
	txt := strconv.FormatFloat(in.V, 'g', -1, 64) + "@2000-01-01 00:00:00+00"
	temp, err := types.TFloatFromText(txt)
	if err != nil {
		return Instant{}, fmt.Errorf("MEOS cannot read %q: %w", txt, err)
	}
	defer temp.Free()

	info, lifted := liftedOps[op]
	if !lifted {
		return Instant{}, fmt.Errorf("unknown operation %q", op)
	}
	res, served, err := callMathOp(info.sqlName, temp, arg)
	if !served {
		return Instant{}, fmt.Errorf("the operation %q names the MEOS function %q, which this build does not call", op, info.sqlName)
	}
	if err != nil {
		return Instant{}, fmt.Errorf("operation %q: %w", op, err)
	}
	if res == nil {
		return Instant{}, fmt.Errorf("operation %q produced no result", op)
	}
	defer res.Free()

	out, err := res.AsText(15)
	if err != nil {
		return Instant{}, fmt.Errorf("operation %q produced a result MEOS cannot write: %w", op, err)
	}
	return parseInstantText(out, in.T)
}

// parseInstantText reads MEOS's "value@timestamp" output back into an Instant,
// keeping the original timestamp (a pointwise lift preserves time).
func parseInstantText(s, t string) (Instant, error) {
	vs := s
	if at := strings.IndexByte(s, '@'); at >= 0 {
		vs = s[:at]
	}
	v, err := strconv.ParseFloat(strings.TrimSpace(vs), 64)
	if err != nil {
		return Instant{}, fmt.Errorf("cannot parse MEOS output %q: %w", s, err)
	}
	return Instant{T: t, V: v}, nil
}

// windowAggregate computes one aggregation over a window's values through MEOS,
// dispatching on the property type.
func windowAggregate(ptype, agg string, win []Instant) (any, int, error) {
	switch ptype {
	case "TText":
		return textAggregate(agg, win)
	case "TBoolean":
		return boolAggregate(agg, win)
	default:
		return numAggregate(agg, win)
	}
}

// synthWindowText assembles a window's values into a discrete temporal literal
// "{v0@t0, v1@t1, …}" at synthetic, ordered timestamps (the aggregate is
// value-based, so the times only order the records). value renders each record.
func synthWindowText(win []Instant, value func(Instant) string) string {
	base := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	var b strings.Builder
	b.WriteByte('{')
	for i, in := range win {
		if i > 0 {
			b.WriteString(", ")
		}
		ts := base.Add(time.Duration(i)*time.Second).Format("2006-01-02 15:04:05") + "+00"
		b.WriteString(value(in))
		b.WriteByte('@')
		b.WriteString(ts)
	}
	b.WriteByte('}')
	return b.String()
}

// numAggregate computes COUNT / MIN / MAX / AVG / SUM over a window of numbers.
func numAggregate(agg string, win []Instant) (any, int, error) {
	t, err := types.TFloatFromText(synthWindowText(win, func(in Instant) string {
		return strconv.FormatFloat(in.V, 'g', -1, 64)
	}))
	if err != nil {
		return nil, 0, fmt.Errorf("MEOS cannot read the window: %w", err)
	}
	defer t.Free()
	n, err := t.NumInstants()
	if err != nil {
		return nil, 0, err
	}
	var val float64
	switch agg {
	case "COUNT":
		val = float64(n)
	case "MIN":
		val, err = t.MinValue()
	case "MAX":
		val, err = t.MaxValue()
	case "AVG":
		val, err = t.AvgValue()
	case "SUM":
		var vals []float64
		vals, err = t.Values()
		for _, v := range vals {
			val += v
		}
	default:
		return nil, n, fmt.Errorf("unknown aggregation %q", agg)
	}
	return val, n, err
}

// escapeText renders a text value as a quoted MEOS text literal.
func escapeText(s string) string {
	s = strings.ReplaceAll(s, "\\", "\\\\")
	s = strings.ReplaceAll(s, "\"", "\\\"")
	return "\"" + s + "\""
}

// textAggregate computes COUNT / COUNT_DISTINCT over a TText window.
func textAggregate(agg string, win []Instant) (any, int, error) {
	t, err := types.TTextFromText(synthWindowText(win, func(in Instant) string { return escapeText(in.S) }))
	if err != nil {
		return nil, 0, fmt.Errorf("MEOS cannot read the window: %w", err)
	}
	defer t.Free()
	n, err := t.NumInstants()
	if err != nil {
		return nil, 0, err
	}
	switch agg {
	case "COUNT":
		return float64(n), n, nil
	case "COUNT_DISTINCT":
		texts, err := t.Values()
		set := map[string]struct{}{}
		for _, tx := range texts {
			set[tx] = struct{}{}
		}
		return float64(len(set)), n, err
	}
	return nil, n, fmt.Errorf("unknown aggregation %q", agg)
}

// boolAggregate computes COUNT / ANY / ALL / COUNT_TRUE / COUNT_FALSE over a
// TBool window.
func boolAggregate(agg string, win []Instant) (any, int, error) {
	t, err := types.TBoolFromText(synthWindowText(win, func(in Instant) string {
		if in.S == "t" || in.S == "true" {
			return "t"
		}
		return "f"
	}))
	if err != nil {
		return nil, 0, fmt.Errorf("MEOS cannot read the window: %w", err)
	}
	defer t.Free()
	n, err := t.NumInstants()
	if err != nil {
		return nil, 0, err
	}
	vals, err := t.Values()
	if err != nil {
		return nil, 0, err
	}
	trueCount := 0
	for _, v := range vals {
		if v {
			trueCount++
		}
	}
	switch agg {
	case "COUNT":
		return float64(n), n, nil
	case "COUNT_TRUE":
		return float64(trueCount), n, nil
	case "COUNT_FALSE":
		return float64(n - trueCount), n, nil
	case "ANY":
		return trueCount > 0, n, nil
	case "ALL":
		return trueCount == n, n, nil
	}
	return nil, n, fmt.Errorf("unknown aggregation %q", agg)
}

// tumblingSpanSeconds converts a TUMBLING window size+unit into seconds.
func tumblingSpanSeconds(w Window) int64 {
	span := int64(w.Size)
	switch w.Unit {
	case "MINUTES":
		span *= 60
	case "HOURS":
		span *= 3600
	}
	if span <= 0 {
		span = 1
	}
	return span
}

// instantUnix parses a record's timestamp to Unix seconds for TUMBLING-window
// assignment, falling back to the record's index when the source serialises the
// timestamp in a non-standard form.
func instantUnix(in Instant, idx int) int64 {
	for _, layout := range []string{time.RFC3339, "2006-01-02T15:04:05Z07:00", "2006-01-02 15:04:05Z07:00", "2006-01-02 15:04:05-07"} {
		if ts, err := time.Parse(layout, in.T); err == nil {
			return ts.Unix()
		}
	}
	return int64(idx)
}

// meosHandle exposes the result channel and the live status of a running query.
type meosHandle struct {
	results chan Event
	clock   eventClock // of the records read, held by the goroutine of #run
	mu      sync.Mutex
	status  string
}

func (h *meosHandle) Results() <-chan Event { return h.results }

func (h *meosHandle) Status() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.status
}

func (h *meosHandle) setStatus(s string) {
	h.mu.Lock()
	h.status = s
	h.mu.Unlock()
}

// Stop is a no-op: the control plane cancels the context, which ends the run
// goroutine (finalising MEOS on its thread) and closes the result channel.
func (h *meosHandle) Stop() error { return nil }
