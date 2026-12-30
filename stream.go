// Streaming tier: the engine-neutral control plane for the continuous queries
// of the Stream proposal for OGC API – Moving Features, MobilityAPI extensions
// as OGC holds no draft of a Stream part (CONFORMANCE.md). It is the streaming
// analogue of the request-response Backend seam: the control plane holds no
// MEOS and no engine specifics — it defines a continuous query, hands it to a
// StreamEngine, and delivers the engine's result instants over Server-Sent
// Events. A continuous transform applies a lifted scalar operation (the
// temporal counterpart of a float operation: ln, exp, ×, +, …) to a streaming
// tfloat, exactly as the float operation applies to a scalar.
//
// The seam sits at continuous-query submission, not per record, so it extends
// to the streaming engines the same way Backend extends to the DB engines: the
// local in-process MEOS engine (cgo, default) spawns a goroutine; a Flink /
// Kafka / Spark engine deploys a job and bridges its result topic into the same
// SSE delivery. MEOS runs inside the engine (cgo or JMEOS UDFs) — never as SQL
// issued to a database in the streaming path.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Instant is one stream record: a temporal-property value at a timestamp. The
// timestamp is carried verbatim as its ISO-8601 string so it round-trips
// through MEOS without a parse/format step. V holds a numeric value (TReal /
// TInteger); S holds a text value (TText) or "t"/"f" (TBoolean).
type Instant struct {
	T string  `json:"datetime"`
	V float64 `json:"value"`
	S string  `json:"-"`
	// Restart states that a replay starts again from this record, whose time is
	// before that of the record that precedes it.
	Restart bool `json:"-"`
}

// QuerySpec is an engine-neutral continuous-query definition. A property query
// is either a transform (Op set) or a windowed aggregate (Agg + Window set); a
// geometry query streams positions.
type QuerySpec struct {
	Kind     string // "transform" (a temporal property), "geometry" (the moving point) or "collection" (the moving points of a collection)
	CID      string
	FID      int
	Pname    string
	Op       string        // a lifted scalar operation, e.g. "ln" or "mul"
	Arg      float64       // operand for scalar ops (add/sub/mul/div); ignored otherwise
	Agg      string        // a window aggregation, e.g. "AVG" or "MAX"
	Window   Window        // the window over which Agg is computed
	Ptype    string        // the property's OGC type (TReal | TInteger | TText | TBoolean)
	Interval time.Duration // pacing between emitted records
	Engine   string        // per-query engine override ("flink"|"kafka"|"nebula"|"meos-local"); empty = the process default
	// A geometry query aggregating its windows (#geometryAggregations) reads the
	// feature's temporal geometry of type GeoType, held in the collection's
	// system SRID, as the hex WKB Value, and an INTERSECT reads the WKT Region
	// in CRS84
	GeoType string
	SRID    int
	Value   string
	Region  string
	// Topic is the Kafka topic the query publishes its results to, none when
	// empty (#publishToKafka)
	Topic string
	// Burst is the most results the query sends at once (#paceBurst); each
	// subscriber buffers that many, and at least 32 (#subscribe)
	Burst int
}

// Window is a continuous-query window (the Stream proposal). COUNT groups a fixed
// number of records; TUMBLING groups a fixed, non-overlapping time span;
// HOPPING groups a fixed time span that advances by a shorter hop (overlapping).
type Window struct {
	Type    string // "COUNT", "TUMBLING" or "HOPPING"
	Size    int    // record count (COUNT) or duration (TUMBLING/HOPPING)
	Unit    string // time unit for TUMBLING/HOPPING (SECONDS, MINUTES, HOURS)
	Hop     int    // advance for HOPPING
	HopUnit string // time unit for the hop
}

// windowBody is the window member of a continuous query's body.
type windowBody struct {
	Type    string `json:"type"`
	Size    int    `json:"size"`
	Unit    string `json:"unit"`
	Hop     int    `json:"hop"`
	HopUnit string `json:"hopUnit"`
}

// parseWindow reads the window of a continuous query, a property's or a
// geometry's alike, refusing one the Stream proposal does not define.
func parseWindow(b windowBody) (Window, error) {
	wtype := strings.ToUpper(strings.TrimSpace(b.Type))
	if wtype != "COUNT" && wtype != "TUMBLING" && wtype != "HOPPING" {
		return Window{}, errors.New("window type must be COUNT, TUMBLING or HOPPING")
	}
	if b.Size <= 0 {
		return Window{}, errors.New("window size must be a positive integer")
	}
	if wtype == "HOPPING" && b.Hop <= 0 {
		return Window{}, errors.New("a HOPPING window requires a positive hop")
	}
	return Window{Type: wtype, Size: b.Size, Unit: strings.ToUpper(b.Unit), Hop: b.Hop,
		HopUnit: strings.ToUpper(b.HopUnit)}, nil
}

// aggByType is the catalogue of window aggregations valid per property type
// (Table 6 of the Stream proposal). Numeric aggregations use MEOS scalar accessors over
// the window's values; text and boolean aggregations reduce the MEOS value
// arrays.
var aggByType = map[string]map[string]bool{
	"TReal":    {"COUNT": true, "SUM": true, "AVG": true, "MIN": true, "MAX": true},
	"TInteger": {"COUNT": true, "SUM": true, "AVG": true, "MIN": true, "MAX": true},
	"TText":    {"COUNT": true, "COUNT_DISTINCT": true},
	"TBoolean": {"COUNT": true, "ANY": true, "ALL": true, "COUNT_TRUE": true, "COUNT_FALSE": true},
}

// aggregations is the union of all valid aggregation names (the engine validates
// the name; the control plane validates it against the property type).
var aggregations = func() map[string]bool {
	all := map[string]bool{}
	for _, m := range aggByType {
		for k := range m {
			all[k] = true
		}
	}
	return all
}()

func supportedAggs(ptype string) string {
	m := aggByType[ptype]
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return strings.Join(keys, ", ")
}

// StreamEngine is the engine-neutral streaming seam — the streaming analogue of
// Backend. An implementation runs a continuous query on its platform and
// exposes the result instants through a QueryHandle.
type StreamEngine interface {
	Name() string
	Submit(ctx context.Context, spec QuerySpec, source <-chan Instant) (QueryHandle, error)
}

// QueryHandle is a running continuous query on some engine. Results emits the
// engine's output Events (a transformed instant or a window aggregate) and is
// closed when the query ends. Stop releases any engine-side resources (for
// cluster engines, cancels the deployed job); the control plane also cancels the
// context, which is how the local engine stops.
type QueryHandle interface {
	Results() <-chan Event
	Status() string
	Stop() error
}

// makeEngine builds the configured engine; it is a var so tests can inject a
// fake engine.
var makeEngine = selectEngine

// selectEngine picks the streaming engine from MFAPI_STREAM_ENGINE: "flink" runs
// queries as Flink DataStream jobs, "kafka" as Kafka Streams jobs and "nebula" as
// Nebula queries (all bridged over the same line protocol); anything else uses the in-process
// meos-local engine (defaultStreamEngine, defined per build tag — the cgo MEOS
// engine under -tags meos, a stub otherwise). All sit behind the same
// StreamEngine seam.
func selectEngine() (StreamEngine, error) {
	switch strings.ToLower(os.Getenv("MFAPI_STREAM_ENGINE")) {
	case "flink":
		return newFlinkEngine()
	case "kafka":
		return newKafkaEngine()
	case "nebula":
		return newNebulaEngine()
	}
	return defaultStreamEngine()
}

var (
	engMu   sync.Mutex
	engInst StreamEngine
	engOK   bool
)

// streamEngine returns the process-wide engine, building it once.
func streamEngine() (StreamEngine, error) {
	engMu.Lock()
	defer engMu.Unlock()
	if engOK {
		return engInst, nil
	}
	e, err := makeEngine()
	if err != nil {
		return nil, err
	}
	engInst, engOK = e, true
	return e, nil
}

var (
	engCacheMu sync.Mutex
	engCache   = map[string]StreamEngine{}
)

// engineFor returns the engine for a per-query override name, built once per name
// and cached. An empty name uses the process default (streamEngine). This lets a
// single running tier serve flink, kafka, nebula and meos-local queries side by side, so
// the tutorial can switch engines live without restarting.
func engineFor(name string) (StreamEngine, error) {
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "" {
		return streamEngine()
	}
	engCacheMu.Lock()
	defer engCacheMu.Unlock()
	if e, ok := engCache[name]; ok {
		return e, nil
	}
	var (
		e   StreamEngine
		err error
	)
	switch name {
	case "flink":
		e, err = newFlinkEngine()
	case "kafka":
		e, err = newKafkaEngine()
	case "nebula":
		e, err = newNebulaEngine()
	case "meos", "meos-local", "local":
		e, err = defaultStreamEngine()
	default:
		return nil, fmt.Errorf("unknown stream engine %q (flink|kafka|nebula|meos-local)", name)
	}
	if err != nil {
		return nil, err
	}
	engCache[name] = e
	return e, nil
}

// opInfo describes a lifted scalar operation exposed by the streaming tier.
// sqlName is the operation's name on every MEOS engine, which is what ties the
// entry to the catalog: catalog_gen.go states the MEOS symbol behind that name
// and the further parameter it takes. needsArg says the query supplies that
// parameter, which is so exactly when the catalog gives it as a double; where
// the catalog gives another type the tier passes a constant of its own.
type opInfo struct {
	sqlName  string
	needsArg bool
	desc     string
}

// liftedOps is the catalogue of scalar operations a continuous transform can
// apply to a tfloat stream. It is the POINTWISE subset of the operations
// catalog_gen.go states: an operation whose value at an instant is a function
// of the value at that instant alone. A stream record is one instant, so an
// operation reading its neighbours has nothing to read.
//
// That property is the one thing about these operations MEOS does not state.
// The catalog places derivative and trend in the same group and the same
// category as sin and abs, because all four transform a temporal number's
// values; only the first two do it by walking segments. So the
// SUBSET is declared here and everything else about each entry is checked
// against the catalog by catalog_test.go: a MEOS rename, a removal, or a change
// of parameter fails the build rather than a request.
var liftedOps = map[string]opInfo{
	"ln":      {"ln", false, "natural logarithm"},
	"exp":     {"exp", false, "exponential"},
	"log10":   {"log10", false, "base-10 logarithm"},
	"ceil":    {"ceil", false, "ceiling"},
	"floor":   {"floor", false, "floor"},
	"abs":     {"abs", false, "absolute value"},
	"degrees": {"degrees", false, "radians to degrees"},
	"radians": {"radians", false, "degrees to radians"},
	"sin":     {"sin", false, "sine"},
	"cos":     {"cos", false, "cosine"},
	"tan":     {"tan", false, "tangent"},
	"add":     {"tAdd", true, "add a scalar"},
	"sub":     {"tSub", true, "subtract a scalar"},
	"mul":     {"tMul", true, "multiply by a scalar"},
	"div":     {"tDiv", true, "divide by a scalar"},
}

func supportedOps() string {
	keys := make([]string, 0, len(liftedOps))
	for k := range liftedOps {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return strings.Join(keys, ", ")
}

// Event is the JSON payload of one streamed record — a transformed instant, a
// moving-feature position, or (later) a window aggregate. The control plane fans
// Events out to SSE subscribers without interpreting their shape.
type Event = map[string]any

// contQuery is one registered continuous query: its spec, the unified Event
// stream it fans out, and the set of SSE subscribers a pump goroutine serves.
// handle is the engine handle for transform/aggregate queries; it is nil for a
// geometry query, which streams positions directly from its source.
type contQuery struct {
	id      string
	spec    QuerySpec
	handle  QueryHandle
	events  <-chan Event
	created time.Time
	cancel  context.CancelFunc

	mu      sync.Mutex
	subs    map[chan Event]struct{}
	stopped bool
}

// pump fans each Event out to every subscriber. A slow subscriber is skipped
// (never blocks the others); when the event stream ends, all subscribers close.
func (cq *contQuery) pump() {
	for ev := range cq.events {
		cq.mu.Lock()
		for ch := range cq.subs {
			select {
			case ch <- ev:
			default:
			}
		}
		cq.mu.Unlock()
	}
	cq.mu.Lock()
	cq.stopped = true
	for ch := range cq.subs {
		close(ch)
		delete(cq.subs, ch)
	}
	cq.mu.Unlock()
}

func (cq *contQuery) subscribe() chan Event {
	ch := make(chan Event, max(32, cq.spec.Burst))
	cq.mu.Lock()
	if cq.stopped {
		close(ch)
	} else {
		cq.subs[ch] = struct{}{}
	}
	cq.mu.Unlock()
	return ch
}

func (cq *contQuery) unsubscribe(ch chan Event) {
	cq.mu.Lock()
	if _, ok := cq.subs[ch]; ok {
		delete(cq.subs, ch)
		close(ch)
	}
	cq.mu.Unlock()
}

func (cq *contQuery) stop() {
	cq.cancel()
	if cq.handle != nil {
		cq.handle.Stop()
	}
}

func (cq *contQuery) status() string {
	cq.mu.Lock()
	st := cq.stopped
	cq.mu.Unlock()
	if st {
		return "stopped"
	}
	if cq.handle != nil {
		return cq.handle.Status()
	}
	return "running"
}

func (cq *contQuery) basePath() string {
	switch cq.spec.Kind {
	case "geometry":
		return fmt.Sprintf("/collections/%s/items/%d/tgsequence/queries", cq.spec.CID, cq.spec.FID)
	case "collection":
		return fmt.Sprintf("/collections/%s/tgsequence/queries", cq.spec.CID)
	}
	return fmt.Sprintf("/collections/%s/items/%d/tproperties/%s/queries", cq.spec.CID, cq.spec.FID, cq.spec.Pname)
}

// streamRegistry is the in-memory set of running continuous queries.
type streamRegistry struct {
	mu      sync.Mutex
	queries map[string]*contQuery
	nextID  int
}

var streamReg = &streamRegistry{queries: map[string]*contQuery{}}

// register stores a query built around its Event stream and starts fanning out.
// The caller owns the cancellable context (the query outlives the HTTP request
// that created it); cancel is stored so stop() can end it.
func (r *streamRegistry) register(spec QuerySpec, handle QueryHandle, events <-chan Event, cancel context.CancelFunc) *contQuery {
	r.mu.Lock()
	r.nextID++
	id := "q" + strconv.Itoa(r.nextID)
	cq := &contQuery{id: id, spec: spec, handle: handle, events: events, created: time.Now().UTC(), cancel: cancel, subs: map[chan Event]struct{}{}}
	r.queries[id] = cq
	r.mu.Unlock()
	// The Kafka channel subscribes before the fan-out starts, so it reads every
	// result
	if spec.Topic != "" {
		go publishToKafka(cq, cq.subscribe())
	}
	go cq.pump()
	return cq
}

// submit runs a transform or aggregate query on the engine and fans its output
// Events out.
func (r *streamRegistry) submit(ctx context.Context, cancel context.CancelFunc, eng StreamEngine, spec QuerySpec, source <-chan Instant) (*contQuery, error) {
	h, err := eng.Submit(ctx, spec, source)
	if err != nil {
		cancel()
		return nil, err
	}
	return r.register(spec, h, h.Results(), cancel), nil
}

func (r *streamRegistry) get(id string) *contQuery {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.queries[id]
}

func (r *streamRegistry) remove(id string) {
	r.mu.Lock()
	delete(r.queries, id)
	r.mu.Unlock()
}

func (r *streamRegistry) list(cid string, fid int, name string) []*contQuery {
	return r.filter(func(cq *contQuery) bool {
		return cq.spec.Kind != "collection" && cq.spec.CID == cid && cq.spec.FID == fid && cq.spec.Pname == name
	})
}

// listKind lists the queries of the kind over the collection cid.
func (r *streamRegistry) listKind(cid, kind string) []*contQuery {
	return r.filter(func(cq *contQuery) bool { return cq.spec.Kind == kind && cq.spec.CID == cid })
}

// filter lists the queries keep admits, ordered by identifier.
func (r *streamRegistry) filter(keep func(*contQuery) bool) []*contQuery {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*contQuery, 0)
	for _, cq := range r.queries {
		if keep(cq) {
			out = append(out, cq)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].id < out[j].id })
	return out
}

// cqueryLink renders the OGC 'cquery' link object for a registered query.
func cqueryLink(r *http.Request, cq *contQuery) map[string]any {
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	self := scheme + "://" + r.Host + cq.basePath() + "/" + cq.id
	stream := self + "/stream"
	// The WebSocket channel of #websocketQuery, under ws:// or wss://
	ws := "ws" + strings.TrimPrefix(self, "http") + "/ws"
	engName := cq.spec.Engine
	if engName == "" {
		if e, err := streamEngine(); err == nil {
			engName = e.Name()
		}
	}
	return map[string]any{
		"rel":       "cquery",
		"queryId":   cq.id,
		"href":      stream,
		"channel":   cq.basePath() + "/" + cq.id + "/stream",
		"topic":     cq.spec.Topic,
		"status":    cq.status(),
		"type":      "text/event-stream",
		"operation": cq.spec.Op,
		"engine":    engName,
		"links": []map[string]string{
			{"rel": "self", "href": self},
			{"rel": "stream", "href": stream, "type": "text/event-stream"},
			{"rel": "alternate", "href": ws, "type": "application/json",
				"title": "the results over a WebSocket, one JSON message each"},
		},
	}
}

// parseInstantsMFJSON extracts the (timestamp, value) instants from a temporal
// MF-JSON document, handling both the flat form and a sequence set. A numeric
// value lands in V; a text value in S; a boolean in S as "t"/"f".
func parseInstantsMFJSON(b []byte) ([]Instant, error) {
	var doc map[string]any
	if err := json.Unmarshal(b, &doc); err != nil {
		return nil, err
	}
	var out []Instant
	collect := func(m map[string]any) {
		dts, _ := m["datetimes"].([]any)
		vals, _ := m["values"].([]any)
		n := len(dts)
		if len(vals) < n {
			n = len(vals)
		}
		for i := 0; i < n; i++ {
			ts, _ := dts[i].(string)
			in := Instant{T: ts}
			switch v := vals[i].(type) {
			case float64:
				in.V = v
			case string:
				in.S = v
			case bool:
				if v {
					in.S = "t"
				} else {
					in.S = "f"
				}
			}
			out = append(out, in)
		}
	}
	if seqs, ok := doc["sequences"].([]any); ok {
		for _, s := range seqs {
			if m, ok := s.(map[string]any); ok {
				collect(m)
			}
		}
	} else {
		collect(doc)
	}
	if len(out) == 0 {
		return nil, errors.New("temporal property has no instants to stream")
	}
	return out, nil
}

// replaySource loads the stored property's instants once (through the DB seam —
// data loading, not per-record work) from the column for its type and replays
// them as a paced, looping stream, giving the continuous query an unbounded
// source to process.
func replaySource(ctx context.Context, cid string, fid int, name, col string, interval time.Duration) (<-chan Instant, error) {
	var mf *string
	err := db.QueryRow(ctx,
		"SELECT asMFJSON("+col+") FROM mf_tproperty WHERE cid=$1 AND fid=$2 AND name=$3",
		cid, fid, name).Scan(&mf)
	if err != nil {
		return nil, err
	}
	if mf == nil {
		return nil, errors.New("temporal property value is null")
	}
	insts, err := parseInstantsMFJSON([]byte(*mf))
	if err != nil {
		return nil, err
	}
	return replayInstants(ctx, insts, interval), nil
}

// replayInstants replays the instants as a paced, looping stream, one every
// interval, until ctx ends. The first instant of each pass after the first has
// Restart set.
func replayInstants(ctx context.Context, insts []Instant, interval time.Duration) <-chan Instant {
	out := make(chan Instant)
	go func() {
		defer close(out)
		t := time.NewTicker(interval)
		defer t.Stop()
		in := insts[0]
		for i := 0; ; {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				select {
				case out <- in:
				case <-ctx.Done():
					return
				}
				i = (i + 1) % len(insts) // loop for an unbounded feel
				in = insts[i]
				in.Restart = i == 0
			}
		}
	}()
	return out
}

// postQuery registers a continuous transform on a tfloat temporal property.
func postQuery(w http.ResponseWriter, r *http.Request) {
	cid := r.PathValue("cid")
	name := r.PathValue("pname")
	if _, _, err := collectionMeta(r.Context(), cid); err != nil {
		httpErr(w, errStatus(err, 500), err.Error())
		return
	}
	fid, err := strconv.Atoi(r.PathValue("fid"))
	if err != nil {
		httpErr(w, 400, "invalid feature id")
		return
	}
	var ptype string
	err = db.QueryRow(r.Context(),
		"SELECT ptype FROM mf_tproperty WHERE cid=$1 AND fid=$2 AND name=$3", cid, fid, name).Scan(&ptype)
	if errors.Is(err, ErrNoRows) {
		httpErr(w, 404, "unknown temporal property: "+name)
		return
	}
	if err != nil {
		httpErr(w, 500, err.Error())
		return
	}
	tt, _ := tPropType(ptype)
	ogc := tt.ogc

	var body struct {
		Operation   string     `json:"operation"`
		Arg         *float64   `json:"arg"`
		Aggregation string     `json:"aggregation"`
		Window      windowBody `json:"window"`
		Live        bool       `json:"live"`
		IntervalMs  int        `json:"intervalMs"`
		Engine      string     `json:"engine"`
		Topic       string     `json:"topic"`
	}
	if r.Body != nil {
		json.NewDecoder(r.Body).Decode(&body)
	}
	interval := time.Duration(body.IntervalMs) * time.Millisecond
	if interval <= 0 {
		interval = 500 * time.Millisecond
	}

	if err := checkKafkaTopic(body.Topic); err != nil {
		httpErr(w, 400, err.Error())
		return
	}
	spec := QuerySpec{CID: cid, FID: fid, Pname: name, Ptype: ogc, Interval: interval,
		Engine: strings.ToLower(strings.TrimSpace(body.Engine)), Topic: body.Topic}
	if agg := strings.ToUpper(strings.TrimSpace(body.Aggregation)); agg != "" {
		// windowed aggregation, valid per property type
		if !aggByType[ogc][agg] {
			httpErr(w, 400, "aggregation "+body.Aggregation+" is not defined for "+ogc+" (supported: "+supportedAggs(ogc)+")")
			return
		}
		win, err := parseWindow(body.Window)
		if err != nil {
			httpErr(w, 400, err.Error())
			return
		}
		spec.Agg = agg
		spec.Window = win
	} else {
		// lifted transform — defined for TReal (tfloat) properties
		if ogc != "TReal" {
			httpErr(w, 422, "continuous transforms are defined for TReal (tfloat) properties; "+name+" is "+ptype)
			return
		}
		op := strings.ToLower(strings.TrimSpace(body.Operation))
		info, ok := liftedOps[op]
		if !ok {
			httpErr(w, 400, "unknown operation: "+body.Operation+" (supported: "+supportedOps()+")")
			return
		}
		if info.needsArg && body.Arg == nil {
			httpErr(w, 400, "operation "+op+" requires a scalar \"arg\"")
			return
		}
		spec.Op = op
		if body.Arg != nil {
			spec.Arg = *body.Arg
		}
	}

	eng, err := engineFor(spec.Engine)
	if err != nil {
		httpErr(w, 501, err.Error())
		return
	}

	qctx, qcancel := context.WithCancel(context.Background())
	var src <-chan Instant
	if body.Live {
		// the producer pushes records to …/ingest; this query processes them live
		src = live.subscribe(qctx, liveKey(cid, fid, name))
	} else {
		src, err = replaySource(qctx, cid, fid, name, tt.col, interval)
		if err != nil {
			qcancel()
			httpErr(w, 400, err.Error())
			return
		}
	}
	cq, err := streamReg.submit(qctx, qcancel, eng, spec, src)
	if err != nil {
		httpErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 201, cqueryLink(r, cq))
}

// listQueries lists the continuous queries registered on a temporal property.
func listQueries(w http.ResponseWriter, r *http.Request) {
	cid := r.PathValue("cid")
	name := r.PathValue("pname")
	fid, err := strconv.Atoi(r.PathValue("fid"))
	if err != nil {
		httpErr(w, 400, "invalid feature id")
		return
	}
	list := streamReg.list(cid, fid, name)
	out := make([]any, 0, len(list))
	for _, cq := range list {
		out = append(out, cqueryLink(r, cq))
	}
	writeJSON(w, 200, map[string]any{"queries": out, "numberReturned": len(out)})
}

// getQuery returns the cquery link object and current status of one query.
func getQuery(w http.ResponseWriter, r *http.Request) {
	cq := streamReg.get(r.PathValue("qid"))
	if cq == nil {
		httpErr(w, 404, "unknown query: "+r.PathValue("qid"))
		return
	}
	writeJSON(w, 200, cqueryLink(r, cq))
}

// deleteQuery stops a running continuous query and removes it.
func deleteQuery(w http.ResponseWriter, r *http.Request) {
	cq := streamReg.get(r.PathValue("qid"))
	if cq == nil {
		httpErr(w, 404, "unknown query: "+r.PathValue("qid"))
		return
	}
	cq.stop()
	streamReg.remove(cq.id)
	w.WriteHeader(204)
}

// streamQuery delivers a continuous query's result instants as Server-Sent
// Events — the broker-free channel the Stream proposal allows.
func streamQuery(w http.ResponseWriter, r *http.Request) {
	cq := streamReg.get(r.PathValue("qid"))
	if cq == nil {
		httpErr(w, 404, "unknown query: "+r.PathValue("qid"))
		return
	}
	fl, ok := w.(http.Flusher)
	if !ok {
		httpErr(w, 500, "streaming unsupported by this server")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(200)
	fl.Flush()

	ch := cq.subscribe()
	defer cq.unsubscribe(ch)
	ping := time.NewTicker(15 * time.Second)
	defer ping.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ping.C:
			fmt.Fprint(w, ": keep-alive\n\n")
			fl.Flush()
		case ev, ok := <-ch:
			if !ok {
				return
			}
			// the results already queued go out with this one, in one flush
			for n := len(ch); ; n-- {
				b, _ := json.Marshal(ev)
				fmt.Fprintf(w, "event: instant\ndata: %s\n\n", rfc3339In(string(b)))
				if n == 0 {
					break
				}
				if ev, ok = <-ch; !ok {
					break
				}
			}
			fl.Flush()
			if !ok {
				return
			}
		}
	}
}
