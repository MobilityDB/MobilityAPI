// Positions on a stream engine: the query that streams the positions of a feature
// (#postGeometryQuery) or of a collection (#postCollectionGeometryQuery) runs as a job
// of Flink, Kafka Streams or Nebula, over the line protocol of the transforms (#runBridge).
// The job builds each position as a temporal point of MEOS and answers it as MF-JSON
// with the watermark of the runtime. The events are those of the service itself, so a
// client reads one stream whatever the engine.
package main

import (
	"context"
	"encoding/json"
	"maps"
	"os"
	"strconv"
	"strings"
	"time"
)

// positionsOp is the operation a bridge job is given to answer positions.
const positionsOp = "positions"

// position is a position a job answers: the identifier of its feature and its
// coordinates.
type position struct {
	id          int
	coordinates any
}

// positionRecord writes the position of a feature as the record a job reads: the
// identifier, the longitude, the latitude and, for a position with one, the height.
func positionRecord(id int, coordinates any) string {
	text := strconv.Itoa(id)
	list, _ := coordinates.([]any)
	for _, c := range list {
		v, _ := c.(float64)
		text += " " + strconv.FormatFloat(v, 'g', -1, 64)
	}
	return text
}

// parsePositionAnswer reads the answer of a job to a position: the identifier and the
// MF-JSON of the temporal point (#parsePositionsMFJSON).
func parsePositionAnswer(answer string) (position, bool) {
	id, mfjson, _ := strings.Cut(answer, " ")
	n, err := strconv.Atoi(id)
	if err != nil || !json.Valid([]byte(mfjson)) {
		return position{}, false
	}
	ps, err := parsePositionsMFJSON([]byte(mfjson))
	if err != nil || len(ps) != 1 {
		return position{}, false
	}
	return position{n, ps[0]["coordinates"]}, true
}

// SubmitPositions runs the positions, in the order of their timestamps, through the
// job, as #bridgeEngine.Submit runs the values of a property. A position whose
// timestamp is before that of the one it follows starts a replay again
// (#Instant.Restart). The positions of one feature carry no identifier, so the job
// reads that of the query.
func (e *bridgeEngine) SubmitPositions(ctx context.Context, spec QuerySpec, source <-chan Event) (QueryHandle, error) {
	var last time.Time
	return runBridge(ctx, e, []string{positionsOp}, source, bridgeCodec[Event, position]{
		write: func(ev Event) (Instant, string) {
			ts, _ := ev["datetime"].(string)
			in := Instant{T: ts}
			if t, err := time.Parse(time.RFC3339, rfc3339(ts)); err == nil {
				in.Restart = t.Before(last)
				last = t
			}
			id, ok := ev["id"].(int)
			if !ok {
				id = spec.FID
			}
			return in, positionRecord(id, ev["coordinates"])
		},
		read: parsePositionAnswer,
		event: func(from Event, p position) Event {
			ev := maps.Clone(from)
			ev["coordinates"] = p.coordinates
			if _, ok := from["id"]; ok {
				ev["id"] = p.id
			}
			return ev
		},
	})
}

// positionEngine is the engine that runs the positions of a query naming the engine,
// or of one naming none, for which it is the default of the service. It is nil when
// the service streams the positions itself, which it does unless the engine runs its
// queries as jobs.
func positionEngine(name string) (*bridgeEngine, error) {
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "" {
		name = strings.ToLower(os.Getenv("MFAPI_STREAM_ENGINE"))
		if name != "flink" && name != "kafka" && name != "nebula" { // as #selectEngine
			return nil, nil
		}
	}
	if name == "meos" || name == "meos-local" || name == "local" { // no MEOS is needed
		return nil, nil
	}
	e, err := engineFor(name)
	if err != nil {
		return nil, err
	}
	job, _ := e.(*bridgeEngine)
	return job, nil
}

// registerPositions registers the query of the positions, on the engine when there is
// one, and gives its subscribers room for the positions the job holds.
func registerPositions(ctx context.Context, cancel context.CancelFunc, e *bridgeEngine, spec QuerySpec, events <-chan Event) (*contQuery, error) {
	if e == nil {
		spec.Engine = "meos-local"
		return streamReg.register(spec, nil, events, cancel), nil
	}
	spec.Engine = e.Name()
	spec.Burst = max(spec.Burst, bridgeInFlight)
	h, err := e.SubmitPositions(ctx, spec, events)
	if err != nil {
		cancel()
		return nil, err
	}
	return streamReg.register(spec, h, h.Results(), cancel), nil
}
