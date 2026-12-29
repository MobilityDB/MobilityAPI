// Position continuous query over a whole collection: streams the positions of
// every moving feature of the collection as Server-Sent Events, in the order
// of their timestamps, each event carrying the identifier of its feature, the
// feed of an animated map of a fleet. It is the query of one feature
// (#postGeometryQuery) over all of them, a MobilityAPI extension which no
// requirement of the Stream proposal states, so no OGC class is claimed.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strings"
	"time"
)

// featurePositions is the positions of one feature, as parsePositionsMFJSON
// reads them from its MF-JSON.
type featurePositions struct {
	id        int
	positions []Event
}

// mergePositions tags each position with the identifier of its feature, keeps
// the number of its sequence, and orders all of them by timestamp, the
// positions of one instant by feature identifier, so the watermark of each is
// its own time. A position whose timestamp
// does not parse is dropped.
func mergePositions(feats []featurePositions) []Event {
	type timed struct {
		t  time.Time
		id int
		ev Event
	}
	var all []timed
	for _, f := range feats {
		for _, p := range f.positions {
			ts, _ := p["datetime"].(string)
			t, err := time.Parse(time.RFC3339, rfc3339(ts))
			if err != nil {
				continue
			}
			all = append(all, timed{t, f.id,
				Event{"id": f.id, "datetime": ts, "coordinates": p["coordinates"],
					"sequence": p["sequence"], "watermark": ts}})
		}
	}
	sort.SliceStable(all, func(i, j int) bool {
		if !all[i].t.Equal(all[j].t) {
			return all[i].t.Before(all[j].t)
		}
		return all[i].id < all[j].id
	})
	out := make([]Event, len(all))
	for i, a := range all {
		out[i] = a.ev
	}
	return out
}

// collectionPositions reads the positions of every feature of the collection
// in WGS 84, sampled every sample seconds when sample is positive, merged in
// timestamp order (#mergePositions).
func collectionPositions(ctx context.Context, cid string, sample int) ([]Event, error) {
	trip := "trip"
	var args []any
	if sample > 0 {
		trip = "tsample(trip, $1 * INTERVAL '1' SECOND)"
		args = append(args, sample)
	}
	// Pin UTC/ISO so asMFJSON writes RFC 3339 datetimes whatever the locale of
	// the connection
	tx, err := db.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	tx.Exec(ctx, "SET LOCAL timezone = 'UTC'")
	tx.Exec(ctx, "SET LOCAL datestyle = 'ISO, YMD'")
	rows, err := tx.Query(ctx, "SELECT id, asMFJSON("+inWGS84(collectionType(ctx, cid), trip)+") FROM "+
		ident(cid)+" WHERE trip IS NOT NULL ORDER BY id", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var feats []featurePositions
	for rows.Next() {
		var id int
		var mf *string
		if err := rows.Scan(&id, &mf); err != nil {
			return nil, err
		}
		if mf == nil {
			continue
		}
		if ps, err := parsePositionsMFJSON([]byte(*mf)); err == nil {
			feats = append(feats, featurePositions{id, ps})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := mergePositions(feats)
	if len(out) == 0 {
		return nil, errors.New("the collection has no positions to stream")
	}
	return out, nil
}

// replayEvents replays the events as a paced, looping stream, one every
// interval, until ctx ends.
func replayEvents(ctx context.Context, events []Event, interval time.Duration) <-chan Event {
	out := make(chan Event)
	go func() {
		defer close(out)
		t := time.NewTicker(interval)
		defer t.Stop()
		i := 0
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				select {
				case out <- events[i]:
				case <-ctx.Done():
					return
				}
				i = (i + 1) % len(events)
			}
		}
	}()
	return out
}

// eventTimes is the timestamp of each event.
func eventTimes(events []Event) []time.Time {
	times := make([]time.Time, len(events))
	for i, ev := range events {
		ts, _ := ev["datetime"].(string)
		times[i], _ = time.Parse(time.RFC3339, rfc3339(ts))
	}
	return times
}

// paceBurst is the most events, in timestamp order, that #paceEvents sends in
// one tick of the given interval at the given speed: those within the span of
// timestamps the clock covers in two ticks, so a tick that fires late loses
// none to a subscriber whose buffer it fills (#subscribe).
func paceBurst(events []Event, interval time.Duration, speed float64) int {
	times := eventTimes(events)
	span := time.Duration(2 * float64(interval) * speed)
	most, j := 0, 0
	for i := range times {
		for times[i].Sub(times[j]) > span {
			j++
		}
		most = max(most, i-j+1)
	}
	return most
}

// paceEvents replays the events, in timestamp order, on the clock of their own
// timestamps run speed times faster than the wall clock: every interval it
// sends each event whose timestamp the clock has reached, and once the last is
// sent it starts again from the first, until ctx ends. Beside #replayEvents,
// which sends one event every interval whatever their timestamps.
func paceEvents(ctx context.Context, events []Event, interval time.Duration, speed float64) <-chan Event {
	times := eventTimes(events) // the timestamps #paceBurst also reads
	out := make(chan Event)
	go func() {
		defer close(out)
		t := time.NewTicker(interval)
		defer t.Stop()
		i, start := 0, time.Now()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-t.C:
				clock := times[0].Add(time.Duration(float64(now.Sub(start)) * speed))
				for i < len(events) && !times[i].After(clock) {
					select {
					case out <- events[i]:
					case <-ctx.Done():
						return
					}
					i++
				}
				if i == len(events) {
					i, start = 0, now
				}
			}
		}
	}()
	return out
}

// postCollectionGeometryQuery registers a continuous query that streams the
// positions of every moving feature of the collection.
func postCollectionGeometryQuery(w http.ResponseWriter, r *http.Request) {
	cid := r.PathValue("cid")
	if _, _, ok := collectionMeta(r.Context(), cid); !ok {
		httpErr(w, 404, "collection not found")
		return
	}
	typ := collectionType(r.Context(), cid)
	if t := temporalTypeByName[typ]; t == nil || t.MFJSON != "MovingPoint" {
		httpErr(w, 400, "the positions of a collection are streamed for a moving point, and the collection holds "+typ)
		return
	}
	var body struct {
		IntervalMs  int     `json:"intervalMs"`
		Sample      int     `json:"sample"`
		Speed       float64 `json:"speed"`
		Aggregation string  `json:"aggregation"`
		Topic       string  `json:"topic"`
	}
	if r.Body != nil {
		json.NewDecoder(r.Body).Decode(&body)
	}
	if strings.TrimSpace(body.Aggregation) != "" {
		httpErr(w, 400, "a query over a collection streams positions; a window aggregation is a query of one feature")
		return
	}
	if body.Sample < 0 {
		httpErr(w, 400, "sample is a number of seconds, positive, or 0 for every instant")
		return
	}
	if body.Speed < 0 {
		httpErr(w, 400, "speed is the seconds of the positions played in a second, positive, or 0 for one position every interval")
		return
	}
	interval := time.Duration(body.IntervalMs) * time.Millisecond
	if interval <= 0 {
		interval = 500 * time.Millisecond
	}
	if err := checkKafkaTopic(body.Topic); err != nil {
		httpErr(w, 400, err.Error())
		return
	}
	positions, err := collectionPositions(r.Context(), cid, body.Sample)
	if err != nil {
		httpErr(w, 400, err.Error())
		return
	}
	qctx, qcancel := context.WithCancel(context.Background())
	spec := QuerySpec{Kind: "collection", CID: cid, Interval: interval, Topic: body.Topic}
	var events <-chan Event
	if body.Speed > 0 {
		spec.Burst = paceBurst(positions, interval, body.Speed)
		events = paceEvents(qctx, positions, interval, body.Speed)
	} else {
		events = replayEvents(qctx, positions, interval)
	}
	cq := streamReg.register(spec, nil, events, qcancel)
	writeJSON(w, 201, cqueryLink(r, cq))
}

// listCollectionGeometryQueries lists the position continuous queries of a
// collection.
func listCollectionGeometryQueries(w http.ResponseWriter, r *http.Request) {
	list := streamReg.listKind(r.PathValue("cid"), "collection")
	out := make([]any, 0, len(list))
	for _, cq := range list {
		out = append(out, cqueryLink(r, cq))
	}
	writeJSON(w, 200, map[string]any{"queries": out, "numberReturned": len(out)})
}
