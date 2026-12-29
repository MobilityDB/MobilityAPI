package main

// The tests of the position query over a collection (stream_collection.go),
// beside those of the query of one feature: #TestParsePositionsMFJSON,
// #TestCqueryLinkGeometryScope and #TestLiveGeometryWindowAggregates.

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

// mergePositions orders the positions of every feature by timestamp, those of
// one instant by feature identifier, each tagged with its feature and keeping
// its sequence, its watermark the time the merged stream has reached.
func TestMergePositions(t *testing.T) {
	pos := func(ts string, x float64, seq int) Event {
		return Event{"datetime": ts, "coordinates": []any{x, 0.0}, "sequence": seq, "watermark": ts}
	}
	got := mergePositions([]featurePositions{
		{2, []Event{pos("2026-01-01T08:00:00Z", 20, 1), pos("2026-01-01T08:20:00Z", 21, 2)}},
		{1, []Event{pos("2026-01-01T08:00:00Z", 10, 1), pos("2026-01-01T08:10:00Z", 11, 1),
			pos("not a timestamp", 99, 1)}},
	})
	want := []struct {
		id  int
		x   float64
		seq int
	}{{1, 10, 1}, {2, 20, 1}, {1, 11, 1}, {2, 21, 2}}
	if len(got) != len(want) {
		t.Fatalf("merged %d positions, want %d: %v", len(got), len(want), got)
	}
	for i, w := range want {
		c, _ := got[i]["coordinates"].([]any)
		if got[i]["id"] != w.id || len(c) != 2 || c[0] != w.x || got[i]["sequence"] != w.seq ||
			got[i]["watermark"] != got[i]["datetime"] {
			t.Errorf("position %d = %v, want feature %d at x %v in sequence %d", i, got[i], w.id, w.x, w.seq)
		}
	}
}

// A collection query's cquery link is scoped to the collection, as
// #TestCqueryLinkGeometryScope states for the query of one feature.
func TestCqueryLinkCollectionScope(t *testing.T) {
	cq := &contQuery{id: "q3", spec: QuerySpec{Kind: "collection", CID: "ships"}}
	link := cqueryLink(httptest.NewRequest("GET", "http://host/x", nil), cq)
	if ch, _ := link["channel"].(string); ch != "/collections/ships/tgsequence/queries/q3/stream" {
		t.Errorf("collection channel = %q, want /collections/ships/tgsequence/queries/q3/stream", ch)
	}
}

// collectionEvents registers a position query over the conformance collection
// with body and reads its first n events, as #geometryWindowEvents reads the
// windows of the query of one feature; it checks the query is listed under
// the collection and not under a feature, and deletes it.
func collectionEvents(t *testing.T, body string, n int) []Event {
	t.Helper()
	mux, done := atsLiveMux(t)
	defer done()
	const base = "/collections/conformance/tgsequence/queries"
	rec := atsDo(t, mux, "POST", base, body)
	if rec.Code != 201 {
		t.Fatalf("POST %s %s = %d (%s)", base, body, rec.Code, rec.Body.String())
	}
	var link struct {
		QueryID string `json:"queryId"`
		Channel string `json:"channel"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &link); err != nil {
		t.Fatal(err)
	}
	if link.Channel != base+"/"+link.QueryID+"/stream" {
		t.Errorf("channel = %q, want %s/%s/stream", link.Channel, base, link.QueryID)
	}
	if rec := atsDo(t, mux, "GET", base, ""); !strings.Contains(rec.Body.String(), `"queryId":"`+link.QueryID+`"`) {
		t.Errorf("GET %s = %d (%s), want it to list %s", base, rec.Code, rec.Body.String(), link.QueryID)
	}
	if rec := atsDo(t, mux, "GET", "/collections/conformance/items/1/tgsequence/queries", ""); strings.Contains(rec.Body.String(), `"queryId":"`+link.QueryID+`"`) {
		t.Errorf("the queries of feature 1 list the collection query %s: %s", link.QueryID, rec.Body.String())
	}
	cq := streamReg.get(link.QueryID)
	ch := cq.subscribe()
	var out []Event
	deadline := time.After(20 * time.Second)
	for len(out) < n {
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatalf("the query ended after %d of %d events (status %s)", len(out), n, cq.status())
			}
			out = append(out, ev)
		case <-deadline:
			t.Fatalf("%d of %d events read in 20 s", len(out), n)
		}
	}
	cq.unsubscribe(ch)
	if rec := atsDo(t, mux, "DELETE", base+"/"+link.QueryID, ""); rec.Code != 204 {
		t.Errorf("DELETE %s/%s = %d, want 204", base, link.QueryID, rec.Code)
	}
	return out
}

// eventAt is the feature and the time of day of a position event, "1 08:00".
func eventAt(ev Event) string {
	ts, _ := ev["datetime"].(string)
	tm, err := time.Parse(time.RFC3339, rfc3339(ts))
	id, _ := ev["id"].(int)
	if err != nil {
		return itoa(id) + " " + ts
	}
	return itoa(id) + " " + tm.UTC().Format("15:04")
}

// The positions of Alpha (08:00 to 08:45) then Bravo (09:00 to 09:30), in
// timestamp order, each tagged with its feature, in longitude and latitude,
// replayed from the start once the last is sent.
func TestLiveCollectionPositions(t *testing.T) {
	evs := collectionEvents(t, `{"intervalMs":5}`, 8)
	want := []string{"1 08:00", "1 08:10", "1 08:25", "1 08:45", "2 09:00", "2 09:12", "2 09:30", "1 08:00"}
	for i, ev := range evs {
		if got := eventAt(ev); got != want[i] {
			t.Errorf("event %d = %s (%v), want %s", i, got, ev, want[i])
		}
		if ev["sequence"] != 1 {
			t.Errorf("event %d is in sequence %v, want 1 (each trip is one sequence)", i, ev["sequence"])
		}
		c, _ := ev["coordinates"].([]any)
		if len(c) < 2 {
			t.Errorf("event %d has no coordinates: %v", i, ev)
			continue
		}
		if lon, _ := c[0].(float64); lon < 9 || lon > 11 {
			t.Errorf("event %d longitude %v, want about 10 (Aarhus in WGS 84)", i, c[0])
		}
		if lat, _ := c[1].(float64); lat < 55.5 || lat > 56.5 {
			t.Errorf("event %d latitude %v, want about 56 (Aarhus in WGS 84)", i, c[1])
		}
	}
}

// Sampled every 10 minutes: Alpha at 08:00, 08:10, 08:20, 08:30 and 08:40,
// Bravo at 09:00, 09:10, 09:20 and 09:30.
func TestLiveCollectionPositionsSampled(t *testing.T) {
	evs := collectionEvents(t, `{"intervalMs":5,"sample":600}`, 10)
	want := []string{"1 08:00", "1 08:10", "1 08:20", "1 08:30", "1 08:40",
		"2 09:00", "2 09:10", "2 09:20", "2 09:30", "1 08:00"}
	for i, ev := range evs {
		if got := eventAt(ev); got != want[i] {
			t.Errorf("event %d = %s, want %s", i, got, want[i])
		}
	}
}

// Sampled, a trip keeps the numbers of its sequences and the gap between them, in
// the stream and in the trajectories, a trip that stands still keeps its samples,
// and a trip of instants alone is sampled whole.
func TestLiveSampledTripKeepsItsSequences(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	ctx := context.Background()
	drop := func() {
		db.Exec(ctx, "DELETE FROM collections WHERE id = 'sampled_gap'")
		db.Exec(ctx, "DROP TABLE IF EXISTS sampled_gap")
	}
	drop()
	defer drop()
	for _, sql := range []string{
		"INSERT INTO collections (id, title, item_type, crs) VALUES ('sampled_gap', 'gap', 'movingfeature', 4326)",
		"CREATE TABLE sampled_gap (id integer PRIMARY KEY, trip tgeompoint)",
		`INSERT INTO sampled_gap VALUES
			(1, 'SRID=4326;{[Point(1 1)@2026-01-01 08:00Z, Point(2 1)@2026-01-01 08:20Z],
				[Point(5 1)@2026-01-01 08:40Z, Point(5 1)@2026-01-01 09:00Z]}'),
			(2, 'SRID=4326;{Point(1 2)@2026-01-01 08:10Z, Point(2 2)@2026-01-01 08:20Z}'),
			(3, NULL)`,
	} {
		if _, err := db.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	evs, err := collectionPositions(ctx, "sampled_gap", 600)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, ev := range evs {
		got = append(got, eventAt(ev)+" "+itoa(ev["sequence"].(int)))
	}
	want := []string{"1 08:00 1", "1 08:10 1", "2 08:10 1", "1 08:20 1", "2 08:20 1", "1 08:40 2", "1 08:50 2", "1 09:00 2"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("the sampled positions are %v, want %v", got, want)
	}
	rec := atsDo(t, mux, "GET", "/collections/sampled_gap/trajectories?sample=600", "")
	var doc struct {
		Trips []struct {
			ID   int         `json:"id"`
			Path [][]float64 `json:"path"`
		} `json:"trips"`
	}
	if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &doc) != nil {
		t.Fatalf("GET trajectories = %d (%s)", rec.Code, rec.Body.String())
	}
	var paths []string
	for _, trip := range doc.Trips {
		paths = append(paths, itoa(trip.ID)+" "+itoa(len(trip.Path)))
	}
	if want := []string{"1 3", "2 2", "1 3"}; !reflect.DeepEqual(paths, want) {
		t.Errorf("the trajectories hold %v (feature and points), want %v", paths, want)
	}
}

// paceEvents sends the events on the clock of their timestamps, speed times
// faster than the wall clock, then again from the first: at speed 100, the
// event 30 s after the first arrives 300 ms after it, and none arrives early.
// #replayEvents, which it stands beside, is read through #TestLiveCollectionPositions.
func TestPaceEvents(t *testing.T) {
	var events []Event
	for _, ts := range []string{"2026-01-01T08:00:00Z", "2026-01-01T08:00:10Z",
		"2026-01-01T08:00:20Z", "2026-01-01T08:00:30Z"} {
		events = append(events, Event{"datetime": ts})
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	start := time.Now()
	ch := paceEvents(ctx, events, 5*time.Millisecond, 100)
	for i := 0; i < 5; i++ {
		select {
		case ev := <-ch:
			elapsed := time.Since(start)
			if want := events[i%4]["datetime"]; ev["datetime"] != want {
				t.Fatalf("event %d = %v, want %v", i, ev["datetime"], want)
			}
			if i < 4 && elapsed < time.Duration(i)*100*time.Millisecond {
				t.Errorf("event %d arrived after %v, before its %d ms", i, elapsed, i*100)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%d of 5 events read in 5 s", i)
		}
	}
}

// paceBurst counts the events within two ticks of timestamps, as
// #TestPaceEvents reads them sent: at speed 1 and ticks of 1 s, three of
// 08:00:00, 08:00:01, 08:00:02, 08:00:10 and 08:00:11 fall within 2 s.
func TestPaceBurst(t *testing.T) {
	var events []Event
	for _, s := range []string{"00", "01", "02", "10", "11"} {
		events = append(events, Event{"datetime": "2026-01-01T08:00:" + s + "Z"})
	}
	if got := paceBurst(events, time.Second, 1); got != 3 {
		t.Errorf("paceBurst = %d, want 3", got)
	}
}

// A subscriber buffers the burst its query declares, so a burst sent before
// it reads is kept whole, where a buffer of the 32 results #subscribe keeps
// at least holds a third of it.
func TestSubscribeBuffersTheBurst(t *testing.T) {
	src := make(chan Event)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reg := &streamRegistry{queries: map[string]*contQuery{}}
	cq := reg.register(QuerySpec{Kind: "collection", CID: "x", Burst: 100}, nil, src, cancel)
	ch := cq.subscribe()
	for i := 0; i < 100; i++ {
		select {
		case src <- Event{"n": i}:
		case <-ctx.Done():
		}
	}
	close(src)
	n := 0
	for range ch {
		n++
	}
	if n != 100 {
		t.Errorf("the subscriber read %d of a burst of 100", n)
	}
}

// A query played at a speed streams the positions in the order of
// #TestLiveCollectionPositions: at speed 54000 the 90 minutes of the
// collection last 100 ms.
func TestLiveCollectionPositionsAtSpeed(t *testing.T) {
	evs := collectionEvents(t, `{"intervalMs":5,"speed":54000}`, 8)
	want := []string{"1 08:00", "1 08:10", "1 08:25", "1 08:45", "2 09:00", "2 09:12", "2 09:30", "1 08:00"}
	for i, ev := range evs {
		if got := eventAt(ev); got != want[i] {
			t.Errorf("event %d = %s, want %s", i, got, want[i])
		}
	}
}

// A query over a collection refuses an aggregation, a negative sample, a
// negative speed and an unknown collection.
func TestLiveCollectionPositionsRefused(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	for _, c := range []struct {
		path, body string
		code       int
	}{
		{"/collections/conformance/tgsequence/queries",
			`{"aggregation":"LENGTH","window":{"type":"COUNT","size":2}}`, 400},
		{"/collections/conformance/tgsequence/queries", `{"sample":-1}`, 400},
		{"/collections/conformance/tgsequence/queries", `{"speed":-1}`, 400},
		{"/collections/nosuchcollection/tgsequence/queries", `{}`, 404},
	} {
		if rec := atsDo(t, mux, "POST", c.path, c.body); rec.Code != c.code {
			t.Errorf("POST %s %s = %d (%s), want %d", c.path, c.body, rec.Code, rec.Body.String(), c.code)
		}
	}
}
