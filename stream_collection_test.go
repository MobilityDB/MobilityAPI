package main

// The tests of the position query over a collection (stream_collection.go),
// beside those of the query of one feature: #TestParsePositionsMFJSON,
// #TestCqueryLinkGeometryScope and #TestLiveGeometryWindowAggregates.

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// mergePositions orders the positions of every feature by timestamp, those of
// one instant by feature identifier, each tagged with its feature and keeping
// its sequence.
func TestMergePositions(t *testing.T) {
	pos := func(ts string, x float64, seq int) Event {
		return Event{"datetime": ts, "coordinates": []any{x, 0.0}, "sequence": seq}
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
		if got[i]["id"] != w.id || len(c) != 2 || c[0] != w.x || got[i]["sequence"] != w.seq {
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

// A query over a collection refuses an aggregation, a negative sample and an
// unknown collection.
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
		{"/collections/nosuchcollection/tgsequence/queries", `{}`, 404},
	} {
		if rec := atsDo(t, mux, "POST", c.path, c.body); rec.Code != c.code {
			t.Errorf("POST %s %s = %d (%s), want %d", c.path, c.body, rec.Code, rec.Body.String(), c.code)
		}
	}
}
