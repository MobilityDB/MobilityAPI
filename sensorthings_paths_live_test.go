package main

import (
	"strings"
	"testing"
)

// Each URL pattern of clause 9.6 answers over the conformance fixture, and a path
// that leaves the relations of the entities it names answers 404.
func TestLiveSensorThingsPaths(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	const speed = "Datastreams('conformance:1:speed')"
	for _, c := range []struct {
		path string
		code int
		has  string
	}{
		{"$metadata", 200, `"$EntityContainer"`},
		{"Things", 200, `{"@context":"/v2.0/$metadata#Things","value":[`},
		{speed, 200, `{"@context":"/v2.0/$metadata#Datastreams/$entity","@id":`},
		{speed + "/name", 200, `{"@context":"/v2.0/$metadata#Edm.String","value":"speed"}`},
		{speed + "/name/$value", 200, `speed`},
		{speed + "/Thing/name/$value", 200, `Alpha`},
		{speed + "/resultType/$value", 200, `"type":"Quantity"`},
		{speed + "/observedArea", 204, ``},
		{speed + "/Thing", 200, `"id":"conformance:1"`},
		{speed + "/Thing/Locations", 200, `20260101T084500Z`},
		{speed + "/Thing/Datastreams('conformance:1:speed')/Observations", 200, `"result":`},
		{speed + "/Thing/$ref", 200, `{"@context":"/v2.0/$metadata#$ref","@id":"/v2.0/Things('conformance:1')"}`},
		{speed + "/Observations/$ref", 200, `{"@context":"/v2.0/$metadata#Collection($ref)","value":[{"@id":"/v2.0/Observations(`},
		{speed + "/ProximateFeatureOfInterest/$ref", 204, ``},
		{speed + "/Observations('conformance:1:speed:20260101T081000Z')/result/$value", 200, `14`},
		{speed + "/Observations('conformance:1:speed:20260101T081000Z')/$ref", 200, `"@id"`},
		{"Things('conformance:1')/Locations('conformance:1:20260101T084500Z')", 200, `"location"`},
		// An instant that is a HistoricalLocation of the Thing, not its Location
		{"Things('conformance:1')/Locations('conformance:1:20260101T080000Z')", 404, ``},
		{"Things('conformance:2')/Datastreams('conformance:1:speed')", 404, ``},
		{speed + "/Thing('conformance:1')", 404, ``},
		{speed + "/ProximateFeatureOfInterest/name", 404, ``},
		{speed + "/nothing", 404, ``},
		{speed + "/name/$value/more", 404, ``},
		{speed + "/name/more", 404, ``},
		{speed + "/$ref", 404, ``},
		{speed + "/Observations/result", 404, ``},
		{"Things/$ref", 404, ``},
	} {
		rec := atsDo(t, mux, "GET", staRoot+c.path, "")
		body := strings.NewReplacer(" ", "", "\n", "").Replace(rec.Body.String())
		if rec.Code != c.code || !strings.Contains(body, strings.ReplaceAll(c.has, " ", "")) {
			t.Errorf("GET %s = %d, want %d with %s (%.300s)", c.path, rec.Code, c.code, c.has, body)
		}
	}
}

// A.1 and A.2: the service document is read at the service root with and without
// its slash, its entity sets answer, and it advertises the HTTP binding.
func TestLiveSensorThingsServiceDocument(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	for _, path := range []string{"/v2.0", staRoot} {
		var doc struct {
			Context string                       `json:"@context"`
			Value   []struct{ Name, URL string } `json:"value"`
			Server  map[string]any               `json:"serverSettings"`
		}
		staGet(t, mux, path, &doc)
		if doc.Context != staRoot+"$metadata" || len(doc.Value) != len(staModel) {
			t.Errorf("%s names the context %q and %d sets", path, doc.Context, len(doc.Value))
		}
		for _, set := range doc.Value {
			staList(t, mux, set.URL)
		}
		binding, _ := doc.Server["http://www.opengis.net/spec/sensorthings/2.0/req/binding/http"].(map[string]any)
		if e, _ := binding["endpoints"].([]any); len(e) != 1 || !strings.HasSuffix(e[0].(string), "/v2.0") {
			t.Errorf("%s advertises the HTTP endpoints %v", path, binding)
		}
		if c, _ := doc.Server["conformance"].([]any); len(c) != len(staRequirements) || doc.Server["functions"] == nil {
			t.Errorf("%s states the settings %v", path, doc.Server)
		}
	}
}
