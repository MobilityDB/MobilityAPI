// The abstract tests of the class Core Data Model of OGC SensorThings API 2.0
// (OGC 23-019, A.4), as rows beside those of Moving Features Part 1
// (#atsDischargedBy): each entity set requested through the routing table the
// service runs (#newMux) over the conformance fixture, its entities read for the
// attributes and the relations the tables of clause 8 make mandatory.
package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// required is the names of the attributes every entity of a type has.
func (e staEntityType) required() (names []string) {
	for _, a := range e.attributes {
		if a.required {
			names = append(names, a.name)
		}
	}
	return names
}

// states reports whether a type has an attribute of a name.
func (e staEntityType) states(name string) bool {
	for _, a := range e.attributes {
		if a.name == name {
			return true
		}
	}
	return false
}

// Every entity set of the model is read, and every relation has a selection but
// those to or from a feature of interest, which the store states none of.
func TestSensorThingsModelIsServed(t *testing.T) {
	relations := 0
	for _, e := range staModel {
		if _, ok := staSets[e.set]; !ok {
			t.Errorf("no reader of %s", e.set)
		}
		for _, r := range e.relations {
			interest := strings.HasPrefix(e.set, "Feature") || strings.HasPrefix(r.target, "Feature")
			if _, ok := staRelate[e.set+"/"+r.name]; ok == interest {
				t.Errorf("the relation %s/%s has a selection: %t", e.set, r.name, ok)
			} else if ok {
				relations++
			}
		}
	}
	if len(staSets) != len(staModel) || len(staRelate) != relations {
		t.Errorf("%d sets and %d relations are served, the model has %d and %d", len(staSets), len(staRelate),
			len(staModel), relations)
	}
}

// staGet reads a SensorThings resource, which must answer 200, into doc.
func staGet(t *testing.T, mux *http.ServeMux, path string, doc any) {
	t.Helper()
	rec := atsDo(t, mux, "GET", path, "")
	if rec.Code != 200 {
		t.Fatalf("GET %s = %d (%s)", path, rec.Code, rec.Body.String())
	}
	if err := json.Unmarshal(rec.Body.Bytes(), doc); err != nil {
		t.Fatalf("GET %s is no JSON: %v (%s)", path, err, rec.Body.String())
	}
}

// staList reads the entities of a set.
func staList(t *testing.T, mux *http.ServeMux, path string) []map[string]any {
	t.Helper()
	var doc struct {
		Value []map[string]any `json:"value"`
	}
	staGet(t, mux, path, &doc)
	if doc.Value == nil {
		t.Fatalf("GET %s carries no value array", path)
	}
	return doc.Value
}

// staIDs is the identifiers of entities, in their order.
func staIDs(es []map[string]any) string {
	ids := make([]string, len(es))
	for i, e := range es {
		ids[i], _ = e["id"].(string)
	}
	return strings.Join(ids, " ")
}

// staIsResult reports whether a result is a value of the component its
// Datastream's resultType names.
func staIsResult(component any, result any) bool {
	switch component {
	case "Quantity":
		_, ok := result.(float64)
		return ok
	case "Count":
		f, ok := result.(float64)
		return ok && f == float64(int64(f))
	case "Boolean":
		_, ok := result.(bool)
		return ok
	case "Text":
		_, ok := result.(string)
		return ok
	}
	return false
}

// A.18 to A.26: each entity has the mandatory attributes and the relations of its
// type, is read back by its entity-id, and every relation it links answers.
func TestLiveSensorThingsDataModel(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	for _, row := range staModel {
		t.Run(row.name, func(t *testing.T) {
			entities := staList(t, mux, staRoot+row.set)
			// The store states no feature of interest, whose relations are optional
			if none := row.set == "Features" || row.set == "FeatureTypes"; none != (len(entities) == 0) {
				t.Fatalf("%s holds %d entities", row.set, len(entities))
			}
			seen := map[any]bool{}
			for _, e := range entities {
				if seen[e["id"]] {
					t.Errorf("two entities of %s have the id %v", row.set, e["id"])
				}
				seen[e["id"]] = true
				for _, a := range row.required() {
					if e[a] == nil || e[a] == "" {
						t.Errorf("%v has no %s", e["@id"], a)
					}
				}
				for a := range e {
					if !strings.Contains(a, "@") && !row.states(a) {
						t.Errorf("%v has the attribute %s, which the standard does not state", e["@id"], a)
					}
				}
				self, _ := e["@id"].(string)
				var back map[string]any
				staGet(t, mux, self, &back)
				if back["id"] != e["id"] {
					t.Errorf("%s answers the entity %v", self, back["id"])
				}
				for _, r := range row.relations {
					link, _ := e[r.name+"@navigationLink"].(string)
					if link == "" {
						t.Errorf("%s has no relation %s", self, r.name)
						continue
					}
					rec := atsDo(t, mux, "GET", link, "")
					if rec.Code != 200 && (r.many || rec.Code != 204) {
						t.Errorf("%s = %d (%s)", link, rec.Code, rec.Body.String())
					}
				}
			}
		})
	}
}

// staSamplePrefix starts the name of a sample that holds SensorThings entities.
const staSamplePrefix = "sensorthings-"

// Each SensorThings document committed under samples/ holds entities with the
// mandatory attributes and the relations of the set their @id names.
func TestSensorThingsSamples(t *testing.T) {
	files, err := filepath.Glob("samples/" + staSamplePrefix + "*.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("no SensorThings sample: %v", err)
	}
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		entities := []any{doc}
		if value, ok := doc["value"].([]any); ok {
			entities = value
		}
		if len(entities) == 0 {
			t.Errorf("%s holds no entity", f)
		}
		for _, x := range entities {
			e, _ := x.(map[string]any)
			self, _ := e["@id"].(string)
			set, _, _ := strings.Cut(strings.TrimPrefix(self, staRoot), "(")
			known := false
			for _, row := range staModel {
				if row.set != set {
					continue
				}
				known = true
				for _, a := range row.required() {
					if e[a] == nil || e[a] == "" {
						t.Errorf("%s: %s has no %s", f, self, a)
					}
				}
				for _, r := range row.relations {
					if link, _ := e[r.name+"@navigationLink"].(string); link != self+"/"+r.name {
						t.Errorf("%s: %s links its %s at %q", f, self, r.name, link)
					}
				}
			}
			if !known {
				t.Errorf("%s: %q is in no entity set", f, self)
			}
		}
	}
}

// A.22 and A.26, their last steps: the ObservedProperties a Datastream links to
// are those its resultType references, and the result of each Observation is of
// the structure the resultType of its Datastream defines.
func TestLiveSensorThingsResultTypes(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	components := map[any]int{}
	for _, d := range staList(t, mux, staRoot+"Datastreams") {
		result, _ := d["resultType"].(map[string]any)
		components[result["type"]]++
		var ids, definitions []string
		for _, p := range staList(t, mux, d["ObservedProperties@navigationLink"].(string)) {
			ids = append(ids, p["@id"].(string))
			definitions = append(definitions, p["definition"].(string))
		}
		if len(ids) != 1 || ids[0] != result["definition"] || definitions[0] != result["definition"] {
			t.Errorf("%v links the ObservedProperties %v defined %v, its resultType references %v",
				d["@id"], ids, definitions, result["definition"])
		}
		if uom, _ := result["uom"].(map[string]any); (result["type"] == "Quantity") != (uom["href"] != nil) {
			t.Errorf("%v is a %v of the unit %v", d["@id"], result["type"], result["uom"])
		}
		observations := staList(t, mux, d["Observations@navigationLink"].(string))
		if len(observations) == 0 {
			t.Errorf("%v has no Observation", d["@id"])
		}
		for _, o := range observations {
			if !staIsResult(result["type"], o["result"]) {
				t.Errorf("%v has the result %v, its Datastream a %v", o["@id"], o["result"], result["type"])
			}
			var back map[string]any
			staGet(t, mux, o["Datastream@navigationLink"].(string), &back)
			if back["id"] != d["id"] {
				t.Errorf("%v leads to the Datastream %v, not back to %v", o["@id"], back["id"], d["id"])
			}
		}
	}
	for _, c := range []string{"Quantity", "Count", "Boolean", "Text"} {
		if components[c] == 0 {
			t.Errorf("the fixture has no Datastream of a %s, so its results are unread", c)
		}
	}
}

// The Locations of a Thing are its last one, in WGS 84, the Thing is located there
// alone, and its HistoricalLocations are every instant in time order.
func TestLiveSensorThingsPositions(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	thing := staRoot + "Things('conformance:1')"
	history := staList(t, mux, thing+"/HistoricalLocations")
	if got, want := staIDs(history), "conformance:1:20260101T080000Z conformance:1:20260101T081000Z "+
		"conformance:1:20260101T082500Z conformance:1:20260101T084500Z"; got != want {
		t.Errorf("the HistoricalLocations are %s, want %s", got, want)
	}
	for i, h := range history {
		places := staList(t, mux, h["Locations@navigationLink"].(string))
		if len(places) != 1 {
			t.Fatalf("%v has %d Locations", h["@id"], len(places))
		}
		located := staIDs(staList(t, mux, places[0]["Things@navigationLink"].(string)))
		if want := map[bool]string{true: "conformance:1"}[i == len(history)-1]; located != want {
			t.Errorf("the Things at %v are %q, want %q", places[0]["@id"], located, want)
		}
	}
	now := staList(t, mux, thing+"/Locations")
	if staIDs(now) != "conformance:1:20260101T084500Z" {
		t.Fatalf("the Thing is located at %s, want its last instant", staIDs(now))
	}
	place, _ := now[0]["location"].(map[string]any)
	at, _ := place["coordinates"].([]any)
	// PostGIS: ST_AsText(ST_Transform('SRID=25832;POINT(579000 6222000)'::geometry, 4326), 6)
	if now[0]["encodingType"] != "application/geo+json" || place["type"] != "Point" || len(at) != 2 ||
		!near(at[0], 10.271203) || !near(at[1], 56.136504) {
		t.Errorf("the Location is %v %v, want the point 10.271203 56.136504 in WGS 84", now[0]["encodingType"], place)
	}
}

// near reports whether a number of a document is want to six decimals.
func near(v any, want float64) bool {
	f, ok := v.(float64)
	return ok && f-want < 1e-6 && want-f < 1e-6
}

// A request that names nothing answers 404, and one whose query option is no
// expression 400.
func TestLiveSensorThingsRefusals(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	for path, want := range map[string]int{
		"Nothing":                                 404,
		"Things(1)":                               404,
		"Things('conformance:9')":                 404,
		"Things('conformance:01')":                404,
		"Things('nothing:1')":                     404,
		"Things('conformance:9')/Datastreams":     404,
		"Things('conformance:1')/Observations":    404,
		"Things/Datastreams":                      404,
		"Features('1')":                           404,
		"Datastreams('conformance:1:nothing')":    404,
		"Observations?$filter=result%20gt%2012":   200,
		"Observations?$filter=result%20gt":        400,
		"Things('conformance:1')/Datastreams?a=b": 200,
		// 08:05 is between two instants: the value there is interpolated, and
		// no observation is stated at it
		"Observations('conformance:1:speed:20260101T080500Z')":          404,
		"HistoricalLocations('conformance:1:20260101T080500Z')":         404,
		"Observations('conformance:1:speed:20260101T081000.000000Z')":   404,
		"Datastreams('conformance:1:speed')/ProximateFeatureOfInterest": 204,
		"Datastreams('conformance:1:speed')/UltimateFeaturesOfInterest": 200,
	} {
		if rec := atsDo(t, mux, "GET", staRoot+path, ""); rec.Code != want {
			t.Errorf("GET %s%s = %d, want %d (%s)", staRoot, path, rec.Code, want, rec.Body.String())
		}
	}
}

// staExec runs the statements that build the subject of a test.
func staExec(t *testing.T, statements ...string) {
	t.Helper()
	for _, sql := range statements {
		if _, err := db.Exec(context.Background(), sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
}

// Two sequences that meet at an instant state one value there, and a bound a
// sequence excludes states none; a property whose name holds the characters an
// identifier and a URL are written with is read back; a number JSON has no literal
// for is a string; an unstated unit is a nil value; and a Count keeps its unit.
func TestLiveSensorThingsValues(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	const cid, name = "sta_values", "o'clock: a/b?"
	atsDo(t, mux, "DELETE", "/collections/"+cid, "")
	defer atsDo(t, mux, "DELETE", "/collections/"+cid, "")
	if rec := atsDo(t, mux, "POST", "/collections", `{"id":"`+cid+`","title":"Values","crs":4326}`); rec.Code != 201 {
		t.Fatalf("POST /collections = %d (%s)", rec.Code, rec.Body.String())
	}
	if err := ensureTPropTable(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	quoted := strings.ReplaceAll(name, "'", "''")
	staExec(t, `INSERT INTO `+cid+` (id, properties, trip) VALUES (7, '{"a":1}', tgeompoint
		'SRID=4326;{[Point(1 1)@2026-01-01, Point(2 2)@2026-01-02), [Point(3 3)@2026-01-02, Point(4 4)@2026-01-03)}')`,
		`INSERT INTO mf_tproperty (cid, fid, name, ptype, vfloat) VALUES ('`+cid+`', 7, '`+quoted+`', 'TReal', tfloat
		'{[1@2026-01-01, 2@2026-01-01 12:00:00.25), [3@2026-01-01 12:00:00.25, 0.1@2026-01-02]}')`,
		`INSERT INTO mf_tproperty (cid, fid, name, ptype, uom, vbigint) VALUES ('`+cid+`', 7, 'wide', 'TInteger', 'KGM', tbigint
		'{5000000000@2026-01-01}')`)

	thing := staRoot + "Things('" + cid + ":7')"
	var e map[string]any
	staGet(t, mux, thing, &e)
	if e["name"] != "Values 7" {
		t.Errorf("a Thing whose properties state no name is named %v", e["name"])
	}
	history := staList(t, mux, thing+"/HistoricalLocations")
	if want := cid + ":7:20260101T000000Z " + cid + ":7:20260102T000000Z"; staIDs(history) != want {
		t.Fatalf("the HistoricalLocations are %s, want %s", staIDs(history), want)
	}
	// The path is interrupted between the two, and not after the last one
	if history[0]["interruptedAfter"] != true || history[1]["interruptedAfter"] != nil {
		t.Errorf("the path is interrupted after the HistoricalLocations %v and %v", history[0], history[1])
	}
	now := staList(t, mux, thing+"/Locations")
	if b, _ := json.Marshal(now[0]["location"]); len(now) != 1 || string(b) != `{"coordinates":[3,3],"type":"Point"}` {
		t.Errorf("the Location is %s, want the point 3 3 the second sequence starts at", b)
	}

	link := staRoot + "Datastreams('" + url.PathEscape(cid+":7:"+quoted) + "')"
	staGet(t, mux, link, &e)
	if e["name"] != name || e["@id"] != link {
		t.Errorf("%s answers %v named %v", link, e["@id"], e["name"])
	}
	if b, _ := json.Marshal(e["phenomenonTime"]); string(b) != `{"end":"2026-01-02T00:00:00+00:00","start":"2026-01-01T00:00:00+00:00"}` {
		t.Errorf("the time of the Datastream is %s, not that from its first to its last Observation", b)
	}
	if b, _ := json.Marshal(e["resultType"].(map[string]any)["uom"]); string(b) != `{"href":"http://www.opengis.net/def/nil/OGC/0/unknown"}` {
		t.Errorf("an unstated unit is written %s", b)
	}
	var results []string
	for _, o := range staList(t, mux, link+"/Observations") {
		b, _ := json.Marshal([]any{o["phenomenonTime"].(map[string]any)["start"], o["result"], o["interruptedAfter"]})
		results = append(results, string(b))
		var back map[string]any
		staGet(t, mux, o["@id"].(string), &back)
		if back["id"] != o["id"] {
			t.Errorf("%v answers the entity %v", o["@id"], back["id"])
		}
	}
	if got, want := strings.Join(results, " "), `["2026-01-01T00:00:00+00:00",1,true] ["2026-01-01T12:00:00.25+00:00",3,null] `+
		`["2026-01-02T00:00:00+00:00",0.1,null]`; got != want {
		t.Errorf("the Observations are %s, want %s", got, want)
	}

	// The token TInteger names tint and tbigint alike; the value is read whole
	staGet(t, mux, staRoot+"Observations('"+cid+":7:wide:20260101T000000Z')", &e)
	if e["result"] != 5e9 {
		t.Errorf("a wide integer reads %v", e["result"])
	}
	staGet(t, mux, staRoot+"Datastreams('"+cid+":7:wide')", &e)
	if b, _ := json.Marshal(e["properties"]); string(b) != `{"unitOfMeasure":"KGM"}` {
		t.Errorf("the unit of a Count is kept as %s", b)
	}
}

// A geodetic pose is a GeoPose, and the place of a rigid geometry is its geometry
// where its pose moves it, not the point of the pose.
func TestLiveSensorThingsPoses(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	for _, c := range []struct{ typ, value, encoding, location string }{
		{"tpose", "GeodPose(Point(1 2),0)@2026-01-01", staGeoPose,
			`{"position":{"h":0,"lat":2,"lon":1},"quaternion":{"w":1,"x":0,"y":0,"z":0}}`},
		{"tpose", "SRID=4326;Pose(Point(1 2),0)@2026-01-01", staGeoJSON, `{"coordinates":[1,2],"type":"Point"}`},
		{"trgeometry", "SRID=4326;Polygon((0 0,1 0,0 1,0 0));Pose(Point(5 6),0)@2026-01-01", staGeoJSON,
			`{"coordinates":[[[5,6],[6,6],[5,7],[5,6]]],"type":"Polygon"}`},
	} {
		const cid = "sta_pose"
		atsDo(t, mux, "DELETE", "/collections/"+cid, "")
		defer atsDo(t, mux, "DELETE", "/collections/"+cid, "")
		atsDo(t, mux, "POST", "/collections", `{"id":"`+cid+`","temporalGeometryType":"`+c.typ+`","crs":4326}`)
		staExec(t, "INSERT INTO "+cid+" (id, trip) VALUES (1, "+c.typ+" '"+c.value+"')")
		now := staList(t, mux, staRoot+"Things('"+cid+":1')/Locations")
		if len(now) != 1 {
			t.Fatalf("%s has %d Locations", c.value, len(now))
		}
		if b, _ := json.Marshal(now[0]["location"]); now[0]["encodingType"] != c.encoding || string(b) != c.location {
			t.Errorf("%s is located at %v %s, want %s %s", c.value, now[0]["encodingType"], b, c.encoding, c.location)
		}
	}
}

// A number is written as itself, one JSON has no literal for as the string SWE
// Common writes it by, and a text always as a string.
func TestSensorThingsResult(t *testing.T) {
	for _, c := range []struct{ base, value, want string }{
		{"float8", "14", "14"}, {"float8", "1e-07", "1e-07"}, {"float8", "NaN", `"NaN"`},
		{"float8", "Infinity", `"+Infinity"`}, {"float8", "-Infinity", `"-Infinity"`},
		{"bool", "true", "true"}, {"text", "true", `"true"`}, {"text", "Infinity", `"Infinity"`},
	} {
		if b, _ := json.Marshal(staResult(c.base, c.value)); string(b) != c.want {
			t.Errorf("the %s %s is written %s, want %s", c.base, c.value, b, c.want)
		}
	}
}

// The features of a collection of each type are Things: those of a type
// MobilityDB casts to a geometry have a Location at each instant, in WKT when it
// has an arc, and those of the others have none and no HistoricalLocation.
func TestLiveSensorThingsOfEveryGeometryType(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	defer typedPrerequisites(t)()
	placed := map[string][]string{}
	for _, g := range typedGeometries {
		t.Run(g.typ, func(t *testing.T) {
			cid := "sta_" + g.typ
			atsDo(t, mux, "DELETE", "/collections/"+cid, "")
			defer atsDo(t, mux, "DELETE", "/collections/"+cid, "")
			atsDo(t, mux, "POST", "/collections", `{"id":"`+cid+`","temporalGeometryType":"`+g.typ+`","crs":4326}`)
			rec := atsDo(t, mux, "POST", "/collections/"+cid+"/items", `{"properties":{"name":"one"},"temporalGeometry":`+g.mfjson+`}`)
			if !oneOf(rec.Code, 201, 202) {
				t.Fatalf("POST the feature = %d (%s)", rec.Code, rec.Body.String())
			}
			thing := staRoot + "Things('" + cid + ":" + atsCreatedID(t, rec) + "')"
			var e map[string]any
			staGet(t, mux, thing, &e)
			if e["name"] != "one" {
				t.Errorf("the Thing is named %v", e["name"])
			}
			history := staList(t, mux, thing+"/HistoricalLocations")
			now := staList(t, mux, thing+"/Locations")
			if len(now) == 0 {
				placed["none"] = append(placed["none"], g.typ)
				if len(history) != 0 {
					t.Errorf("%d HistoricalLocations, with no Location", len(history))
				}
				return
			}
			if len(history) != 2 || len(now) != 1 {
				t.Errorf("%d HistoricalLocations and %d Locations, want 2 and 1", len(history), len(now))
			}
			enc, _ := now[0]["encodingType"].(string)
			placed[enc] = append(placed[enc], g.typ)
			place, _ := json.Marshal(now[0]["location"])
			if member := map[string]string{staGeoJSON: `{"coordinates":[`, staWKT: `"CURVEPOLYGON(`}[enc]; member == "" ||
				!strings.HasPrefix(string(place), member) {
				t.Errorf("the location in %s is %s", enc, place)
			}
		})
	}
	for enc, want := range map[string]string{
		staWKT:     "tcbuffer",
		staGeoJSON: "tgeogpoint tgeography tgeometry tgeompoint tnpoint tpcpatch tpose tposechain trgeometry",
		"none":     "th3index tpcpoint tquadbin ts2cell",
	} {
		sort.Strings(placed[enc])
		if got := strings.Join(placed[enc], " "); got != want {
			t.Errorf("%s: %s, want %s", enc, got, want)
		}
	}
}

// A Thing and a Datastream state the interpolation of the value they are read
// from, Discrete when it states none; it is read, filtered and ordered as any
// attribute is. The values are stored as #TestLiveSensorThingsValues stores them.
func TestLiveSensorThingsInterpolation(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	const cid = "sta_interp"
	atsDo(t, mux, "DELETE", "/collections/"+cid, "")
	defer atsDo(t, mux, "DELETE", "/collections/"+cid, "")
	if rec := atsDo(t, mux, "POST", "/collections", `{"id":"`+cid+`","crs":4326}`); rec.Code != 201 {
		t.Fatalf("POST /collections = %d (%s)", rec.Code, rec.Body.String())
	}
	if err := ensureTPropTable(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{}
	for i, c := range []struct{ trip, property, interpolation string }{
		{"Point(1 1)@2026-01-01", "1@2026-01-01", "Discrete"},
		{"{Point(1 1)@2026-01-01, Point(2 2)@2026-01-02}", "{1@2026-01-01, 2@2026-01-02}", "Discrete"},
		{"Interp=Step;[Point(1 1)@2026-01-01, Point(2 2)@2026-01-02]", "Interp=Step;[1@2026-01-01, 2@2026-01-02]", "Step"},
		{"[Point(1 1)@2026-01-01, Point(2 2)@2026-01-02]", "[1@2026-01-01, 2@2026-01-02]", "Linear"},
		{"{[Point(1 1)@2026-01-01, Point(2 2)@2026-01-02], [Point(1 1)@2026-01-03]}", "{[1@2026-01-01, 2@2026-01-02], [1@2026-01-03]}", "Linear"},
	} {
		n := itoa(i + 1)
		staExec(t, "INSERT INTO "+cid+" (id, trip) VALUES ("+n+", tgeompoint 'SRID=4326;"+c.trip+"')",
			"INSERT INTO mf_tproperty (cid, fid, name, ptype, vfloat) VALUES ('"+cid+"', "+n+", 'p', 'TReal', tfloat '"+c.property+"')")
		want[cid+":"+n], want[cid+":"+n+":p"] = c.interpolation, c.interpolation
	}
	staExec(t, "INSERT INTO mf_tproperty (cid, fid, name, ptype, vtext) VALUES ('"+cid+"', 1, 'q', 'TText', ttext '[a@2026-01-01, b@2026-01-02]')")
	want[cid+":1:q"] = "Step"

	for _, set := range []string{"Things", "Datastreams"} {
		ours, kept := 0, map[string]int{}
		for _, e := range staWalk(t, mux, staRoot+set+"?$orderby=interpolation", defaultLimit) {
			id, link := e["id"].(string), e["@id"].(string)
			if !strings.HasPrefix(id, cid+":") {
				continue
			}
			ours++
			kept[want[id]]++
			if e["interpolation"] != want[id] {
				t.Errorf("%s states the interpolation %v, not %s", id, e["interpolation"], want[id])
			}
			if rec := atsDo(t, mux, "GET", link+"/interpolation/$value", ""); rec.Code != 200 || rec.Body.String() != want[id] {
				t.Errorf("%s/interpolation/$value = %d %s", link, rec.Code, rec.Body)
			}
		}
		if ours < 5 {
			t.Fatalf("%s holds %d of the entities stored", set, ours)
		}
		for name, n := range kept {
			got := staWalk(t, mux, staRoot+set+"?$filter="+url.QueryEscape("startswith(id,'"+cid+":') and interpolation eq '"+name+"'"), defaultLimit)
			if len(got) != n {
				t.Errorf("%d of the %s are %s, and the filter keeps %s", n, set, name, staIDs(got))
			}
		}
	}
	// The other sets have no such attribute
	if rec := atsDo(t, mux, "GET", staRoot+"Observations?$select=interpolation", ""); rec.Code != 400 {
		t.Errorf("the interpolation of an Observation = %d", rec.Code)
	}
}
