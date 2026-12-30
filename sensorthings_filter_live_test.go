// The live tests of $filter and of the expressions of $orderby, beside those of
// the other options (#TestLiveSensorThingsOrder), whose pages they walk with
// #staWalk and whose values they read with #staAt.
package main

import (
	"encoding/json"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"
)

// staKept answers the entities of a set a filter keeps, read as #staWalk does.
func staKept(t *testing.T, mux *http.ServeMux, set, filter string) []map[string]any {
	t.Helper()
	return staWalk(t, mux, staRoot+set+"?$filter="+url.QueryEscape(filter), defaultLimit)
}

// staString, staFloat and staMoment read a value #staAt answers as one of a type,
// as #staRank does.
func staString(v any) string    { s, _ := v.(string); return s }
func staFloat(v any) float64    { f, _ := v.(float64); return f }
func staMoment(v any) time.Time { at, _ := time.Parse(time.RFC3339, staString(v)); return at }

// Requirement 19: a filter keeps the entities its expression is true of, and only
// those, over the attributes of an entity, of those it leads to, and of the
// members of a relation. What is due is read from the entities the service writes,
// as #TestLiveSensorThingsOrder reads the order.
func TestLiveSensorThingsFilter(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	type entity = map[string]any
	many := func(e entity, relation string, meets func(entity) bool) bool {
		list, _ := e[relation].([]any)
		for _, x := range list {
			if meets(x.(entity)) {
				return true
			}
		}
		return false
	}
	number := func(v any) bool { _, ok := v.(float64); return ok }
	named := func(name string) func(entity) bool { return func(e entity) bool { return e["name"] == name } }
	start := func(e entity) time.Time { return staMoment(staAt(e, "phenomenonTime/start")) }
	end := func(e entity) time.Time { return staMoment(staAt(e, "phenomenonTime/end")) }
	eight := time.Date(2026, 1, 1, 8, 10, 0, 0, time.UTC)
	const square = "geometry'POLYGON((10.19 56.11,10.21 56.11,10.21 56.13,10.19 56.13,10.19 56.11))'"
	within := func(e entity) bool {
		at, _ := staAt(e, "location/coordinates").([]any)
		x, y := staFloat(at[0]), staFloat(at[1])
		return x > 10.19 && x < 10.21 && y > 56.11 && y < 56.13
	}
	for _, c := range []struct {
		set, expand, filter string
		meets               func(entity) bool
	}{
		{"Things", "", "name eq 'Alpha'", named("Alpha")},
		{"Things", "", "name gt 'Alpha'", func(e entity) bool { return staString(e["name"]) > "Alpha" }},
		{"Things", "", "not startswith(name, 'A')", func(e entity) bool { return !strings.HasPrefix(staString(e["name"]), "A") }},
		{"Things", "", "properties/mmsi in (219000001, 219000003)", func(e entity) bool {
			m := staFloat(staAt(e, "properties/mmsi"))
			return m == 219000001 || m == 219000003
		}},
		{"Things", "", "properties/mmsi mod 2 eq 0 and length(name) eq 5", func(e entity) bool {
			return int(staFloat(staAt(e, "properties/mmsi")))%2 == 0 && len(staString(e["name"])) == 5
		}},
		{"Things", "", "properties/mmsi eq '219000001' or id eq 'conformance:2'", func(e entity) bool { return e["id"] == "conformance:2" }},
		{"Things", "", "cast(properties/mmsi, Edm.String) eq '219000001'", func(e entity) bool { return staFloat(staAt(e, "properties/mmsi")) == 219000001 }},
		{"Things", "Datastreams", "Datastreams/any(d: d/name eq 'heading')", func(e entity) bool { return many(e, "Datastreams", named("heading")) }},
		{"Things", "Datastreams", "not Datastreams/any(d: true)", func(e entity) bool { return len(e["Datastreams"].([]any)) == 0 }},
		{"Things", "Datastreams($expand=Observations)", "Datastreams/any(d: d/name eq 'speed' and d/Observations/any(o: o/result gt 13))", func(e entity) bool {
			return many(e, "Datastreams", func(d entity) bool {
				return d["name"] == "speed" && many(d, "Observations", func(o entity) bool { return staFloat(o["result"]) > 13 })
			})
		}},
		{"Things", "HistoricalLocations", "HistoricalLocations/any(h: h/time lt 2026-01-01T09:00:00Z)", func(e entity) bool {
			return many(e, "HistoricalLocations", func(h entity) bool { return staMoment(h["time"]).Before(eight.Add(50 * time.Minute)) })
		}},
		// Of the Locations of a Thing only the last is where it is located
		{"Things", "Locations", "Locations/any(l: endswith(l/name, '08:45:00+00:00') or endswith(l/name, '08:10:00+00:00'))", func(e entity) bool {
			return many(e, "Locations", func(l entity) bool { return strings.HasSuffix(staString(l["name"]), "08:45:00+00:00") })
		}},
		{"Locations", "Things", "Things/any(t: t/name eq 'Alpha')", func(e entity) bool { return many(e, "Things", named("Alpha")) }},
		{"Locations", "HistoricalLocations", "HistoricalLocations/any(h: h/time eq 2026-01-01T08:10:00Z)", func(e entity) bool {
			return many(e, "HistoricalLocations", func(h entity) bool { return staMoment(h["time"]).Equal(eight) })
		}},
		{"Locations", "", "geo.distance(location, geometry'POINT(10.2 56.12)') lt 0.02", func(e entity) bool {
			at, _ := staAt(e, "location/coordinates").([]any)
			x, y := staFloat(at[0])-10.2, staFloat(at[1])-56.12
			return x*x+y*y < 0.0004
		}},
		{"HistoricalLocations", "Thing", "Thing/name eq 'Bravo' and minute(time) ne 0", func(e entity) bool {
			return staAt(e, "Thing/name") == "Bravo" && staMoment(e["time"]).Minute() != 0
		}},
		{"HistoricalLocations", "Thing($expand=Datastreams)", "Thing/Datastreams/any(d: d/name eq 'heading')", func(e entity) bool {
			return many(e["Thing"].(entity), "Datastreams", named("heading"))
		}},
		{"Datastreams", "", "resultType/type eq 'Quantity'", func(e entity) bool { return staAt(e, "resultType/type") == "Quantity" }},
		{"Datastreams", "", "phenomenonTime/end gt 2026-01-01T08:10:00Z", func(e entity) bool { return end(e).After(eight) }},
		{"Datastreams", "", "phenomenonTime lt 2026-01-01T08:20:00Z", func(e entity) bool { return end(e).Before(eight.Add(10 * time.Minute)) }},
		{"Datastreams", "", "phenomenonTime ge 2026-01-01T08:00:00Z", func(e entity) bool { return start(e).After(eight.Add(-10 * time.Minute)) }},
		{"Observations", "Datastream", "phenomenonTime eq Datastream/phenomenonTime/end", func(e entity) bool {
			return start(e).Equal(end(e["Datastream"].(entity)))
		}},
		{"Observations", "", "interruptedAfter eq true", func(e entity) bool { return e["interruptedAfter"] == true }},
		{"HistoricalLocations", "", "interruptedAfter ne true", func(e entity) bool { return e["interruptedAfter"] == nil }},
		{"Datastreams", "", "properties eq null", func(e entity) bool { return e["properties"] == nil }},
		{"Datastreams", "", "properties/unitOfMeasure ne 'x'", func(entity) bool { return true }},
		{"Datastreams", "Sensor", "Sensor/id eq 'conformance' and contains(description, 'ground')", func(e entity) bool {
			return staAt(e, "Sensor/id") == "conformance" && strings.Contains(staString(e["description"]), "ground")
		}},
		{"Datastreams", "ObservedProperties", "ObservedProperties/any(p: p/name eq 'status')", func(e entity) bool { return many(e, "ObservedProperties", named("status")) }},
		// The path without the variable is one of the Datastream
		{"Datastreams", "Observations", "Observations/any(o: o/result gt length(name) mul 3)", func(e entity) bool {
			return many(e, "Observations", func(o entity) bool {
				return number(o["result"]) && staFloat(o["result"]) > 3*float64(len(staString(e["name"])))
			})
		}},
		{"Sensors", "Datastreams", "Datastreams/any(d: d/name eq 'speed')", func(e entity) bool { return many(e, "Datastreams", named("speed")) }},
		{"ObservedProperties", "Datastreams($expand=Thing)", "Datastreams/any(d: d/Thing/name eq 'Bravo')", func(e entity) bool {
			return many(e, "Datastreams", func(d entity) bool { return staAt(d, "Thing/name") == "Bravo" })
		}},
		{"Observations", "", "result gt 12", func(e entity) bool { return staFloat(e["result"]) > 12 }},
		{"Observations", "", "not (result gt 12)", func(e entity) bool { return staFloat(e["result"]) <= 12 }},
		{"Observations", "", "result eq true", func(e entity) bool { return e["result"] == true }},
		{"Observations", "", "result", func(e entity) bool { return e["result"] == true }},
		{"Observations", "", "result eq 'moored'", func(e entity) bool { return e["result"] == "moored" }},
		{"Observations", "", "result ne 45", func(e entity) bool { return e["result"] != 45.0 }},
		{"Observations", "", "result in (45, 'moored', false)", func(e entity) bool {
			return e["result"] == 45.0 || e["result"] == "moored" || e["result"] == false
		}},
		{"Observations", "", "(result sub 5) mul 2 gt 10", func(e entity) bool { return number(e["result"]) && (staFloat(e["result"])-5)*2 > 10 }},
		{"Observations", "", "100 div result lt 8 and round(result) ne result", func(e entity) bool {
			r := staFloat(e["result"])
			return r > 12.5 && r != float64(int(r))
		}},
		{"Observations", "", "phenomenonTime le 2026-01-01T09:10:00+01:00", func(e entity) bool { return !start(e).After(eight) }},
		{"Observations", "", "phenomenonTime/start add duration'PT15M' gt 2026-01-01T08:25:00Z", func(e entity) bool { return start(e).After(eight) }},
		{"Observations", "", "phenomenonTime lt interval(2026-01-01T08:25:00Z, duration'PT1H')", func(e entity) bool {
			return start(e).Before(eight.Add(15 * time.Minute))
		}},
		{"Observations", "", "phenomenonTime gt interval(2026-01-01T08:00:00Z, 2026-01-01T08:10:00Z)", func(e entity) bool { return start(e).After(eight) }},
		// A window whose bounds lie between two instants holds no value at them
		{"Observations", "", "phenomenonTime ge 2026-01-01T08:05:00Z and phenomenonTime lt 2026-01-01T08:20:00Z", func(e entity) bool {
			return start(e).After(eight.Add(-5*time.Minute)) && start(e).Before(eight.Add(10*time.Minute))
		}},
		{"Observations", "", "2026-01-01T08:10:00Z ge phenomenonTime and result ne null", func(e entity) bool { return !start(e).After(eight) }},
		{"Observations", "", "phenomenonTime eq 2026-01-01T08:10:00Z", func(e entity) bool { return start(e).Equal(eight) }},
		{"Observations", "", "phenomenonTime gt 2026-01-01T09:00:00Z and phenomenonTime lt 2026-01-01T08:00:00Z", func(entity) bool { return false }},
		{"Observations", "", "phenomenonTime lt 2026-01-01T08:10:00Z or result eq 45", func(e entity) bool { return start(e).Before(eight) || e["result"] == 45.0 }},
		{"Observations", "", "not (phenomenonTime lt 2026-01-01T08:10:00Z)", func(e entity) bool { return !start(e).Before(eight) }},
		{"Observations", "", "phenomenonTime gt now() sub duration'P40000D'", func(entity) bool { return true }},
		{"HistoricalLocations", "Locations", "time gt 2026-01-01T08:05:00Z and Locations/any(l: st_within(l/location, " + square + "))", func(e entity) bool {
			return staMoment(e["time"]).After(eight.Add(-5*time.Minute)) && many(e, "Locations", within)
		}},
		{"HistoricalLocations", "Locations", "not Locations/any(l: st_within(l/location, " + square + "))", func(e entity) bool { return !many(e, "Locations", within) }},
		{"HistoricalLocations", "Locations", "Locations/any(l: st_disjoint(l/location, " + square + "))", func(e entity) bool { return !many(e, "Locations", within) }},
		{"HistoricalLocations", "Locations", "Locations/any(l: l/Things/any(t: t/name eq 'Alpha'))", func(e entity) bool {
			return many(e, "Locations", func(l entity) bool { return l["name"] == "Alpha at 2026-01-01T08:45:00+00:00" })
		}},
		{"Locations", "HistoricalLocations", "geo.intersects(" + square + ", location) and HistoricalLocations/any(h: h/time lt 2026-01-01T08:30:00Z)", func(e entity) bool {
			return within(e) && many(e, "HistoricalLocations", func(h entity) bool { return staMoment(h["time"]).Before(eight.Add(20 * time.Minute)) })
		}},
		{"Things", "HistoricalLocations($expand=Locations)", "HistoricalLocations/any(h: h/time gt 2026-01-01T08:05:00Z and h/Locations/any(l: st_within(l/location, " + square + ")))", func(e entity) bool {
			return many(e, "HistoricalLocations", func(h entity) bool {
				return staMoment(h["time"]).After(eight.Add(-5*time.Minute)) && many(h, "Locations", within)
			})
		}},
		{"Observations", "", "hour(phenomenonTime, '+05:30') eq 13", func(e entity) bool { return start(e).UTC().Add(330*time.Minute).Hour() == 13 }},
		{"Observations", "", "validTime/start lt 2027-01-01T00:00:00Z", func(entity) bool { return false }},
		{"Observations", "Datastream($expand=Thing)", "Datastream/Thing/name eq 'Bravo' or Datastream/name eq 'status'", func(e entity) bool {
			return staAt(e, "Datastream/Thing/name") == "Bravo" || staAt(e, "Datastream/name") == "status"
		}},
		{"Observations", "", "ProximateFeatureOfInterest/name eq null", func(entity) bool { return true }},
	} {
		path := staRoot + c.set
		if c.expand != "" {
			path += "?$expand=" + c.expand
		}
		var want []entity
		all := staWalk(t, mux, path, defaultLimit)
		for _, e := range all {
			if c.meets(e) {
				want = append(want, e)
			}
		}
		if got := staIDs(staKept(t, mux, c.set, c.filter)); got != staIDs(want) || len(all) == 0 {
			t.Errorf("%s: %s keeps %s, not %s", c.set, c.filter, got, staIDs(want))
		}
	}
}

// Requirement 19 B: every function the service document lists answers as Table 29
// and OData define it, and the operators bind in their order (A.28). Each
// expression is true, and its negation keeps nothing. The expressions are read
// apart from the database by #TestSensorThingsExpressions.
func TestLiveSensorThingsFunctions(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	const square, line = "geometry'POLYGON((0 0,4 0,4 4,0 4,0 0))'", "geometry'LINESTRING(0 0,3 4)'"
	const at = "2026-07-01T10:20:30.25Z"
	proven := []string{
		"contains('OGC SensorThings','Sensor')", "substringof('Sensor','OGC SensorThings')", "endswith('Things','ings')", "startswith('Things','Th')",
		"not contains('a','A')", "length('Örsted') eq 6", "indexof('Things','ings') eq 2", "indexof('Things','x') eq -1",
		"substring('Sensor Things',1) eq 'ensor Things'", "substring('Sensor Things',2,4) eq 'nsor'", "substring('Things',9) eq ''",
		"tolower('ABc') eq 'abc'", "toupper('ABc') eq 'ABC'", "trim('  a b ') eq 'a b'", "concat(concat('a',', '),'b') eq 'a, b'",
		"now() gt 2026-01-01T00:00:00Z", "now() sub duration'P1D' lt now()",
		"interval(" + at + ", duration'PT1H') eq interval(" + at + ", 2026-07-01T11:20:30.25Z)",
		"interval(" + at + ", duration'PT1H') lt 2026-07-01T11:20:31Z", "not (interval(" + at + ", duration'PT1H') lt 2026-07-01T11:00:00Z)",
		"interval(" + at + ", duration'PT1H') ge interval(" + at + ", duration'PT1H')",
		"year(" + at + ") eq 2026", "month(" + at + ", 'UTC') eq 7", "day(" + at + ", '-11:00') eq 30", "hour(" + at + ", '+5:00') eq 15",
		"hour(" + at + ", 'America/Santiago') eq 6", "hour(" + at + ", 'EDT') eq 6", "hour(" + at + ", '+10') eq 20",
		"minute(" + at + ", '+05:30') eq 50", "second(" + at + ") eq 30", "fractionalseconds(" + at + ") eq 0.25",
		"hour(" + at + ", concat('+05',':00')) eq 15", "hour(" + at + ", concat('Europe','/Brussels')) eq 12",
		"date(" + at + ", '-11:00') eq 2026-06-30", "date(" + at + ", 'UTC') ne date(" + at + ", '+14:00')", "time(" + at + ", 'UTC') le 10:20:31",
		"totaloffsetminutes(" + at + ", '-03:30') eq -210", "totaloffsetminutes(" + at + ", 'Europe/Brussels') eq 120",
		"round(2.5) eq 3", "round(-2.5) eq -3", "floor(-2.5) eq -3", "ceiling(2.1) eq 3",
		"geo.distance(geometry'POINT(0 0)',geometry'POINT(3 4)') eq 5", "geo.length(" + line + ") eq 5",
		"geo.distance(geography'POINT(0 0)',geography'POINT(1 0)') gt 111000", "geo.length(geography'LINESTRING(0 0,1 0)') lt 112000",
		"geo.intersects(" + line + "," + square + ")", "st_equals(geometry'LINESTRING(0 0,1 1)',geometry'LINESTRING(1 1,0 0)')",
		"st_disjoint(geometry'POINT(9 9)'," + square + ")", "st_touches(geometry'POINT(0 2)'," + square + ")", "st_within(geometry'POINT(1 1)'," + square + ")",
		"st_overlaps(" + square + ",geometry'POLYGON((2 2,6 2,6 6,2 6,2 2))')", "st_crosses(geometry'LINESTRING(-1 2,5 2)'," + square + ")",
		"st_intersects(" + line + "," + square + ")", "st_contains(" + square + ",geometry'POINT(1 1)')",
		"st_relate(geometry'POINT(1 1)'," + square + ",'T*F**F***')", "st_within(geometry'SRID=3857;POINT(111319 111325)'," + square + ")",
		"cast('12.5', Edm.Decimal) eq 12.5", "cast('x', Edm.Decimal) eq null", "cast('2026-02-30', Edm.Date) eq null", "cast('2026-02-28', Edm.Date) eq 2026-02-28",
		"cast('true', Edm.Boolean)", "cast('" + at + "', Edm.DateTimeOffset) eq " + at, "cast('2026-02-30T00:00:00Z', Edm.DateTimeOffset) eq null",
		"cast(5, Edm.String) eq '5'", "cast('PT90M', Edm.Duration) eq duration'PT1H30M'", "cast(2.9, Edm.Int32) eq 2", "cast('10:20', Edm.TimeOfDay) eq 10:20:00",
		"Datastreams/any(d: true) or true",
		// The order of binding, one level against the next
		"true or true and false", "true or false eq true", "false eq false and true", "1 eq 1 eq true", "3 gt 2 eq true", "1 add 1 gt 1", "2 add 3 mul 4 eq 14",
		"(2 add 3) mul 4 eq 20", "10 sub 4 sub 3 eq 3", "12 div 3 div 2 eq 2", "-2 mul 3 eq -6", "-(2) add 3 eq 1", "7 mod 4 mul 2 eq 6",
		"not false or true", "not false eq true", "not 'c' in ('a','b')", "(2 mul 3) in (6) eq true",
		// A null equals a null alone, no order holds over one, and and or are of three values
		"null eq null", "not (null ne null)", "name ne null", "not (null gt 1)", "null or true", "(null and false) eq false", "(null or false) eq null",
		"1 div 0 eq null", "7 mod 0 eq null", "length(null) eq null", "properties/absent/deeper eq null",
		"'2' ne properties/mmsi", "duration'PT1H' mul 2 eq duration'PT2H'", "duration'-PT1H' add duration'PT1H' eq duration'PT0S'",
		"2026-01-31 add duration'P1D' eq 2026-02-01", "2026-01-01T01:00:00Z sub 2026-01-01T00:00:00Z eq duration'PT1H'", "duration'PT3H' div 3 eq duration'PT1H'",
	}
	things := staIDs(staWalk(t, mux, staRoot+"Things", defaultLimit))
	for _, text := range proven {
		if got := staIDs(staKept(t, mux, "Things", text)); got != things || got == staIDs(nil) {
			t.Errorf("%s keeps %s of %s", text, got, things)
		}
		if got := staKept(t, mux, "Things", "not ("+text+")"); len(got) != 0 {
			t.Errorf("not (%s) keeps %s", text, staIDs(got))
		}
	}
	var document struct {
		ServerSettings struct{ Functions []string }
	}
	staGet(t, mux, staRoot, &document)
	if len(document.ServerSettings.Functions) != len(staFunctions)+1 {
		t.Errorf("the service lists %v", document.ServerSettings.Functions)
	}
	whole := " " + strings.Join(proven, " ")
	for _, name := range document.ServerSettings.Functions {
		if !strings.Contains(whole, " "+name+"(") && !strings.Contains(whole, "("+name+"(") && !strings.Contains(whole, "/"+name+"(") {
			t.Errorf("no expression proves the function %s", name)
		}
	}
}

// An expression of a type an operator does not take, or whose constant is no
// value, is the fault of the request, whether or not the set holds an entity, as
// one the grammar refuses is (#TestSensorThingsExpressionsRefused).
func TestLiveSensorThingsFilterRefused(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	for _, c := range []struct{ set, text string }{
		{"Things", "1"}, {"Things", "'a'"}, {"Things", "length(1) eq 1"}, {"Things", "'a' add 1 eq 2"}, {"Things", "'a' gt 1"}, {"Things", "not 1"},
		{"Things", "2026-02-30 eq 2026-02-28"}, {"Things", "now() gt 2026-13-01T00:00:00Z"}, {"Things", "hour(now(),'Mars/Phobos') eq 1"},
		{"Things", "hour(now(),'+99:00') eq 1"}, {"Things", "duration'1 hour' eq null"}, {"Things", "duration'PT' eq null"}, {"Things", "duration'P1DT' eq null"},
		{"Things", "st_within(geometry'POINT(1)',geometry'POINT(1 1)')"}, {"Things", "st_within(name,geometry'POINT(1 1)')"},
		{"Things", "st_within(geography'POINT(1 1)',geometry'POINT(1 1)')"}, {"Things", "st_relate(geometry'POINT(1 1)',geometry'POINT(1 1)','x')"},
		{"Locations", "location eq geometry'POINT(1 1)'"}, {"Things", "cast(name, Edm.Stream) eq null"}, {"Things", "1e999 gt 1"},
		{"Things", "duration'PT1H' add 1 eq null"}, {"Things", "now() mul 2 eq null"}, {"Things", "year(duration'P1D') eq 1"}, {"Things", "name in 1"},
		{"Features", "1"}, {"Things", "duration'P1D' mul 1e300 gt duration'P1D'"},
		{"Things", strings.Repeat("cast(cast(", 12) + "name" + strings.Repeat(", Edm.DateTimeOffset), Edm.String)", 12) + " eq null"},
	} {
		rec := atsDo(t, mux, "GET", staRoot+c.set+"?$filter="+url.QueryEscape(c.text), "")
		if rec.Code != 400 {
			t.Errorf("%s: %.120s = %d (%.200s)", c.set, c.text, rec.Code, rec.Body)
		}
	}
	// What a string or a name holds is a value and no part of the statement
	for _, text := range []string{"name eq ''' OR true --'", "name eq '$1'", `name eq '\'`, "properties/a.b-c@d eq 1"} {
		if rec := atsDo(t, mux, "GET", staRoot+"Things?$filter="+url.QueryEscape(text), ""); rec.Code != 200 || strings.Contains(rec.Body.String(), "Alpha") {
			t.Errorf("%s = %d %.200s", text, rec.Code, rec.Body)
		}
	}
}

// Requirement 11: the options are evaluated in their order: a filter before the
// count, the order, the page and distinct, and in an expansion as in a set. An
// order over an expression is that of its values, as #TestLiveSensorThingsOrder
// holds it for an attribute.
func TestLiveSensorThingsFilterOptions(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	saved := defaultLimit
	defer func() { defaultLimit = saved }()
	defaultLimit = 100000
	const filter = "$filter=result%20gt%2012%20and%20result%20lt%2050"
	const falling = staRoot + "Observations?" + filter + "&$orderby=result%20desc"
	whole := staWalk(t, mux, falling, defaultLimit)
	if len(whole) < 4 {
		t.Fatalf("the filter keeps %d Observations", len(whole))
	}
	distinct := map[any]bool{}
	for i, e := range whole {
		distinct[e["result"]] = true
		if i > 0 && staFloat(whole[i-1]["result"]) < staFloat(e["result"]) {
			t.Errorf("%v comes before %v", whole[i-1]["result"], e["result"])
		}
	}
	defaultLimit = 2
	if got := staWalk(t, mux, falling, 2); staIDs(got) != staIDs(whole) {
		t.Errorf("in pages of 2 the filter keeps %s, not %s", staIDs(got), staIDs(whole))
	}
	defaultLimit = 100000
	var page staPageDoc
	staGet(t, mux, staRoot+"Observations?$select=result&$top=2&$skip=1&$count=true&$orderby=result%20desc&"+filter, &page)
	if page.Count == nil || *page.Count != len(whole) || len(page.Value) != 2 || page.Value[0]["result"] != whole[1]["result"] {
		t.Errorf("the page after the first holds %v, count %v of %d", page.Value, page.Count, len(whole))
	}
	if got := staWalk(t, mux, staRoot+"Observations?$select=distinct:result&"+filter, defaultLimit); len(got) != len(distinct) {
		t.Errorf("the filter keeps %v, whose distinct values are %v", got, distinct)
	}
	var stream map[string]any
	staGet(t, mux, staRoot+"Datastreams('conformance:1:speed')?$expand=Observations("+filter+";$count=true)", &stream)
	direct := staWalk(t, mux, staRoot+"Datastreams('conformance:1:speed')/Observations?"+filter, defaultLimit)
	var read []map[string]any
	b, _ := json.Marshal(stream["Observations"])
	json.Unmarshal(b, &read)
	if len(direct) == 0 || !reflect.DeepEqual(read, direct) || stream["Observations@count"] != float64(len(direct)) {
		t.Errorf("the expansion holds %s, count %v, and the relation %v", b, stream["Observations@count"], direct)
	}
	for _, c := range []struct {
		set, by string
		value   func(map[string]any) float64
	}{
		{"Datastreams", "length(name)", func(e map[string]any) float64 { return float64(len(staString(e["name"]))) }},
		{"Things", "properties/mmsi mod 2", func(e map[string]any) float64 { return float64(int(staFloat(staAt(e, "properties/mmsi"))) % 2) }},
		{"HistoricalLocations", "minute(time)", func(e map[string]any) float64 { return float64(staMoment(e["time"]).Minute()) }},
	} {
		for sign, way := range map[float64]string{1: "", -1: " desc"} {
			all := staWalk(t, mux, staRoot+c.set+"?$orderby="+url.QueryEscape(c.by+way+",id"), defaultLimit)
			if len(all) != len(staWalk(t, mux, staRoot+c.set, defaultLimit)) || c.value(all[0]) == c.value(all[len(all)-1]) {
				t.Errorf("%s by %s shows no order: %s", c.set, c.by, staIDs(all))
			}
			for i := 1; i < len(all); i++ {
				if sign*c.value(all[i-1]) > sign*c.value(all[i]) {
					t.Errorf("%s by %s%s puts %v before %v", c.set, c.by, way, all[i-1]["id"], all[i]["id"])
				}
			}
		}
	}
	if rec := atsDo(t, mux, "GET", staRoot+"Things('conformance:1')?$filter=true", ""); rec.Code != 400 {
		t.Errorf("$filter on one entity = %d", rec.Code)
	}
}
