package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"
)

// staPageDoc is a page of an entity set, read as #staGet reads a document.
type staPageDoc struct {
	Context *string          `json:"@context"`
	Count   *int             `json:"@count"`
	Next    string           `json:"@nextLink"`
	Value   []map[string]any `json:"value"`
}

// staWalk follows the next links of a set from a path and answers its entities,
// each page of at most size, the last alone carrying no link.
func staWalk(t *testing.T, mux *http.ServeMux, path string, size int) (all []map[string]any) {
	t.Helper()
	for pages := 0; path != ""; pages++ {
		var page staPageDoc
		staGet(t, mux, path, &page)
		if len(page.Value) > size || page.Next != "" && len(page.Value) != size || pages > 1000 {
			t.Fatalf("%s answers %d entities and the next link %q, over pages of %d", path, len(page.Value), page.Next, size)
		}
		all, path = append(all, page.Value...), page.Next
	}
	return all
}

// Requirements 11, 15 to 17 and 21: the pages of every set, whatever their size,
// hold its entities once and in one order, $skip and $top cut that order, and
// $count counts it whole.
func TestLiveSensorThingsPages(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	saved, savedMax := defaultLimit, maxLimit
	defer func() { defaultLimit, maxLimit = saved, savedMax }()
	paths := []string{"Things('conformance:1')/HistoricalLocations", "Datastreams('conformance:1:speed')/Observations"}
	for _, e := range staModel {
		paths = append(paths, e.set)
	}
	for _, path := range paths {
		path = staRoot + path
		defaultLimit, maxLimit = 100000, 100000
		whole := staWalk(t, mux, path, defaultLimit)
		if len(whole) == 0 && !strings.Contains(path, "Feature") {
			t.Errorf("%s holds no entity, so its pages show nothing", path)
		}
		for _, size := range []int{1, 2, 7} {
			defaultLimit = size
			if got := staWalk(t, mux, path, size); !reflect.DeepEqual(got, whole) {
				t.Errorf("%s in pages of %d holds %d entities, not the %d of the set: %s", path, size, len(got), len(whole), staIDs(got))
			}
			if got := staWalk(t, mux, path+"?$skip=1", size); len(whole) > 0 && len(got) != len(whole)-1 {
				t.Errorf("%s?$skip=1 in pages of %d holds %d entities of %d", path, size, len(got), len(whole))
			}
		}
		// A $top over the largest page is answered in pages of the largest
		maxLimit = 2
		if got := staWalk(t, mux, path+"?$top=3", 2); !reflect.DeepEqual(got, whole) {
			t.Errorf("%s?$top=3 over a largest page of 2 holds %d entities, not %d", path, len(got), len(whole))
		}
		maxLimit = 100000
		for skip := 0; skip <= len(whole)+1; skip++ {
			var page staPageDoc
			staGet(t, mux, path+"?$count=true&$top=2&$skip="+itoa(skip), &page)
			from, to := min(skip, len(whole)), min(skip+2, len(whole))
			if staIDs(page.Value) != staIDs(whole[from:to]) || (page.Next != "") != (to < len(whole)) || page.Count == nil || *page.Count != len(whole) {
				t.Errorf("%s from %d holds %s, count %v, next %q; the set holds %s there, %d in all",
					path, skip, staIDs(page.Value), page.Count, page.Next, staIDs(whole[from:to]), len(whole))
			}
		}
		var none staPageDoc
		if staGet(t, mux, path+"?$top=0", &none); len(none.Value) != 0 || none.Count != nil {
			t.Errorf("%s?$top=0 answers %+v", path, none)
		}
	}
}

// Requirements 12 and 20: $select keeps what it names, and $format the metadata.
func TestLiveSensorThingsSelection(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	const thing = "Things('conformance:1')"
	for _, c := range []struct{ query, want string }{
		{thing + "?$select=name", `{"@context":"/v2.0/$metadata#Things/$entity","@id":"/v2.0/Things('conformance:1')","name":"Alpha"}`},
		{thing + "?$select=id,properties/mmsi&$format=json;metadata=none", `{"id":"conformance:1","properties":{"mmsi":219000001}}`},
		{thing + "?$select=Datastreams,properties/absent", `{"@context":"/v2.0/$metadata#Things/$entity","@id":"/v2.0/Things('conformance:1')","Datastreams@navigationLink":"/v2.0/Things('conformance:1')/Datastreams"}`},
		{"Things?$select=name&$top=1&$format=application/json;metadata=minimal", `{"@context":"/v2.0/$metadata#Things","value":[{"name":"Alpha"}],"@nextLink":"/v2.0/Things?$select=name\u0026$top=1\u0026$format=application%2Fjson%3Bmetadata%3Dminimal\u0026$skiptoken=conformance%3A1"}`},
		{"Things?$select=name&$top=1&$count=false&$format=application/json;metadata=none", `{"value":[{"name":"Alpha"}],"@nextLink":"/v2.0/Things?$select=name\u0026$top=1\u0026$count=false\u0026$format=application%2Fjson%3Bmetadata%3Dnone\u0026$skiptoken=conformance%3A1"}`},
	} {
		rec := atsDo(t, mux, "GET", staRoot+c.query, "")
		if got := strings.NewReplacer(" ", "", "\n", "").Replace(rec.Body.String()); rec.Code != 200 || got != c.want {
			t.Errorf("GET %s = %d %s, want %s", c.query, rec.Code, got, c.want)
		}
	}
	for query, code := range map[string]int{
		thing + "?$top=1": 400, thing + "?$count=true": 400, thing + "/name?$select=name": 400,
		"Things?$top=x": 400, "Things?$skiptoken=x": 400, "Things?$select=nothing": 400,
		thing + "/Datastreams/$ref?$top=1": 200, thing + "/name?$format=json": 200,
		"Things?$expand=Datastreams": 200, "Things?$expand=Datastreams($orderby=name)": 200, "Things?$orderby=name": 200,
		"Things?$select=distinct:name&$expand=Datastreams": 400, "Things?$orderby=name&$skiptoken=x": 400,
		"Things?$select=distinct:name&$orderby=id": 400,
		thing + "?$expand=Datastreams($top=1)":     200, "Datastreams?$expand=Thing($top=1)": 400, "Things?$select=distinct:name": 200,
	} {
		if rec := atsDo(t, mux, "GET", staRoot+query, ""); rec.Code != code {
			t.Errorf("GET %s = %d, want %d (%.200s)", query, rec.Code, code, rec.Body)
		}
	}
}

// Requirement 14: an expanded relation holds what its link answers, to any depth
// and under the options stated for it, for every relation of every set.
func TestLiveSensorThingsExpand(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	saved := defaultLimit
	defer func() { defaultLimit = saved }()
	for _, e := range staModel {
		for _, r := range e.relations {
			for _, owner := range staWalk(t, mux, staRoot+e.set+"?$expand="+r.name, defaultLimit) {
				link := owner["@id"].(string) + "/" + r.name
				if !r.many {
					rec := atsDo(t, mux, "GET", link, "")
					one, _ := owner[r.name].(map[string]any)
					if (rec.Code == 204) != (one == nil) || one != nil && !strings.Contains(rec.Body.String(), one["@id"].(string)) {
						t.Errorf("%s expands to %v, and answers %d %.200s", link, one, rec.Code, rec.Body)
					}
					continue
				}
				held := []map[string]any{}
				for _, x := range owner[r.name].([]any) {
					held = append(held, x.(map[string]any))
				}
				if want := staWalk(t, mux, link, defaultLimit); staIDs(held) != staIDs(want) {
					t.Errorf("%s expands to %s, not %s", link, staIDs(held), staIDs(want))
				}
			}
		}
	}
	// The next page of an expanded set is read from its link, with its options
	defaultLimit = 2
	const observations = "Observations($select=result;$count=true)"
	var stream map[string]any
	staGet(t, mux, staRoot+"Datastreams('conformance:1:speed')?$select=name&$expand="+observations+",Thing($expand=Locations)", &stream)
	first, _ := stream["Observations"].([]any)
	next, _ := stream["Observations@nextLink"].(string)
	whole := staWalk(t, mux, staRoot+"Datastreams('conformance:1:speed')/Observations?$select=result", 2)
	if len(first) != 2 || int(stream["Observations@count"].(float64)) != len(whole) || next == "" {
		t.Fatalf("the Observations expand to %v", stream)
	}
	if rest := staWalk(t, mux, next, 2); !reflect.DeepEqual(rest, whole[2:]) {
		t.Errorf("%s answers %v, not %v", next, rest, whole[2:])
	}
	thing, _ := stream["Thing"].(map[string]any)
	if places, _ := thing["Locations"].([]any); len(places) != 1 {
		t.Errorf("the Thing expands to %v", thing)
	}
}

// The database orders by the values an entity states: the SQL of each attribute
// answers what the service writes of it, for every entity of every set.
func TestLiveSensorThingsAttributes(t *testing.T) {
	_, done := atsLiveMux(t)
	defer done()
	ctx := context.Background()
	for _, m := range staModel {
		parts, err := staSets[m.set].parts(ctx, staSel{})
		if err != nil {
			t.Fatal(err)
		}
		compared := 0
		for _, p := range parts {
			for _, a := range m.attributes {
				x := p.attrs[a.name]
				if x == "" {
					x = "CAST(NULL AS jsonb)"
				}
				switch {
				case p.attrs[a.name+"#"] == "time" && a.name == "time":
					x = "to_jsonb(" + staStamp(x) + ")"
				case p.attrs[a.name+"#"] == "time":
					x = "jsonb_build_object('start', " + staStamp(x) + ")"
				case a.name == "result":
					x = "coalesce(to_jsonb(" + p.attrs["result#"] + "), " + x + ")"
				}
				var stated []string
				all := p
				all.project = "CAST(" + p.id + " AS text), coalesce(CAST(" + x + " AS text), 'null')"
				sql, args := all.statement(staAll)
				if err := staEach(ctx, sql, args, func(rows Rows) error {
					var id, v string
					err := rows.Scan(&id, &v)
					stated = append(stated, id, v)
					return err
				}); err != nil {
					t.Fatalf("%s/%s: %v (%s)", m.set, a.name, err, sql)
				}
				sql, args = p.statement(staAll)
				if err := staEach(ctx, sql, args, func(rows Rows) error {
					e, err := p.scan(rows)
					if err != nil || e == nil {
						stated = stated[2:]
						return err
					}
					var want, got any
					b, _ := json.Marshal(e.attribute(a.name))
					json.Unmarshal(b, &want)
					if err := json.NewDecoder(bytes.NewBufferString(stated[1])).Decode(&got); err != nil {
						return err
					}
					if e.attribute("id") != stated[0] || !reflect.DeepEqual(got, want) {
						t.Errorf("%s('%s')/%s is %s, and in SQL %s of %s", m.set, e.attribute("id"), a.name, b, stated[1], stated[0])
					}
					compared++
					stated = stated[2:]
					return nil
				}); err != nil {
					t.Fatalf("%s: %v", m.set, err)
				}
			}
		}
		if compared == 0 && !strings.Contains(m.set, "Feature") {
			t.Errorf("no attribute of %s was compared", m.set)
		}
	}
}

// staAt follows a path through an entity, whose relations are expanded.
func staAt(e map[string]any, path string) any {
	var v any = e
	for _, name := range strings.Split(path, "/") {
		m, _ := v.(map[string]any)
		v = m[name]
	}
	return v
}

// staRank is the place of a value among those of other types: a null comes first,
// as clause 9.9.3.9 has it, and a number, which has no infinity in JSON, last.
func staRank(v any) (rank int, number float64, text string) {
	switch v := v.(type) {
	case nil:
		return 0, 0, ""
	case string:
		return 1, 0, v
	case bool:
		if v {
			return 2, 1, ""
		}
		return 2, 0, ""
	case float64:
		return 3, v, ""
	case map[string]any:
		start, _ := v["start"].(string)
		end, _ := v["end"].(string)
		return 1, 0, start + " " + end
	}
	return 4, 0, ""
}

// staBefore compares two values in that order.
func staBefore(a, b any) int {
	r, x, s := staRank(a)
	q, y, u := staRank(b)
	return cmp.Or(cmp.Compare(r, q), cmp.Compare(x, y), cmp.Compare(s, u))
}

// Requirement 18: the entities come in the order of the expressions, one after
// another, in either direction, whatever the page, and none is lost.
func TestLiveSensorThingsOrder(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	saved := defaultLimit
	defer func() { defaultLimit = saved }()
	for _, c := range []struct{ set, expand, first, second string }{
		{"Things", "", "name", "id"}, {"Things", "", "properties/mmsi", "name"}, {"Things", "", "description", "id"},
		{"Locations", "", "name", "id"}, {"HistoricalLocations", "Thing", "Thing/name", "time"},
		{"Datastreams", "Thing", "Thing/properties/name", "name"}, {"Datastreams", "Sensor", "resultType/type", "Sensor/id"},
		{"Datastreams", "", "phenomenonTime", "id"}, {"Datastreams", "", "phenomenonTime/end", "name"},
		{"Sensors", "", "name", "id"}, {"ObservedProperties", "", "definition", "name"},
		{"Observations", "", "result", "phenomenonTime"}, {"Observations", "", "phenomenonTime", "result"},
		{"Observations", "Datastream($expand=Thing)", "Datastream/Thing/name", "Datastream/id"},
		{"Observations", "ProximateFeatureOfInterest", "ProximateFeatureOfInterest/name", "id"},
	} {
		plain := staRoot + c.set
		for _, way := range []string{"", " asc", " desc"} {
			for _, then := range []string{"", " desc"} {
				path := plain + "?$orderby=" + url.QueryEscape(c.first+way+","+c.second+then)
				if c.expand != "" {
					path += "&$expand=" + c.expand
				}
				defaultLimit = 100000
				whole := staWalk(t, mux, path, defaultLimit)
				if n := len(staWalk(t, mux, plain, defaultLimit)); len(whole) != n || n == 0 {
					t.Errorf("%s holds %d entities of %d", path, len(whole), n)
				}
				sign := func(desc string) int {
					if desc == " desc" {
						return -1
					}
					return 1
				}
				for i := 1; i < len(whole); i++ {
					a, b := whole[i-1], whole[i]
					by := sign(way) * staBefore(staAt(a, c.first), staAt(b, c.first))
					if by > 0 || by == 0 && sign(then)*staBefore(staAt(a, c.second), staAt(b, c.second)) > 0 {
						t.Errorf("%s puts %v before %v", path, a["id"], b["id"])
						break
					}
				}
				defaultLimit = 7
				if got := staWalk(t, mux, path, 7); staIDs(got) != staIDs(whole) {
					t.Errorf("%s in pages of 7 holds %s, not %s", path, staIDs(got), staIDs(whole))
				}
			}
		}
	}
}

// Requirement 13: distinct answers each set of values once, and only those.
func TestLiveSensorThingsDistinct(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	saved := defaultLimit
	defer func() { defaultLimit = saved }()
	for _, c := range []struct{ set, paths string }{
		{"Things", "name"}, {"Things", "properties/mmsi,name"}, {"Datastreams", "resultType/type"},
		{"Datastreams", "name,resultType/uom"}, {"Observations", "result"}, {"Observations", "phenomenonTime"},
	} {
		defaultLimit = 100000
		want := map[string]bool{}
		for _, e := range staWalk(t, mux, staRoot+c.set+"?$select="+c.paths, defaultLimit) {
			delete(e, "@id")
			b, _ := json.Marshal(e)
			want[string(b)] = true
		}
		path := staRoot + c.set + "?$select=distinct:" + c.paths
		var counted staPageDoc
		staGet(t, mux, path+"&$count=true&$top=1", &counted)
		first, _, _ := strings.Cut(c.paths, ",")
		for _, by := range []string{"", "&$orderby=" + first + "%20desc"} {
			for _, size := range []int{2, 100000} {
				defaultLimit = size
				got := map[string]bool{}
				all := staWalk(t, mux, path+by, size)
				for _, e := range all {
					b, _ := json.Marshal(e)
					got[string(b)] = true
				}
				if !reflect.DeepEqual(got, want) || len(all) != len(want) || counted.Count == nil || *counted.Count != len(want) {
					t.Errorf("%s%s holds %d values %v, count %v, not the %d %v", path, by, len(all), got, counted.Count, len(want), want)
				}
			}
		}
	}
}
