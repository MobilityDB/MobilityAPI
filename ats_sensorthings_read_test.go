// The abstract tests of the classes HTTP (A.1) and Read (A.6) of OGC 23-019, each
// run as Annex A writes it, over every entity set. What the options answer beyond
// their abstract test is held by the tests beside the option, such as
// #TestLiveSensorThingsOrder.
package main

import (
	"encoding/json"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
)

const staConf = "http://www.opengis.net/spec/sensorthings/2.0/conf/"

// staHeld are the entity sets the store states entities of.
func staHeld() (sets []staEntityType) {
	for _, e := range staModel {
		if e.set != "Features" && e.set != "FeatureTypes" {
			sets = append(sets, e)
		}
	}
	return sets
}

// staAbstract are the abstract tests of the two classes, by their identifiers.
var staAbstract = []struct {
	name, id string
	run      func(*testing.T, *http.ServeMux)
}{
	{"A.1", "binding/http/advertisement", staAdvertised},
	{"A.2", "binding/http/request_response", staMethods},
	{"A.27", "api/read/paths", staEveryPath},
	{"A.28", "api/read/options/precedence", staPrecedence},
	{"A.29", "api/read/options/select", staSelects},
	{"A.30", "api/read/options/select_distinct", staSelectsDistinct},
	{"A.31", "api/read/options/expand", staExpands},
	{"A.32", "api/read/options/top_skip", staTopSkip},
	{"A.33", "api/read/options/count", staCounts},
	{"A.34", "api/read/options/orderby", staOrders},
	{"A.35", "api/read/options/filter", staFilters},
	{"A.36", "api/read/options/format", staFormats},
	{"A.37", "api/read/options/pagination", staNextPages},
}

// Every abstract test of the classes A.1 and A.6 passes, the prerequisite class
// A.4 being #TestLiveSensorThingsDataModel, and the service declares the classes
// and each requirement they test.
func TestLiveSensorThingsAbstractTests(t *testing.T) {
	mux, done := atsLiveMux(t)
	defer done()
	for _, a := range staAbstract {
		t.Run(a.name, func(t *testing.T) {
			for _, r := range strings.Split(strings.Replace(a.id, "top_skip", "top api/read/options/skip", 1), " ") {
				if !slices.Contains(staRequirements, strings.Replace(staConf, "/conf/", "/req/", 1)+r) {
					t.Errorf("the service document does not list the requirement %s", r)
				}
			}
			a.run(t, mux)
		})
	}
}

// The classes are declared by /conformance and, as requirements classes, by the
// service document.
func TestSensorThingsClasses(t *testing.T) {
	declared := declaredClasses(t)
	for _, c := range []string{"datamodel/core", "api/abstract", "api/read", "binding/http"} {
		if !declared["http://www.opengis.net/spec/sensorthings/2.0/conf-class/"+c] {
			t.Errorf("/conformance does not declare %s", c)
		}
		if !slices.Contains(staRequirements, "http://www.opengis.net/spec/sensorthings/2.0/req-class/"+c) {
			t.Errorf("the service document does not list %s", c)
		}
	}
}

// A.1: the service document advertises the HTTP binding, and its endpoint is one
// the service answers at.
func staAdvertised(t *testing.T, mux *http.ServeMux) {
	var doc struct {
		Server map[string]json.RawMessage `json:"serverSettings"`
	}
	staGet(t, mux, staRoot, &doc)
	var http struct{ Endpoints []string }
	json.Unmarshal(doc.Server["http://www.opengis.net/spec/sensorthings/2.0/req/binding/http"], &http)
	if len(http.Endpoints) == 0 {
		t.Fatal("no endpoint is advertised")
	}
	for _, e := range http.Endpoints {
		at, err := url.Parse(e)
		if err != nil || at.Host == "" {
			t.Fatalf("the endpoint %q is no address", e)
		}
		if len(staList(t, mux, at.Path+"/Things")) == 0 {
			t.Errorf("%s answers no Things", e)
		}
	}
}

// A.2: GET is the read request, and the methods of the requests that write, which
// the service does not have, are refused.
func staMethods(t *testing.T, mux *http.ServeMux) {
	var doc struct {
		Context string `json:"@context"`
		Value   []any
	}
	if staGet(t, mux, staRoot, &doc); doc.Context != staRoot+"$metadata" || len(doc.Value) != len(staModel) {
		t.Errorf("GET %s answers %+v", staRoot, doc)
	}
	for method, path := range map[string]string{"POST": "Things", "PATCH": "Things('conformance:1')",
		"PUT": "Things('conformance:1')", "DELETE": "Things('conformance:1')"} {
		if rec := atsDo(t, mux, method, staRoot+path, `{"name":"x"}`); rec.Code != 405 {
			t.Errorf("%s %s = %d", method, path, rec.Code)
		}
	}
}

// A.27: each URL pattern of clause 9.9.2, for every set, entity type, attribute
// and relation of the data model.
func staEveryPath(t *testing.T, mux *http.ServeMux) {
	var metadata map[string]any
	if staGet(t, mux, staRoot+"$metadata", &metadata); metadata["$EntityContainer"] == nil {
		t.Errorf("$metadata answers %v", metadata)
	}
	for _, e := range staHeld() {
		all := staList(t, mux, staRoot+e.set)
		if len(all) == 0 {
			t.Fatalf("%s holds no entity", e.set)
		}
		first := all[0]
		link := first["@id"].(string)
		var one map[string]any
		if staGet(t, mux, link, &one); one["id"] != first["id"] || one["@context"] != staRoot+"$metadata#"+e.set+"/$entity" {
			t.Errorf("%s answers %v", link, one)
		}
		for _, a := range e.attributes {
			if one[a.name] == nil {
				for _, path := range []string{a.name, a.name + "/$value"} {
					if rec := atsDo(t, mux, "GET", link+"/"+path, ""); rec.Code != 204 {
						t.Errorf("%s/%s = %d, and the entity has none", link, path, rec.Code)
					}
				}
				continue
			}
			var stated struct{ Value any }
			if staGet(t, mux, link+"/"+a.name, &stated); !reflect.DeepEqual(stated.Value, one[a.name]) {
				t.Errorf("%s/%s answers %v, not %v", link, a.name, stated.Value, one[a.name])
			}
			raw := atsDo(t, mux, "GET", link+"/"+a.name+"/$value", "")
			text, isText := one[a.name].(string)
			var value any
			if !isText {
				json.Unmarshal(raw.Body.Bytes(), &value)
			}
			if raw.Code != 200 || isText && raw.Body.String() != text || !isText && !reflect.DeepEqual(value, one[a.name]) {
				t.Errorf("%s/%s/$value = %d %s", link, a.name, raw.Code, raw.Body)
			}
		}
		for _, r := range e.relations {
			to := link + "/" + r.name
			if !r.many {
				related := atsDo(t, mux, "GET", to, "")
				reference := atsDo(t, mux, "GET", to+"/$ref", "")
				var a, b map[string]any
				json.Unmarshal(related.Body.Bytes(), &a)
				json.Unmarshal(reference.Body.Bytes(), &b)
				if related.Code != reference.Code || related.Code != 200 && (r.required || related.Code != 204) || a["@id"] != b["@id"] {
					t.Errorf("%s = %d %v, and its reference %d %v", to, related.Code, a["@id"], reference.Code, b["@id"])
				}
				continue
			}
			related, references := staList(t, mux, to), staList(t, mux, to+"/$ref")
			if r.required && len(related) == 0 || len(related) != len(references) {
				t.Errorf("%s holds %d entities and %d references", to, len(related), len(references))
			}
			for i, x := range related {
				if x["@id"] != references[i]["@id"] {
					t.Errorf("%s refers to %v where it holds %v", to, references[i]["@id"], x["@id"])
				}
			}
			if len(related) > 0 {
				id := related[0]["id"].(string)
				keyed := to + "('" + url.PathEscape(id) + "')"
				if staGet(t, mux, keyed, &one); one["id"] != id {
					t.Errorf("%s answers %v", keyed, one["id"])
				}
			}
		}
	}
}

// A.28: each two operators of adjacent precedence bind in their order. Of two
// operators without parentheses, the answer is that of the one that binds more
// evaluated first, over operands for which the other order answers otherwise.
func staPrecedence(t *testing.T, mux *http.ServeMux) {
	holds := func(text string) (bool, bool) {
		rec := atsDo(t, mux, "GET", staRoot+"Things?$top=1&$filter="+url.QueryEscape(text), "")
		return rec.Code == 200 && strings.Contains(rec.Body.String(), `"id"`), rec.Code == 200
	}
	operands := []string{"true", "false", "2", "3", "7"}
	for i := 1; i < len(staLevels); i++ {
		for _, more := range staLevels[i] {
			for _, less := range staLevels[i-1] {
				shown := false
			search:
				for _, a := range operands {
					for _, b := range operands {
						for _, c := range operands {
							// The operator that binds more stands second
							plain := a + " " + less + " " + b + " " + more + " " + c
							due := a + " " + less + " (" + b + " " + more + " " + c + ")"
							other := "(" + a + " " + less + " " + b + ") " + more + " " + c
							if _, typed := holds("(" + due + ") eq (" + due + ")"); !typed {
								continue
							}
							if same, _ := holds("(" + plain + ") eq (" + due + ")"); !same {
								t.Errorf("%s is not %s", plain, due)
							}
							if same, _ := holds("(" + due + ") eq (" + other + ")"); !same {
								shown = true
								break search
							}
						}
					}
				}
				if !shown {
					t.Errorf("no operands tell the precedence of %s and %s", more, less)
				}
			}
		}
	}
	// Of a unary operator, in and grouping, whose operands are of their own forms
	for plain, due := range map[string]string{"not false and false": "(not false) and false", "not true or true": "(not true) or true",
		"not 'a' in ('b')": "not ('a' in ('b'))", "-2 add 3": "(-2) add 3", "2 in (2) eq false": "(2 in (2)) eq false"} {
		if same, _ := holds("(" + plain + ") eq (" + due + ")"); !same {
			t.Errorf("%s is not %s", plain, due)
		}
	}
}

// staNames are the attributes of an entity, those its metadata names left out.
func staNames(e map[string]any) (names []string) {
	for name := range e {
		if !strings.Contains(name, "@") {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

// A.29: $select of each attribute, of two and of a relation, over a set, one
// entity and the entities of a relation.
func staSelects(t *testing.T, mux *http.ServeMux) {
	for _, e := range staHeld() {
		whole := staList(t, mux, staRoot+e.set)
		for _, a := range e.attributes {
			kept := staList(t, mux, staRoot+e.set+"?$select=id,"+a.name)
			if len(kept) != len(whole) {
				t.Fatalf("$select=id,%s keeps %d %s of %d", a.name, len(kept), e.set, len(whole))
			}
			for i, x := range kept {
				if x["id"] != whole[i]["id"] || !reflect.DeepEqual(x[a.name], whole[i][a.name]) {
					t.Errorf("$select=id,%s answers %v of %v", a.name, x, whole[i])
				}
				for _, name := range staNames(x) {
					if name != "id" && name != a.name {
						t.Errorf("$select=id,%s answers %s too", a.name, name)
					}
				}
			}
		}
		r := e.relations[0]
		var one map[string]any
		link := whole[0]["@id"].(string)
		staGet(t, mux, link+"?$select=id,"+r.name, &one)
		if got := staNames(one); !slices.Equal(got, []string{"id"}) || one[r.name+"@navigationLink"] == nil {
			t.Errorf("%s?$select=id,%s answers %v", link, r.name, one)
		}
		for _, r := range e.relations {
			if r.many && r.target != "Features" {
				for _, x := range staList(t, mux, link+"/"+r.name+"?$select=id") {
					if got := staNames(x); !slices.Equal(got, []string{"id"}) {
						t.Errorf("%s/%s?$select=id answers %v", link, r.name, got)
					}
				}
			}
		}
	}
}

// A.30: $select=distinct: of each attribute answers each of its values once.
func staSelectsDistinct(t *testing.T, mux *http.ServeMux) {
	for _, e := range staHeld() {
		whole := staList(t, mux, staRoot+e.set)
		for _, a := range e.attributes {
			want, got := map[string]bool{}, map[string]bool{}
			for _, x := range whole {
				b, _ := json.Marshal(x[a.name])
				want[string(b)] = true
			}
			values := staList(t, mux, staRoot+e.set+"?$select=distinct:"+a.name)
			for _, x := range values {
				b, _ := json.Marshal(x[a.name])
				got[string(b)] = true
			}
			if len(values) != len(want) || !reflect.DeepEqual(got, want) {
				t.Errorf("%s?$select=distinct:%s answers %v, not %v", e.set, a.name, values, want)
			}
		}
	}
}

// A.31: $expand of each relation, nested in it that of each relation of its
// target, with options, holds what the links of the entities answer.
func staExpands(t *testing.T, mux *http.ServeMux) {
	for _, e := range staHeld() {
		for _, r := range e.relations {
			nested := staRelationsOf(r.target)
			for _, n := range nested {
				path := staRoot + e.set + "?$top=2&$expand=" + r.name + "($select=id;$expand=" + n.name + "($select=id))"
				for _, owner := range staList(t, mux, path) {
					var related []any
					if r.many {
						related, _ = owner[r.name].([]any)
						if due := staList(t, mux, owner["@id"].(string)+"/"+r.name); len(due) != len(related) {
							t.Errorf("%s: %v expands to %d entities of %d", path, owner["id"], len(related), len(due))
						}
					} else if owner[r.name] != nil {
						related = []any{owner[r.name]}
					}
					for _, x := range related {
						inner := x.(map[string]any)
						names := staNames(inner)
						if !slices.Contains(names, "id") || len(names) > 2 || len(names) == 2 && !slices.Contains(names, n.name) {
							t.Errorf("%s: an expanded entity states %v", path, names)
						}
						if n.many {
							held, _ := inner[n.name].([]any)
							if due := staList(t, mux, inner["@id"].(string)+"/"+n.name); len(held) != len(due) {
								t.Errorf("%s: %v expands to %d entities of %d", path, inner["id"], len(held), len(due))
							}
						}
					}
				}
			}
		}
	}
}

// A.32: $top=2 with $skip=1 answers the second and the third of the entities
// $top=10 with $skip=0 answers.
func staTopSkip(t *testing.T, mux *http.ServeMux) {
	for _, e := range staHeld() {
		ten := staList(t, mux, staRoot+e.set+"?$top=10&$skip=0")
		two := staList(t, mux, staRoot+e.set+"?$top=2&$skip=1")
		if want := ten[min(1, len(ten)):min(3, len(ten))]; len(ten) < 2 || len(ten) > 10 || !reflect.DeepEqual(two, want) {
			t.Errorf("%s: $top=2&$skip=1 answers %s of %s", e.set, staIDs(two), staIDs(ten))
		}
	}
}

// A.33: a count is in the answer when it is asked for, and not otherwise.
func staCounts(t *testing.T, mux *http.ServeMux) {
	for _, e := range staModel {
		n := len(staWalk(t, mux, staRoot+e.set, defaultLimit))
		for query, counted := range map[string]bool{"": false, "?$count=false": false, "?$count=true": true} {
			var page map[string]any
			staGet(t, mux, staRoot+e.set+query, &page)
			if count, has := page["@count"]; has != counted || counted && count != float64(n) {
				t.Errorf("%s%s answers the count %v of %d", e.set, query, count, n)
			}
		}
	}
}

// A.34: $orderby of each attribute, plain, desc and asc, and of it with another.
func staOrders(t *testing.T, mux *http.ServeMux) {
	for _, e := range staHeld() {
		for _, a := range e.attributes {
			if t := staEdmType(a); t == staEdmTypes["JSON_Object"] || t == "Edm.Untyped" && a.name != "result" || t == "Edm.Geometry" {
				continue // a type of no order; the result is of one
			}
			ordered := func(by string, sign int, second string) {
				all := staWalk(t, mux, staRoot+e.set+"?$orderby="+url.QueryEscape(by), defaultLimit)
				for i := 1; i < len(all); i++ {
					c := sign * staBefore(all[i-1][a.name], all[i][a.name])
					if c > 0 || c == 0 && second != "" && staBefore(all[i-1][second], all[i][second]) > 0 {
						t.Errorf("%s by %s puts %v before %v", e.set, by, all[i-1]["id"], all[i]["id"])
					}
				}
			}
			ordered(a.name, 1, "")
			ordered(a.name+" desc", -1, "")
			ordered(a.name+" asc", 1, "")
			ordered(a.name+",id", 1, "id")
		}
	}
}

// A.35: a filter on each attribute that is a text, by functions and by a
// comparison, keeps the entities that match it and no other.
func staFilters(t *testing.T, mux *http.ServeMux) {
	for _, e := range staHeld() {
		whole := staWalk(t, mux, staRoot+e.set, defaultLimit)
		for _, a := range e.attributes {
			text, isText := whole[0][a.name].(string)
			if !isText || staEdmType(a) != "Edm.String" {
				continue
			}
			quoted := "'" + strings.ReplaceAll(text, "'", "''") + "'"
			middle := text[1:max(2, len(text)-1)]
			for filter, meets := range map[string]func(string) bool{
				a.name + " eq " + quoted:                                                   func(v string) bool { return v == text },
				"startswith(" + a.name + "," + quoted + ")":                                func(v string) bool { return strings.HasPrefix(v, text) },
				"endswith(" + a.name + "," + quoted + ")":                                  func(v string) bool { return strings.HasSuffix(v, text) },
				"contains(" + a.name + ",'" + strings.ReplaceAll(middle, "'", "''") + "')": func(v string) bool { return strings.Contains(v, middle) },
				"length(" + a.name + ") gt " + itoa(len(text)):                             func(v string) bool { return len(v) > len(text) },
				"tolower(" + a.name + ") eq tolower(" + quoted + ")":                       func(v string) bool { return strings.EqualFold(v, text) },
			} {
				var want []map[string]any
				for _, x := range whole {
					if v, ok := x[a.name].(string); ok && meets(v) {
						want = append(want, x)
					}
				}
				if got := staKept(t, mux, e.set, filter); staIDs(got) != staIDs(want) {
					t.Errorf("%s: %s keeps %s, not %s", e.set, filter, staIDs(got), staIDs(want))
				}
			}
		}
	}
}

// staMetadataOf adds to a set the names of the metadata a document holds, at
// every depth; the members of a value an attribute states are its own.
func staMetadataOf(v any, names map[string]bool) {
	switch v := v.(type) {
	case []any:
		for _, x := range v {
			staMetadataOf(x, names)
		}
	case map[string]any:
		for name, x := range v {
			if at := strings.Index(name, "@"); at >= 0 {
				names[name[at:]] = true
			}
			staMetadataOf(x, names)
		}
	}
}

// A.36: the metadata of each value of $format, over a page that is counted and
// has a next one, and over one entity.
func staFormats(t *testing.T, mux *http.ServeMux) {
	for _, e := range staHeld() {
		first := staList(t, mux, staRoot+e.set)[0]["@id"].(string)
		saved := defaultLimit
		for metadata, due := range map[string][]string{"full": {"@context", "@count", "@id", "@navigationLink", "@nextLink"},
			"minimal": {"@context", "@count", "@nextLink"}, "none": {"@count", "@nextLink"}} {
			format := "$format=application/json;metadata=" + metadata
			defaultLimit = 1
			var page, one any
			staGet(t, mux, staRoot+e.set+"?$count=true&"+format, &page)
			defaultLimit = saved
			names := map[string]bool{}
			staMetadataOf(page, names)
			got := []string{}
			for name := range names {
				got = append(got, name)
			}
			slices.Sort(got)
			if !slices.Equal(got, due) {
				t.Errorf("%s with metadata=%s answers %v, not %v", e.set, metadata, got, due)
			}
			staGet(t, mux, first+"?"+format, &one)
			names = map[string]bool{}
			staMetadataOf(one, names)
			if names["@context"] != (metadata != "none") || names["@id"] != (metadata == "full") || names["@navigationLink"] != (metadata == "full") {
				t.Errorf("%s with metadata=%s answers %v", first, metadata, names)
			}
		}
	}
}

// A.37: $top=2 with $skip=0 carries a next link, which answers the third and the
// fourth of the entities $top=10 with $skip=0 answers; a page that leaves none out
// carries none.
func staNextPages(t *testing.T, mux *http.ServeMux) {
	followed := 0
	for _, e := range staHeld() {
		var ten, page, after staPageDoc
		staGet(t, mux, staRoot+e.set+"?$top=10&$skip=0", &ten)
		staGet(t, mux, staRoot+e.set+"?$top=2&$skip=0", &page)
		n := len(ten.Value)
		if !reflect.DeepEqual(page.Value, ten.Value[:2]) || (page.Next != "") != (n > 2) {
			t.Errorf("the first page of %s holds %s, next %q", e.set, staIDs(page.Value), page.Next)
		}
		if page.Next == "" {
			continue
		}
		followed++
		staGet(t, mux, page.Next, &after)
		if !reflect.DeepEqual(after.Value, ten.Value[2:min(4, n)]) || n <= 4 && after.Next != "" {
			t.Errorf("%s holds %s, not the third and the fourth of %s", page.Next, staIDs(after.Value), staIDs(ten.Value))
		}
	}
	if followed == 0 {
		t.Error("no set has a third entity")
	}
}
