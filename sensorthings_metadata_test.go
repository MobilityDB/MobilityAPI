package main

import (
	"strings"
	"testing"
)

// The metadata document names an OData type for every data type of the model, and
// each type and entity set it refers to is one it states.
func TestSensorThingsMetadata(t *testing.T) {
	doc := staMetadata()
	schema := doc[staNamespace].(map[string]any)
	container := schema[staContainer].(map[string]any)
	stated := func(where, typ string) {
		if name, ok := strings.CutPrefix(typ, staNamespace+"."); ok && schema[name] == nil {
			t.Errorf("%s is a %s, which the document does not state", where, typ)
		}
	}
	for _, e := range staModel {
		typ, _ := schema[e.name].(map[string]any)
		set, _ := container[e.set].(map[string]any)
		if typ == nil || set == nil || set["$Type"] != staNamespace+"."+e.name {
			t.Fatalf("the document states %s as %v and %s as %v", e.name, typ, e.set, set)
		}
		for _, a := range e.attributes {
			edm := staEdmType(a)
			if edm == "" {
				t.Errorf("%s/%s has the data type %s, which has no OData type", e.name, a.name, a.typ)
			}
			stated(e.name+"/"+a.name, edm)
			if p := typ[a.name].(map[string]any); (p["$Nullable"] == nil) != a.required {
				t.Errorf("%s/%s is written %v, required %t", e.name, a.name, p, a.required)
			}
		}
		bindings := set["$NavigationPropertyBinding"].(map[string]any)
		for _, r := range e.relations {
			p := typ[r.name].(map[string]any)
			stated(e.name+"/"+r.name, p["$Type"].(string))
			target, _ := container[r.target].(map[string]any)
			if bindings[r.name] != r.target || target["$Type"] != p["$Type"] || (p["$Collection"] != nil) != r.many {
				t.Errorf("%s/%s is written %v, bound to %v", e.name, r.name, p, bindings[r.name])
			}
		}
	}
}
