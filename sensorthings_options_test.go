package main

import (
	"errors"
	"net/url"
	"testing"
)

// The options of the listings of clause 9.9.3 are read as they are written there.
func TestSensorThingsOptions(t *testing.T) {
	read := func(set, raw string) staOptions {
		t.Helper()
		o, err := staQuery(set, raw)
		if err != nil {
			t.Fatalf("%s?%s: %v", set, raw, err)
		}
		return o
	}
	if o := read("Things", "$select=id,name&f=json"); len(o.paths) != 2 || o.distinct {
		t.Errorf("Listing 47 reads as %+v", o)
	}
	if o := read("Things", "$select=distinct:properties/type"); !o.distinct || len(o.paths[0]) != 2 {
		t.Errorf("Listing 48 reads as %+v", o)
	}
	const nested = "Observations($select=result,phenomenonTime;$orderby=phenomenonTime desc;$top=1),ObservedProperty"
	for _, raw := range []string{"$expand=" + nested, "%24expand=" + url.QueryEscape(nested)} {
		o := read("Datastreams", raw)
		if len(o.expand) != 2 || o.expand[1].relation.name != "ObservedProperty" {
			t.Fatalf("Listing 51 reads as %+v", o)
		}
		if in := o.expand[0].options; len(in.paths) != 2 || *in.top != 1 || !in.order[0].desc {
			t.Errorf("the options of the Observations of Listing 51 read as %+v", in)
		}
	}
	if o := read("Things", "$expand=Datastreams($expand=ObservedProperty)"); len(o.expand[0].options.expand) != 1 {
		t.Errorf("Listing 50 reads as %+v", o)
	}
	if o := read("Observations", "$orderby=Datastream/id%20desc,+phenomenonTime&$skip=2&$count=true"); len(o.order) != 2 ||
		!o.order[0].desc || o.order[1].desc || *o.skip != 2 || !o.count {
		t.Errorf("Listing 57 reads as %+v", o)
	}
	if o := read("Things", "$format=application/json;metadata=none"); o.metadata != "none" {
		t.Errorf("$format reads as %+v", o)
	}
}

// An option that is malformed, or names what the data model does not state, is
// an error, and $filter one of its own kind, as #TestLiveSensorThingsRefusals
// holds the service to its answers.
func TestSensorThingsOptionsRefused(t *testing.T) {
	for _, raw := range []string{
		"$top=-1", "$top=", "$skip=1.5", "$count=yes", "$count=", "$top=1&$top=2", "$nothing=1",
		"$select=", "$select=nothing", "$select=name/first", "$select=properties/", "$select=distinct:Datastreams",
		"$select=distinct:name&$orderby=id", "$orderby=name down", "$orderby=", "$orderby=Datastreams/name",
		"$expand=name", "$expand=Datastreams,Datastreams", "$expand=Datastreams($top=1", "$expand=Datastreams($top=1)x",
		"$expand=Datastreams($format=json)", "$expand=Datastreams($expand=Datastreams)", "$expand=Datastreams)",
		"$format=text/csv", "$format=json;metadata=some",
	} {
		if o, err := staQuery("Things", raw); err == nil {
			t.Errorf("%s is read as %+v", raw, o)
		}
	}
	unserved := errStaUnserved("")
	for _, raw := range []string{"$filter=id eq 1", "$expand=Datastreams($filter=id eq 1)"} {
		if _, err := staQuery("Things", raw); !errors.As(err, &unserved) {
			t.Errorf("%s answers %v", raw, err)
		}
	}
}
