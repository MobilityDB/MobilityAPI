package main

import (
	"strings"
	"testing"
)

// String writes an expression with every operator applied as a function, so that
// a test states how it binds.
func (e staExpr) String() string {
	var args []string
	for _, a := range e.args {
		args = append(args, a.String())
	}
	switch e.op {
	case "path":
		return strings.Join(e.path, "/")
	case "any":
		return strings.Join(e.path, "/") + "/any(" + e.value + ": " + args[0] + ")"
	case "string", "duration", "geometry", "geography":
		return strings.TrimPrefix(e.op, "string") + "'" + e.value + "'"
	case "null":
		return "null"
	}
	if e.args == nil && e.value != "" {
		return e.value
	}
	return e.op + "(" + strings.Join(args, ", ") + ")"
}

// The expressions of the listings of clause 9.9.3.10 and of Tables 28 and 29,
// over the attributes of the data model, are read as OData binds them.
func TestSensorThingsExpressions(t *testing.T) {
	for _, c := range []struct{ set, text, want string }{
		{"Observations", "result gt 5", "gt(result, 5)"},
		{"Locations", "st_within(location, geometry'POLYGON ((30 10, 10 20, 20 40, 40 40, 30 10))')",
			"st_within(location, geometry'POLYGON ((30 10, 10 20, 20 40, 40 40, 30 10))')"},
		{"Observations", "validTime/start lt 2012-12-03T07:16:23Z", "lt(validTime/start, 2012-12-03T07:16:23Z)"},
		{"Observations", "Datastream/Thing/name eq 'House 1'", "eq(Datastream/Thing/name, 'House 1')"},
		{"Things", "properties/type in ('Room','Corridor')", "in(properties/type, list('Room', 'Corridor'))"},
		{"Things", "'Vehicle' in properties/tags", "in('Vehicle', properties/tags)"},
		{"Things", "not startswith(description,'test')", "not(startswith(description, 'test'))"},
		{"Things", "not name in ('a') and true", "and(not(in(name, list('a'))), true)"},
		{"Observations", "result gt 20 or result le 3.5 and result ne -1", "or(gt(result, 20), and(le(result, 3.5), ne(result, -1)))"},
		{"Observations", "phenomenonTime gt now() sub duration'P1D'", "gt(phenomenonTime, sub(now(), duration'P1D'))"},
		{"Observations", "(result sub 5) mul 2 gt 10", "gt(mul(sub(result, 5), 2), 10)"},
		{"Observations", "result sub 5 sub 2 mul 3 eq -(1)", "eq(sub(sub(result, 5), mul(2, 3)), neg(1))"},
		{"Observations", "result mod 2 eq 0 eq false", "eq(eq(mod(result, 2), 0), false)"},
		{"Things", "name eq 'Abby''s Car'", "eq(name, 'Abby's Car')"},
		{"Things", "substring(description,2,4) eq 'nsor'", "eq(substring(description, 2, 4), 'nsor')"},
		{"Observations", "hour(phenomenonTime/start, 'EDT') eq 1", "eq(hour(phenomenonTime/start, 'EDT'), 1)"},
		{"Observations", "date(resultTime) ne 2024-01-01 or time(resultTime) le 08:30:00", "or(ne(date(resultTime), 2024-01-01), le(time(resultTime), 08:30:00))"},
		{"Locations", "geo.distance(location, geometry'POINT (30 10)') lt 1.5e3", "lt(geo.distance(location, geometry'POINT (30 10)'), 1.5e3)"},
		{"Observations", "cast(result, Edm.Decimal) gt cast(Datastream/properties/threshold, Edm.Decimal)",
			"gt(cast(result, Edm.Decimal), cast(Datastream/properties/threshold, Edm.Decimal))"},
		{"Datastreams", "Observations/any(o: o/result gt properties/threshold and o/phenomenonTime gt 2024-01-01T00:00:00Z)",
			"Observations/any(o: and(gt(o/result, properties/threshold), gt(o/phenomenonTime, 2024-01-01T00:00:00Z)))"},
		{"Things", "Datastreams/any(d: d/Observations/any(o:o/result eq d/properties/x))",
			"Datastreams/any(d: d/Observations/any(o: eq(o/result, d/properties/x)))"},
		{"Things", "description eq null", "eq(description, null)"},
	} {
		e, err := staParse(c.set, c.text)
		if err != nil || e.String() != c.want {
			t.Errorf("%s: %s reads as %v, %v, not %s", c.set, c.text, e, err, c.want)
		}
	}
}

// An expression the grammar or the data model does not hold is refused.
func TestSensorThingsExpressionsRefused(t *testing.T) {
	for _, c := range []struct{ set, text string }{
		{"Things", ""}, {"Things", "name eq"}, {"Things", "name eq 'a"}, {"Things", "(name eq 'a'"}, {"Things", "name 'a'"},
		{"Things", "name eq 'a')"}, {"Things", "nothing eq 1"}, {"Things", "nothing(name)"}, {"Things", "length(name, 1) eq 1"},
		{"Things", "name in ()"}, {"Things", "Datastreams/name eq 'a'"}, {"Things", "Datastreams eq null"},
		{"Things", "Datastreams/any(d d/name eq 'a')"}, {"Things", "Datastreams/any(d: d eq 1)"}, {"Things", "name/any(d: true)"},
		{"Things", "Datastreams/any(d: d/Observations/any(d: true))"}, {"Observations", "Datastream/any(d: true)"},
		{"Things", "Datastreams/any(d: true) and d/name eq 'a'"}, {"Observations", "result gt 2024-01-01T00:00:00"},
		{"Things", "name eq 'a'; drop"}, {"Things", "name eq $1"}, {"Observations", "cast(result, 'x') eq 1"},
		{"Things", strings.Repeat("(", 5000) + "true" + strings.Repeat(")", 5000)}, {"Things", strings.Repeat("not ", 5000) + "true"},
	} {
		if e, err := staParse(c.set, c.text); err == nil {
			t.Errorf("%s: %.80s reads as %v", c.set, c.text, e)
		}
	}
}
