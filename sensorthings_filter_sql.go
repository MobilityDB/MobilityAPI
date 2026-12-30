// The expressions of $filter and $orderby of the SensorThings service in SQL,
// over the columns #staSQL.relation answers for the paths they read.
package main

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// staValue is an expression in SQL. kind is what it answers: null, json when
// only the row tells, interval when it has a start in sql and an end, or one of
// #staTypes. A JSON value that may be a number beyond those of JSON has it in num,
// and one that is a place of the store is marked place.
type staValue struct {
	kind, sql, end, num string
	place               bool
}

// staTypes are the SQL types of the kinds of value.
var staTypes = map[string]string{"number": "numeric", "string": "text", "bool": "boolean", "time": "timestamptz",
	"date": "date", "timeofday": "time", "duration": "interval", "geometry": "geometry", "geography": "geography"}

// staCasts are the kinds of value the types a cast names hold.
var staCasts = map[string]string{"Edm.Decimal": "number", "Edm.Double": "number", "Edm.Single": "number",
	"Edm.Byte": "integer", "Edm.SByte": "integer", "Edm.Int16": "integer", "Edm.Int32": "integer", "Edm.Int64": "integer",
	"Edm.String": "string", "Edm.Boolean": "bool", "Edm.DateTimeOffset": "time", "Edm.Date": "date",
	"Edm.TimeOfDay": "timeofday", "Edm.Duration": "duration"}

// staLongest bounds the SQL of an expression, since a value is stated again in
// the test of its type and nesting would multiply it.
const staLongest = 200000

// staScope is a set an expression ranges over: the entities of the request, or
// those a variable of any names. alias is the relation of its rows in SQL, and
// paths what the expression reads of them. twin is the scope whose rows are those
// of this one too (#staTwin), which reads the paths of both.
type staScope struct {
	set, alias string
	sel        staSel
	paths      [][]string
	twin       *staScope
}

// columns are the columns of a path in the relation of the scope.
func (s *staScope) columns(path []string) (cols []string) {
	if s.twin != nil {
		return s.twin.columns(append([]string{s.set}, path...))
	}
	at := slices.IndexFunc(s.paths, func(p []string) bool { return slices.Equal(p, path) })
	if at < 0 {
		at = len(s.paths)
		s.paths = append(s.paths, path)
	}
	for j := range staKinds(s.set, path) {
		cols = append(cols, s.alias+".v"+itoa(at)+"_"+itoa(j))
	}
	return cols
}

// staCompiler writes expressions in SQL. vars are the scopes of the enclosing
// any functions, own that of the entities of the request.
type staCompiler struct {
	ctx  context.Context
	q    *staSQL
	own  *staScope
	vars map[string]*staScope
	made int
}

func staRefuse(format string, args ...any) error {
	return statusErr{400, fmt.Sprintf(format, args...)}
}

// staFault is the error of a statement that evaluates an expression: a value an
// operator does not take, such as a sum out of range, is the fault of the request.
func staFault(err error) error {
	var state interface{ SQLState() string }
	if errors.As(err, &state) && strings.HasPrefix(state.SQLState(), "22") {
		return staRefuse("the expression has no value: %v", err)
	}
	return err
}

// constant states a constant as an argument, once the database has read it.
func (c *staCompiler) constant(kind, value, form string) (staValue, error) {
	err := staEach(c.ctx, "SELECT "+strings.ReplaceAll(form, "$", "$1")+" IS NULL", []any{value},
		func(rows Rows) error { var null bool; return rows.Scan(&null) })
	if err != nil {
		return staValue{}, staRefuse("%q is no %s: %v", value, kind, err)
	}
	return staValue{kind: kind, sql: strings.ReplaceAll(form, "$", c.q.arg(value))}, nil
}

// staGeometry reads a geometry in the reference system of the locations, WGS 84,
// which a text that names none is in.
func staGeometry(x string) string {
	return "(SELECT CASE WHEN ST_SRID(g) = 0 THEN ST_SetSRID(g, 4326) ELSE ST_Transform(g, 4326) END FROM (SELECT ST_GeomFromEWKT(" + x + ") AS g) s)"
}

var staDuration = regexp.MustCompile(`^(-?)(P(?:\d+Y)?(?:\d+M)?(?:\d+W)?(?:\d+D)?(?:T(?:\d+H)?(?:\d+M)?(?:\d+(?:\.\d+)?S)?)?)$`)

func (c *staCompiler) literal(e staExpr) (staValue, error) {
	switch e.op {
	case "null":
		return staValue{kind: "null", sql: "NULL"}, nil
	case "bool":
		return staValue{kind: "bool", sql: e.value}, nil
	case "string":
		if strings.ContainsRune(e.value, 0) {
			return staValue{}, staRefuse("a string holds the character of code 0")
		}
		return staValue{kind: "string", sql: "CAST(" + c.q.arg(e.value) + " AS text)"}, nil
	case "number":
		if _, err := strconv.ParseFloat(e.value, 64); err != nil {
			return staValue{}, staRefuse("%s is out of range", e.value)
		}
		return staValue{kind: "number", sql: "CAST(" + c.q.arg(e.value) + " AS numeric)"}, nil
	case "duration":
		m := staDuration.FindStringSubmatch(e.value)
		if m == nil || strings.HasSuffix(m[2], "P") || strings.HasSuffix(m[2], "T") {
			return staValue{}, staRefuse("%q is no duration of ISO 8601", e.value)
		}
		return c.constant(e.op, m[2], "("+m[1]+"CAST($ AS interval))")
	case "geometry":
		return c.constant(e.op, e.value, staGeometry("CAST($ AS text)"))
	case "geography":
		return c.constant(e.op, e.value, "CAST("+staGeometry("CAST($ AS text)")+" AS geography)")
	}
	return c.constant(e.op, e.value, "CAST($ AS "+staTypes[e.op]+")")
}

// staNumeric, staDay, staClock and staZone are the texts that read as a value of a
// kind, so that the database casts no other.
const (
	staNumeric = `'^[-+]?[0-9]{1,250}([.][0-9]{1,250})?([eE][-+]?[0-9]{1,2})?$'`
	staDay     = `[0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])`
	staClock   = `([01][0-9]|2[0-3]):[0-5][0-9](:[0-5][0-9]([.][0-9]{1,12})?)?`
	staZone    = `(Z|[-+](0[0-9]|1[0-4]):?[0-5][0-9])`
)

// staReadAs reads a text as a value of a kind, null when it states none.
func staReadAs(kind, x string) string {
	guard := func(form string) string {
		return "(CASE WHEN " + x + " ~ " + form + " THEN CAST(" + x + " AS " + staTypes[kind] + ") END)"
	}
	switch kind {
	case "bool":
		return "(CASE " + x + " WHEN 'true' THEN true WHEN 'false' THEN false END)"
	case "number":
		return guard(staNumeric)
	case "timeofday":
		return guard("'^" + staClock + "$'")
	case "duration":
		return guard(`'^P([0-9]{1,6}D)?(T([0-9]{1,6}H)?([0-9]{1,6}M)?([0-9]{1,6}([.][0-9]{1,6})?S)?)?$' AND ` + x + ` ~ '[0-9]' AND right(` + x + `, 1) <> 'T'`)
	}
	// The day is one its month and year have
	form := "'^" + staDay + "$'"
	if kind == "time" {
		form = "'^" + staDay + "T" + staClock + staZone + "$'"
	}
	return "(CASE WHEN " + x + " ~ " + form + " AND left(" + x + ", 4) <> '0000' THEN CASE WHEN CAST(substr(" + x + ", 9, 2) AS integer) <= " +
		"extract(day FROM CAST(left(" + x + ", 7) || '-01' AS date) + interval '1 month' - interval '1 day') " +
		"THEN CAST(" + x + " AS " + staTypes[kind] + ") END END)"
}

// whole is the JSON of a value only the row tells the type of.
func (v staValue) whole() string {
	if v.num != "" {
		return "coalesce(to_jsonb(" + v.num + "), " + v.sql + ")"
	}
	return v.sql
}

// as is the SQL of a value of a kind, null when the row states one of another.
func (v staValue) as(kind string) (string, error) {
	x := v.sql
	switch {
	case v.kind == kind:
		return x, nil
	case v.kind == "null":
		return "CAST(NULL AS " + staTypes[kind] + ")", nil
	case v.kind == "interval" && kind != "interval":
		return staValue{kind: "time", sql: x}.as(kind)
	case v.kind == "time" && (kind == "date" || kind == "timeofday"):
		return "CAST(" + x + " AS " + staTypes[kind] + ")", nil
	case v.kind == "date" && kind == "time":
		return "CAST(" + x + " AS timestamptz)", nil
	case v.kind == "geometry" && kind == "geography":
		return "CAST(" + x + " AS geography)", nil
	case v.kind != "json":
		return "", staRefuse("a %s stands where a %s is due", v.kind, kind)
	}
	text := "(" + x + " #>> '{}')"
	typed := func(of, x string) string {
		return "(CASE WHEN jsonb_typeof(" + v.sql + ") = '" + of + "' THEN " + x + " END)"
	}
	switch kind {
	case "string":
		return typed("string", text), nil
	case "bool":
		return typed("boolean", "CAST("+text+" AS boolean)"), nil
	case "number":
		if v.num != "" {
			return v.num, nil
		}
		return typed("number", "CAST("+text+" AS numeric)"), nil
	case "geometry", "geography":
		if !v.place {
			return "", staRefuse("an attribute that is no geometry stands where a %s is due", kind)
		}
		// A place is WKT, a GeoPose or GeoJSON
		at := func(m string) string { return "CAST(" + x + " #>> '{position," + m + "}' AS float8)" }
		g := "(CASE WHEN jsonb_typeof(" + x + ") = 'string' THEN ST_GeomFromText(" + text + ", 4326) WHEN " + x +
			" ? 'position' THEN ST_SetSRID(ST_MakePoint(" + at("lon") + ", " + at("lat") + "), 4326) ELSE ST_GeomFromGeoJSON(CAST(" + x + " AS text)) END)"
		if kind == "geography" {
			g = "CAST(" + g + " AS geography)"
		}
		return g, nil
	}
	return typed("string", staReadAs(kind, text)), nil
}

// expression writes an expression in SQL.
func (c *staCompiler) expression(e staExpr) (v staValue, err error) {
	switch e.op {
	case "path":
		v = c.path(e.path)
	case "any":
		v, err = c.any(e)
	default:
		// A function of the name of a constant, such as date, has arguments
		if _, constant := staTypes[e.op]; constant && e.args == nil || e.op == "null" {
			v, err = c.literal(e)
		} else {
			v, err = c.applied(e)
		}
	}
	if err == nil && len(v.sql)+len(v.end) > staLongest {
		err = staRefuse("the expression is too large")
	}
	return v, err
}

func (c *staCompiler) scope(path []string) (*staScope, []string) {
	if s := c.vars[path[0]]; s != nil {
		return s, path[1:]
	}
	return c.own, path
}

func (c *staCompiler) path(path []string) staValue {
	s, path := c.scope(path)
	cols, kinds := s.columns(path), staKinds(s.set, path)
	switch {
	case len(cols) == 2 && kinds[0] == "timestamptz":
		return staValue{kind: "interval", sql: cols[0], end: cols[1]}
	case len(cols) == 2:
		return staValue{kind: "json", num: cols[0], sql: cols[1]}
	case kinds[0] == "timestamptz":
		return staValue{kind: "time", sql: cols[0]}
	}
	return staValue{kind: "json", sql: cols[0], place: path[len(path)-1] == "location"}
}

// as writes an expression in SQL as a value of a kind.
func (c *staCompiler) as(e staExpr, kind string) (string, error) {
	v, err := c.expression(e)
	if err != nil {
		return "", err
	}
	return v.as(kind)
}

// all writes expressions in SQL as values of the kinds, one for each.
func (c *staCompiler) all(args []staExpr, kinds ...string) (out []string, err error) {
	for i, a := range args {
		x, err := c.as(a, kinds[min(i, len(kinds)-1)])
		if err != nil {
			return nil, err
		}
		out = append(out, x)
	}
	return out, nil
}

// staCalls are the functions that are one form in SQL over arguments of a kind,
// $1 the first of them: the kinds of the arguments, and that of the answer.
var staCalls = map[string]struct {
	kinds, answer, form string
}{
	"contains":       {"string", "bool", "(strpos($1, $2) > 0)"},
	"substringof":    {"string", "bool", "(strpos($2, $1) > 0)"},
	"startswith":     {"string", "bool", "starts_with($1, $2)"},
	"endswith":       {"string", "bool", "(right($1, length($2)) = $2)"},
	"length":         {"string", "number", "CAST(length($1) AS numeric)"},
	"indexof":        {"string", "number", "CAST(strpos($1, $2) - 1 AS numeric)"},
	"tolower":        {"string", "string", "lower($1)"},
	"toupper":        {"string", "string", "upper($1)"},
	"trim":           {"string", "string", `btrim($1, E' \t\n\r')`},
	"concat":         {"string", "string", "($1 || $2)"},
	"now":            {"", "time", "now()"},
	"round":          {"number", "number", "round($1)"},
	"floor":          {"number", "number", "floor($1)"},
	"ceiling":        {"number", "number", "ceil($1)"},
	"mul":            {"number", "number", "($1 * $2)"},
	"div":            {"number", "number", "($1 / NULLIF($2, 0))"},
	"mod":            {"number", "number", "mod($1, NULLIF($2, 0))"},
	"and":            {"bool", "bool", "($1 AND $2)"},
	"or":             {"bool", "bool", "($1 OR $2)"},
	"not":            {"bool", "bool", "(NOT $1)"},
	"substring":      {"string number", "string", "substr($1, " + staIndex("$2") + " + 1)"},
	"substring3":     {"string number", "string", "substr($1, " + staIndex("$2") + " + 1, " + staIndex("$3") + ")"},
	"geo.length":     {"space", "number", "CAST(ST_Length($1) AS numeric)"},
	"geo.distance":   {"space", "number", "CAST(ST_Distance($1, $2) AS numeric)"},
	"geo.intersects": {"space", "bool", "ST_Intersects($1, $2)"},
	"st_intersects":  {"space", "bool", "ST_Intersects($1, $2)"},
	"st_disjoint":    {"space", "bool", "(NOT ST_Intersects($1, $2))"},
	"st_equals":      {"geometry", "bool", "ST_Equals($1, $2)"},
	"st_touches":     {"geometry", "bool", "ST_Touches($1, $2)"},
	"st_within":      {"geometry", "bool", "ST_Within($1, $2)"},
	"st_overlaps":    {"geometry", "bool", "ST_Overlaps($1, $2)"},
	"st_crosses":     {"geometry", "bool", "ST_Crosses($1, $2)"},
	"st_contains":    {"geometry", "bool", "ST_Contains($1, $2)"},
	"st_relate":      {"geometry geometry string", "bool", "ST_Relate($1, $2, $3)"},
}

// staIndex is a number as a place in a string, the first for one before it.
func staIndex(x string) string {
	return "CAST(least(greatest(trunc(" + x + "), 0), 1000000000) AS integer)"
}

// staFill writes the arguments of a form in the place of their marks.
func staFill(form string, args []string) string {
	return staMark.ReplaceAllStringFunc(form, func(m string) string {
		n, _ := strconv.Atoi(m[1:])
		return args[n-1]
	})
}

// applied writes an operator or a function in SQL.
func (c *staCompiler) applied(e staExpr) (staValue, error) {
	switch op := e.op; op {
	case "eq", "ne", "gt", "ge", "lt", "le":
		a, b, err := c.both(e.args)
		if err != nil {
			return staValue{}, err
		}
		x, err := staCompare(op, a, b)
		return staValue{kind: "bool", sql: x}, err
	case "in":
		return c.in(e)
	case "neg", "add", "sub", "mul", "div":
		if v, done, err := c.reckoned(e); done || err != nil {
			return v, err
		}
	case "year", "month", "day", "hour", "minute", "second", "fractionalseconds", "totaloffsetminutes", "date", "time":
		return c.dated(e)
	case "interval":
		start, err := c.as(e.args[0], "time")
		if err != nil {
			return staValue{}, err
		}
		end, err := c.expression(e.args[1])
		if err == nil && end.kind == "duration" {
			return staValue{kind: "interval", sql: start, end: "(" + start + " + " + end.sql + ")"}, nil
		}
		x := ""
		if err == nil {
			x, err = end.as("time")
		}
		return staValue{kind: "interval", sql: start, end: x}, err
	case "cast":
		return c.cast(e)
	case "st_relate":
		if p := e.args[2]; p.op != "string" || !regexp.MustCompile(`^[TF012*]{9}$`).MatchString(p.value) {
			return staValue{}, staRefuse("st_relate takes a pattern of nine of T, F, 0, 1, 2 and *")
		}
	}
	name := e.op
	if name == "substring" && len(e.args) == 3 {
		name = "substring3"
	}
	f, ok := staCalls[name]
	if !ok {
		return staValue{}, staRefuse("%s is no value", e.op)
	}
	kinds := strings.Fields(f.kinds)
	if f.kinds == "space" {
		// A measure is taken on the ellipsoid when one of its operands is a geography
		kinds[0] = "geometry"
		for _, a := range e.args {
			if a.op == "geography" {
				kinds[0] = "geography"
			}
		}
	}
	args, err := c.all(e.args, kinds...)
	if err != nil {
		return staValue{}, err
	}
	return staValue{kind: f.answer, sql: staFill(f.form, args)}, nil
}

func (c *staCompiler) both(args []staExpr) (a, b staValue, err error) {
	if a, err = c.expression(args[0]); err == nil {
		b, err = c.expression(args[1])
	}
	return a, b, err
}

// staCompare compares two values. As OData Part 2, clause 5.1.1.1, has it, a null
// equals a null alone, and an order over one is false. A value only the row tells
// the type of is read as one of the other's kind.
func staCompare(op string, a, b staValue) (string, error) {
	symbol := map[string]string{"gt": ">", "ge": ">=", "lt": "<", "le": "<="}[op]
	equal := op == "eq" || op == "ne"
	kind := a.kind
	switch {
	case a.kind == "null" || b.kind == "null":
		if !equal {
			return "false", nil
		}
		if a.kind == "null" {
			a, b = b, a
		}
		if a.kind == "null" {
			return strconv.FormatBool(op == "eq"), nil
		}
		return "(" + a.whole() + map[string]string{"eq": " IS NULL)", "ne": " IS NOT NULL)"}[op], nil
	case a.kind == "json" && b.kind == "json":
		x, y := a.whole(), b.whole()
		if !equal {
			return "coalesce(CASE WHEN jsonb_typeof(" + x + ") = jsonb_typeof(" + y + ") AND jsonb_typeof(" + x +
				") IN ('number', 'string', 'boolean') THEN " + x + " " + symbol + " " + y + " END, false)", nil
		}
		return staEqual(op, x, y), nil
	case a.kind == "interval" || b.kind == "interval":
		return staCompareIntervals(op, a, b)
	case a.kind == "json", b.kind == "date" || b.kind == "timeofday":
		kind = b.kind
	}
	if kind == "geometry" || kind == "geography" {
		return "", staRefuse("geometries are compared by the functions over them")
	}
	x, err := a.as(kind)
	if err != nil {
		return "", err
	}
	y, err := b.as(kind)
	if err != nil {
		return "", err
	}
	if equal {
		return staEqual(op, x, y), nil
	}
	return "coalesce(" + x + " " + symbol + " " + y + ", false)", nil
}

func staEqual(op, x, y string) string {
	return "(" + x + map[string]string{"eq": " IS NOT DISTINCT FROM ", "ne": " IS DISTINCT FROM "}[op] + y + ")"
}

// staCompareIntervals compares times one of which at least is an interval: as
// clause 9.3.3 has it, one is before another when its end is before the start of
// that, and equal when both their ends are.
func staCompareIntervals(op string, a, b staValue) (string, error) {
	for _, v := range []*staValue{&a, &b} {
		if v.kind != "interval" {
			x, err := v.as("time")
			if err != nil {
				return "", err
			}
			*v = staValue{kind: "time", sql: x, end: "CAST(NULL AS timestamptz)"}
		}
	}
	last := func(v staValue) string {
		if v.kind == "time" {
			return v.sql
		}
		return v.end
	}
	same := "(" + staEqual("eq", a.sql, b.sql) + " AND " + staEqual("eq", a.end, b.end) + ")"
	before := "coalesce(" + last(a) + " < " + b.sql + ", false)"
	after := "coalesce(" + a.sql + " > " + last(b) + ", false)"
	return map[string]string{"eq": same, "ne": "(NOT " + same + ")", "lt": before, "gt": after,
		"le": "(" + before + " OR " + same + ")", "ge": "(" + after + " OR " + same + ")"}[op], nil
}

// in writes the membership in a list of constants, or in an array of the row.
func (c *staCompiler) in(e staExpr) (staValue, error) {
	a, err := c.expression(e.args[0])
	if err != nil {
		return a, err
	}
	if list := e.args[1]; list.op == "list" {
		var each []string
		for _, m := range list.args {
			b, err := c.expression(m)
			if err != nil {
				return b, err
			}
			x, err := staCompare("eq", a, b)
			if err != nil {
				return b, err
			}
			each = append(each, x)
		}
		return staValue{kind: "bool", sql: "(" + strings.Join(each, " OR ") + ")"}, nil
	}
	b, err := c.expression(e.args[1])
	if err != nil {
		return b, err
	}
	x := a.whole()
	if a.kind == "string" || a.kind == "number" || a.kind == "bool" {
		x = "to_jsonb(" + x + ")"
	} else if a.kind != "json" {
		return a, staRefuse("a %s is in no array of JSON", a.kind)
	}
	if b.kind != "json" {
		return b, staRefuse("in is followed by a list or by an attribute that is an array")
	}
	return staValue{kind: "bool", sql: "EXISTS (SELECT 1 FROM jsonb_array_elements(CASE WHEN jsonb_typeof(" + b.sql +
		") = 'array' THEN " + b.sql + " END) AS m(v) WHERE m.v = " + x + ")"}, nil
}

// reckoned writes the arithmetic of times and durations, and answers false when
// the operands are numbers.
func (c *staCompiler) reckoned(e staExpr) (staValue, bool, error) {
	refuse := func(a, b staValue) (staValue, bool, error) {
		return staValue{}, true, staRefuse("%s takes no %s and %s", e.op, a.kind, b.kind)
	}
	if e.op == "neg" {
		a, err := c.expression(e.args[0])
		if err == nil && a.kind != "duration" {
			a.sql, err = a.as("number")
			a.kind = "number"
		}
		return staValue{kind: a.kind, sql: "(- " + a.sql + ")"}, true, err
	}
	a, b, err := c.both(e.args)
	if err != nil {
		return a, true, err
	}
	timed := func(v staValue) bool { return v.kind == "time" || v.kind == "date" || v.kind == "interval" }
	sign := map[string]string{"add": " + ", "sub": " - "}[e.op]
	switch {
	case sign == "" && a.kind == "duration", e.op == "mul" && b.kind == "duration":
		if b.kind == "duration" {
			a, b = b, a
		}
		n, err := b.as("number")
		if err != nil || b.kind == "duration" {
			return refuse(a, b)
		}
		if e.op == "div" {
			return staValue{kind: "duration", sql: "(" + a.sql + " / NULLIF(CAST(" + n + " AS float8), 0))"}, true, nil
		}
		return staValue{kind: "duration", sql: "(" + a.sql + " * CAST(" + n + " AS float8))"}, true, nil
	case sign == "":
	case a.kind == "duration" && b.kind == "duration":
		return staValue{kind: "duration", sql: "(" + a.sql + sign + b.sql + ")"}, true, nil
	case b.kind == "duration" && a.kind == "date":
		return staValue{kind: "date", sql: "CAST(" + a.sql + sign + b.sql + " AS date)"}, true, nil
	case b.kind == "duration", a.kind == "duration" && e.op == "add":
		if a.kind == "duration" {
			a, b = b, a
		}
		if a.kind == "interval" {
			return refuse(a, b)
		}
		t, err := a.as("time")
		return staValue{kind: "time", sql: "(" + t + sign + b.sql + ")"}, true, err
	case e.op == "sub" && (timed(a) || timed(b)):
		t, err := a.as("time")
		if err != nil {
			return refuse(a, b)
		}
		u, err := b.as("time")
		if err != nil {
			return refuse(a, b)
		}
		return staValue{kind: "duration", sql: "(" + t + " - " + u + ")"}, true, nil
	}
	x, err := a.as("number")
	if err != nil {
		return refuse(a, b)
	}
	y, err := b.as("number")
	if err != nil {
		return refuse(a, b)
	}
	if sign == "" {
		return staValue{kind: "number", sql: staFill(staCalls[e.op].form, []string{x, y})}, true, nil
	}
	return staValue{kind: "number", sql: "(" + x + sign + y + ")"}, true, nil
}

var staOffset = regexp.MustCompile(`^([+-])(\d{1,2})(?::?([0-5]\d))?$`)

// dated writes a function over a date or a time, in the zone the second argument
// names, or in that the service writes its times in.
func (c *staCompiler) dated(e staExpr) (staValue, error) {
	v, err := c.expression(e.args[0])
	if err != nil {
		return v, err
	}
	var local, t string
	switch {
	case len(e.args) == 1 && v.kind == "date":
		local = "CAST(" + v.sql + " AS timestamp)"
	case len(e.args) == 1 && v.kind == "timeofday":
		local = "(date '2000-01-01' + " + v.sql + ")"
	default:
		if t, err = v.as("time"); err != nil {
			return v, err
		}
		local = "CAST(" + t + " AS timestamp)"
		if len(e.args) == 2 {
			if local, err = c.zoned(t, e.args[1]); err != nil {
				return v, err
			}
		}
	}
	number := func(x string) staValue { return staValue{kind: "number", sql: "CAST(" + x + " AS numeric)"} }
	switch e.op {
	case "date":
		return staValue{kind: "date", sql: "CAST(" + local + " AS date)"}, nil
	case "time":
		return staValue{kind: "timeofday", sql: "CAST(" + local + " AS time)"}, nil
	case "second":
		return number("floor(extract(second FROM " + local + "))"), nil
	case "fractionalseconds":
		return number("extract(second FROM " + local + ") - floor(extract(second FROM " + local + "))"), nil
	case "totaloffsetminutes":
		if t == "" {
			return v, staRefuse("a %s has no offset", v.kind)
		}
		return number("extract(epoch FROM " + local + " - (" + t + " AT TIME ZONE 'UTC')) / 60"), nil
	}
	return number("extract(" + e.op + " FROM " + local + ")"), nil
}

// zoned is the local time of an instant in a zone, an offset from UTC or a name.
// PostgreSQL reads an offset in a text with the sign of POSIX, west of Greenwich,
// so it is stated as an interval, whose sign is that of ISO 8601.
func (c *staCompiler) zoned(t string, e staExpr) (string, error) {
	at := func(zone string) string { return "(" + t + " AT TIME ZONE " + zone + ")" }
	if e.op == "string" {
		if m := staOffset.FindStringSubmatch(e.value); m != nil {
			hours, _ := strconv.Atoi(m[2])
			minutes, _ := strconv.Atoi(m[3])
			if hours > 14 {
				return "", staRefuse("%s is no offset from UTC", e.value)
			}
			return at("interval '" + m[1] + itoa(hours*60+minutes) + " minutes'"), nil
		}
		if !regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_+/-]*$`).MatchString(e.value) {
			return "", staRefuse("%q is no time zone", e.value)
		}
		v, err := c.constant("time zone", e.value, "(now() AT TIME ZONE CAST($ AS text))")
		if err != nil {
			return "", err
		}
		return at(strings.TrimSuffix(strings.TrimPrefix(v.sql, "(now() AT TIME ZONE "), ")")), nil
	}
	z, err := c.as(e, "string")
	if err != nil {
		return "", err
	}
	return "(CASE WHEN " + z + ` ~ '^[+-](0?[0-9]|1[0-4]):[0-5][0-9]$' THEN ` + at("CAST("+z+" AS interval)") + " WHEN " + z +
		` ~ '^[+-](0?[0-9]|1[0-4])$' THEN ` + at("CAST("+z+" || ':00' AS interval)") + " WHEN " + z +
		" IN (SELECT name FROM pg_timezone_names) THEN " + at(z) + " END)", nil
}

// cast writes the function cast: a text is read as a value of the type, null when
// it states none, and the text of a value is that the service writes.
func (c *staCompiler) cast(e staExpr) (staValue, error) {
	kind, ok := staCasts[e.args[1].value]
	if !ok {
		return staValue{}, staRefuse("cast to %s is not one of those the service answers", e.args[1].value)
	}
	whole := kind == "integer"
	if whole {
		kind = "number"
	}
	v, err := c.expression(e.args[0])
	if err != nil {
		return v, err
	}
	var x string
	switch {
	case v.kind == "string" && kind != "string":
		x = staReadAs(kind, v.sql)
	case v.kind == "json" && kind == "string":
		x = "(" + v.whole() + " #>> '{}')"
	case v.kind == "json":
		if x, err = v.as(kind); err == nil && (kind == "number" || kind == "bool") {
			x = "coalesce(" + x + ", CASE WHEN jsonb_typeof(" + v.sql + ") = 'string' THEN " + staReadAs(kind, "("+v.sql+" #>> '{}')") + " END)"
		}
	case kind == "string" && (v.kind == "time" || v.kind == "interval"):
		x = staStamp(v.sql)
	case kind == "string" && v.kind != "null":
		x = "CAST(" + v.sql + " AS text)"
	default:
		x, err = v.as(kind)
	}
	if whole {
		x = "trunc(" + x + ")"
	}
	return staValue{kind: kind, sql: x}, err
}

// staKeysOf are the columns that identify an entity of a set, as a relation names
// them after k: a relation joins the entities of two sets that agree on those both
// have.
var staKeysOf = map[string][]string{
	"Things": {"cid", "fid"}, "Locations": {"cid", "fid", "t"}, "HistoricalLocations": {"cid", "fid", "t"},
	"Datastreams": {"cid", "fid", "name"}, "Sensors": {"cid"}, "ObservedProperties": {"cid", "name"},
	"Observations": {"cid", "fid", "name", "t"},
}

func staJoin(set, alias, target, other string) string {
	on := "true"
	for _, k := range staKeysOf[set] {
		if slices.Contains(staKeysOf[target], k) {
			on += " AND " + other + ".k" + k + " = " + alias + ".k" + k
		}
	}
	return on
}

// any writes the function any: some entity a relation leads to meets a condition.
func (c *staCompiler) any(e staExpr) (staValue, error) {
	outer, path := c.scope(e.path)
	if len(path) == 1 && staTwin(outer.set, path[0]) && outer.twin == nil {
		c.vars[e.value] = &staScope{set: path[0], alias: outer.alias, sel: outer.sel, twin: outer}
		defer delete(c.vars, e.value)
		cond, err := c.as(e.args[0], "bool")
		return staValue{kind: "bool", sql: "coalesce(" + cond + ", false)"}, err
	}
	from, name, sel, set := "", outer.set, outer.sel, staSet{}
	for _, hop := range path {
		r, _ := staRelationNamed(name, hop)
		choose := staRelate[name+"/"+hop]
		from, name, set = name, r.target, staSets[r.target]
		switch {
		case choose == nil:
			set = staSet{key: staNoKey, parts: staNone}
		case from == "Locations" && name == "Things" && sel.at == "":
			sel = staThingOf(sel)
		default:
			sel = choose(sel)
		}
	}
	c.made++
	inner := &staScope{set: name, alias: "a" + itoa(c.made), sel: sel}
	c.vars[e.value] = inner
	defer delete(c.vars, e.value)
	cond, err := c.as(e.args[0], "bool")
	if err != nil {
		return staValue{}, err
	}
	rows, _, err := c.q.relation(c.ctx, name, set, sel, inner.paths)
	if err != nil {
		return staValue{}, err
	}
	on := staJoin(from, outer.alias, name, inner.alias)
	if from == "Locations" && name == "Things" {
		// The Thing located at a Location is the one whose last instant it is
		last := staThingOf(sel)
		last.last = true
		ends, _, err := c.q.relation(c.ctx, "HistoricalLocations", staSets["HistoricalLocations"], last, nil)
		if err != nil {
			return staValue{}, err
		}
		on += " AND EXISTS (SELECT 1 FROM (" + ends + ") e WHERE " + staJoin("Locations", outer.alias, "HistoricalLocations", "e") + ")"
	}
	// OFFSET keeps the relation apart, so that a value the condition names several
	// times is computed once for each row
	return staValue{kind: "bool", sql: "EXISTS (SELECT 1 FROM (" + rows + " OFFSET 0) " + inner.alias + " WHERE " + on + " AND " + cond + ")"}, nil
}

// ordered writes an expression of $orderby as the columns that order by it.
func (c *staCompiler) ordered(e staExpr) ([]string, error) {
	v, err := c.expression(e)
	switch {
	case err != nil:
		return nil, err
	case v.kind == "geometry" || v.kind == "geography" || v.kind == "null":
		return nil, staRefuse("$orderby takes no %s", v.kind)
	case v.end != "":
		return []string{v.sql, v.end}, nil
	case v.num != "":
		return []string{v.num, v.sql}, nil
	}
	return []string{v.sql}, nil
}

// staFunctionNames are the functions the service document lists.
func staFunctionNames() []string {
	names := []string{"any"}
	for name := range staFunctions {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}
