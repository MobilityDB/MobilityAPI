// The restriction of the temporal values a $filter reads: a condition on the time
// or the place of an instant restricts its value before its instants are read.
package main

import (
	"regexp"
	"strings"
)

// staWindow is what a filter requires of the instants of a selection, whose
// entities all meet it: times bound their timestamps, and places are the boxes in
// WGS 84 that hold their positions. The filter is evaluated over the instants that
// remain, so a window may hold more than it keeps.
type staWindow struct {
	times  []staBound
	places []staTerm
}

// and is what both windows require, either of which may be nil.
func (w *staWindow) and(v *staWindow) *staWindow {
	if w == nil {
		return v
	}
	if v == nil {
		return w
	}
	return &staWindow{append(append([]staBound{}, w.times...), v.times...), append(append([]staTerm{}, w.places...), v.places...)}
}

// staBound is a timestamp that others compare to as op states: a comparison of
// $filter, or from, which the last instant before it meets too. A sequence that
// excludes its bound states that timestamp and no instant at it, so from reaches
// the second timestamp before it.
type staBound struct {
	op string
	at staTerm
}

// staTerm is a SQL expression that numbers its arguments from one.
type staTerm struct {
	sql  string
	args []any
}

// term is the SQL of a term among the conditions, which take its arguments.
func (w *staWhere) term(t staTerm) string {
	from := len(w.args)
	w.args = append(w.args, t.args...)
	return staShift(t.sql, from)
}

// staIntersecting are the functions true of two geometries that intersect alone.
var staIntersecting = regexp.MustCompile(`^(geo\.intersects|st_(intersects|equals|touches|within|overlaps|crosses|contains))$`)

// window is what a filter over a set requires of its instants: that every
// condition of a conjunction does. A condition of another form requires nothing.
func (c *staCompiler) window(e staExpr, set string) *staWindow {
	w := &staWindow{}
	c.require(w, e, set, nil)
	if w.times == nil && w.places == nil {
		return nil
	}
	return w
}

// require adds to a window what an expression requires. variable is the name an
// enclosing any gives the entities of the set.
func (c *staCompiler) require(w *staWindow, e staExpr, set string, variable []string) {
	attribute := func(x staExpr) []string {
		if x.op != "path" || len(x.path) <= len(variable) || strings.Join(x.path[:len(variable)], "") != strings.Join(variable, "") {
			return nil
		}
		return x.path[len(variable):]
	}
	switch {
	case e.op == "and":
		c.require(w, e.args[0], set, variable)
		c.require(w, e.args[1], set, variable)
	case e.op == "any" && set == "HistoricalLocations" && variable == nil && len(e.path) == 1 && e.path[0] == "Locations":
		c.require(w, e.args[0], "Locations", []string{e.value})
	case len(e.args) != 2:
	case set == "Locations" && staIntersecting.MatchString(e.op):
		for i, x := range e.args {
			if path, y := attribute(x), e.args[1-i]; len(path) == 1 && path[0] == "location" && y.op == "geometry" {
				if v, err := c.expression(y); err == nil {
					// The location a filter reads is rounded to the digits of its GeoJSON
					sql, args := c.q.used("ST_Expand(ST_Envelope(" + v.sql + "), 0.000001)")
					w.places = append(w.places, staTerm{sql, args})
				}
			}
		}
	case (set == "HistoricalLocations" || set == "Observations") && strings.Contains(" eq ne lt le gt ge ", " "+e.op+" "):
		for i, x := range e.args {
			y, op := e.args[1-i], e.op
			if path := attribute(x); len(path) == 0 || !staTimed(path) || !staConstant(y) {
				continue
			}
			v, err := c.expression(y)
			if err != nil || v.kind != "time" {
				continue
			}
			if i == 1 {
				op = map[string]string{"lt": "gt", "le": "ge", "gt": "lt", "ge": "le", "eq": "eq", "ne": "ne"}[op]
			}
			if op != "ne" {
				sql, args := c.q.used(v.sql)
				w.times = append(w.times, staBound{op, staTerm{sql, args}})
			}
		}
	}
}

// staConstant reports whether an expression reads no attribute.
func staConstant(e staExpr) bool {
	if e.op == "path" || e.op == "any" {
		return false
	}
	for _, x := range e.args {
		if !staConstant(x) {
			return false
		}
	}
	return true
}

// staObservedIn is the SQL of a temporal value of a type at the timestamps it
// states in a window, as #staObserved is at all of them, null when there is none.
func staObservedIn(value, typ string, window *staWindow, w *staWhere) string {
	if window == nil {
		return staObserved(value)
	}
	times := "set(timestamps(" + value + "))"
	for _, bound := range window.times {
		from := w.term(bound.at)
		to := from
		switch bound.op {
		case "from":
			from = "coalesce((SELECT t FROM unnest(timestamps(" + value + ")) AS t WHERE t < " + from + " ORDER BY t DESC OFFSET 1 LIMIT 1), " +
				"least(" + from + ", startTimestamp(" + value + ")))"
			to = "greatest(" + from + ", endTimestamp(" + value + "))"
		case "gt", "ge":
			to = "greatest(" + from + ", endTimestamp(" + value + "))"
		case "lt", "le":
			from = "least(" + to + ", startTimestamp(" + value + "))"
		}
		times += " * span(" + from + ", " + to + ", true, true)"
	}
	at := "atTime(" + value + ", " + times + ")"
	if typ != "tgeompoint" {
		return at
	}
	for _, box := range window.places {
		at = "atTime(" + value + ", set(timestamps(atGeometry(transform(" + at + ", 4326), " + w.term(box) + "))))"
	}
	return at
}
