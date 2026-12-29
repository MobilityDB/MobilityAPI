// The system query options of the SensorThings service (OGC 23-019, clause 9.9.3):
// their text read into what they ask for, each name held to the data model, as
// #parseCoverageRequest reads the parameters of a coverage request.
package main

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

// staOptions are the query options of an entity set or of an entity, in the
// order the request states them, as #coverageRequest holds those of a coverage.
type staOptions struct {
	paths     [][]string // $select, each a path from an attribute, or a relation
	distinct  bool
	expand    []staExpand
	order     []staOrder
	top, skip *int
	count     bool
	metadata  string   // the metadata parameter of $format, "" when not stated
	token     string   // $skiptoken, which only a nextLink carries
	stated    []string // the options as the request states them, for a nextLink
}

// staExpand is a relation represented inline, with the options that apply to it.
type staExpand struct {
	relation staRelation
	options  staOptions
}

// staOrder is one expression of $orderby: a path to an attribute, which may lead
// over relations to one entity.
type staOrder struct {
	path []string
	desc bool
}

// errStaUnserved is a query option of the standard this service does not serve,
// a refusal of its own kind as #errStaNothing is.
type errStaUnserved string

func (e errStaUnserved) Error() string {
	return "the query option " + string(e) + " is not implemented"
}

// staSplitOutside splits text at a separator outside parentheses and outside a
// string in single quotes. #staSplit does so for the slashes of a path, which
// holds no nested list.
func staSplitOutside(text string, sep byte) ([]string, error) {
	var out []string
	depth, start, quoted := 0, 0, false
	for i := 0; i < len(text); i++ {
		switch c := text[i]; {
		case c == '\'':
			quoted = !quoted
		case quoted:
		case c == '(':
			depth++
		case c == ')':
			if depth--; depth < 0 {
				return nil, fmt.Errorf("a parenthesis closes none in %q", text)
			}
		case c == sep && depth == 0:
			out = append(out, text[start:i])
			start = i + 1
		}
	}
	if depth != 0 || quoted {
		return nil, fmt.Errorf("a parenthesis or a quote is left open in %q", text)
	}
	return append(out, text[start:]), nil
}

// staQuery reads the query options of a request on an entity set. The query is
// split here, since net/url drops a pair that holds a semicolon, which separates
// the options of an expansion.
func staQuery(set, raw string) (staOptions, error) {
	var pairs []string
	for _, pair := range strings.Split(raw, "&") {
		text, err := url.QueryUnescape(pair)
		if err != nil {
			return staOptions{}, err
		}
		if strings.HasPrefix(text, "$") {
			pairs = append(pairs, text)
		}
	}
	return staReadOptions(set, pairs, false)
}

// staReadOptions reads options written name=value, those of an expansion when
// nested, where $format and $skiptoken have no place.
func staReadOptions(set string, pairs []string, nested bool) (o staOptions, err error) {
	o.stated = pairs
	seen := map[string]bool{}
	for _, pair := range pairs {
		name, value, _ := strings.Cut(strings.TrimSpace(pair), "=")
		if seen[name] {
			return o, fmt.Errorf("the query option %s is stated twice", name)
		}
		seen[name] = true
		switch {
		case name == "$select":
			err = o.readSelect(set, value)
		case name == "$expand":
			err = o.readExpand(set, value)
		case name == "$orderby":
			err = o.readOrder(set, value)
		case name == "$top":
			o.top, err = staNumber(name, value)
		case name == "$skip":
			o.skip, err = staNumber(name, value)
		case name == "$count":
			if value != "true" && value != "false" {
				err = fmt.Errorf("$count is true or false, not %q", value)
			}
			o.count = value == "true"
		case name == "$format" && !nested:
			err = o.readFormat(value)
		case name == "$skiptoken" && !nested:
			o.token = value
		case name == "$filter":
			err = errStaUnserved(name)
		default:
			err = fmt.Errorf("no such query option here: %s", name)
		}
		if err != nil {
			return o, err
		}
	}
	// Clause 9.9.3.4: distinct values are ordered by the exact fields selected
	selected := map[string]bool{}
	for _, p := range o.paths {
		selected[strings.Join(p, "/")] = true
	}
	for _, by := range o.order {
		if p := strings.Join(by.path, "/"); o.distinct && !selected[p] {
			return o, fmt.Errorf("$orderby of distinct values names %s, which is not selected", p)
		}
	}
	return o, nil
}

// applies checks that the options have a place on what a path addresses: those of
// an entity set on a set alone, and of a value or a reference only its format.
func (o staOptions) applies(set, part bool) error {
	switch {
	case !set && (o.order != nil || o.top != nil || o.skip != nil || o.count || o.distinct || o.token != ""):
		return fmt.Errorf("$orderby, $top, $skip, $count and $select=distinct: apply to an entity set")
	case part && (o.paths != nil || o.expand != nil):
		return fmt.Errorf("$select and $expand apply to entities")
	case o.distinct && o.expand != nil:
		return fmt.Errorf("$expand applies to entities, which distinct values are not")
	}
	for _, e := range o.expand {
		if err := e.options.applies(e.relation.many, false); err != nil {
			return err
		}
	}
	return nil
}

// staNumber reads the non-negative integer of $top or $skip.
func staNumber(name, value string) (*int, error) {
	n, err := strconv.ParseUint(value, 10, 31)
	if err != nil {
		return nil, fmt.Errorf("%s is a non-negative integer, not %q", name, value)
	}
	i := int(n)
	return &i, nil
}

// readFormat reads $format: JSON, the one format of the standard, by its media
// type or its alias, with the metadata it carries.
func (o *staOptions) readFormat(value string) error {
	format, parameter, stated := strings.Cut(value, ";")
	if format != "json" && format != "application/json" {
		return fmt.Errorf("$format is application/json, not %q", format)
	}
	if !stated {
		return nil
	}
	level, ok := strings.CutPrefix(parameter, "metadata=")
	if !ok || level != "full" && level != "minimal" && level != "none" {
		return fmt.Errorf("$format takes metadata=full, minimal or none, not %q", parameter)
	}
	o.metadata = level
	return nil
}

// readSelect reads $select: attributes, paths into the JSON of one, and relations.
func (o *staOptions) readSelect(set, value string) error {
	value, o.distinct = strings.CutPrefix(value, "distinct:")
	for _, clause := range strings.Split(value, ",") {
		path := strings.Split(strings.TrimSpace(clause), "/")
		_, isRelation := staRelationNamed(set, path[0])
		if !isRelation || len(path) > 1 || o.distinct {
			if err := staAttributePath(set, path); err != nil {
				return fmt.Errorf("$select: %w", err)
			}
		}
		o.paths = append(o.paths, path)
	}
	return nil
}

// readExpand reads $expand: relations, each with its options in parentheses.
func (o *staOptions) readExpand(set, value string) error {
	items, err := staSplitOutside(value, ',')
	if err != nil {
		return fmt.Errorf("$expand: %w", err)
	}
	seen := map[string]bool{}
	for _, item := range items {
		name, inner, has := strings.Cut(strings.TrimSpace(item), "(")
		relation, ok := staRelationNamed(set, name)
		if !ok {
			return fmt.Errorf("$expand: %s has no relation %q", set, name)
		}
		if seen[name] {
			return fmt.Errorf("$expand: %s is stated twice", name)
		}
		seen[name] = true
		e := staExpand{relation: relation}
		if has {
			inner, ok := strings.CutSuffix(inner, ")")
			if !ok {
				return fmt.Errorf("$expand: text follows the options of %s", name)
			}
			pairs, err := staSplitOutside(inner, ';')
			if err != nil {
				return fmt.Errorf("$expand: %w", err)
			}
			if e.options, err = staReadOptions(relation.target, pairs, true); err != nil {
				return err
			}
		}
		o.expand = append(o.expand, e)
	}
	return nil
}

// readOrder reads $orderby: paths, each ascending unless it says desc.
func (o *staOptions) readOrder(set, value string) error {
	for _, item := range strings.Split(value, ",") {
		words := strings.Fields(item)
		if len(words) == 0 || len(words) > 2 || len(words) == 2 && words[1] != "asc" && words[1] != "desc" {
			return fmt.Errorf("$orderby takes an attribute and asc or desc, not %q", strings.TrimSpace(item))
		}
		path, at := strings.Split(words[0], "/"), set
		rest := path
		for len(rest) > 1 {
			relation, ok := staRelationNamed(at, rest[0])
			if !ok {
				break
			}
			if relation.many {
				return fmt.Errorf("$orderby: %s leads to several entities", rest[0])
			}
			at, rest = relation.target, rest[1:]
		}
		if err := staAttributePath(at, rest); err != nil {
			return fmt.Errorf("$orderby: %w", err)
		}
		o.order = append(o.order, staOrder{path, len(words) == 2 && words[1] == "desc"})
	}
	return nil
}

// staRelationNamed answers the one of #staRelationsOf a name states.
func staRelationNamed(set, name string) (staRelation, bool) {
	for _, r := range staRelationsOf(set) {
		if r.name == name {
			return r, true
		}
	}
	return staRelation{}, false
}

// staAttributePath checks that a path starts at an attribute of the entity type
// a set holds, looked up as #staReadAttribute does, and goes on only inside one
// that has members.
func staAttributePath(set string, path []string) error {
	for _, p := range path {
		if p == "" {
			return fmt.Errorf("an empty name in %q", strings.Join(path, "/"))
		}
	}
	for _, e := range staModel {
		for _, a := range e.attributes {
			if e.set != set || a.name != path[0] {
				continue
			}
			if t := staEdmType(a); len(path) > 1 && (t == "Edm.String" || t == "Edm.DateTimeOffset") {
				return fmt.Errorf("%s has no member %s", path[0], strings.Join(path[1:], "/"))
			}
			return nil
		}
	}
	return fmt.Errorf("%s has no attribute %q", set, path[0])
}
