// The expressions of $filter and $orderby of the SensorThings service, clause
// 9.9.3.10, read into a tree.
package main

import (
	"fmt"
	"regexp"
	"strings"
)

// staExpr is an expression: an operator or a function over its arguments, or a
// leaf. op is the name of the operator or function, or the kind of the leaf:
//
//	path      an attribute, by the names that lead to it, from the variable of an
//	          enclosing any when the first of them is one
//	string, number, bool, null, time, date, timeofday, duration, geometry,
//	geography a constant, whose text is value
//	type      the name of a type, the second argument of cast
//	list      the constants in parentheses after in
//	any       the relation path leads to, whose members value names in args[0]
type staExpr struct {
	op    string
	args  []staExpr
	path  []string
	value string
}

// staFunctions are the functions of Table 29 and how many arguments each takes.
var staFunctions = map[string][2]int{
	"contains": {2, 2}, "substringof": {2, 2}, "endswith": {2, 2}, "startswith": {2, 2}, "length": {1, 1},
	"indexof": {2, 2}, "substring": {2, 3}, "tolower": {1, 1}, "toupper": {1, 1}, "trim": {1, 1}, "concat": {2, 2},
	"now": {0, 0}, "interval": {2, 2}, "year": {1, 2}, "month": {1, 2}, "day": {1, 2}, "hour": {1, 2}, "minute": {1, 2},
	"second": {1, 2}, "date": {1, 2}, "time": {1, 2}, "totaloffsetminutes": {1, 2}, "fractionalseconds": {1, 2},
	"round": {1, 1}, "floor": {1, 1}, "ceiling": {1, 1}, "geo.distance": {2, 2}, "geo.length": {1, 1},
	"geo.intersects": {2, 2}, "st_equals": {2, 2}, "st_disjoint": {2, 2}, "st_touches": {2, 2}, "st_within": {2, 2},
	"st_overlaps": {2, 2}, "st_crosses": {2, 2}, "st_intersects": {2, 2}, "st_contains": {2, 2}, "st_relate": {3, 3},
	"cast": {2, 2},
}

// staLevels are the binary operators, those that bind least first, as OData
// Part 2, clause 5.1.1.17 orders them; in binds more than not and all of these.
var staLevels = [][]string{{"or"}, {"and"}, {"eq", "ne"}, {"gt", "ge", "lt", "le"}, {"add", "sub"}, {"mul", "div", "mod"}}

// staDeepest is how deep an expression may nest, which bounds the stack a
// request can take.
const staDeepest = 100

// staTokens are the tokens of an expression, each a kind and its text. A date is
// tried before a number, which it begins as, and a constant that a keyword
// introduces before a name.
var staTokens = []struct {
	kind string
	form *regexp.Regexp
}{
	{"space", regexp.MustCompile(`^\s+`)},
	{"quoted", regexp.MustCompile(`^(?:duration|geometry|geography)?'(?:[^']|'')*'`)},
	{"time", regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})`)},
	{"date", regexp.MustCompile(`^\d{4}-\d{2}-\d{2}`)},
	{"timeofday", regexp.MustCompile(`^\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?`)},
	{"number", regexp.MustCompile(`^-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?`)},
	{"name", regexp.MustCompile(`^[\pL_@][\pL\pN_.@-]*(?:/[\pL\pN_@][\pL\pN_.@-]*)*`)},
	{"mark", regexp.MustCompile(`^[(),:-]`)},
}

type staToken struct{ kind, text string }

func staTokenize(text string) (out []staToken, err error) {
next:
	for text != "" {
		for _, t := range staTokens {
			m := t.form.FindString(text)
			if m == "" {
				continue
			}
			rest := text[len(m):]
			// A constant ends where a name or another constant does not go on
			if t.kind != "space" && t.kind != "mark" && regexp.MustCompile(`^[\pL\pN_.'/]`).MatchString(rest) {
				continue
			}
			if text = rest; t.kind != "space" {
				out = append(out, staToken{t.kind, m})
			}
			continue next
		}
		return nil, fmt.Errorf("no expression begins with %q", text)
	}
	return out, nil
}

// staParser reads the tokens of an expression over the entities of a set. vars
// are the variables of the enclosing any functions and the sets they range over.
type staParser struct {
	set    string
	tokens []staToken
	vars   map[string]string
	depth  int
}

// staParse reads an expression over the entities of a set.
func staParse(set, text string) (staExpr, error) {
	tokens, err := staTokenize(text)
	if err != nil {
		return staExpr{}, err
	}
	p := &staParser{set: set, tokens: tokens, vars: map[string]string{}}
	e, err := p.binary(0)
	if err == nil && len(p.tokens) > 0 {
		err = fmt.Errorf("%q follows the expression", p.tokens[0].text)
	}
	return e, err
}

// take reads the next token when it is this one.
func (p *staParser) take(kind, text string) bool {
	if len(p.tokens) == 0 || p.tokens[0] != (staToken{kind, text}) {
		return false
	}
	p.tokens = p.tokens[1:]
	return true
}

func (p *staParser) need(mark string) error {
	if p.take("mark", mark) {
		return nil
	}
	if len(p.tokens) == 0 {
		return fmt.Errorf("the expression ends where %q is due", mark)
	}
	return fmt.Errorf("%q stands where %q is due", p.tokens[0].text, mark)
}

// binary reads the operators of a level and of those above it, from left to right.
func (p *staParser) binary(level int) (staExpr, error) {
	if level == len(staLevels) {
		return p.unary()
	}
	left, err := p.binary(level + 1)
next:
	for err == nil {
		for _, op := range staLevels[level] {
			if p.take("name", op) {
				var right staExpr
				right, err = p.binary(level + 1)
				left = staExpr{op: op, args: []staExpr{left, right}}
				continue next
			}
		}
		break
	}
	return left, err
}

func (p *staParser) unary() (staExpr, error) {
	if p.depth++; p.depth > staDeepest {
		return staExpr{}, fmt.Errorf("the expression nests deeper than %d", staDeepest)
	}
	defer func() { p.depth-- }()
	for mark, op := range map[string]string{"-": "neg", "not": "not"} {
		if p.take("mark", mark) || p.take("name", mark) {
			e, err := p.unary()
			return staExpr{op: op, args: []staExpr{e}}, err
		}
	}
	left, err := p.primary()
	for err == nil && p.take("name", "in") {
		var right staExpr
		if p.take("mark", "(") {
			right.op = "list"
			right.args, err = p.arguments()
			if err == nil && len(right.args) == 0 {
				err = fmt.Errorf("in is followed by an empty list")
			}
		} else {
			right, err = p.primary()
		}
		left = staExpr{op: "in", args: []staExpr{left, right}}
	}
	return left, err
}

// arguments reads expressions up to the parenthesis that closes them.
func (p *staParser) arguments() (out []staExpr, err error) {
	if p.take("mark", ")") {
		return nil, nil
	}
	for {
		e, err := p.binary(0)
		if err != nil {
			return nil, err
		}
		if out = append(out, e); !p.take("mark", ",") {
			return out, p.need(")")
		}
	}
}

func (p *staParser) primary() (staExpr, error) {
	if p.take("mark", "(") {
		e, err := p.binary(0)
		if err == nil {
			err = p.need(")")
		}
		return e, err
	}
	if len(p.tokens) == 0 {
		return staExpr{}, fmt.Errorf("the expression ends where a value is due")
	}
	t := p.tokens[0]
	p.tokens = p.tokens[1:]
	switch t.kind {
	case "quoted":
		kind, text, _ := strings.Cut(t.text, "'")
		if kind == "" {
			kind = "string"
		}
		return staExpr{op: kind, value: strings.ReplaceAll(strings.TrimSuffix(text, "'"), "''", "'")}, nil
	case "mark":
		return staExpr{}, fmt.Errorf("%q stands where a value is due", t.text)
	case "name":
		return p.named(t.text)
	}
	return staExpr{op: t.kind, value: t.text}, nil
}

// named reads what a name begins: a constant, a function, any or a path.
func (p *staParser) named(name string) (staExpr, error) {
	switch {
	case name == "true" || name == "false":
		return staExpr{op: "bool", value: name}, nil
	case name == "null":
		return staExpr{op: "null"}, nil
	case !p.take("mark", "("):
		path := strings.Split(name, "/")
		_, _, err := p.lead(path, false)
		return staExpr{op: "path", path: path}, err
	}
	if over, ok := strings.CutSuffix(name, "/any"); ok {
		return p.any(strings.Split(over, "/"))
	}
	count, ok := staFunctions[name]
	if !ok {
		return staExpr{}, fmt.Errorf("no such function: %s", name)
	}
	e := staExpr{op: name}
	var err error
	if name == "cast" {
		var x staExpr
		if x, err = p.binary(0); err == nil {
			err = p.need(",")
		}
		if err == nil && (len(p.tokens) == 0 || p.tokens[0].kind != "name") {
			err = fmt.Errorf("cast names no type")
		}
		if err == nil {
			e.args = []staExpr{x, {op: "type", value: p.tokens[0].text}}
			p.tokens = p.tokens[1:]
			err = p.need(")")
		}
		return e, err
	}
	if e.args, err = p.arguments(); err != nil {
		return e, err
	}
	if n := len(e.args); n < count[0] || n > count[1] {
		return e, fmt.Errorf("%s does not take %d arguments", name, n)
	}
	return e, nil
}

// any reads the variable and the condition of an any over a relation.
func (p *staParser) any(path []string) (staExpr, error) {
	set, _, err := p.lead(path, true)
	if err != nil {
		return staExpr{}, err
	}
	if len(p.tokens) == 0 || p.tokens[0].kind != "name" || strings.ContainsAny(p.tokens[0].text, "/.@-") {
		return staExpr{}, fmt.Errorf("any names no variable")
	}
	name := p.tokens[0].text
	p.tokens = p.tokens[1:]
	if _, held := p.vars[name]; held {
		return staExpr{}, fmt.Errorf("the variable %s is stated twice", name)
	}
	if err := p.need(":"); err != nil {
		return staExpr{}, err
	}
	p.vars[name] = set
	defer delete(p.vars, name)
	e, err := p.binary(0)
	if err == nil {
		err = p.need(")")
	}
	return staExpr{op: "any", path: path, value: name, args: []staExpr{e}}, err
}

// lead follows a path to the set it ends in and the attribute there, checking
// that it reads single entities on its way. The path of an any ends in a
// relation that leads to several.
func (p *staParser) lead(path []string, any bool) (set string, attribute []string, err error) {
	set = p.set
	if over, ok := p.vars[path[0]]; ok {
		if set, path = over, path[1:]; len(path) == 0 {
			return "", nil, fmt.Errorf("the variable of any is no value")
		}
	}
	for len(path) > 0 {
		r, ok := staRelationNamed(set, path[0])
		if !ok {
			break
		}
		last := len(path) == 1
		if r.many != (any && last) {
			if r.many {
				return "", nil, fmt.Errorf("%s leads to several entities, whose attributes any reads", r.name)
			}
			return "", nil, fmt.Errorf("%s leads to one entity, over which any does not range", r.name)
		}
		if last && !any {
			return "", nil, fmt.Errorf("%s is a relation, not a value", r.name)
		}
		set, path = r.target, path[1:]
	}
	if any {
		if len(path) > 0 {
			return "", nil, fmt.Errorf("%s has no relation %q", set, path[0])
		}
		return set, nil, nil
	}
	return set, path, staAttributePath(set, path)
}
