// The choice and the order of the entity sets of the SensorThings service: $filter,
// $orderby and $select=distinct: over the attributes of an entity and of those it leads to.
package main

import (
	"context"
	"fmt"
	"regexp"
	"strings"
)

// staText, staStamp and staDefinition write in SQL what #staThingID, #rfc3339 and
// #staLink write of the same value, so that the database orders by the values an
// entity states.
func staLit(s string) string  { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
func staText(x string) string { return "to_jsonb(NULLIF(CAST(" + x + " AS text), ''))" }

func staStamp(t string) string {
	return "(rtrim(rtrim(to_char(" + t + ", 'YYYY-MM-DD\"T\"HH24:MI:SS.US'), '0'), '.') || to_char(" + t + ", 'TZH:TZM'))"
}

func staKeyStamp(t string) string {
	return "(rtrim(rtrim(to_char(" + t + " AT TIME ZONE 'UTC', 'YYYYMMDD\"T\"HH24MISS.US'), '0'), '.') || 'Z')"
}

func staDefinition(id string) string {
	return "(SELECT " + staLit(staRoot+"ObservedProperties('") + " || string_agg(CASE WHEN c COLLATE \"C\" ~ '^[-A-Za-z0-9_.~$&+=:@]$' THEN c " +
		"ELSE upper(regexp_replace(encode(convert_to(c, 'UTF8'), 'hex'), '(..)', '%\\1', 'g')) END, '' ORDER BY n) || " +
		staLit("')") + " FROM regexp_split_to_table(replace(" + id + ", '''', ''''''), '') WITH ORDINALITY AS u(c, n))"
}

// staPropertiesSQL and staThingNameSQL are the properties and the name of a
// feature, as #staScanFeature and #staThingName answer them.
func staPropertiesSQL(generic bool) string {
	if generic {
		return "coalesce(properties, CAST('{}' AS jsonb))"
	}
	return "jsonb_build_object('mmsi', mmsi, 'name', name)"
}

func staThingNameSQL(c staCollection, generic bool) string {
	name := "(" + staPropertiesSQL(generic) + " -> 'name')"
	return "(CASE WHEN jsonb_typeof(" + name + ") = 'string' AND " + name + " <> '\"\"' THEN " + name +
		" #>> '{}' ELSE " + staLit(c.title+" ") + " || id END)"
}

// staTimed reports whether a path leads to an instant, which orders as one, and
// staKinds the SQL types a path orders by. A result that is a number orders by its
// value after those that are not, since JSON has no infinite number.
func staTimed(path []string) bool {
	return len(path) == 1 && path[0] == "time" || path[0] == "phenomenonTime" &&
		(len(path) == 1 || len(path) == 2 && path[1] == "start")
}

func staKinds(set string, path []string) []string {
	for len(path) > 1 {
		r, ok := staRelationNamed(set, path[0])
		if !ok {
			break
		}
		set, path = r.target, path[1:]
	}
	switch {
	case staTimed(path):
		return []string{"timestamptz"}
	case len(path) == 1 && path[0] == "result":
		return []string{"numeric", "jsonb"}
	}
	return []string{"jsonb"}
}

// staSQL gathers a statement and its arguments out of parts that number their own.
type staSQL struct{ args []any }

var staMark = regexp.MustCompile(`\$[0-9]+`)

func (q *staSQL) arg(v any) string {
	q.args = append(q.args, v)
	return "$" + itoa(len(q.args))
}

func (q *staSQL) rows(p staPart) string {
	from := len(q.args)
	q.args = append(q.args, p.args...)
	return staMark.ReplaceAllStringFunc(p.rows, func(m string) string {
		n := 0
		fmt.Sscanf(m, "$%d", &n)
		return "$" + itoa(from+n)
	})
}

var staStated = regexp.MustCompile(`'(?:[^']|'')*'|\$[0-9]+`)

// used is a statement with the arguments it states alone, numbered anew as #rows
// numbers those of a part: an expression may be known without all its operands.
func (q *staSQL) used(sql string) (string, []any) {
	var args []any
	at := map[string]string{}
	sql = staStated.ReplaceAllStringFunc(sql, func(m string) string {
		if m[0] == '$' && at[m] == "" {
			n := 0
			fmt.Sscanf(m, "$%d", &n)
			args = append(args, q.args[n-1])
			at[m] = "$" + itoa(len(args))
		}
		if m[0] == '$' {
			return at[m]
		}
		return m
	})
	return sql, args
}

// values are the expressions a part orders a path of its own by, null for an
// attribute its entities do not state.
func (q *staSQL) values(p staPart, set string, path []string) (out []string) {
	kinds, x := staKinds(set, path), p.attrs[path[0]]
	if len(kinds) == 2 && x != "" {
		return []string{p.attrs["result#"], "CASE WHEN " + p.attrs["result#"] + " IS NULL THEN " + x + " END"}
	}
	if x == "" || !staTimed(path) && p.attrs[path[0]+"#"] == "time" {
		for _, k := range kinds {
			out = append(out, "CAST(NULL AS "+k+")")
		}
		return out
	}
	if staTimed(path) {
		return []string{x}
	}
	for _, name := range path[1:] {
		x = "(" + x + " -> CAST(" + q.arg(name) + " AS text))"
	}
	return []string{"NULLIF(" + x + ", CAST('null' AS jsonb))"}
}

// relation is the SQL relation of a selection of a set: the part and the
// identifier of each entity, what a related entity is joined by, and in the
// columns v0_0, v0_1, v1_0 what each path orders by.
func (q *staSQL) relation(ctx context.Context, name string, set staSet, sel staSel, paths [][]string) (string, []staPart, error) {
	parts, err := set.parts(ctx, sel)
	if err != nil {
		return "", nil, err
	}
	related := make([]bool, len(paths))
	for i, path := range paths {
		if _, ok := staRelationNamed(name, path[0]); ok && len(path) > 1 {
			related[i] = true
		}
	}
	var each []string
	for n, p := range parts {
		cols := []string{itoa(n) + " AS part", "CAST(" + p.id + " AS text) AS eid"}
		for i, k := range []string{"cid", "fid", "name", "t"} {
			x := "CAST(NULL AS " + []string{"text", "bigint", "text", "timestamptz"}[i] + ")"
			if k == "cid" && p.cid != "" {
				x = staLit(p.cid)
			}
			for _, own := range p.keys {
				if own == k || own == "id" && k == "fid" {
					x = own
				}
			}
			cols = append(cols, x+" AS k"+k)
		}
		for i, path := range paths {
			if !related[i] {
				for j, x := range q.values(p, name, path) {
					cols = append(cols, x+" AS v"+itoa(i)+"_"+itoa(j))
				}
			}
		}
		each = append(each, "SELECT "+strings.Join(cols, ", ")+" FROM ("+q.rows(p)+") r")
	}
	if each == nil {
		cols := "0 AS part, '' AS eid, '' AS kcid, CAST(0 AS bigint) AS kfid, '' AS kname, CAST(NULL AS timestamptz) AS kt"
		for i, path := range paths {
			for j, k := range staKinds(name, path) {
				if !related[i] {
					cols += ", CAST(NULL AS " + k + ") AS v" + itoa(i) + "_" + itoa(j)
				}
			}
		}
		each = []string{"SELECT " + cols + " WHERE false"}
	}
	sql, cols, joins := strings.Join(each, " UNION ALL "), "k.*", ""
	for i, path := range paths {
		if !related[i] {
			continue
		}
		r, _ := staRelationNamed(name, path[0])
		target, choose := staSets[r.target], staRelate[name+"/"+r.name]
		if choose == nil {
			target, choose = staSet{key: staNoKey, parts: staNone}, staSame
		}
		other, _, err := q.relation(ctx, r.target, target, choose(sel), [][]string{path[1:]})
		if err != nil {
			return "", nil, err
		}
		j := "j" + itoa(i)
		joins += " LEFT JOIN (" + other + ") " + j + " ON " + staJoin(name, "k", r.target, j)
		for n := range staKinds(name, path) {
			cols += ", " + j + ".v0_" + itoa(n) + " AS v" + itoa(i) + "_" + itoa(n)
		}
	}
	if joins != "" {
		sql = "SELECT " + cols + " FROM (" + sql + ") k" + joins
	}
	return sql, parts, nil
}

// ordered reports whether the options choose or order the entities otherwise than
// by their keys, so that a page is found by its position rather than by the last
// entity.
func (o staOptions) ordered() bool { return o.order != nil || o.distinct || o.filter != nil }

// sorted is the relation of a selection under $filter, $orderby and distinct, its
// order, and its parts. One entity stands for all those of the same distinct
// values, which are those of the entities the filter keeps.
func (o staOptions) sorted(ctx context.Context, q *staSQL, name string, set staSet, sel staSel) (sql, order string, parts []staPart, err error) {
	own := &staScope{set: name, alias: "f", sel: sel}
	c := &staCompiler{ctx: ctx, q: q, own: own, vars: map[string]*staScope{}}
	cols, cond := "f.*", ""
	var by, chosen []string
	for i, x := range o.order {
		end := " ASC NULLS FIRST"
		if x.desc {
			end = " DESC NULLS LAST"
		}
		each, err := c.ordered(x.expr)
		if err != nil {
			return "", "", nil, err
		}
		for j, v := range each {
			at := "o" + itoa(i) + "_" + itoa(j)
			cols += ", " + v + " AS " + at
			by = append(by, at+end)
		}
	}
	if o.distinct {
		for _, path := range o.paths {
			chosen = append(chosen, own.columns(path)...)
		}
	}
	if o.filter != nil {
		if cond, err = c.as(*o.filter, "bool"); err != nil {
			return "", "", nil, err
		}
		cond = " WHERE " + cond
	}
	sql, parts, err = q.relation(ctx, name, set, sel, own.paths)
	const keys = "part, kcid, kfid, kname, kt"
	if o.distinct {
		on := strings.Join(chosen, ", ")
		cols = "DISTINCT ON (" + on + ") " + cols
		cond += " ORDER BY " + on + ", " + keys
	}
	return "SELECT " + cols + " FROM (" + sql + ") f" + cond, strings.Join(append(by, keys), ", "), parts, err
}

// counted is the number of entities of a selection the filter keeps, or of their
// distinct values.
func (o staOptions) counted(ctx context.Context, name string, set staSet, sel staSel) (n int, err error) {
	if !o.distinct && o.filter == nil {
		return staCount(ctx, set, sel)
	}
	o.order = nil
	q := &staSQL{}
	sql, _, _, err := o.sorted(ctx, q, name, set, sel)
	if err == nil {
		sql, args := q.used(sql)
		err = staFault(staEach(ctx, "SELECT count(*) FROM ("+sql+") o", args, func(rows Rows) error { return rows.Scan(&n) }))
	}
	return n, err
}

// read reads a page of a selection in the order the options ask for. Under
// $filter, $orderby or distinct the database answers which entities the page holds, and
// each part then reads its own.
func (o staOptions) read(ctx context.Context, name string, set staSet, sel staSel, page staPage, emit staEmit) error {
	if !o.ordered() {
		return staReadPage(ctx, set, sel, page, emit)
	}
	q := &staSQL{}
	sql, order, parts, err := o.sorted(ctx, q, name, set, sel)
	if err != nil {
		return err
	}
	var ids []string
	chosen := make([][]staSel, len(parts))
	sql, args := q.used(sql)
	err = staEach(ctx, "SELECT part, eid FROM ("+sql+") o ORDER BY "+order+" LIMIT "+itoa(page.limit)+" OFFSET "+itoa(page.skip), args,
		func(rows Rows) error {
			var part int
			var id string
			if err := rows.Scan(&part, &id); err != nil {
				return err
			}
			key, ok := set.key(id)
			if !ok {
				return fmt.Errorf("%s has no entity %q", name, id)
			}
			ids, chosen[part] = append(ids, id), append(chosen[part], key)
			return nil
		})
	if err != nil {
		return staFault(err)
	}
	held := map[string]staEntity{}
	for i, p := range parts {
		if chosen[i] == nil {
			continue
		}
		sql, args := p.among(chosen[i])
		err := staEach(ctx, sql, args, func(rows Rows) error {
			e, err := p.scan(rows)
			if err == nil && e != nil {
				id, _ := e.attribute("id").(string)
				held[id] = e
			}
			return err
		})
		if err != nil {
			return err
		}
	}
	for _, id := range ids {
		if e := held[id]; e != nil {
			if err := emit(e); err != nil {
				return err
			}
		}
	}
	return nil
}

// among is the SQL that reads the rows of a part the keys select. Each key is
// stated alone beside the whole, as #statement states the first.
func (p staPart) among(sels []staSel) (string, []any) {
	w := staWhere{args: append([]any{}, p.args...)}
	var sets []string
	for _, k := range p.keys {
		var v any
		typ := "text"
		switch k {
		case "id", "fid":
			fids := make([]int64, len(sels))
			for i, s := range sels {
				fids[i] = *s.fid
			}
			v, typ = fids, "bigint"
		default:
			texts := make([]string, len(sels))
			for i, s := range sels {
				switch k {
				case "cid":
					texts[i] = s.cid
				case "name":
					texts[i] = *s.name
				case "t":
					texts[i] = s.at
				}
			}
			v = texts
		}
		w.args = append(w.args, v)
		set := "CAST($" + itoa(len(w.args)) + " AS " + typ + "[])"
		if k == "t" {
			set = "CAST(" + set + " AS timestamptz[])"
		} else {
			w.conds = append(w.conds, k+" = ANY("+set+")")
		}
		sets = append(sets, set)
	}
	w.conds = append(w.conds, "("+strings.Join(p.keys, ", ")+") IN (SELECT * FROM unnest("+strings.Join(sets, ", ")+"))")
	return "SELECT " + p.project + " FROM (SELECT * FROM (" + p.rows + ") k" + w.String() + ") r", w.args
}
