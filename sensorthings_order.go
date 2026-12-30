// The choice and the order of the entity sets of the SensorThings service: $filter,
// $orderby and $select=distinct: over the attributes of an entity and of those it leads to.
package main

import (
	"cmp"
	"context"
	"fmt"
	"regexp"
	"slices"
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

// staPeriodic reports whether a path of a set leads to a period, or to the start
// or the end of one: the time of a Datastream is that of all its Observations.
func staPeriodic(set string, path []string) bool {
	return set == "Datastreams" && path[0] == "phenomenonTime" &&
		(len(path) == 1 || len(path) == 2 && (path[1] == "start" || path[1] == "end"))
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
	case staPeriodic(set, path):
		// A period orders by its start and then by its end
		return []string{"timestamptz", "timestamptz"}[len(path)-1:]
	case staTimed(path):
		return []string{"timestamptz"}
	case len(path) == 1 && path[0] == "result":
		return []string{"numeric", "jsonb"}
	}
	return []string{"jsonb"}
}

// staSQL gathers a statement and its arguments out of parts that number their own.
// whole asks #relation for the columns each entity is read from too, which it
// answers after the lead ones when the entities come from one part.
type staSQL struct {
	args  []any
	whole bool
	lead  int
}

// staTail are rows whose first lead columns are not read.
type staTail struct {
	Rows
	lead int
}

func (r staTail) Scan(dest ...any) error {
	all := make([]any, r.lead, r.lead+len(dest))
	for i := range all {
		all[i] = new(any)
	}
	return r.Rows.Scan(append(all, dest...)...)
}

var staMark = regexp.MustCompile(`\$[0-9]+`)

func (q *staSQL) arg(v any) string {
	q.args = append(q.args, v)
	return "$" + itoa(len(q.args))
}

func (q *staSQL) rows(p staPart) string {
	from := len(q.args)
	q.args = append(q.args, p.args...)
	return staShift(p.rows, from)
}

// staShift numbers the arguments of a statement after the first from ones.
func staShift(sql string, from int) string {
	return staMark.ReplaceAllStringFunc(sql, func(m string) string {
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
	if x != "" && staPeriodic(set, path) {
		if len(path) == 2 {
			return []string{p.attrs[path[0]+"/"+path[1]]}
		}
		return []string{p.attrs[path[0]+"/start"], p.attrs[path[0]+"/end"]}
	}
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

// staTwin reports whether the entities a relation of a set leads to are the rows
// of the set themselves: a HistoricalLocation and its Location are one instant.
func staTwin(set, relation string) bool {
	return set == "HistoricalLocations" && relation == "Locations" || set == "Locations" && relation == "HistoricalLocations"
}

// relation is the SQL relation of a selection of a set: the part and the
// identifier of each entity, what a related entity is joined by, and in the
// columns v0_0, v0_1, v1_0 what each path orders by.
func (q *staSQL) relation(ctx context.Context, name string, set staSet, sel staSel, paths [][]string) (string, []staPart, error) {
	parts, err := set.parts(ctx, sel)
	if err != nil {
		return "", nil, err
	}
	whole := q.whole && len(parts) == 1
	q.whole = false
	related := make([]bool, len(paths))
	for i, path := range paths {
		if _, ok := staRelationNamed(name, path[0]); ok && len(path) > 1 {
			related[i] = true
		}
	}
	twins := map[string][]staPart{}
	for i, path := range paths {
		if related[i] && staTwin(name, path[0]) {
			related[i] = false
			if twins[path[0]], err = staSets[path[0]].parts(ctx, sel); err != nil {
				return "", nil, err
			}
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
				of, set, path := p, name, path
				if twin := twins[path[0]]; twin != nil {
					of, set, path = twin[n], path[0], path[1:]
				}
				for j, x := range q.values(of, set, path) {
					cols = append(cols, x+" AS v"+itoa(i)+"_"+itoa(j))
				}
			}
		}
		from, chosen := "("+q.rows(p)+") r", strings.Join(cols, ", ")
		if whole {
			q.lead = len(cols)
			from += " CROSS JOIN LATERAL (SELECT " + chosen + ") l CROSS JOIN LATERAL (SELECT " + p.project + ") p"
			chosen = "l.*, p.*"
		}
		each = append(each, "SELECT "+chosen+" FROM "+from)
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
	// The relations a condition reads are compiled first, for their conditions alone
	whole := q.whole
	q.whole = false
	own := &staScope{set: name, alias: "f", sel: sel}
	c := &staCompiler{ctx: ctx, q: q, own: own, vars: map[string]*staScope{}}
	if o.filter != nil {
		sel.window = sel.window.and(c.window(*o.filter, name))
		own.sel = sel
	}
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
	// An order or distinct adds columns after those of the entities, a relation
	// joins others to them, and a location is written for the rows of a page alone
	q.whole = whole && o.order == nil && !o.distinct && !slices.ContainsFunc(own.paths, func(path []string) bool {
		_, related := staRelationNamed(name, path[0])
		return related || path[len(path)-1] == "location"
	})
	sql, parts, err = q.relation(ctx, name, set, sel, own.paths)
	const keys = "part, kcid, kfid, kname, kt"
	if o.distinct {
		on := strings.Join(chosen, ", ")
		cols = "DISTINCT ON (" + on + ") " + cols
		cond += " ORDER BY " + on + ", " + keys
	}
	for _, path := range own.paths {
		if path[len(path)-1] == "location" {
			// OFFSET keeps the relation apart, so that a location is written once for
			// each row, however often a condition names it
			sql += " OFFSET 0"
			break
		}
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
// each part then reads its own, unless the one statement answers them (#staSQL).
func (o staOptions) read(ctx context.Context, name string, set staSet, sel staSel, page staPage, emit staEmit) error {
	if !o.ordered() {
		return staReadPage(ctx, set, sel, page, emit)
	}
	q := &staSQL{whole: true}
	sql, order, parts, err := o.sorted(ctx, q, name, set, sel)
	if err != nil {
		return err
	}
	var ids []string
	chosen := make([][]staSel, len(parts))
	sql, args := q.used(sql)
	from := " FROM (" + sql + ") o ORDER BY " + order + " LIMIT " + itoa(page.limit) + " OFFSET " + itoa(page.skip)
	if q.lead > 0 {
		var page []staEntity
		err := staEach(ctx, "SELECT *"+from, args, func(rows Rows) error {
			e, err := parts[0].scan(staTail{rows, q.lead})
			if err == nil && e != nil {
				page = append(page, e)
			}
			return err
		})
		if err != nil {
			return staFault(err)
		}
		for _, e := range page {
			if err := emit(e); err != nil {
				return err
			}
		}
		return nil
	}
	err = staEach(ctx, "SELECT part, eid"+from, args,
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

// staDistinct are the values of a list, each once.
func staDistinct[T cmp.Ordered](list []T) []T {
	list = slices.Clone(list)
	slices.Sort(list)
	return slices.Compact(list)
}

// among is the SQL that reads the rows of a part the keys select. Each key is
// stated alone beside the whole, as #statement states the first, by its distinct
// values, since the planner weighs every value of a list.
func (p staPart) among(sels []staSel) (string, []any) {
	w := staWhere{args: append([]any{}, p.args...)}
	var sets []string
	for _, k := range p.keys {
		var v, distinct any
		typ := "text"
		switch k {
		case "id", "fid":
			fids := make([]int64, len(sels))
			for i, s := range sels {
				fids[i] = *s.fid
			}
			v, distinct, typ = fids, staDistinct(fids), "bigint"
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
			v, distinct = texts, staDistinct(texts)
		}
		w.args = append(w.args, v)
		set := "CAST($" + itoa(len(w.args)) + " AS " + typ + "[])"
		if k == "t" {
			set = "CAST(" + set + " AS timestamptz[])"
		} else {
			w.args = append(w.args, distinct)
			w.conds = append(w.conds, k+" = ANY(CAST($"+itoa(len(w.args))+" AS "+typ+"[]))")
		}
		sets = append(sets, set)
	}
	w.conds = append(w.conds, "("+strings.Join(p.keys, ", ")+") IN (SELECT * FROM unnest("+strings.Join(sets, ", ")+"))")
	return "SELECT " + p.project + " FROM (SELECT * FROM (" + p.rows + ") k" + w.String() + ") r", w.args
}
