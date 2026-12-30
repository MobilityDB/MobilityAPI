// The notifications of the SensorThings service (OGC 23-019, clause 11.4). A write
// of the Moving Features API states no SensorThings entity, so what it creates,
// updates and deletes is the difference between the entities #staSets reads before
// it and after it, among those it may concern.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
)

// staAddress follows a resource path as #staResolve does, without reading the
// store: what it selects may not exist yet.
func staAddress(path []string) (t staTarget, err error) {
	if len(path) == 0 {
		return t, errStaNothing("no entity set")
	}
	name, key := staKeyed(path[0])
	source, ok := staSets[name]
	if !ok {
		return t, errStaNothing("no such entity set: " + path[0])
	}
	t = staTarget{set: name, source: source, many: true, rest: path[1:]}
	for segment := path[0]; ; {
		if key != nil {
			own, ok := staSets[t.set].key(*key)
			both, meet := staMeet(own, t.sel)
			if !ok || !meet {
				return t, errStaNothing("no such entity: " + segment)
			}
			t.sel, t.many = both, false
		}
		if t.many || len(t.rest) == 0 {
			break
		}
		name, key = staKeyed(t.rest[0])
		relation, ok := staRelationNamed(t.set, name)
		if !ok {
			break
		}
		if key != nil && !relation.many {
			return t, errStaNothing("a relation to one entity takes no key: " + t.rest[0])
		}
		segment, t.rest = t.rest[0], t.rest[1:]
		related := staRelate[t.set+"/"+relation.name]
		t.set, t.many, t.source = relation.target, relation.many, staSets[relation.target]
		if related == nil {
			t.source, t.sel = staSet{key: staNoKey, parts: staNone}, staSel{}
		} else {
			t.sel = related(t.sel)
		}
	}
	if len(t.rest) == 0 {
		return t, nil
	}
	if t.many || len(t.rest) > 1 {
		return t, errStaNothing("no such resource: " + strings.Join(path, "/"))
	}
	return t, staAttributePath(t.set, t.rest)
}

// staTopic is a topic a client subscribes to: a resource path and its options.
// path is the entity a relation of the path starts from, nil without a relation.
type staTopic struct {
	text   string
	path   []string
	target staTarget
	staOptions
}

// staReadTopic reads a topic: an entity set, an entity or an attribute of one,
// with the options clause 11.4 lists.
func staReadTopic(text string) (t staTopic, err error) {
	if strings.ContainsAny(text, "+#") {
		return t, fmt.Errorf("a topic of the SensorThings API holds no wildcard; a plus sign is written %%2B: %s", text)
	}
	path, query, _ := strings.Cut(text, "?")
	if path, err = url.PathUnescape(strings.TrimPrefix(path, staTopicRoot)); err != nil {
		return t, err
	}
	t.text = text
	segments := staSplit(path)
	if t.target, err = staAddress(segments); err != nil {
		return t, err
	}
	if whole := segments[:len(segments)-len(t.target.rest)]; len(whole) > 1 {
		t.path = whole[:len(whole)-1]
	}
	if t.staOptions, err = staQuery(t.target.set, query); err != nil {
		return t, err
	}
	for _, pair := range t.stated {
		if name, _, _ := strings.Cut(strings.TrimSpace(pair), "="); name != "$select" && name != "$expand" && name != "$filter" {
			return t, fmt.Errorf("a subscription takes $select, $expand and $filter, not %s", name)
		}
	}
	if t.distinct {
		return t, fmt.Errorf("a subscription notifies of entities, which distinct values are not")
	}
	part := len(t.target.rest) > 0
	return t, t.applies(t.target.many && !part, part)
}

// staCheckTopic reports why a topic cannot be subscribed to, its filter included,
// whose types only its SQL states.
func staCheckTopic(ctx context.Context, text string) error {
	t, err := staReadTopic(text)
	if err == nil && t.filter != nil {
		_, _, _, err = t.sorted(ctx, &staSQL{}, t.target.set, t.target.source, t.target.sel)
	}
	return err
}

// staWatch orders the writes that are watched: what one changes is read before and
// after it, so another between the two would be taken for it.
type staWatch struct{ writing sync.Mutex }

// The entity sets a write concerns: those read from the temporal geometry of a
// feature, those read from its temporal properties, or all.
var (
	staOfGeometry   = []string{"Things", "Locations", "HistoricalLocations"}
	staOfProperties = []string{"Datastreams", "ObservedProperties", "Observations"}
	staOfAll        = append(append([]string{"Sensors"}, staOfGeometry...), staOfProperties...)
)

// staWrites are the routes of #routeTable that write the store, and the entity
// sets each concerns. #TestSensorThingsWrites holds them to the routing table.
var staWrites = map[string][]string{
	"POST /collections":                                                {"Sensors"},
	"PUT /collections/{cid}":                                           staOfAll,
	"DELETE /collections/{cid}":                                        staOfAll,
	"POST /collections/{cid}/items":                                    staOfGeometry,
	"PUT /collections/{cid}/items/{fid}":                               staOfGeometry,
	"DELETE /collections/{cid}/items/{fid}":                            staOfAll,
	"POST /collections/{cid}/bulk":                                     staOfGeometry,
	"POST /collections/{cid}/items/{fid}/tgsequence":                   staOfGeometry,
	"DELETE /collections/{cid}/items/{fid}/tgsequence/{tgid}":          staOfGeometry,
	"POST /collections/{cid}/items/{fid}/tproperties":                  staOfProperties,
	"POST /collections/{cid}/items/{fid}/tproperties/{pname}":          staOfProperties,
	"DELETE /collections/{cid}/items/{fid}/tproperties/{pname}":        staOfProperties,
	"DELETE /collections/{cid}/items/{fid}/tproperties/{pname}/{tvid}": staOfProperties,
}

// staWritten is what a write may change: a collection, a feature of it or a
// temporal property of that, as its path names them. The feature a POST of an item
// creates is named by its body, which is read and put back. A write that appends to
// a value changes the instants between the first and the last its body states, as
// merge leaves every other.
func staWritten(route string, r *http.Request) (sel staSel) {
	sel.cid = r.PathValue("cid")
	if fid, ok := staThingKey(sel.cid + ":" + r.PathValue("fid")); ok {
		sel.fid = fid.fid
	}
	if name := r.PathValue("pname"); name != "" {
		sel.name = &name
	}
	stated := func() []byte {
		body, err := io.ReadAll(r.Body)
		r.Body = io.NopCloser(io.MultiReader(bytes.NewReader(body), staFailing{err}))
		return body
	}
	switch route {
	case "POST /collections/{cid}/items/{fid}/tgsequence", "POST /collections/{cid}/items/{fid}/tproperties/{pname}":
		sel.window = staAppended(stated())
	case "POST /collections/{cid}/items":
		body := stated()
		var feature struct {
			ID json.Number `json:"id"`
		}
		if json.Unmarshal(body, &feature) == nil {
			// #postItem stores a feature that names no integer as 0
			fid, _ := feature.ID.Int64()
			sel.fid = &fid
		}
	}
	return sel
}

// staAppended is the window from the first to the last of the datetimes a body of
// MF-JSON states, and the instant before them, after which the values are
// interrupted when the body starts a sequence. It is nil when the body states no
// datetime or one that is not of RFC 3339, whose reading is that of the database.
func staAppended(body []byte) *staWindow {
	var doc any
	if json.Unmarshal(body, &doc) != nil {
		return nil
	}
	var first, last time.Time
	var from, to string
	known := true
	var walk func(v any, dated bool)
	walk = func(v any, dated bool) {
		switch v := v.(type) {
		case map[string]any:
			for name, member := range v {
				walk(member, name == "datetimes")
			}
		case []any:
			for _, member := range v {
				walk(member, dated)
			}
		default:
			if !dated {
				return
			}
			text, _ := v.(string)
			at, err := time.Parse(time.RFC3339, text)
			if err != nil {
				known = false
				return
			}
			if from == "" || at.Before(first) {
				first, from = at, text
			}
			if to == "" || at.After(last) {
				last, to = at, text
			}
		}
	}
	walk(doc, false)
	if !known || from == "" {
		return nil
	}
	return &staWindow{times: []staBound{{"from", staTerm{"CAST($1 AS timestamptz)", []any{from}}},
		{"le", staTerm{"CAST($1 AS timestamptz)", []any{to}}}}}
}

// staFailing is the end of a body whose reading failed, or its end.
type staFailing struct{ err error }

func (f staFailing) Read([]byte) (int, error) {
	if f.err != nil {
		return 0, f.err
	}
	return 0, io.EOF
}

// staConcern is what a write may change among the entities of a set: its selection
// by what identifies one of them. A Sensor is a collection, and an
// ObservedProperty is shared by the features of one.
func staConcern(set string, w staSel) staSel {
	switch set {
	case "Sensors":
		return staSel{cid: w.cid}
	case "ObservedProperties":
		return staSel{cid: w.cid, name: w.name}
	case "Datastreams", "Observations":
		return staSel{cid: w.cid, fid: w.fid, name: w.name, window: w.window}
	}
	return staSel{cid: w.cid, fid: w.fid, window: w.window}
}

// staSeen are entities as they were read: in their order, each with its JSON.
type staSeen struct {
	ids  []string
	held map[string]staEntity
	text map[string]string
}

// staState are the entities read at one time, by selection and filter, so that
// topics that ask for the same read them once.
type staState map[string]staSeen

func (s staState) read(ctx context.Context, set string, sel staSel, filter *staExpr, text string) (staSeen, error) {
	b, _ := json.Marshal([]any{set, sel.cid, sel.fid, sel.name, sel.at, sel.last, text})
	key := string(b)
	if seen, ok := s[key]; ok {
		return seen, nil
	}
	seen := staSeen{held: map[string]staEntity{}, text: map[string]string{}}
	page := staAll
	if filter != nil {
		page.limit = math.MaxInt32
	}
	err := staOptions{filter: filter}.read(ctx, set, staSets[set], sel, page, func(e staEntity) error {
		id, _ := e.attribute("id").(string)
		b, err := json.Marshal(e)
		seen.ids, seen.held[id], seen.text[id] = append(seen.ids, id), e, string(b)
		return err
	})
	if err == nil {
		s[key] = seen
	}
	return seen, err
}

// staViews are what a topic sees of a write at one time: every entity the write
// may change, those in its window alone when it states one, that the path structure admits, which tells whether an entity exists,
// and those of them the topic selects.
type staViews struct{ all, own staSeen }

func (s staState) views(ctx context.Context, t staTopic, w staSel) (v staViews, err error) {
	own, _ := staMeet(t.target.sel, w)
	all := own
	if all.last {
		// The last instant is a relation of a Thing, which others leave
		all.last = false
		if t.target.set == "Things" {
			all.at = ""
		}
	}
	if v.all, err = s.read(ctx, t.target.set, all, nil, ""); err != nil {
		return v, err
	}
	filter := ""
	for _, pair := range t.stated {
		if t.filter != nil && strings.HasPrefix(strings.TrimSpace(pair), "$filter") {
			filter = pair
		}
	}
	// Where the path leads through an entity there is none of, it selects nothing
	if t.path != nil {
		none := errStaNothing("")
		if _, err = staResolve(ctx, t.path); errors.As(err, &none) {
			return v, nil
		} else if err != nil {
			return v, err
		}
	}
	v.own, err = s.read(ctx, t.target.set, own, t.filter, filter)
	return v, err
}

// staNotice is a notification: the action and the entity, or the attribute, it is
// about.
type staNotice struct {
	action string
	about  staEntity
}

// staNotices are the notifications a topic is due: the entities it selected that
// are gone, then those it selects that are new or changed, in the order of the set.
func staNotices(t staTopic, before, after staViews) (out []staNotice) {
	attribute := func(e staEntity) any {
		if e == nil {
			return nil
		}
		return e.attribute(t.target.rest[0])
	}
	if len(t.target.rest) == 1 {
		for _, id := range append(append([]string(nil), before.own.ids...), after.own.ids...) {
			was, is := attribute(before.all.held[id]), attribute(after.all.held[id])
			a, _ := json.Marshal(was)
			b, _ := json.Marshal(is)
			switch {
			case bytes.Equal(a, b):
				continue
			case is == nil:
				return []staNotice{{"delete", staEntity{{"value", was}}}}
			case was == nil:
				return []staNotice{{"create", staEntity{{"value", is}}}}
			}
			return []staNotice{{"update", staEntity{{"value", is}}}}
		}
		return nil
	}
	for _, id := range before.own.ids {
		// An entity in neither is out of the window of the write, which leaves it
		if before.all.held[id] != nil && after.all.held[id] == nil {
			out = append(out, staNotice{"delete", before.own.held[id]})
		}
	}
	for _, id := range after.own.ids {
		if before.all.held[id] == nil && after.all.held[id] != nil {
			out = append(out, staNotice{"create", after.own.held[id]})
		} else if before.all.text[id] != after.all.text[id] {
			out = append(out, staNotice{"update", after.own.held[id]})
		}
	}
	return out
}

// topics are those the clients subscribe to that a write may concern, each once.
func (b *staMQTT) topics(sets []string, w staSel) (out []staTopic) {
	seen := map[string]bool{}
	for _, cl := range b.server.Clients.GetAll() {
		for text := range cl.State.Subscriptions.GetAll() {
			if seen[text] || !strings.HasPrefix(text, staTopicRoot) {
				continue
			}
			seen[text] = true
			t, err := staReadTopic(text)
			if err != nil {
				continue
			}
			for _, set := range sets {
				if _, meet := staMeet(t.target.sel, staConcern(set, w)); set == t.target.set && meet {
					out = append(out, t)
				}
			}
		}
	}
	return out
}

// staStatus tells the status a handler answers.
type staStatus struct {
	http.ResponseWriter
	code int
}

func (s *staStatus) WriteHeader(code int) {
	s.code = code
	s.ResponseWriter.WriteHeader(code)
}
func (s *staStatus) Unwrap() http.ResponseWriter { return s.ResponseWriter }

// staNotifying is the handler of a route, which notifies the subscribers of what
// it writes. A route that writes nothing is its handler alone.
func staNotifying(route string, handler http.HandlerFunc) http.HandlerFunc {
	sets := staWrites[route]
	if sets == nil {
		return handler
	}
	return func(w http.ResponseWriter, r *http.Request) {
		b := staBroker.Load()
		if b == nil {
			handler(w, r)
			return
		}
		written := staWritten(route, r)
		topics := b.topics(sets, written)
		if len(topics) == 0 {
			handler(w, r)
			return
		}
		b.writing.Lock()
		defer b.writing.Unlock()
		ctx := context.WithoutCancel(r.Context())
		before, err := staSee(ctx, topics, written)
		status := &staStatus{ResponseWriter: w, code: 200}
		handler(status, r)
		if err == nil && status.code < 300 {
			err = b.notify(ctx, topics, written, before)
		}
		if err != nil {
			slog.Error("subscribers not notified", "route", route, "error", err)
		}
	}
}

// staSee reads what each topic sees of a write now.
func staSee(ctx context.Context, topics []staTopic, w staSel) ([]staViews, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	state, out := staState{}, make([]staViews, len(topics))
	for i, t := range topics {
		var err error
		if out[i], err = state.views(ctx, t, staConcern(t.target.set, w)); err != nil {
			return nil, fmt.Errorf("%s: %w", t.text, err)
		}
	}
	return out, nil
}

// notify publishes, on each topic, what a write changed there: a complete
// representation of the entity as the options of the topic ask for it. An entity
// deleted is as it was before, and the relations it expands as they are now.
func (b *staMQTT) notify(ctx context.Context, topics []staTopic, w staSel, before []staViews) error {
	after, err := staSee(ctx, topics, w)
	if err != nil {
		return err
	}
	for i, t := range topics {
		for _, n := range staNotices(t, before[i], after[i]) {
			about := n.about
			if len(t.target.rest) == 0 {
				if about, err = t.expanded(ctx, t.target.set, about); err != nil {
					return fmt.Errorf("%s: %w", t.text, err)
				}
			}
			body, err := json.Marshal(about)
			if err != nil {
				return err
			}
			b.publish(packets.Packet{
				FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 2}, // lowered to that of each subscription
				TopicName:   t.text, Payload: staRelative(body),
				Properties: packets.Properties{ContentType: "application/json;charset=UTF-8",
					User: []packets.UserProperty{{Key: "type", Val: n.action}}},
			})
		}
	}
	return nil
}
