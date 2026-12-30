// The abstract tests A.11 to A.16 of OGC 23-019, the MQTT binding, each run as
// Annex A writes it through an MQTT 5 client over a connection, as
// #TestLiveSensorThingsAbstractTests runs those of the reads. A.17, simple create,
// is a write, which the service does not declare. The service is read-only over the
// SensorThings API, so an entity is created, updated and deleted by the writes of
// the Moving Features API.
package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
)

// staClient is an MQTT 5 client of the service, and the messages it received that
// answer no request.
type staClient struct {
	*paho.Client
	mux       *http.ServeMux
	responses string
	answers   chan *paho.Publish
	notices   []*paho.Publish
	asked     int
}

// staConnect starts the broker of the service over the fixture of #atsLiveMux and
// connects a client that asks for its Response Information.
func staConnect(t *testing.T) (c *staClient, done func()) {
	t.Helper()
	mux, closed := atsLiveMux(t)
	b, err := startStaMQTT("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	c = staDial(t, "a/client+1")
	c.mux = mux
	return c, func() {
		c.Disconnect(&paho.Disconnect{})
		b.stop()
		closed()
	}
}

// TestSensorThingsBrokerCloses holds the broker to closing, and to disconnecting its
// clients, while others leave it. The clients leave at any time, so it closes many.
func TestSensorThingsBrokerCloses(t *testing.T) {
	for round := range 300 {
		b, err := startStaMQTT("127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		c := staDial(t, "stays")
		leaving, closed := make(chan struct{}), make(chan struct{})
		for range 4 {
			go func() {
				for {
					select {
					case <-leaving:
						return
					default:
						b.server.Clients.Delete("left")
					}
				}
			}()
		}
		go func() {
			b.stop()
			close(closed)
		}()
		late := time.After(20 * time.Second)
		for _, wait := range []struct {
			what string
			done <-chan struct{}
		}{{"the broker is not closed", closed}, {"its client is not disconnected", c.Done()}} {
			select {
			case <-wait.done:
			case <-late:
				t.Fatalf("round %d: %s", round, wait.what)
			}
		}
		close(leaving)
	}
}

// staDial connects a client, as #startMQTTIngest connects one of MQTT 3.
func staDial(t *testing.T, id string) *staClient {
	t.Helper()
	conn, err := net.Dial("tcp", staBroker.Load().listener.Address())
	if err != nil {
		t.Fatal(err)
	}
	c := &staClient{answers: make(chan *paho.Publish, 1)}
	c.Client = paho.NewClient(paho.ClientConfig{Conn: conn, OnPublishReceived: []func(paho.PublishReceived) (bool, error){
		// The broker writes the messages of a client in their order, so those of a
		// write come before the answer to a request made after it
		func(m paho.PublishReceived) (bool, error) {
			if m.Packet.Topic == c.responses {
				c.answers <- m.Packet
			} else {
				c.notices = append(c.notices, m.Packet)
			}
			return true, nil
		}}})
	ack, err := c.Connect(t.Context(), &paho.Connect{ClientID: id, CleanStart: true, KeepAlive: 30,
		Properties: &paho.ConnectProperties{RequestResponseInfo: true, RequestProblemInfo: true}})
	if err != nil {
		t.Fatal(err)
	}
	if c.responses = ack.Properties.ResponseInfo; c.responses == "" {
		t.Fatal("the broker states no Response Information")
	}
	c.subscribe(t, c.responses)
	return c
}

// try subscribes to topics, and reports whether one is refused.
func (c *staClient) try(ctx context.Context, topics ...string) error {
	s := &paho.Subscribe{}
	for _, topic := range topics {
		s.Subscriptions = append(s.Subscriptions, paho.SubscribeOptions{Topic: topic, QoS: 1})
	}
	_, err := c.Subscribe(ctx, s)
	return err
}

func (c *staClient) subscribe(t *testing.T, topics ...string) {
	t.Helper()
	if err := c.try(t.Context(), topics...); err != nil {
		t.Fatalf("SUBSCRIBE %v: %v", topics, err)
	}
}

// request makes a request of a type on a URL, as #atsDo does over HTTP, and
// answers its status and message.
func (c *staClient) request(t *testing.T, typ, target string) (string, *paho.Publish) {
	t.Helper()
	c.asked++
	mark := itoa(c.asked)
	if _, err := c.Publish(t.Context(), &paho.Publish{Topic: staRequests, QoS: 1, Properties: &paho.PublishProperties{
		ResponseTopic: c.responses, CorrelationData: []byte(mark),
		User: paho.UserProperties{{Key: "url", Value: target}, {Key: "type", Value: typ}}}}); err != nil {
		t.Fatalf("%s %s: %v", typ, target, err)
	}
	select {
	case m := <-c.answers:
		if string(m.Properties.CorrelationData) != mark {
			t.Fatalf("%s %s is answered with the correlation data %q", typ, target, m.Properties.CorrelationData)
		}
		return m.Properties.User.Get("status"), m
	case <-time.After(20 * time.Second):
		t.Fatalf("%s %s is not answered", typ, target)
	}
	return "", nil
}

// staNoted is a notification as #staNotice makes one: its topic, its action and
// its JSON.
type staNoted struct {
	topic, action string
	body          map[string]any
}

// noted answers the notifications received since it was last asked.
func (c *staClient) noted(t *testing.T) (out []staNoted) {
	t.Helper()
	c.request(t, "read", "v2.0/Features")
	for _, m := range c.notices {
		n := staNoted{topic: m.Topic, action: m.Properties.User.Get("type")}
		if err := json.Unmarshal(m.Payload, &n.body); err != nil || m.Properties.ContentType != "application/json;charset=UTF-8" {
			t.Errorf("%s: a notification of the type %q is no JSON: %v", m.Topic, m.Properties.ContentType, err)
		}
		out = append(out, n)
	}
	c.notices = nil
	return out
}

// write makes a request of the Moving Features API that has to succeed, by #atsDo.
func (c *staClient) write(t *testing.T, method, path, body string) {
	t.Helper()
	if rec := atsDo(t, c.mux, method, "/collections"+path, body); rec.Code >= 300 {
		t.Fatalf("%s /collections%s = %d (%s)", method, path, rec.Code, rec.Body)
	}
}

// staPlainly is the URL of a topic over HTTP: its options URL-encoded, as
// #staNextLink writes them.
func staPlainly(topic string) string {
	path, query, some := strings.Cut(topic, "?")
	if !some {
		return "/" + path
	}
	var pairs []string
	for _, pair := range strings.Split(query, "&") {
		name, value, _ := strings.Cut(pair, "=")
		pairs = append(pairs, name+"="+strings.ReplaceAll(url.QueryEscape(value), "+", "%20"))
	}
	return "/" + path + "?" + strings.Join(pairs, "&")
}

// staOverHTTP reads a document over HTTP, as #staGet does, and writes its URLs as
// MQTT does; nil when there is none.
func staOverHTTP(t *testing.T, mux *http.ServeMux, path string) (doc map[string]any) {
	t.Helper()
	rec := atsDo(t, mux, "GET", path, "")
	if rec.Code == 204 || rec.Code == 404 {
		return nil
	}
	if err := json.Unmarshal([]byte(strings.ReplaceAll(rec.Body.String(), `"/v2.0`, `"v2.0`)), &doc); err != nil || rec.Code != 200 {
		t.Fatalf("GET %s = %d (%s)", path, rec.Code, rec.Body)
	}
	return doc
}

const staTrial = "sta_mqtt"

// staTrials are the writes of the tests: each creates, updates or deletes entities,
// by a route of #staWrites, and together they take every one of them but one, the
// POST of a collection of rasters, which holds no entity.
var staTrials = []struct {
	name, method, path, body string
}{
	{"a collection", "POST", "", `{"id":"` + staTrial + `","title":"Trial","crs":4326}`},
	{"a feature", "POST", "/" + staTrial + "/items", `{"type":"Feature","id":1,"properties":{"name":"One","kind":"a"},"temporalGeometry":
		{"type":"MovingPoint","coordinates":[[1,1],[2,3]],"datetimes":["2026-01-01T00:00:00Z","2026-01-01T01:00:00Z"],"interpolation":"Linear"}}`},
	{"another feature", "POST", "/" + staTrial + "/items", `{"type":"Feature","id":2,"properties":{"name":"Two","kind":"b"},"temporalGeometry":
		{"type":"MovingPoint","coordinates":[[5,5]],"datetimes":["2026-01-01T00:00:00Z"],"interpolation":"Linear"}}`},
	{"properties", "POST", "/" + staTrial + "/items/1/tproperties", `[{"name":"speed","type":"TReal","form":"KMH","values":[1,20],
		"datetimes":["2026-01-01T00:00:00Z","2026-01-01T01:00:00Z"],"interpolation":"Linear"},
		{"name":"state","type":"TText","values":["on"],"datetimes":["2026-01-01T00:00:00Z"],"interpolation":"Discrete"}]`},
	{"a shared property", "POST", "/" + staTrial + "/items/2/tproperties", `{"name":"speed","type":"TReal","form":"KMH","values":[7],
		"datetimes":["2026-01-01T00:00:00Z"],"interpolation":"Discrete"}`},
	{"values of another", "POST", "/" + staTrial + "/items/2/tproperties/speed", `{"values":[8,9],
		"datetimes":["2026-01-05T00:00:00Z","2026-01-05T01:00:00Z"],"interpolation":"Linear"}`},
	{"more values", "POST", "/" + staTrial + "/items/1/tproperties/speed", `{"values":[30,4],
		"datetimes":["2026-01-02T00:00:00Z","2026-01-02T01:00:00Z"],"interpolation":"Linear"}`},
	{"values that go on as the last ones", "POST", "/" + staTrial + "/items/1/tproperties/speed", `{"values":[4,-22],
		"datetimes":["2026-01-02T01:00:00Z","2026-01-02T02:00:00Z"],"interpolation":"Linear"}`},
	{"more positions", "POST", "/" + staTrial + "/items/1/tgsequence", `{"type":"MovingPoint","coordinates":[[4,4],[6,7]],
		"datetimes":["2026-01-02T00:00:00Z","2026-01-02T01:00:00Z"],"interpolation":"Linear"}`},
	{"positions deleted", "DELETE", "/" + staTrial + "/items/1/tgsequence/2", ""},
	{"positions before the last one", "POST", "/" + staTrial + "/items/1/tgsequence", `{"type":"MovingPoint","coordinates":[[3,3],[2,1]],
		"datetimes":["2025-12-31T00:00:00Z","2025-12-31T01:00:00Z"],"interpolation":"Linear"}`},
	{"a feature replaced", "PUT", "/" + staTrial + "/items/1", `{"type":"Feature","properties":{"name":"First","kind":"b"},"temporalGeometry":
		{"type":"MovingPoint","coordinates":[[1,1],[2,3],[9,9]],"datetimes":["2026-01-01T00:00:00Z","2026-01-01T01:00:00Z","2026-01-03T00:00:00Z"],"interpolation":"Linear"}}`},
	{"a batch", "POST", "/" + staTrial + "/bulk", `{"type":"FeatureCollection","features":[
		{"type":"Feature","properties":{"id":2,"t":"2026-01-02T00:00:00Z"},"geometry":{"type":"Point","coordinates":[6,6]}},
		{"type":"Feature","properties":{"id":3,"t":"2026-01-02T00:00:00Z"},"geometry":{"type":"Point","coordinates":[7,7]}}]}`},
	{"a value deleted", "DELETE", "/" + staTrial + "/items/1/tproperties/speed/1", ""},
	{"a property deleted", "DELETE", "/" + staTrial + "/items/1/tproperties/state", ""},
	{"the collection renamed", "PUT", "/" + staTrial, `{"title":"Renamed","description":"A trial","crs":4326}`},
	{"a feature deleted", "DELETE", "/" + staTrial + "/items/2", ""},
	{"the collection deleted", "DELETE", "/" + staTrial, ""},
}

// staTopicsHeld are topics of entities: every entity set of #staModel, sets of the
// relations of an entity, and entities.
func staTopicsHeld() (topics []string) {
	for _, e := range staModel {
		topics = append(topics, staTopicRoot+e.set)
	}
	one := staTopicRoot + "Things('" + staTrial + ":1')"
	speed := staTopicRoot + "Datastreams('" + staTrial + ":1:speed')"
	return append(topics, one, staTopicRoot+"Sensors('"+staTrial+"')", one+"/Locations", one+"/HistoricalLocations", one+"/Datastreams", speed, speed+"/Observations",
		speed+"/Thing", speed+"/Sensor", speed+"/ObservedProperties", staTopicRoot+"Sensors('"+staTrial+"')/Datastreams",
		staTopicRoot+"ObservedProperties('"+staTrial+":speed')/Datastreams",
		staTopicRoot+"Observations('"+staTrial+":1:speed:20260101T000000Z')",
		staTopicRoot+"Locations('"+staTrial+":1:20260101T010000Z')/Things")
}

// staEntitiesAt reads what a topic addresses over HTTP, by entity-id, as #staList
// reads a set.
func staEntitiesAt(t *testing.T, mux *http.ServeMux, topic string) map[string]map[string]any {
	t.Helper()
	out := map[string]map[string]any{}
	doc := staOverHTTP(t, mux, staPlainly(topic))
	if doc == nil {
		return out
	}
	list, many := doc["value"].([]any)
	if !many {
		delete(doc, "@context")
		list = []any{doc}
	}
	if doc["@nextLink"] != nil {
		t.Fatalf("%s holds more than a page", topic)
	}
	for _, e := range list {
		e := e.(map[string]any)
		out[e["@id"].(string)] = e
	}
	return out
}

// staDue are the notifications of a write on a topic, by what HTTP reads there
// before and after it, where #staNotices reads the store: one of each entity
// created, deleted or written otherwise. One that enters or leaves a relation is
// neither created nor deleted while the store holds it.
func staDue(topic string, before, after, stored, now map[string]map[string]any) map[string]staNoted {
	due := map[string]staNoted{}
	for id, e := range before {
		if now[id] == nil {
			due[id] = staNoted{topic, "delete", e}
		}
	}
	for id, e := range after {
		if stored[id] == nil {
			due[id] = staNoted{topic, "create", e}
		} else if !reflect.DeepEqual(stored[id], e) {
			due[id] = staNoted{topic, "update", e}
		}
	}
	return due
}

// A.13: for each path that addresses an entity set, an entity or an attribute, a
// subscriber receives the complete representation of what each write creates,
// updates and deletes, and nothing else. The paths are taken as #staEveryPath does.
func TestLiveSensorThingsPubSub(t *testing.T) {
	saved := defaultLimit
	defaultLimit = 10000
	defer func() { defaultLimit = saved }()
	c, done := staConnect(t)
	defer done()
	atsDo(t, c.mux, "DELETE", "/collections/"+staTrial, "")
	defer atsDo(t, c.mux, "DELETE", "/collections/"+staTrial, "")
	topics := staTopicsHeld()
	// An attribute, of the entity that one of those topics leads to
	attributes := []struct{ via, of, name string }{{"Things('" + staTrial + ":1')", "Things('" + staTrial + ":1')", "name"},
		{"Datastreams('" + staTrial + ":1:speed')/Thing", "Things('" + staTrial + ":1')", "properties"},
		{"Sensors('" + staTrial + "')", "Sensors('" + staTrial + "')", "description"}}
	c.subscribe(t, topics...)
	for _, a := range attributes {
		c.subscribe(t, staTopicRoot+a.via+"/"+a.name)
	}

	// The first topics are the entity sets, which hold every entity of the store
	read := func() (held []map[string]map[string]any, values []any, stored map[string]map[string]any) {
		stored = map[string]map[string]any{}
		for i, topic := range topics {
			held = append(held, staEntitiesAt(t, c.mux, topic))
			for id, e := range held[i] {
				stored[id] = e
			}
		}
		for _, a := range attributes {
			values = append(values, stored[staTopicRoot+a.of][a.name])
		}
		return held, values, stored
	}
	actions := map[string]map[string]int{}
	before, was, stored := read()
	for _, w := range staTrials {
		c.write(t, w.method, w.path, w.body)
		after, is, now := read()
		got := map[string]map[string]staNoted{}
		for _, n := range c.noted(t) {
			if got[n.topic] == nil {
				got[n.topic] = map[string]staNoted{}
			}
			id, _ := n.body["@id"].(string)
			if _, twice := got[n.topic][id]; twice {
				t.Errorf("%s: %s is notified twice of %s", w.name, n.topic, id)
			}
			got[n.topic][id] = n
		}
		for i, topic := range topics {
			due := staDue(topic, before[i], after[i], stored, now)
			if len(got[topic])+len(due) > 0 && !reflect.DeepEqual(got[topic], due) {
				t.Errorf("%s: %s is notified of\n%v\nand due\n%v", w.name, topic, got[topic], due)
			}
			for _, n := range due {
				if actions[topic] == nil {
					actions[topic] = map[string]int{}
				}
				actions[topic][n.action]++
			}
		}
		for i, a := range attributes {
			topic, via := staTopicRoot+a.via+"/"+a.name, slices.Index(topics, staTopicRoot+a.via)
			changed := !reflect.DeepEqual(was[i], is[i]) && len(before[via])+len(after[via]) > 0
			want := staNoted{topic, "update", map[string]any{"value": is[i]}}
			if was[i] == nil {
				want.action = "create"
			} else if is[i] == nil {
				want = staNoted{topic, "delete", map[string]any{"value": was[i]}}
			}
			if n, some := got[topic][""]; some != changed || some && !reflect.DeepEqual(n, want) {
				t.Errorf("%s: %s is notified of %v (%v), from %v to %v", w.name, topic, n, some, was[i], is[i])
			}
		}
		before, was, stored = after, is, now
	}
	// What the writes are due is not empty: each set sees entities created and
	// deleted, and those with an attribute a write changes, updated
	for _, e := range staHeld() {
		a := actions[staTopicRoot+e.set]
		updated := e.set == "Things" || e.set == "Locations" || e.set == "Datastreams" || e.set == "Sensors"
		if a["create"] == 0 || a["delete"] == 0 || updated && a["update"] == 0 {
			t.Errorf("the writes of the test make only %v of %s", a, e.set)
		}
	}
}

// A.11: the service document of each request-response binding advertises the MQTT
// binding and its endpoint, which a client connects to, and without a broker
// neither; #staAdvertised does so for HTTP.
func TestLiveSensorThingsMQTTAdvertisement(t *testing.T) {
	c, done := staConnect(t)
	defer done()
	status, m := c.request(t, "read", "v2.0")
	var overMQTT, overHTTP map[string]any
	if err := json.Unmarshal(m.Payload, &overMQTT); err != nil || status != "200" {
		t.Fatalf("the service document over MQTT is %s %v", status, err)
	}
	r, _ := http.NewRequest("GET", "http://127.0.0.1:8088/v2.0", nil)
	rec := &staReply{header: http.Header{}}
	c.mux.ServeHTTP(rec, r)
	json.Unmarshal(rec.body.Bytes(), &overHTTP)
	for name, doc := range map[string]map[string]any{"HTTP": overHTTP, "MQTT": overMQTT} {
		settings := doc["serverSettings"].(map[string]any)
		binding, _ := settings[staBinding].(map[string]any)
		endpoints, _ := binding["endpoints"].([]any)
		if len(endpoints) != 1 || endpoints[0] != "mqtt://"+staBroker.Load().listener.Address() {
			t.Errorf("the service document over %s advertises the endpoints %v", name, binding)
		}
		for _, r := range staMQTTRequirements {
			if !slices.Contains(settings["conformance"].([]any), any(r)) {
				t.Errorf("the service document over %s does not list %s", name, r)
			}
		}
	}
	if !strings.Contains(string(m.Payload), `["http://127.0.0.1:8088/v2.0"]`) {
		t.Errorf("the service document over MQTT does not advertise HTTP: %s", m.Payload)
	}
	running := staBroker.Swap(nil)
	defer staBroker.Store(running)
	if rec := atsDo(t, c.mux, "GET", "/v2.0", ""); strings.Contains(rec.Body.String(), "mqtt") {
		t.Errorf("the service document advertises MQTT without a broker: %s", rec.Body)
	}
}

// A.12: a read over MQTT answers what it answers over HTTP, with the URLs of the
// binding and no metadata unless it is asked for; the other types are refused, as
// #staMethods has it of HTTP.
func TestLiveSensorThingsMQTTRequests(t *testing.T) {
	c, done := staConnect(t)
	defer done()
	var paths []string
	for _, e := range staModel {
		paths = append(paths, e.set, e.set+"?$top=1&$count=true")
	}
	const speed = "Datastreams('conformance:1:speed')"
	paths = append(paths, "$metadata", speed, speed+"/Thing", speed+"/Observations?$filter=result gt 12 and phenomenonTime/start ge 2026-01-01T01:00:00+01:00",
		speed+"?$expand=Observations($top=2;$orderby=result desc;$select=result),Thing", speed+"/name", speed+"/Thing/$ref")
	for _, path := range paths {
		sep := "?"
		if strings.Contains(path, "?") {
			sep = "&"
		}
		const full, none = "$format=application/json;metadata=full", "$format=application/json;metadata=none"
		for asked, same := range map[string]string{path: path + sep + none, path + sep + full: path + sep + full} {
			want := staOverHTTP(t, c.mux, staPlainly("v2.0/"+same))
			var got map[string]any
			status, m := c.request(t, "read", "v2.0/"+asked)
			if err := json.Unmarshal(m.Payload, &got); err != nil || status != "200" || m.Properties.ContentType != "application/json;charset=UTF-8" {
				t.Errorf("read %s = %s %s %v (%.200s)", asked, status, m.Properties.ContentType, err, m.Payload)
			}
			// The next link carries the options as the request states them
			next, some := got["@nextLink"].(string)
			if some != (want["@nextLink"] != nil) {
				t.Errorf("read %s leads to %q, and over HTTP to %v", asked, next, want["@nextLink"])
			}
			delete(want, "@nextLink")
			delete(got, "@nextLink")
			if !reflect.DeepEqual(got, want) {
				t.Errorf("read %s answers over MQTT\n%v\nand over HTTP\n%v", asked, got, want)
			}
			if some {
				if status, m := c.request(t, "read", next); status != "200" {
					t.Errorf("read of the next link %s = %s (%s)", next, status, m.Payload)
				}
			}
		}
	}
	// An order whose text holds a space is kept by the next link
	var page, second staPageDoc
	_, m := c.request(t, "read", "v2.0/Things?$orderby=name desc&$top=1")
	json.Unmarshal(m.Payload, &page)
	_, m = c.request(t, "read", page.Next)
	json.Unmarshal(m.Payload, &second)
	whole := staList(t, c.mux, staRoot+"Things?$orderby=name%20desc")
	if got := staIDs(append(page.Value, second.Value...)); got != staIDs(whole[:2]) {
		t.Errorf("the first pages by name are %s, of %s", got, staIDs(whole))
	}
	if status, m := c.request(t, "read", "v2.0/"+speed+"/name/$value"); status != "200" || string(m.Payload) != "speed" {
		t.Errorf("a raw value is answered %s %s", status, m.Payload)
	}
	for _, r := range []struct{ typ, url, status string }{
		{"read", "v2.0/Things('conformance:99')", "404"}, {"read", "v1.1/Things", "404"}, {"read", "/v2.0/Things", "404"},
		{"read", "v2.0/Things?$filter=name gt", "400"}, {"read", "v2.0/" + speed + "/observedArea", "204"},
		{"create", "v2.0/Things", "405"}, {"delete", "v2.0/Things('conformance:1')", "405"}, {"", "v2.0/Things", "400"},
	} {
		if status, m := c.request(t, r.typ, r.url); status != r.status {
			t.Errorf("%q %s = %s, want %s (%s)", r.typ, r.url, status, r.status, m.Payload)
		}
	}
}

// staWhileWritten subscribes to topics and answers the notifications of each write
// of #staTrials, over the broker of #staConnect.
func staWhileWritten(t *testing.T, topics []string, each func(c *staClient, write string, got []staNoted)) {
	t.Helper()
	c, done := staConnect(t)
	defer done()
	atsDo(t, c.mux, "DELETE", "/collections/"+staTrial, "")
	defer atsDo(t, c.mux, "DELETE", "/collections/"+staTrial, "")
	c.subscribe(t, topics...)
	for _, w := range staTrials {
		c.write(t, w.method, w.path, w.body)
		each(c, w.name, c.noted(t))
	}
}

// A.14: a notification under $select holds the attributes selected alone, for
// each entity set and an entity, as #staSelects has it of a read.
func TestLiveSensorThingsPubSubSelect(t *testing.T) {
	want, seen := map[string][]string{}, map[string]map[string]bool{}
	for set, name := range map[string]string{"Things": "name", "Locations": "location", "HistoricalLocations": "time", "Sensors": "name",
		"ObservedProperties": "definition", "Datastreams": "resultType", "Observations": "result"} {
		topic := staTopicRoot + set + "?$select=id," + name
		want[topic], seen[topic] = []string{"id", name}, map[string]bool{}
	}
	one := staTopicRoot + "Things('" + staTrial + ":1')?$select=properties/kind"
	want[one], seen[one] = []string{"properties"}, map[string]bool{}
	var topics []string
	for topic := range want {
		topics = append(topics, topic)
	}
	staWhileWritten(t, topics, func(_ *staClient, write string, got []staNoted) {
		for _, n := range got {
			seen[n.topic][n.action] = true
			names := append([]string(nil), want[n.topic]...)
			slices.Sort(names)
			if !slices.Equal(staNames(n.body), names) {
				t.Errorf("%s: %s is notified with %v", write, n.topic, n.body)
			}
			if n.topic == one && len(n.body["properties"].(map[string]any)) != 1 {
				t.Errorf("%s: %s is notified with %v", write, n.topic, n.body)
			}
		}
	})
	for topic, actions := range seen {
		if !actions["create"] || !actions["delete"] {
			t.Errorf("%s is notified of %v alone", topic, actions)
		}
	}
}

// A.15: a notification under $expand holds the entities a relation leads to, as
// HTTP reads them after the write; #staExpands reads them there.
func TestLiveSensorThingsPubSubExpand(t *testing.T) {
	topics := []string{staTopicRoot + "Observations?$expand=Datastream($expand=Thing;$select=name)", staTopicRoot + "Things?$expand=Datastreams,Locations",
		staTopicRoot + "Datastreams('" + staTrial + ":1:speed')?$expand=Observations($select=result;$top=1),ObservedProperties",
		staTopicRoot + "Sensors('" + staTrial + "')/Datastreams?$expand=Thing"}
	seen := map[string]bool{}
	staWhileWritten(t, topics, func(c *staClient, write string, got []staNoted) {
		for _, n := range got {
			if n.action == "delete" {
				continue
			}
			seen[n.topic] = true
			_, query, _ := strings.Cut(n.topic, "?")
			want := staOverHTTP(t, c.mux, staPlainly(n.body["@id"].(string)+"?"+query))
			delete(want, "@context")
			if !reflect.DeepEqual(n.body, want) {
				t.Errorf("%s: %s is notified of\n%v\nand HTTP reads\n%v", write, n.topic, n.body, want)
			}
		}
	})
	for _, topic := range topics {
		if !seen[topic] {
			t.Errorf("%s is notified of nothing", topic)
		}
	}
}

// A.16: a notification under $filter is of an entity that matches it, and there is
// one of each that does, as #staFilters has it of a read. The number of each write
// is due by the values #staTrials writes: values that start a sequence interrupt
// those before them, which changes the last Observation of these too, and values
// written to a Datastream change its time, and so the Datastream.
func TestLiveSensorThingsPubSubFilter(t *testing.T) {
	const by = "?$filter="
	counts := map[string]map[string]int{
		staTopicRoot + "Things" + by + "properties/kind eq 'b'": {"another feature": 1, "a feature replaced": 1, "a feature deleted": 1,
			"the collection deleted": 1},
		staTopicRoot + "Observations" + by + "result gt 10": {"properties": 1, "more values": 2, "a value deleted": 1,
			"the collection deleted": 1},
		staTopicRoot + "Observations" + by + "Datastream/Thing/name eq 'Two'": {"a shared property": 1, "values of another": 3, "a feature deleted": 3},
		staTopicRoot + "Datastreams" + by + "phenomenonTime/end ge 2026-01-02T01:00:00Z": {"values of another": 1, "more values": 1,
			"values that go on as the last ones": 1, "a value deleted": 1, "a feature deleted": 1, "the collection deleted": 1},
		staTopicRoot + "Datastreams" + by + "startswith(name,'st')": {"properties": 1, "a property deleted": 1},
		staTopicRoot + "Sensors" + by + "name eq 'Renamed'":         {"the collection renamed": 1, "the collection deleted": 1},
		staTopicRoot + "Things('" + staTrial + ":1')/HistoricalLocations" + by + "time ge 2026-01-02T00:00:00Z": {
			"more positions": 2, "positions deleted": 2, "a feature replaced": 1, "the collection deleted": 1},
	}
	var topics []string
	for topic := range counts {
		topics = append(topics, topic)
	}
	staWhileWritten(t, topics, func(_ *staClient, write string, got []staNoted) {
		number := map[string]int{}
		for _, n := range got {
			number[n.topic]++
		}
		for _, topic := range topics {
			if number[topic] != counts[topic][write] {
				t.Errorf("%s: %s is notified %d times, not %d: %v", write, topic, number[topic], counts[topic][write], got)
			}
		}
	})
}

// A topic that addresses no resource, holds a wildcard, or states an option or a
// filter the service cannot evaluate is refused, and a client reads neither the
// answers to another nor what is not of the service, which #TestMQTTIngestToHub
// reads from a broker of its own.
func TestLiveSensorThingsMQTTRefusals(t *testing.T) {
	c, done := staConnect(t)
	defer done()
	other := staDial(t, "other")
	defer other.Disconnect(&paho.Disconnect{})
	for _, topic := range []string{"v2.0/#", "v2.0/+", "#", "$SYS/broker/uptime", "v2.0/Nothing", "v2.0/Things/name", "v2.0/Things('conformance:1')/nothing",
		"v2.0/Things('conformance:1')/name/$value", "v2.0/Things('conformance:1')/Datastreams/$ref", "v2.0/Things?$top=1", "v2.0/Things?$orderby=name",
		"v2.0/Things?$select=nothing", "v2.0/Things?$select=distinct:name", "v2.0/Things?$filter=name gt", "v2.0/Things?$filter=length(1) eq 2",
		"v2.0/Things('conformance:1')?$filter=name eq 'Alpha'", "v2.0/$request", "v2.0/", "$share/g/v2.0/Things", c.responses, "responses/#", "mfapi/a/1/b"} {
		if err := other.try(t.Context(), topic); err == nil {
			t.Errorf("a client may subscribe to %s", topic)
		}
	}
	// What does not exist yet can be subscribed to, and a key written encoded
	other.subscribe(t, "v2.0/Things('conformance:99')", "v2.0/Datastreams('conformance%3A1%3Aspeed')/Observations?$filter=phenomenonTime/start gt 2026-01-01T00:00:00%2B01:00")
	for _, topic := range []string{"v2.0/Things", "responses/other", "anything"} {
		if _, err := other.Publish(t.Context(), &paho.Publish{Topic: topic, QoS: 1, Payload: []byte("{}")}); err == nil {
			t.Errorf("a client may publish to %s", topic)
		}
	}
	if _, err := other.Publish(t.Context(), &paho.Publish{Topic: staRequests, QoS: 1, Properties: &paho.PublishProperties{
		ResponseTopic: "v2.0/Things('conformance:99')", User: paho.UserProperties{{Key: "url", Value: "v2.0"}, {Key: "type", Value: "read"}}}}); err == nil {
		t.Error("a request may ask for its answer on a topic of the service")
	}
	if got := other.noted(t); len(got) != 0 {
		t.Errorf("the client is notified of %v", got)
	}
}

// Every route of #routeTable that writes the store is one the subscribers are
// notified of. The queries and the live records of a property are not stored.
func TestSensorThingsWrites(t *testing.T) {
	routes := map[string]bool{}
	for _, r := range routeTable() {
		route := r.method + " " + r.path
		routes[route] = true
		stored := r.method != "GET" && !strings.Contains(r.path, "/queries") && !strings.HasSuffix(r.path, "/ingest")
		if stored != (staWrites[route] != nil) {
			t.Errorf("%s writes the store: %v, and notifies of %v", route, stored, staWrites[route])
		}
	}
	for route := range staWrites {
		if !routes[route] {
			t.Errorf("%s is no route", route)
		}
	}
}

// The window of an append holds the last instant before it, after which the values
// may be interrupted, where a sequence excludes the bound it ends at too.
func TestLiveSensorThingsAppended(t *testing.T) {
	_, done := atsLiveMux(t)
	defer done()
	window := staAppended([]byte(`{"values":[5,6],"datetimes":["2026-01-05T00:00:00Z","2026-01-06T00:00:00Z"],"interpolation":"Linear"}`))
	for value, want := range map[string]string{
		"[1@2026-01-01, 4@2026-01-02, 3@2026-01-03)":                   "4",
		"{[1@2026-01-01, 2@2026-01-02], [3@2026-01-03]}":               "2 3",
		"[1@2026-01-01, 3@2026-01-03)":                                 "1",
		"[3@2026-01-03]":                                               "3",
		"{[1@2026-01-01, 2@2026-01-02], [5@2026-01-05, 8@2026-01-08]}": "1 2 5",
		"[7@2026-01-07, 8@2026-01-08]":                                 "",
	} {
		w := &staWhere{}
		held := staObservedIn("v", "tfloat", window, w)
		sql := "SELECT coalesce(string_agg(CAST(getValue(i) AS text), ' ' ORDER BY getTimestamp(i)), '') FROM (SELECT unnest(instants(" +
			held + ")) AS i FROM (SELECT CAST(" + staLit(value) + " AS tfloat) AS v) s) r"
		if err := staEach(context.Background(), sql, w.args, func(rows Rows) error {
			var got string
			if err := rows.Scan(&got); err != nil {
				return err
			}
			if got != want {
				t.Errorf("the window of an append to %s holds the values %s, not %s", value, got, want)
			}
			return nil
		}); err != nil {
			t.Fatalf("%v (%s)", err, sql)
		}
	}
}
