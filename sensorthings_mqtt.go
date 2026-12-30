// The MQTT binding of the SensorThings service (OGC 23-019, clause 11): a broker
// the service holds, unlike #startMQTTIngest, which is a client of another one. It
// answers a request published to v2.0/$request as #staRead answers it over HTTP,
// and notifies the subscribers of a resource path of what the writes of the Moving
// Features API create, update and delete there (sensorthings_notify.go).
package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync/atomic"

	mqttserver "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/mochi-mqtt/server/v2/packets"
)

const (
	staBinding = "http://www.opengis.net/spec/sensorthings/2.0/req/binding/mqtt"
	// staTopicRoot starts every URL and topic of the binding, which carry neither
	// scheme, host nor preceding slash (clause 11.3).
	staTopicRoot = "v2.0/"
	staRequests  = staTopicRoot + "$request"
)

// staMQTTRequirements are the requirements of the binding the service lists while
// its broker runs, beside #staRequirements. Simple create, a write, is none of them.
var staMQTTRequirements = []string{
	staBinding + "/advertisement",
	staBinding + "/request_response",
	staBinding + "/pub_sub",
	staBinding + "/pub_sub/select",
	staBinding + "/pub_sub/expand",
	staBinding + "/pub_sub/filter",
}

// staMQTT is the broker, and the hook by which it answers.
type staMQTT struct {
	mqttserver.HookBase
	server   *mqttserver.Server
	listener listeners.Listener
	busy     chan struct{} // one place for each request answered at a time
	staWatch
}

// staListener is the listener of the broker. The broker finds the clients to
// disconnect from a listener it closes by GetByListener, which locks its clients for
// reading twice, and a client that leaves between the two holds the broker for ever
// (https://github.com/mochi-mqtt/server/issues/488).
type staListener struct {
	listeners.Listener
	server *mqttserver.Server
}

// Close closes the listener and disconnects its clients, read by one lock.
func (l staListener) Close(listeners.CloseFn) {
	l.Listener.Close(func(id string) {
		for _, cl := range l.server.Clients.GetAll() {
			if cl.Net.Listener == id && !cl.Closed() {
				l.server.DisconnectClient(cl, packets.ErrServerShuttingDown)
			}
		}
	})
}

// staBroker is the broker of the service, nil when it runs none.
var staBroker atomic.Pointer[staMQTT]

// startStaMQTT starts the broker of the service, listening on an address.
func startStaMQTT(address string) (*staMQTT, error) {
	caps := mqttserver.NewDefaultServerCapabilities()
	caps.RetainAvailable, caps.WildcardSubAvailable, caps.SharedSubAvailable = 0, 0, 0
	// One write may notify a client of as many entities as a trajectory has instants
	caps.MaximumClientWritesPending, caps.MaximumInflight = 1<<16-1, 1<<16-1
	b := &staMQTT{
		server: mqttserver.New(&mqttserver.Options{InlineClient: true, Capabilities: caps,
			Logger: slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn,
				ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
					if a.Key == "packet" { // the whole message of a client
						return slog.Attr{}
					}
					return a
				}}))}),
		busy: make(chan struct{}, envInt("MFAPI_MAXCONNS", 16)),
	}
	b.listener = staListener{listeners.NewTCP(listeners.Config{ID: "sensorthings", Address: address}), b.server}
	err := b.server.AddHook(b, nil)
	if err == nil {
		err = b.server.AddListener(b.listener)
	}
	if err == nil {
		staBroker.Store(b) // a request reads it as soon as the broker serves
		err = b.server.Serve()
	}
	if err != nil {
		b.stop()
		return nil, err
	}
	return b, nil
}

// stop closes the broker, and the service runs none.
func (b *staMQTT) stop() {
	staBroker.Store(nil)
	b.server.Close()
}

// endpoints are the addresses of the broker, at the host a request reached the
// service at, as #staServiceDocument advertises that of HTTP.
func (b *staMQTT) endpoints(host string) []string {
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	_, port, _ := net.SplitHostPort(b.listener.Address())
	return []string{"mqtt://" + net.JoinHostPort(strings.Trim(host, "[]"), port)}
}

func (b *staMQTT) ID() string { return "sensorthings" }

func (b *staMQTT) Provides(hook byte) bool {
	return bytes.IndexByte([]byte{mqttserver.OnConnectAuthenticate, mqttserver.OnACLCheck, mqttserver.OnPacketEncode,
		mqttserver.OnSubscribe, mqttserver.OnPublish, mqttserver.OnPublishDropped}, hook) >= 0
}

// OnConnectAuthenticate admits every client, as the reads over HTTP do.
func (b *staMQTT) OnConnectAuthenticate(*mqttserver.Client, packets.Packet) bool { return true }

// staResponses is the Response Information of a client: the topic the answers to
// its requests are published to. It holds no character a topic filter reads.
func staResponses(client string) string { return "responses/" + url.QueryEscape(client) }

// staOwn reports whether a topic is the Response Information of a client or
// below it.
func staOwn(client, topic string) bool {
	return topic == staResponses(client) || strings.HasPrefix(topic, staResponses(client)+"/")
}

// OnACLCheck lets a client publish requests alone, and read its own responses and
// the resource paths, which #OnSubscribe holds to those of the service.
func (b *staMQTT) OnACLCheck(cl *mqttserver.Client, topic string, write bool) bool {
	if write {
		return topic == staRequests
	}
	return staOwn(cl.ID, topic) && !strings.ContainsAny(topic, "+#") || strings.HasPrefix(topic, staTopicRoot)
}

// OnPacketEncode gives a client that asks for it its Response Information.
func (b *staMQTT) OnPacketEncode(cl *mqttserver.Client, pk packets.Packet) packets.Packet {
	if pk.FixedHeader.Type == packets.Connack && pk.ReasonCode == packets.CodeSuccess.Code {
		pk.Properties.ResponseInfo = staResponses(cl.ID)
	}
	return pk
}

// OnSubscribe refuses, as an invalid filter, one that is no topic of the service:
// the broker answers so for an empty filter.
func (b *staMQTT) OnSubscribe(cl *mqttserver.Client, pk packets.Packet) packets.Packet {
	filters := append(packets.Subscriptions(nil), pk.Filters...)
	for i, f := range filters {
		if !strings.HasPrefix(f.Filter, staTopicRoot) {
			continue
		}
		if err := staCheckTopic(context.Background(), f.Filter); err != nil {
			slog.Debug("subscription refused", "client", cl.ID, "topic", f.Filter, "error", err)
			filters[i].Filter = ""
		}
	}
	pk.Filters = filters
	return pk
}

// OnPublishDropped tells of a notification a client reads too slowly to receive.
func (b *staMQTT) OnPublishDropped(cl *mqttserver.Client, pk packets.Packet) {
	slog.Warn("notification dropped: the client has too many to read", "client", cl.ID, "topic", pk.TopicName)
}

// OnPublish answers a request. The message itself goes to no subscriber.
func (b *staMQTT) OnPublish(cl *mqttserver.Client, pk packets.Packet) (packets.Packet, error) {
	if cl.Net.Inline {
		return pk, nil
	}
	if !staOwn(cl.ID, pk.Properties.ResponseTopic) || strings.ContainsAny(pk.Properties.ResponseTopic, "+#") {
		slog.Debug("request without the response topic of its client", "client", cl.ID, "topic", pk.Properties.ResponseTopic)
		if pk.FixedHeader.Qos > 0 {
			return pk, packets.ErrTopicNameInvalid
		}
		return pk, packets.CodeSuccessIgnore
	}
	host := ""
	if cl.Net.Conn != nil {
		host, _, _ = net.SplitHostPort(cl.Net.Conn.LocalAddr().String())
	}
	host = net.JoinHostPort(host, itoa(envInt("MFAPI_PORT", 8088)))
	b.busy <- struct{}{}
	go func() {
		defer func() { <-b.busy }()
		code, content, body := staAnswerRequest(pk.Properties.User, host)
		b.publish(packets.Packet{
			FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: pk.FixedHeader.Qos},
			TopicName:   pk.Properties.ResponseTopic, Payload: body,
			Properties: packets.Properties{ContentType: content, CorrelationData: pk.Properties.CorrelationData,
				User: []packets.UserProperty{{Key: "status", Val: itoa(code)}}},
		})
	}()
	return pk, packets.CodeSuccessIgnore
}

// publish sends a message of the service to the subscribers of its topic.
func (b *staMQTT) publish(pk packets.Packet) {
	service, ok := b.server.Clients.Get(mqttserver.InlineClientId)
	if !ok {
		return
	}
	pk.PacketID = 1 // read of a message of a quality of service over 0, and never sent
	if err := b.server.InjectPacket(service, pk); err != nil {
		slog.Warn("message not published", "topic", pk.TopicName, "error", err)
	}
}

// staReply holds the answer of an HTTP handler.
type staReply struct {
	header http.Header
	code   int
	body   bytes.Buffer
}

func (a *staReply) Header() http.Header { return a.header }
func (a *staReply) WriteHeader(code int) {
	if a.code == 0 {
		a.code = code
	}
}
func (a *staReply) Write(p []byte) (int, error) {
	a.WriteHeader(200)
	return a.body.Write(p)
}

// staBare marks a request whose answer holds no metadata unless it asks for some,
// the default of the binding (clause 11.3).
type staBare struct{}

// staAnswerRequest answers the request its User Properties state: its status, and
// the type and the text of its content.
func staAnswerRequest(user []packets.UserProperty, host string) (code int, content string, body []byte) {
	stated := map[string]string{}
	for _, p := range user {
		stated[p.Key] = p.Val
	}
	a := &staReply{header: http.Header{}}
	func() {
		// A page that fails after its first entity ends so (#staWriteSet)
		defer func() {
			if fault := recover(); fault != nil {
				if fault != http.ErrAbortHandler {
					slog.Error("request failed", "url", stated["url"], "error", fault)
				}
				a.code = 500
				a.body.Reset()
				io.WriteString(&a.body, `{"code":"500","description":"the answer was interrupted"}`)
			}
		}()
		staAnswerURL(a, stated["type"], stated["url"], host)
	}()
	content = a.header.Get("Content-Type")
	if content == "application/json" {
		return a.code, content + ";charset=UTF-8", staRelative(a.body.Bytes())
	}
	return a.code, content, a.body.Bytes()
}

// staAnswerURL writes the answer to a request of a type on a URL, which need not
// be URL-encoded: a plus sign in it is one.
func staAnswerURL(w http.ResponseWriter, typ, target, host string) {
	switch typ {
	case "read":
	case "create", "update", "replace", "delete":
		httpErr(w, 405, "the service is read-only over the SensorThings API: "+typ)
		return
	default:
		httpErr(w, 400, "the User Property type names no type of request: "+typ)
		return
	}
	path, query, _ := strings.Cut(target, "?")
	if text, err := url.PathUnescape(path); err == nil {
		path = text
	}
	r, _ := http.NewRequestWithContext(context.WithValue(context.Background(), staBare{}, true), "GET", staRoot, nil)
	r.Host, r.URL.Path, r.URL.RawQuery = host, "/"+path, strings.ReplaceAll(query, "+", "%2B")
	rest, ok := strings.CutPrefix(path+"/", staTopicRoot)
	if rest = strings.TrimSuffix(rest, "/"); !ok {
		httpErr(w, 404, "a URL starts with "+staTopicRoot+": "+target)
	} else if rest == "$metadata" {
		staMetadataDocument(w, r)
	} else {
		r.SetPathValue("path", rest)
		staRead(w, r)
	}
}

// staURLMember is a member of a document that states a URL of the service. A quote
// within a string is escaped, so none is found inside one.
var staURLMember = regexp.MustCompile(`"([^"\\]*@[^"\\]*|definition|href|url|value)":\s*"/v2\.0`)

// staRelative writes the URLs of the service in a JSON document as the binding
// does, without their preceding slash.
func staRelative(doc []byte) []byte {
	return staURLMember.ReplaceAllFunc(doc, func(m []byte) []byte {
		return append(m[:len(m)-len("/v2.0"):len(m)-len("/v2.0")], "v2.0"...)
	})
}
