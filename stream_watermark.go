// The watermark of a stream: how far in time a continuous query has read its
// records. Each event of a query carries it as the member `watermark`, the
// greatest time among the records read before the event is made, so a client
// knows that every record of an earlier time has been read, save one that
// arrives late. It is the watermark of Flink and the stream time of Kafka
// Streams.
//
// A replay that starts again (#Instant.Restart) starts its watermark again. The
// watermark of a cluster engine never moves back, so the tier counts the time of
// a record as an event time: the time itself in the first pass, and in each next
// pass the time moved after every event time of the passes before.
package main

import (
	"strconv"
	"strings"
	"time"
)

// noEventTime is the event time, in microseconds since 1970, of a record read
// before any whose time can be read: 0001-01-01, the first time RFC 3339 writes.
const noEventTime int64 = -62135596800000000

// eventClock counts the event times of the records of a query, in microseconds
// since 1970, in the order the query reads them.
type eventClock struct {
	last  int64 // the greatest event time read
	shift int64 // what the current pass adds to the time of a record
	began bool  // whether a time has been read
	again bool  // whether the next time read is the first of a pass
}

// read counts the record and answers its event time. A record whose time cannot
// be read moves no watermark: its event time is the greatest one read.
func (c *eventClock) read(in Instant) int64 {
	if !c.began {
		c.last = noEventTime
	}
	c.again = c.again || in.Restart
	t, err := time.Parse(time.RFC3339, rfc3339(in.T))
	if err != nil {
		return c.last
	}
	at := t.UnixMicro()
	if c.again && c.began {
		c.shift = c.last + 1 - at
	}
	c.again, c.began = false, true
	c.last = max(c.last, at+c.shift)
	return at + c.shift
}

// stamp writes the watermark into the event: the time the records are read up
// to. An event made before any time is read has none.
func (c *eventClock) stamp(ev Event) Event {
	if c.began {
		stampWatermark(ev, c.last, c.shift)
	}
	return ev
}

// stampWatermark writes the watermark of a pass, given as an event time, into
// the event as a time in UTC.
func stampWatermark(ev Event, event, shift int64) {
	if event > noEventTime {
		ev["watermark"] = time.UnixMicro(event - shift).UTC().Format(rfc3339Layout)
	}
}

// bridgeLine writes a record as the line a bridge job reads: its value and its
// event time.
func bridgeLine(v float64, event int64) string {
	return strconv.FormatFloat(v, 'g', -1, 64) + " " + strconv.FormatInt(event, 10) + "\n"
}

// parseBridgeLine reads a line a bridge job writes: the transformed value and the
// watermark of the job as an event time.
func parseBridgeLine(line string) (v float64, event int64, ok bool) {
	f := strings.Fields(line)
	if len(f) != 2 {
		return 0, 0, false
	}
	v, err := strconv.ParseFloat(f[0], 64)
	if err != nil {
		return 0, 0, false
	}
	event, err = strconv.ParseInt(f[1], 10, 64)
	return v, event, err == nil
}
