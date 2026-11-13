package cluster

import (
	"encoding/binary"
	"io"
	"net"
	"strings"
	"sync"
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// Attribution fails closed (#45 review): when the transport cannot establish which connection a
// request or a response belongs to, it reports a defect, which fails the session's observation. It
// never picks a connection, and never lets an observed response go unrecorded without saying so.

type defects struct {
	mu   sync.Mutex
	list []error
}

func (d *defects) ResponseWritten(string, *int16, *ResponseErrors, uint64) {}
func (d *defects) ConnectionClosed(string, CloseReason, uint64)            {}
func (d *defects) Defect(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.list = append(d.list, err)
}
func (d *defects) all() []error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]error(nil), d.list...)
}

// produceFrame is the bytes of a Produce request frame, as a client sends it.
func produceFrame(corr int32, value string) []byte {
	req := kmsg.NewPtrProduceRequest()
	req.SetVersion(3)
	req.Acks = 1
	topic := kmsg.NewProduceRequestTopic()
	topic.Topic = "t"
	part := kmsg.NewProduceRequestTopicPartition()
	part.Partition = 0
	part.Records = []byte(value)
	topic.Partitions = append(topic.Partitions, part)
	req.Topics = append(req.Topics, topic)

	header := make([]byte, 0, 16)
	header = binary.BigEndian.AppendUint16(header, uint16(req.Key()))
	header = binary.BigEndian.AppendUint16(header, uint16(req.GetVersion()))
	header = binary.BigEndian.AppendUint32(header, uint32(corr))
	header = binary.BigEndian.AppendUint16(header, 0xffff) // null client id
	body := req.AppendTo(nil)
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(header)+len(body)))
	return append(append(frame, header...), body...)
}

// observedConn is a connection the transport tracks, over a pipe whose far end is drained.
func observedConn(t *testing.T, tr *Transport) *tconn {
	t.Helper()
	near, far := net.Pipe()
	go func() { _, _ = io.Copy(io.Discard, far) }()
	t.Cleanup(func() { _ = near.Close(); _ = far.Close() })
	tc := &tconn{Conn: near, t: tr, observed: true}
	tr.mu.Lock()
	tr.conns[tc] = struct{}{}
	tr.mu.Unlock()
	return tc
}

func produceRequest(value string) kmsg.Request {
	req := kmsg.NewPtrProduceRequest()
	req.SetVersion(3)
	req.Acks = 1
	topic := kmsg.NewProduceRequestTopic()
	topic.Topic = "t"
	part := kmsg.NewProduceRequestTopicPartition()
	part.Records = []byte(value)
	topic.Partitions = append(topic.Partitions, part)
	req.Topics = append(req.Topics, topic)
	return req
}

func TestTwoConnectionsHoldingIdenticalRequestsAreNeverAttributedByGuessing(t *testing.T) {
	tr := newTransport()
	d := &defects{}
	tr.Observe(d)
	a, b := observedConn(t, tr), observedConn(t, tr)
	a.collect(produceFrame(1, "same"))
	b.collect(produceFrame(1, "same"))

	tr.stage(produceRequest("same"))
	tr.bind("req-1")

	if got := d.all(); len(got) != 1 || !strings.Contains(got[0].Error(), "cannot be attributed to one of them") {
		t.Fatalf("an ambiguous request must be reported as a defect, got %v", got)
	}
	for _, c := range []*tconn{a, b} {
		if c.queue[0].claimed || c.queue[0].requestID != "" {
			t.Fatal("neither connection may be claimed when the request could be either")
		}
	}
	// An after-apply fault for that request cannot take effect on either connection.
	applied := false
	tr.Withhold("req-1", func() uint64 { applied = true; return 1 })
	for _, c := range []*tconn{a, b} {
		if _, err := c.Write(binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, 4), 1)); err != nil {
			t.Fatalf("the response is passed through unharmed: %v", err)
		}
	}
	if applied {
		t.Fatal("an ambiguous fault must not be applied, let alone reported as applied")
	}
}

func TestADistinctRequestIsStillAttributedToItsOwnConnection(t *testing.T) {
	tr := newTransport()
	d := &defects{}
	tr.Observe(d)
	a, b := observedConn(t, tr), observedConn(t, tr)
	a.collect(produceFrame(1, "one"))
	b.collect(produceFrame(1, "two"))

	tr.stage(produceRequest("two"))
	tr.bind("req-7")

	if got := d.all(); len(got) != 0 {
		t.Fatalf("a request with a single holder is attributable: %v", got)
	}
	if !b.queue[0].claimed || b.queue[0].requestID != "req-7" || a.queue[0].claimed {
		t.Fatal("the request belongs to the connection that sent those bytes")
	}
}

func TestAResponseOnAnObservedConnectionThatNothingCanBeAttributedToIsADefect(t *testing.T) {
	tr := newTransport()
	d := &defects{}
	tr.Observe(d)
	c := observedConn(t, tr)

	if _, err := c.Write(binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, 4), 9)); err != nil {
		t.Fatal(err)
	}

	if got := d.all(); len(got) != 1 || !strings.Contains(got[0].Error(), "cannot be attributed to a request") {
		t.Fatalf("an unattributable response would silently drop its ResponseWritten, got %v", got)
	}
}

func TestAResponseOnAConnectionThatWasNeverObservedIsNotADefect(t *testing.T) {
	// The backend own probes run before observation is attached and are not part of the trace.
	tr := newTransport()
	d := &defects{}
	tr.Observe(d)
	c := observedConn(t, tr)
	c.observed = false

	if _, err := c.Write(binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, 4), 9)); err != nil {
		t.Fatal(err)
	}

	if got := d.all(); len(got) != 0 {
		t.Fatalf("unobserved traffic is outside the trace: %v", got)
	}
}
