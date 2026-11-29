// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/cluster"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// The control server, its clusters and the clients of both run on in-memory transports so that a test can run inside a
// testing/synctest bubble, where time is virtual and a bound is asserted to the nanosecond. The control protocol is the real
// gRPC over a bufconn listener (an in-process pipe, which the bubble treats as durably blocked); the Kafka listeners are a
// kfake.VirtualNetwork, handed to the server through control.Options.Network. None of this establishes anything about real TCP:
// every behaviour moved here keeps a twin over real sockets, named in the test's comment.

// newVirtualHarness is newHarness over in-memory transports. It must be called inside a synctest bubble.
func newVirtualHarness(t *testing.T, opts control.Options) *harness {
	t.Helper()
	network := new(kfake.VirtualNetwork)
	opts.Network = cluster.Network{Listen: network.Listen, Dial: network.DialContext}
	lis := bufconn.Listen(1 << 20)
	srv := control.NewServer(opts)
	g := srv.GRPCServer()
	go func() { _ = g.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///control",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, srv: srv, addr: "bufconn", conn: conn, client: wire.NewKestrelControlClient(conn), vnet: network,
		controlDialer: func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }}
	t.Cleanup(func() {
		_ = h.conn.Close()
		g.Stop()
		srv.Registry().CloseAll()
	})
	return h
}

// vspec is spec for a virtual network, which keys its listeners by port.
func vspec(brokers uint32) *wire.ClusterSpec {
	s := spec(brokers, nil)
	s.Endpoints = &wire.EndpointSpec{BasePort: 9092}
	return s
}

// dialRaw is dialRaw on the harness's network.
func (h *harness) dialRaw(addr string) *rawClient {
	h.t.Helper()
	if h.vnet == nil {
		return dialRaw(h.t, addr)
	}
	c, err := h.vnet.DialContext(context.Background(), "tcp", addr)
	if err != nil {
		h.t.Fatal(err)
	}
	rc := &rawClient{t: h.t, conn: c}
	h.t.Cleanup(func() { _ = rc.conn.Close() })
	return rc
}

// highWatermark is highWatermark on the harness's network.
func (h *harness) highWatermark(addrs []string) int64 {
	h.t.Helper()
	return highWatermarkWith(h.t, addrs, h.kgoOpts()...)
}

func (h *harness) kgoOpts() []kgo.Opt {
	if h.vnet == nil {
		return nil
	}
	return []kgo.Opt{kgo.Dialer(h.vnet.DialContext)}
}

// arrival is bytes read from a connection, and the (virtual) instant they were.
type arrival struct {
	data []byte
	at   time.Time
}

// reader records every read of c, with its instant, until c ends. Whatever a bubble test asserts about bytes it asserts from this
// record after synctest.Wait, never from a read that blocks on the test goroutine.
type reader struct {
	mu       sync.Mutex
	arrivals []arrival
	ended    bool
	endedAt  time.Time
}

func readAll(c net.Conn) *reader {
	r := &reader{}
	go func() {
		buf := make([]byte, 4096)
		for {
			n, err := c.Read(buf)
			r.mu.Lock()
			if n > 0 {
				r.arrivals = append(r.arrivals, arrival{append([]byte(nil), buf[:n]...), time.Now()})
			}
			if err != nil {
				r.ended, r.endedAt = true, time.Now()
				r.mu.Unlock()
				return
			}
			r.mu.Unlock()
		}
	}()
	return r
}

func (r *reader) total() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, a := range r.arrivals {
		n += len(a.data)
	}
	return n
}

func (r *reader) snapshot() ([]arrival, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]arrival(nil), r.arrivals...), r.ended
}

// frameCorrelation is the correlation id of the single response frame in data, and whether data is exactly one whole frame.
func frameCorrelation(data []byte) (corr int32, whole bool) {
	if len(data) < 8 {
		return 0, false
	}
	size := int(uint32(data[0])<<24 | uint32(data[1])<<16 | uint32(data[2])<<8 | uint32(data[3]))
	return int32(uint32(data[4])<<24 | uint32(data[5])<<16 | uint32(data[6])<<8 | uint32(data[7])), len(data) == 4+size
}

// join is every byte read, in order.
func join(arrivals []arrival) []byte {
	var out []byte
	for _, a := range arrivals {
		out = append(out, a.data...)
	}
	return out
}

// newProducer is newProducer on the harness's network.
func (h *harness) newProducer(addrs []string) *kgo.Client {
	h.t.Helper()
	opts := append([]kgo.Opt{
		kgo.SeedBrokers(addrs...),
		kgo.DisableIdempotentWrite(), kgo.RecordRetries(0), kgo.RequestRetries(0),
		kgo.DefaultProduceTopic("t"),
	}, h.kgoOpts()...)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(cl.Close)
	return cl
}

// logOf is logOf on the harness's network: the whole log of partition 0 of t. A log that is empty is established by the consumer's
// poll ending at its own timeout, which in a bubble is virtual time, spent at once.
func (h *harness) logOf(addrs []string) []string {
	h.t.Helper()
	opts := append([]kgo.Opt{kgo.SeedBrokers(addrs...), kgo.ConsumeTopics("t"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart())}, h.kgoOpts()...)
	consumer, err := kgo.NewClient(opts...)
	if err != nil {
		h.t.Fatal(err)
	}
	defer consumer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var values []string
	consumer.PollRecords(ctx, 100).EachRecord(func(r *kgo.Record) { values = append(values, string(r.Value)) })
	return values
}

// onBothTransports runs one behaviour over real TCP and over the virtual network in a synctest bubble. mkSpec is the cluster spec of
// the transport (the virtual network keys its listeners by port, so it pins them). A test written once over the harness's
// network-aware helpers states the same claim on both, and only the virtual run can assert a bound or an absence exactly.
func onBothTransports(t *testing.T, body func(t *testing.T, h *harness, mkSpec func(brokers uint32) *wire.ClusterSpec)) {
	t.Helper()
	t.Run("real-tcp", func(t *testing.T) {
		body(t, newHarness(t, control.Options{}), func(brokers uint32) *wire.ClusterSpec { return spec(brokers, nil) })
	})
	t.Run("virtual-network", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			body(t, newVirtualHarness(t, control.Options{}), vspec)
		})
	})
}

// delivered returns once the tail has received every event that had been recorded when it was called. The watermark is the
// recorder's (the session's /latest), so this is a state of the trace, not a pause: an absence asserted over the tail afterwards is
// asserted over evidence that is complete up to that point.
func (h *harness) delivered(tl *tail, id string) {
	h.t.Helper()
	rec := debugGet(h, "/sessions/"+id+"/latest")
	if rec.Code != 200 {
		h.t.Fatalf("latest = %d %q", rec.Code, rec.Body.String())
	}
	through, err := strconv.ParseUint(strings.TrimSpace(rec.Body.String()), 10, 64)
	if err != nil {
		h.t.Fatalf("latest %q: %v", rec.Body.String(), err)
	}
	if through == 0 {
		return
	}
	tl.await("the trace delivered through "+strconv.FormatUint(through, 10), func(ev *wire.ScenarioEvent) bool { return uint64(ev.GetSequence()) >= through })
}
