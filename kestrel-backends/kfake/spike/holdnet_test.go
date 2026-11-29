// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package spike

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// The hold feasibility experiment (#125, #121): a minimal transport wrapper and a hold built on kfake's
// documented SleepControl. It mirrors the design of the production wrapper (adapter/cluster/transport.go:
// frames are collected as kfake reads them and stay until their response is written) but is independent
// of it, so the spike stays a canary that production code never imports.
//
// What it adds over the production wrapper, and what the tests ask of it:
//
//   - a connection reports when it was lost (a Read error, or a Close), and why;
//   - a control can find the connection that carries the request it was handed;
//   - a response write can be gated, to hold or stall a response after its request was processed.

// hframe is one request frame read from a connection. It stays in the queue until its response was written.
type hframe struct {
	corr    int32
	api     int16
	version int16
	digest  [32]byte
}

// hconn is a connection as the wrapper sees it.
type hconn struct {
	net.Conn
	n  *holdNet
	id int

	mu    sync.Mutex
	buf   []byte
	queue []*hframe

	lostOnce sync.Once
	lost     chan struct{} // closed on the first Read error or Close
	lostAt   time.Time
	lostVia  string

	closedOnce sync.Once
	closed     chan struct{} // closed when Close is called (kfake closes a connection whose Read failed)
}

type writeRecord struct {
	conn int
	corr int32
	at   time.Time
}

// holdNet is the listener wrapper of one cluster.
type holdNet struct {
	mu    sync.Mutex
	conns []*hconn
	next  int
	log   []writeRecord

	// gate, when set, is asked before each response is written; a non-nil channel holds the write until it
	// is closed (or, when cooperative, until the connection is closed).
	gate        func(c *hconn, corr int32) <-chan struct{}
	cooperative bool
}

func newHoldNet() *holdNet { return &holdNet{cooperative: true} }

func (n *holdNet) ListenFn() func(network, address string) (net.Listener, error) {
	return func(network, address string) (net.Listener, error) {
		l, err := net.Listen(network, address)
		if err != nil {
			return nil, err
		}
		return &holdListener{Listener: l, n: n}, nil
	}
}

type holdListener struct {
	net.Listener
	n *holdNet
}

func (l *holdListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	l.n.mu.Lock()
	defer l.n.mu.Unlock()
	l.n.next++
	hc := &hconn{Conn: c, n: l.n, id: l.n.next, lost: make(chan struct{}), closed: make(chan struct{})}
	l.n.conns = append(l.n.conns, hc)
	return hc, nil
}

func (c *hconn) markLost(via string) {
	c.lostOnce.Do(func() {
		c.lostAt = time.Now()
		c.lostVia = via
		close(c.lost)
	})
}

func (c *hconn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.collect(p[:n])
	}
	if err != nil {
		c.markLost(fmt.Sprintf("read error: %v", err))
	}
	return n, err
}

func (c *hconn) Close() error {
	c.markLost("close")
	c.closedOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

func (c *hconn) collect(b []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.buf = append(c.buf, b...)
	for len(c.buf) >= 4 {
		size := int(binary.BigEndian.Uint32(c.buf))
		if len(c.buf) < 4+size {
			return
		}
		if f := parseFrame(c.buf[4 : 4+size]); f != nil {
			c.queue = append(c.queue, f)
		}
		c.buf = c.buf[4+size:]
	}
}

func parseFrame(raw []byte) *hframe {
	r := kbin.Reader{Src: raw}
	key, version, corr := r.Int16(), r.Int16(), r.Int32()
	_ = r.NullableString()
	req := kmsg.RequestForKey(key)
	if req == nil {
		return nil
	}
	req.SetVersion(version)
	if req.IsFlexible() {
		kmsg.SkipTags(&r)
	}
	if err := req.ReadFrom(r.Src); err != nil {
		return nil
	}
	return &hframe{corr: corr, api: key, version: version, digest: sha256.Sum256(req.AppendTo(nil))}
}

// pending is how many request frames of the connection have no response written yet.
func (c *hconn) pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.queue)
}

func (c *hconn) pendingCorr(corr int32) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, f := range c.queue {
		if f.corr == corr {
			return true
		}
	}
	return false
}

func (c *hconn) oldest() *hframe {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.queue) == 0 {
		return nil
	}
	return c.queue[0]
}

func (c *hconn) Write(p []byte) (int, error) {
	if len(p) < 8 {
		return c.Conn.Write(p)
	}
	corr := int32(binary.BigEndian.Uint32(p[4:8]))
	if g := c.n.gate; g != nil {
		if ch := g(c, corr); ch != nil {
			if c.n.cooperative {
				select {
				case <-ch:
				case <-c.closed:
					return 0, net.ErrClosed
				}
			} else {
				<-ch
			}
		}
	}
	nw, err := c.Conn.Write(p)
	if err == nil {
		c.mu.Lock()
		for i, f := range c.queue {
			if f.corr == corr {
				c.queue = c.queue[i+1:]
				break
			}
		}
		c.mu.Unlock()
		c.n.mu.Lock()
		c.n.log = append(c.n.log, writeRecord{conn: c.id, corr: corr, at: time.Now()})
		c.n.mu.Unlock()
	}
	return nw, err
}

// writesTo is the responses written so far to the connection for the correlation id.
func (n *holdNet) writesTo(conn int, corr int32) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	count := 0
	for _, w := range n.log {
		if w.conn == conn && w.corr == corr {
			count++
		}
	}
	return count
}

// connFor finds the connection whose oldest unanswered frame is the request (same API, version and
// encoded body), the way the production wrapper claims a frame. Exactly one must match.
func (n *holdNet) connFor(r kmsg.Request) *hconn {
	digest := sha256.Sum256(r.AppendTo(nil))
	n.mu.Lock()
	conns := append([]*hconn(nil), n.conns...)
	n.mu.Unlock()
	var found *hconn
	for _, c := range conns {
		f := c.oldest()
		if f != nil && f.api == r.Key() && f.version == r.GetVersion() && f.digest == digest {
			if found != nil {
				return nil // ambiguous: never guess
			}
			found = c
		}
	}
	return found
}

// connByRemotePort finds the connection whose client end has the local port of a dialed connection.
func (n *holdNet) connByRemotePort(port int) *hconn {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, c := range n.conns {
		if a, ok := c.RemoteAddr().(*net.TCPAddr); ok && a.Port == port {
			return c
		}
	}
	return nil
}

// closeOn closes every connection accepted on a broker's port, the way the production transport ends the
// connections of a removed broker (kfake closes only the listener).
func (n *holdNet) closeOn(port int) int {
	n.mu.Lock()
	conns := append([]*hconn(nil), n.conns...)
	n.mu.Unlock()
	closed := 0
	for _, c := range conns {
		if a, ok := c.LocalAddr().(*net.TCPAddr); ok && a.Port == port {
			_ = c.Close()
			closed++
		}
	}
	return closed
}

// A hold: one request delayed in a control, resolved exactly once, either released for processing or
// discarded. The first resolution wins; a later one learns which one won.
type hold struct {
	conn *hconn
	req  kmsg.Request

	mu    sync.Mutex
	state string // "pending", "released", "discarded"
	cause string
	done  chan struct{}
}

func newHold(conn *hconn, req kmsg.Request) *hold {
	return &hold{conn: conn, req: req, state: "pending", done: make(chan struct{})}
}

func (h *hold) resolve(state, cause string) (string, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.state != "pending" {
		return h.state, false
	}
	h.state, h.cause = state, cause
	close(h.done)
	return state, true
}

func (h *hold) release() (string, bool)         { return h.resolve("released", "released") }
func (h *hold) discard(c string) (string, bool) { return h.resolve("discarded", c) }

func (h *hold) resolution() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.state
}

// installHold holds the first request of the API for which match is true, once. onHold is called from the
// control (on kfake's request loop) as the request starts to be held. The hold is discarded when its
// connection is lost; the control then answers with an error instead of letting kfake process the request,
// the way ADR-0011's before-apply errors do. processed counts the requests that reached kfake's own
// handling past this control.
func installHold(c *kfake.Cluster, n *holdNet, key int16, match func(kmsg.Request) bool, onHold func(*hold)) (processed *atomic.Int64) {
	processed = new(atomic.Int64)
	var armed atomic.Bool
	armed.Store(true)
	c.ControlKey(key, func(r kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if !match(r) || !armed.CompareAndSwap(true, false) {
			processed.Add(1)
			return nil, nil, false
		}
		conn := n.connFor(r)
		h := newHold(conn, r)
		if conn != nil {
			go func() {
				select {
				case <-conn.lost:
					h.discard("connection lost: " + conn.lostVia)
				case <-h.done:
				}
			}()
		}
		onHold(h)
		c.SleepControl(func() { <-h.done })
		if h.resolution() == "discarded" {
			return nil, fmt.Errorf("held request discarded: %s", h.cause), true
		}
		processed.Add(1)
		return nil, nil, false
	})
	return processed
}

// producesPartition matches a Produce request that carries a batch for the partition of the topic.
func producesPartition(c *kfake.Cluster, partition int32) func(kmsg.Request) bool {
	return func(r kmsg.Request) bool {
		req, ok := r.(*kmsg.ProduceRequest)
		if !ok {
			return false
		}
		for _, t := range req.Topics {
			if topicName(c, t.Topic, t.TopicID) != topic {
				continue
			}
			for _, p := range t.Partitions {
				if p.Partition == partition {
					return true
				}
			}
		}
		return false
	}
}

func anyRequest(kmsg.Request) bool { return true }

// newHoldCluster starts a cluster whose listeners go through the wrapper.
func newHoldCluster(t *testing.T, n *holdNet, extra ...kfake.Opt) *kfake.Cluster {
	t.Helper()
	opts := []kfake.Opt{kfake.ListenFn(n.ListenFn())}
	if oooMode {
		opts = append(opts, kfake.SleepOutOfOrder())
	}
	return newCluster(t, append(opts, extra...)...)
}

// oooMode makes newHoldCluster configure kfake.SleepOutOfOrder, which production sets
// (adapter/cluster/cluster.go). The tests run in both modes; TestHoldInProductionMode switches it.
var oooMode bool

// dialed records the client end of every connection a client opens.
type dialed struct {
	mu    sync.Mutex
	conns []net.Conn
}

func (d *dialed) dial(network, host string) (net.Conn, error) {
	c, err := net.DialTimeout(network, host, settle)
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	d.conns = append(d.conns, c)
	d.mu.Unlock()
	return c, nil
}

func (d *dialed) all() []net.Conn {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]net.Conn(nil), d.conns...)
}

func (d *dialed) byLocalPort(port int) net.Conn {
	for _, c := range d.all() {
		if a, ok := c.LocalAddr().(*net.TCPAddr); ok && a.Port == port {
			return c
		}
	}
	return nil
}

// waitFor polls until cond holds or the limit passes.
func waitFor(limit time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return cond()
}
