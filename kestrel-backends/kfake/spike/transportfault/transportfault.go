// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Package transportfault is spike code. It injects response-level faults into a kfake
// cluster by wrapping the cluster's listener (kfake.ListenFn), which is a public hook.
//
// kfake's own Fault and ControlKey mechanisms act before a request is applied, or answer
// with an error after applying it. Neither can apply a request and then lose or withhold
// the acknowledgment. This package does that at the transport: it parses the request
// frames the broker reads, marks the Nth request that matches, and when the broker writes
// that request's response, closes the connection or discards the bytes instead.
//
// It relies on two facts about kfake that are not part of its documented contract:
// responses are written with a single conn.Write whose first 8 bytes are the frame size
// and the correlation id, and a request is applied before its response is written.
package transportfault

import (
	"encoding/binary"
	"net"
	"sync"
	"sync/atomic"

	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Match reports whether a parsed request is one the rule counts.
type Match func(kmsg.Request) bool

// Action is what happens to the response of the matched request.
type Action int

const (
	// CloseInsteadOfResponse applies the request, then closes the connection without
	// writing the response.
	CloseInsteadOfResponse Action = iota
	// DropResponse applies the request, then discards the response and leaves the
	// connection open, so the client waits until its own timeout.
	DropResponse
)

// ProduceTo matches Produce requests that carry a batch for the topic and partition. Recent
// Produce versions name topics by ID, so the caller supplies both and either may match;
// look the ID up when the rule is armed, not on the request path.
func ProduceTo(topic string, topicID [16]byte, partition int32) Match {
	return func(r kmsg.Request) bool {
		req, ok := r.(*kmsg.ProduceRequest)
		if !ok {
			return false
		}
		for _, t := range req.Topics {
			if t.Topic != topic && t.TopicID != topicID {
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

type rule struct {
	match  Match
	nth    int
	action Action
	seen   int
	done   bool
}

// Injector holds the rules and is shared by every connection of one cluster.
type Injector struct {
	mu    sync.Mutex
	rules []*rule
	fired atomic.Int64
}

// Add arms a rule that fires once, on the nth request (1-based) that matches. Counting is
// cluster-wide across connections.
func (i *Injector) Add(match Match, nth int, action Action) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.rules = append(i.rules, &rule{match: match, nth: nth, action: action})
}

// Fired is how many responses have been withheld so far.
func (i *Injector) Fired() int { return int(i.fired.Load()) }

func (i *Injector) consider(r kmsg.Request) (Action, bool) {
	i.mu.Lock()
	defer i.mu.Unlock()
	for _, ru := range i.rules {
		if ru.done || !ru.match(r) {
			continue
		}
		ru.seen++
		if ru.seen == ru.nth {
			ru.done = true
			return ru.action, true
		}
	}
	return 0, false
}

// ListenFn is passed to kfake.ListenFn.
func (i *Injector) ListenFn() func(network, address string) (net.Listener, error) {
	return func(network, address string) (net.Listener, error) {
		l, err := net.Listen(network, address)
		if err != nil {
			return nil, err
		}
		return &listener{Listener: l, inj: i}, nil
	}
}

type listener struct {
	net.Listener
	inj *Injector
}

func (l *listener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &conn{Conn: c, inj: l.inj, pending: make(map[int32]Action)}, nil
}

type conn struct {
	net.Conn
	inj *Injector

	mu      sync.Mutex
	buf     []byte
	pending map[int32]Action // correlation id -> what to do with its response
}

func (c *conn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.observe(p[:n])
	}
	return n, err
}

// observe reassembles request frames from the byte stream and marks the response of a
// matching request.
func (c *conn) observe(b []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.buf = append(c.buf, b...)
	for len(c.buf) >= 4 {
		size := int(binary.BigEndian.Uint32(c.buf))
		if len(c.buf) < 4+size {
			return
		}
		c.parse(c.buf[4 : 4+size])
		c.buf = c.buf[4+size:]
	}
}

func (c *conn) parse(frame []byte) {
	r := kbin.Reader{Src: frame}
	key, version, corr := r.Int16(), r.Int16(), r.Int32()
	_ = r.NullableString() // client id
	req := kmsg.RequestForKey(key)
	if req == nil {
		return
	}
	req.SetVersion(version)
	if req.IsFlexible() {
		kmsg.SkipTags(&r)
	}
	if err := req.ReadFrom(r.Src); err != nil {
		return
	}
	if action, ok := c.inj.consider(req); ok {
		c.pending[corr] = action
	}
}

// Write is called by kfake once per response; the first 8 bytes are size and correlation id.
func (c *conn) Write(p []byte) (int, error) {
	if len(p) >= 8 {
		corr := int32(binary.BigEndian.Uint32(p[4:8]))
		c.mu.Lock()
		action, ok := c.pending[corr]
		delete(c.pending, corr)
		c.mu.Unlock()
		if ok {
			c.inj.fired.Add(1)
			switch action {
			case CloseInsteadOfResponse:
				_ = c.Conn.Close()
				return 0, net.ErrClosed
			case DropResponse:
				return len(p), nil
			}
		}
	}
	return c.Conn.Write(p)
}
