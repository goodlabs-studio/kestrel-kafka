// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// The backend's own requests (protocol-test capabilities, owner decision of 2026-11-24).
//
// Some of what the backend must report or change, kfake exposes only as a Kafka request: the state of a transaction is
// the answer to DescribeTransactions, and nothing exported says it otherwise. The sidecar may therefore put a request to
// its own cluster, as a client would, and read the genuine answer, which is the cluster's actual state and not a model
// of it. What matters is that such a request is never mistaken for the system under test's, and the other way round:
//
//   - Origin is established by the backend. The request travels on a connection the backend creates in process and hands
//     to kfake through the listener's own Accept (listener.own); it never touches a socket, so no client can make one,
//     and the transport marks the connection internal when it creates it, never by anything a request says. A client.id
//     is not read.
//   - The request loop lets it through untouched: the transport tells the engine and the executors that the request it
//     is handling is internal, and neither counts it, matches a rule against it, records it, binds it to a connection,
//     holds it nor answers it with an error. Its response is written as kfake wrote it, not patched or substituted, not
//     given an advertised host, and not recorded. The connection has no id, is on no port (no outage or removal reaches
//     it) and counts in no connection statistics.
//   - Its bytes cannot be taken for another connection's: the body carries a random tag that no other request has, so the
//     frame attribution of the other requests (byte identity, ADR-0013) is never made ambiguous by it.
//   - It is bounded, cancellable and owned by the cluster: a connection lives for one request, has a deadline, and is
//     closed with the cluster. It is never issued from inside a kfake callback, only from the goroutine of a caller,
//     which kfake serves from its own loop, so it cannot deadlock the loop it waits for.
//   - It reads, unless the caller says otherwise. A request that changes state is a mutation of its own, named by the
//     capability it implements.

// OwnRequestTimeout bounds one request of the backend's own, from its hand-over to kfake to the end of its answer.
var OwnRequestTimeout = 5 * time.Second

// ErrOwnRequest is wrapped by every failure of a request of the backend's own that is not the cluster's answer.
var ErrOwnRequest = errors.New("a request of the backend's own failed")

// ownTagKey is the tagged field that makes a request of the backend's own byte-unique. kfake ignores a tag it does not
// know, as a broker does.
const ownTagKey = 0x6b73 // "ks"

var ownCorrelation atomic.Int32

// ownRequest puts req to the broker listening at index (in the order the cluster has them) and returns its answer. The
// request must be flexible, so that it can carry the tag.
func (c *Cluster) ownRequest(ctx context.Context, listener int, req kmsg.Request) (kmsg.Response, error) {
	return c.ownRequestFor(ctx, listener, req, nil)
}

// Principal is who a request of the backend's own acts for: a client that has already authenticated on its own connection. The
// backend does not authenticate anyone: it carries the identity the client's connection completed, so the cluster authorises the
// request exactly as it would the client's, and never as the backend's own.
type Principal struct {
	User string
	Host string
}

// actingConn is the server side of a connection of the backend's own that acts for a principal; the listener reads it back when it
// admits the connection (admitOwn).
type actingConn struct {
	net.Conn
	principal Principal
}

// ownRequestFor is ownRequest on a connection that acts for the principal, or for nobody (the backend's own authority) when nil.
func (c *Cluster) ownRequestFor(ctx context.Context, listener int, req kmsg.Request, acting *Principal) (kmsg.Response, error) {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return nil, ErrClosed
	}
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrOwnRequest, err)
	}
	if !tagOwn(req, nonce) {
		return nil, fmt.Errorf("%w: %s is not a request the backend puts to its own cluster", ErrOwnRequest, kmsg.NameForKey(req.Key()))
	}
	if !req.IsFlexible() {
		return nil, fmt.Errorf("%w: %s v%d cannot carry a tag", ErrOwnRequest, kmsg.NameForKey(req.Key()), req.GetVersion())
	}
	client, server := net.Pipe()
	deadline := time.Now().Add(OwnRequestTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = client.SetDeadline(deadline)
	defer client.Close()
	var handed net.Conn = server
	if acting != nil {
		handed = &actingConn{Conn: server, principal: *acting}
	}
	if err := c.tr.handOver(ctx, listener, handed, deadline); err != nil {
		_ = server.Close()
		return nil, err
	}
	// A cancelled context closes the connection under the exchange.
	stop := context.AfterFunc(ctx, func() { _ = client.Close() })
	defer stop()
	resp, err := exchange(client, req, ownCorrelation.Add(1))
	if err != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return resp, err
}

// handOver gives kfake the server side of a connection through the Accept of the listener at index.
func (t *Transport) handOver(ctx context.Context, index int, server net.Conn, deadline time.Time) error {
	t.mu.Lock()
	if t.shutdown || index < 0 || index >= len(t.listeners) {
		t.mu.Unlock()
		return fmt.Errorf("%w: the cluster has no broker %d to ask", ErrOwnRequest, index)
	}
	l := t.listeners[index]
	t.mu.Unlock()
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case l.own <- server:
		return nil
	case <-l.done:
		return fmt.Errorf("%w: the broker left the cluster", ErrOwnRequest)
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return fmt.Errorf("%w: the broker did not accept the connection in time", ErrOwnRequest)
	}
}

// ownListeners is how many brokers a request of the backend's own can be put to.
func (t *Transport) ownListeners() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.listeners)
}

// tagOwn makes req byte-unique with nonce, and reports whether the backend puts that request to its own cluster at all:
// the list is closed, and a request is added to it with the capability that needs it.
func tagOwn(req kmsg.Request, nonce []byte) bool {
	switch r := req.(type) {
	case *kmsg.FetchRequest:
		r.UnknownTags.Set(ownTagKey, nonce)
		return true
	case *kmsg.DescribeTransactionsRequest:
		r.UnknownTags.Set(ownTagKey, nonce)
		return true
	case *kmsg.MetadataRequest:
		r.UnknownTags.Set(ownTagKey, nonce)
		return true
	case *kmsg.FindCoordinatorRequest:
		r.UnknownTags.Set(ownTagKey, nonce)
		return true
	case *kmsg.CreateTopicsRequest:
		r.UnknownTags.Set(ownTagKey, nonce)
		return true
	case *kmsg.DeleteTopicsRequest:
		r.UnknownTags.Set(ownTagKey, nonce)
		return true
	case *kmsg.CreatePartitionsRequest:
		r.UnknownTags.Set(ownTagKey, nonce)
		return true
	case *kmsg.DescribeUserSCRAMCredentialsRequest:
		r.UnknownTags.Set(ownTagKey, nonce)
		return true
	case *kmsg.AlterUserSCRAMCredentialsRequest:
		r.UnknownTags.Set(ownTagKey, nonce)
		return true
	}
	return false
}

// exchange writes one request and reads its response on a connection nothing else uses.
func exchange(conn net.Conn, req kmsg.Request, corr int32) (kmsg.Response, error) {
	body := req.AppendTo(nil)
	header := kbin.AppendInt16(nil, req.Key())
	header = kbin.AppendInt16(header, req.GetVersion())
	header = kbin.AppendInt32(header, corr)
	header = kbin.AppendNullableString(header, nil)
	header = append(header, 0) // an empty tag buffer: the header of a flexible request
	frame := kbin.AppendInt32(nil, int32(len(header)+len(body)))
	frame = append(append(frame, header...), body...)
	if _, err := conn.Write(frame); err != nil {
		return nil, fmt.Errorf("%w: writing the request: %v", ErrOwnRequest, err)
	}
	var size [4]byte
	if _, err := io.ReadFull(conn, size[:]); err != nil {
		return nil, fmt.Errorf("%w: reading the answer: %v", ErrOwnRequest, err)
	}
	n := int(uint32(size[0])<<24 | uint32(size[1])<<16 | uint32(size[2])<<8 | uint32(size[3]))
	if n < 4 || n > 1<<24 {
		return nil, fmt.Errorf("%w: an answer of %d bytes", ErrOwnRequest, n)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(conn, buf); err != nil {
		return nil, fmt.Errorf("%w: reading the answer: %v", ErrOwnRequest, err)
	}
	r := kbin.Reader{Src: buf}
	if got := r.Int32(); got != corr {
		return nil, fmt.Errorf("%w: the answer is for request %d, not %d", ErrOwnRequest, got, corr)
	}
	resp := req.ResponseKind()
	resp.SetVersion(req.GetVersion())
	if resp.IsFlexible() {
		kmsg.SkipTags(&r)
	}
	if err := resp.ReadFrom(r.Src); err != nil {
		return nil, fmt.Errorf("%w: the answer cannot be read: %v", ErrOwnRequest, err)
	}
	return resp, nil
}
