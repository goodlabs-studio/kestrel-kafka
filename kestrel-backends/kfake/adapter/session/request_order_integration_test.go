// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package session

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/cluster"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/recorder"
)

// firstResponseSuspended suspends only the recording of the first response a connection is given, so the window between a client having
// read it and the session having recorded it is as wide as the test needs, and is ended by the test, not by a clock.
type firstResponseSuspended struct {
	cluster.TransportObserver
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	resumed sync.Once
}

func (o *firstResponseSuspended) resume() { o.resumed.Do(func() { close(o.release) }) }

func (o *firstResponseSuspended) ResponseWritten(requestID, connection string, code *int16, errs *cluster.ResponseErrors, bytes int, cause uint64) {
	first := false
	o.once.Do(func() { first = true })
	if first {
		close(o.entered) // the socket write has returned: the client can read the response now
		<-o.release
	}
	o.TransportObserver.ResponseWritten(requestID, connection, code, errs, bytes, cause)
}

func readResponse(conn io.Reader) error {
	var prefix [4]byte
	if _, err := io.ReadFull(conn, prefix[:]); err != nil {
		return err
	}
	_, err := io.CopyN(io.Discard, conn, int64(binary.BigEndian.Uint32(prefix[:])))
	return err
}

// The ordering a trace consumer relies on: a client sends its next request only after it has read the previous response, so the record of
// that response precedes the observation of that request. Here the client has read a response whose ResponseWritten is still being
// recorded and sends the next request; the request must not be observed, or answered, before the record, and once the recording
// completes the trace must hold the response before the request.
func TestARequestIsNeverObservedBeforeTheRecordOfAResponseItsClientHadRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		network := new(kfake.VirtualNetwork)
		s, err := New(context.Background(), "request-order", cluster.Spec{
			Brokers:   1,
			Topics:    []cluster.Topic{{Name: "t", Partitions: 1}},
			Major:     3,
			Minor:     7,
			Endpoints: cluster.Endpoints{BasePort: 9092},
			Network:   cluster.Network{Listen: network.Listen, Dial: network.DialContext},
		}, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)

		observer := &firstResponseSuspended{TransportObserver: transportObserver{s.obs}, entered: make(chan struct{}), release: make(chan struct{})}
		defer observer.resume() // registered before the observer is installed, so no failure path leaves a recording suspended
		s.cl.Transport().Observe(observer)

		conn, err := network.DialContext(context.Background(), "tcp", s.Addrs()[0])
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()

		// The virtual connection hands bytes over synchronously, so the client reads in its own goroutine.
		first := make(chan error, 1)
		go func() { first <- readResponse(conn) }()
		if _, err := conn.Write(metadataFrame()); err != nil {
			t.Fatal(err)
		}
		if err := <-first; err != nil {
			t.Fatalf("the client did not receive the first response: %v", err)
		}
		<-observer.entered // the client has the response; its record is suspended

		// The next request is on another connection, as when a client reads a coordinator's answer and then talks to a partition leader. On
		// the same connection the broker reads no request until it has finished writing (and recording) the previous response, so the order
		// holds by construction; across connections nothing but the recording itself orders them.
		other, err := network.DialContext(context.Background(), "tcp", s.Addrs()[0])
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = other.Close() }()
		second := make(chan error, 1)
		go func() { second <- readResponse(other) }()
		if _, err := other.Write(metadataFrame()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // every goroutine is blocked: the second request waits on the suspended record, and nothing else
		select {
		case err := <-second:
			t.Fatalf("the second request was answered (%v) while the response its client had read was not yet recorded", err)
		default:
		}

		observer.resume()
		synctest.Wait()
		if err := <-second; err != nil {
			t.Fatalf("the second request was not answered after the recording completed: %v", err)
		}

		sub, err := s.rec.Subscribe(recorder.From(1))
		if err != nil {
			t.Fatal(err)
		}
		defer sub.Close()
		var written, requested uint64
		var requests int
		for seq := s.rec.Oldest(); seq <= s.rec.Latest(); seq++ {
			ev, err := sub.Next(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			switch ev.Kind {
			case recorder.KindResponseWritten:
				if written == 0 {
					written = ev.Seq
				}
			case recorder.KindRequestObserved:
				requests++
				if requests == 2 {
					requested = ev.Seq
				}
			}
		}
		if written == 0 || requested == 0 {
			t.Fatalf("the trace lacks the first response (%d) or the second request (%d)", written, requested)
		}
		if written >= requested {
			t.Fatalf("the first response is recorded at %d, not before the request its client sent after reading it, observed at %d", written, requested)
		}
	})
}

// A control action taken after a client read a response must be sequenced after that response's record: Settle waits for it.
func TestAControlActionWaitsForTheRecordOfAResponseItsClientHadRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		network := new(kfake.VirtualNetwork)
		s, err := New(context.Background(), "settle", cluster.Spec{
			Brokers:   1,
			Topics:    []cluster.Topic{{Name: "t", Partitions: 1}},
			Major:     3,
			Minor:     7,
			Endpoints: cluster.Endpoints{BasePort: 9092},
			Network:   cluster.Network{Listen: network.Listen, Dial: network.DialContext},
		}, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)

		observer := &firstResponseSuspended{TransportObserver: transportObserver{s.obs}, entered: make(chan struct{}), release: make(chan struct{})}
		defer observer.resume()
		s.cl.Transport().Observe(observer)

		conn, err := network.DialContext(context.Background(), "tcp", s.Addrs()[0])
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		first := make(chan error, 1)
		go func() { first <- readResponse(conn) }()
		if _, err := conn.Write(metadataFrame()); err != nil {
			t.Fatal(err)
		}
		if err := <-first; err != nil {
			t.Fatalf("the client did not receive the response: %v", err)
		}
		<-observer.entered // the client has the response; its record is suspended

		settled := make(chan error, 1)
		go func() { settled <- s.Settle(context.Background()) }()
		synctest.Wait()
		select {
		case err := <-settled:
			t.Fatalf("a control action went ahead (%v) before the record of a response its client had read", err)
		default:
		}
		observer.resume()
		synctest.Wait()
		if err := <-settled; err != nil {
			t.Fatalf("the control action did not proceed once the recording completed: %v", err)
		}
	})
}

// When the recording of a response a client had read cannot settle within the bound, the request that follows is still served, but the
// order cannot be established, so the trace fails: no subscriber is given a trace that claims the request came after the response. A
// response whose client does not read it (here, whose recording never completes) stalls the request loop once, for the bound, and not for
// every request after it.
func TestARequestThatCannotBeOrderedAfterAnUnrecordedResponseFailsTheTraceInsteadOfClaimingTheOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		network := new(kfake.VirtualNetwork)
		s, err := New(context.Background(), "request-order-expiry", cluster.Spec{
			Brokers:   1,
			Topics:    []cluster.Topic{{Name: "t", Partitions: 1}},
			Major:     3,
			Minor:     7,
			Endpoints: cluster.Endpoints{BasePort: 9092},
			Network:   cluster.Network{Listen: network.Listen, Dial: network.DialContext},
		}, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)

		observer := &firstResponseSuspended{TransportObserver: transportObserver{s.obs}, entered: make(chan struct{}), release: make(chan struct{})}
		defer observer.resume()
		s.cl.Transport().Observe(observer)
		sub, err := s.rec.Subscribe(recorder.StartOfSession())
		if err != nil {
			t.Fatal(err)
		}
		defer sub.Close()

		request := func() chan error {
			conn, err := network.DialContext(context.Background(), "tcp", s.Addrs()[0])
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			answered := make(chan error, 1)
			go func() { answered <- readResponse(conn) }()
			if _, err := conn.Write(metadataFrame()); err != nil {
				t.Fatal(err)
			}
			return answered
		}
		if err := <-request(); err != nil {
			t.Fatalf("the client did not receive the first response: %v", err)
		}
		<-observer.entered // the client has the response; its record never completes in this test

		second := request()
		synctest.Wait()
		select {
		case <-second:
			t.Fatal("the second request was answered before the bound, while the order could still be established")
		default:
		}
		time.Sleep(time.Minute) // only the watchdog's bound passes; nothing is released
		if err := <-second; err != nil {
			t.Fatalf("a request whose order cannot be established must still be served: %v", err)
		}
		// The bound is spent once: the next request is not made to wait for it again.
		third := request()
		synctest.Wait()
		select {
		case err := <-third:
			if err != nil {
				t.Fatalf("the third request failed: %v", err)
			}
		default:
			t.Fatal("a later request waited for the bound again although the trace had already failed")
		}

		observer.resume()
		synctest.Wait()
		for {
			_, err := sub.Next(context.Background())
			if err == nil {
				continue
			}
			if !errors.Is(err, recorder.ErrRecorderFailed) {
				t.Fatalf("the trace must fail with the recorder failure, not complete or end otherwise: %v", err)
			}
			break
		}
	})
}

// The barrier waits on a response write that is blocked on its socket, not only on one whose recording is suspended: a client that sent a
// request and never reads the answer holds the write. A request of an unrelated client is then held for the bound, once, and the trace
// fails, rather than the unrelated request being observed as though the blocked response were ordered before it. This is the residual
// interference of the mechanism (docs/development/test-determinism.md, 8a): bounded, and failing closed, never silently wrong.
func TestAnUnrelatedClientThatDoesNotReadItsResponseHoldsTheRequestLoopOnceAndFailsTheTrace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		network := new(kfake.VirtualNetwork)
		s, err := New(context.Background(), "request-order-blocked-write", cluster.Spec{
			Brokers:   1,
			Topics:    []cluster.Topic{{Name: "t", Partitions: 1}},
			Major:     3,
			Minor:     7,
			Endpoints: cluster.Endpoints{BasePort: 9092},
			Network:   cluster.Network{Listen: network.Listen, Dial: network.DialContext},
		}, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)
		sub, err := s.rec.Subscribe(recorder.StartOfSession())
		if err != nil {
			t.Fatal(err)
		}
		defer sub.Close()

		dial := func() net.Conn {
			conn, err := network.DialContext(context.Background(), "tcp", s.Addrs()[0])
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			return conn
		}
		// The first client sends a request and never reads: the broker's write of the response blocks on the socket.
		silent := dial()
		go func() { _, _ = silent.Write(metadataFrame()) }()
		synctest.Wait()

		other := dial()
		answered := make(chan error, 1)
		go func() { answered <- readResponse(other) }()
		go func() { _, _ = other.Write(metadataFrame()) }()
		synctest.Wait()
		select {
		case <-answered:
			t.Fatal("the unrelated request was observed while a response write was blocked and the bound had not passed")
		default:
		}
		time.Sleep(time.Minute) // only the watchdog's bound passes
		if err := <-answered; err != nil {
			t.Fatalf("the unrelated request must still be served once the bound has passed: %v", err)
		}
		// Spent once: another unrelated request is not held again.
		third := dial()
		again := make(chan error, 1)
		go func() { again <- readResponse(third) }()
		go func() { _, _ = third.Write(metadataFrame()) }()
		synctest.Wait()
		select {
		case err := <-again:
			if err != nil {
				t.Fatalf("the third request failed: %v", err)
			}
		default:
			t.Fatal("a later request waited for the bound again")
		}
		_ = silent.Close() // lets the blocked write end
		synctest.Wait()
		for {
			_, err := sub.Next(context.Background())
			if err == nil {
				continue
			}
			if !errors.Is(err, recorder.ErrRecorderFailed) {
				t.Fatalf("the trace must fail with the recorder failure: %v", err)
			}
			break
		}
	})
}
