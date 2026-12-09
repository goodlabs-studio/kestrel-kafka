// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package session

import (
	"context"
	"encoding/binary"
	"io"
	"sync"
	"testing"
	"testing/synctest"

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
