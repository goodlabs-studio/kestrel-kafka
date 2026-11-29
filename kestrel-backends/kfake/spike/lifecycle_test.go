// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package spike

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Spike 6: cancellation, cleanup and session isolation.
//
// KESTREL need: hold a request and release it, never hang when a session is closed with
// requests held, know exactly which holds can deadlock, and run independent sessions side
// by side.

// sleepOn holds the nth Produce request until release is closed, and signals held when the
// request is being held.
func sleepOn(c *kfake.Cluster, n int, release <-chan struct{}) (held <-chan struct{}) {
	h := make(chan struct{})
	var seen int
	c.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		seen++
		if seen != n {
			return nil, nil, false
		}
		close(h)
		c.SleepControl(func() { <-release })
		return nil, nil, false
	})
	return h
}

func TestHeldRequestIsReleasedAndThenProcessed(t *testing.T) {
	c := newCluster(t)
	cl := newClient(t, c)
	release := make(chan struct{})
	held := sleepOn(c, 2, release)

	mustProduce(t, cl, 0, "r1")

	done := make(chan error, 1)
	go func() { done <- produce(t, cl, 0, "r2") }()

	<-held
	select {
	case err := <-done:
		t.Fatalf("produce returned while held (err=%v)", err)
	case <-time.After(300 * time.Millisecond):
	}
	// Held means not applied: the record is not in the log yet.
	expect(t, "high watermark while held", c.PartitionInfo(topic, 0).HighWatermark, 1)

	close(release)
	if err := <-done; err != nil {
		t.Fatalf("produce after release: %v", err)
	}
	expect(t, "contents", stored(t, c, 0), []string{"r1", "r2"})
}

// Closing a cluster that still has held requests must not hang, and the client waiting on
// the held request must be released.
func TestCloseWithAHeldRequestDoesNotHang(t *testing.T) {
	c, err := kfake.NewCluster(kfake.NumBrokers(3), kfake.SeedTopics(2, topic))
	if err != nil {
		t.Fatal(err)
	}
	// No retries: otherwise the client keeps retrying against the closed cluster. That is
	// client behavior, not the cluster failing to release the connection.
	cl := newClient(t, c, kgo.RecordRetries(0), kgo.DisableIdempotentWrite())
	held := sleepOn(c, 2, make(chan struct{})) // never released by the test

	mustProduce(t, cl, 0, "r1")
	done := make(chan error, 1)
	go func() {
		pctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		done <- cl.ProduceSync(pctx, &kgo.Record{Topic: topic, Partition: 0, Value: []byte("r2")}).FirstErr()
	}()
	<-held

	closed := make(chan struct{})
	start := time.Now()
	go func() { c.Close(); close(closed) }()
	select {
	case <-closed:
		t.Logf("Close returned after %v with a held request", time.Since(start).Round(time.Millisecond))
	case <-time.After(5 * time.Second):
		t.Fatal("Close hung with a held request")
	}

	select {
	case err := <-done:
		t.Logf("held produce ended with: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the client waiting on the held request was never released")
	}
}

// Requests on one connection are answered in order, so holding a request until a later
// request on the same connection arrives can never finish. This is the hazard the kfake
// docs describe. A raw TCP client pipelines two Metadata requests on one connection, so
// the result does not depend on how franz-go schedules its own requests.

// metadataFrame builds a Metadata v4 request frame (a non-flexible version, so no header tags).
func metadataFrame(corr int32) []byte {
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(4)
	b := []byte{0, 0, 0, 0}
	b = kbin.AppendInt16(b, req.Key())
	b = kbin.AppendInt16(b, req.GetVersion())
	b = kbin.AppendInt32(b, corr)
	id := "spike"
	b = kbin.AppendNullableString(b, &id)
	b = req.AppendTo(b)
	binary.BigEndian.PutUint32(b[:4], uint32(len(b)-4))
	return b
}

// readCorr reads one response frame and returns its correlation id.
func readCorr(t *testing.T, conn net.Conn) int32 {
	t.Helper()
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	head := make([]byte, 8)
	if _, err := io.ReadFull(conn, head); err != nil {
		t.Fatalf("read response header: %v", err)
	}
	rest := make([]byte, binary.BigEndian.Uint32(head[:4])-4)
	if _, err := io.ReadFull(conn, rest); err != nil {
		t.Fatalf("read response body: %v", err)
	}
	return int32(binary.BigEndian.Uint32(head[4:8]))
}

// pipelineTwoMetadataRequests holds the first Metadata request until release is closed,
// sends two requests back to back on one connection, and reports whether the second request
// reached a control function while the first was held, and the order responses arrived in.
func pipelineTwoMetadataRequests(t *testing.T, c *kfake.Cluster) (secondReachedWhileHeld bool, responseOrder []int32) {
	t.Helper()
	release := make(chan struct{})
	second := make(chan struct{})
	var seen int
	c.ControlKey(int16(kmsg.Metadata), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		seen++
		switch seen {
		case 1:
			c.SleepControl(func() { <-release })
		case 2:
			close(second)
		}
		return nil, nil, false
	})

	conn, err := net.Dial("tcp", c.ListenAddrs()[0])
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write(append(metadataFrame(1), metadataFrame(2)...)); err != nil {
		t.Fatal(err)
	}

	select {
	case <-second:
		secondReachedWhileHeld = true
	case <-time.After(1500 * time.Millisecond):
	}
	close(release)

	// Whatever was handled early, the responses must still arrive in request order.
	responseOrder = []int32{readCorr(t, conn), readCorr(t, conn)}
	return secondReachedWhileHeld, responseOrder
}

func TestHoldingARequestBlocksLaterRequestsOnTheSameConnection(t *testing.T) {
	c := newCluster(t, kfake.NumBrokers(1))
	reached, order := pipelineTwoMetadataRequests(t, c)
	if reached {
		t.Fatal("the second request was handled while the first was held; expected it to wait")
	}
	expect(t, "response order", order, []int32{1, 2})
}

func TestSleepOutOfOrderLetsLaterRequestsRunWhileOneIsHeld(t *testing.T) {
	c := newCluster(t, kfake.NumBrokers(1), kfake.SleepOutOfOrder())
	reached, order := pipelineTwoMetadataRequests(t, c)
	if !reached {
		t.Fatal("with SleepOutOfOrder the second request should be handled while the first is held")
	}
	expect(t, "response order", order, []int32{1, 2})
}

// Sessions: two clusters in one process share nothing.
func TestConcurrentClustersAreIsolated(t *testing.T) {
	a, b := newCluster(t), newCluster(t)

	for _, addr := range a.ListenAddrs() {
		for _, other := range b.ListenAddrs() {
			if addr == other {
				t.Fatalf("clusters share listen address %s", addr)
			}
		}
	}

	clA, clB := newClient(t, a), newClient(t, b)
	// A fault on A must not touch B.
	hA := a.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Produce}, Observe: true, Count: -1})
	hB := b.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Produce}, Observe: true, Count: -1})
	mustProduce(t, clA, 0, "a1")
	mustProduce(t, clA, 0, "a2")
	mustProduce(t, clB, 0, "b1")
	expect(t, "hits on A", hA.Hits(), 2)
	expect(t, "hits on B", hB.Hits(), 1)

	// Closing A must not disturb B.
	a.Close()
	mustProduce(t, clB, 0, "b2")
	expect(t, "contents of B", stored(t, b, 0), []string{"b1", "b2"})
}

// Cost of a session, for the report: starting a three-broker cluster and completing a
// first produce.
func TestSessionStartupCost(t *testing.T) {
	start := time.Now()
	c := newCluster(t)
	started := time.Since(start)

	cl := newClient(t, c)
	mustProduce(t, cl, 0, "r1")
	firstProduce := time.Since(start)

	t.Logf("start 3-broker cluster: %v; to first acknowledged produce: %v",
		started.Round(time.Microsecond), firstProduce.Round(time.Millisecond))
	if firstProduce > 3*time.Second {
		t.Fatalf("session startup is unexpectedly slow: %v", firstProduce)
	}
}
