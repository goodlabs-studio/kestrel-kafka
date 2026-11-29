// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// D6-02 and D6-03: what a protocol version means to a fault rule and to the broker. franz-go is the client because it can be
// pinned to an older release of the protocol (the Java client negotiates the newest both sides know); the ApiVersions answer a
// client works from is the broker's, so these are real negotiations, not stubs.

// producedAt runs one Produce of a client limited to the versions of an older Kafka release (or to the newest, when pinned is
// nil) against a session whose first Produce is answered MESSAGE_TOO_LARGE before it is applied, and returns the version the
// backend observed on that request, the answer the client saw, and the fault events of the rule.
func producedAt(t *testing.T, pinned *kversion.Versions) (version int32, told error, applied int) {
	t.Helper()
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	events := h.closeAndCollect("s1", func() {
		h.arm("s1", produceRule("too-large", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, returnError(10)))
		opts := []kgo.Opt{
			kgo.SeedBrokers(started.BootstrapAddresses...), kgo.DefaultProduceTopic("t"),
			kgo.DisableIdempotentWrite(), kgo.RecordRetries(0), kgo.RequestRetries(0),
		}
		if pinned != nil {
			opts = append(opts, kgo.MaxVersions(pinned))
		}
		cl, err := kgo.NewClient(opts...)
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		told = cl.ProduceSync(ctx, &kgo.Record{Value: []byte("v")}).FirstErr()
	})
	version = -1
	for _, ev := range events {
		if ro := ev.GetRequestObserved(); ro != nil && ro.ApiKey == 0 && version == -1 {
			version = ro.ApiVersion
		}
		if fa := ev.GetFaultApplied(); fa != nil && fa.RuleId == "too-large" {
			applied++
		}
	}
	return version, told, applied
}

func TestAFaultAppliesToAProduceAtAnOlderProtocolVersionAndTheVersionIsRecorded(t *testing.T) {
	older := kversion.V2_0_0()
	pinnedVersion, _ := older.LookupMaxKeyVersion(int16(kmsg.Produce))

	oldVersion, oldTold, oldApplied := producedAt(t, older)
	newVersion, newTold, newApplied := producedAt(t, nil)

	if oldVersion != int32(pinnedVersion) {
		t.Fatalf("the backend records the version the client spoke: pinned to Produce v%d, observed v%d", pinnedVersion, oldVersion)
	}
	if newVersion <= oldVersion {
		t.Fatalf("an unpinned client speaks a newer Produce than one pinned to Kafka 2.0 (v%d): observed v%d", oldVersion, newVersion)
	}
	if oldApplied != 1 || newApplied != 1 {
		t.Fatalf("the rule applies at every Produce version, once each: old %d, new %d", oldApplied, newApplied)
	}
	if oldTold == nil || newTold == nil {
		t.Fatalf("the answer reaches the client at either version: old %v, new %v", oldTold, newTold)
	}
}

// rawAnswer sends one frame and returns what came back: the body after the correlation id, or the error that ended the read.
func rawAnswer(t *testing.T, addr string, frame []byte) ([]byte, error) {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Write(frame); err != nil {
		return nil, err
	}
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	head := make([]byte, 8)
	if _, err := io.ReadFull(c, head); err != nil {
		return nil, err
	}
	body := make([]byte, binary.BigEndian.Uint32(head[:4])-4)
	if _, err := io.ReadFull(c, body); err != nil {
		return nil, err
	}
	return body, nil
}

func TestARequestAtAVersionTheBrokerDoesNotSpeakIsNeverServedAndTheConnectionIsClosedWithoutAnAnswer(t *testing.T) {
	// What kfake does with a version it does not speak is to drop the connection, where the protocol asks for UNSUPPORTED_VERSION
	// (35) on an ApiVersions request. That is the pinned behaviour, stated here: not an error answer, and never a service of the
	// request as another version. A client that needs the explicit answer cannot get it from this backend.
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	addr := started.BootstrapAddresses[0]

	var answers [2][]byte
	var errs [2]error
	records := 0
	events := h.closeAndCollect("s1", func() {
		req := kmsg.NewPtrApiVersionsRequest()
		req.SetVersion(99)
		answers[0], errs[0] = rawAnswer(t, addr, rawFrame(1, req))

		produce := kmsg.NewPtrProduceRequest()
		produce.SetVersion(99)
		produce.Acks = 1
		produce.TimeoutMillis = 5000
		topic := kmsg.NewProduceRequestTopic()
		topic.Topic = "t"
		part := kmsg.NewProduceRequestTopicPartition()
		part.Records = holdBatch("never")
		topic.Partitions = append(topic.Partitions, part)
		produce.Topics = append(produce.Topics, topic)
		answers[1], errs[1] = rawAnswer(t, addr, rawFrame(2, produce))

		consumer, err := kgo.NewClient(kgo.SeedBrokers(addr), kgo.ConsumeTopics("t"),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchMaxWait(200*time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		defer consumer.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		defer cancel()
		consumer.PollFetches(ctx).EachRecord(func(*kgo.Record) { records++ })
	})
	for i, name := range []string{"ApiVersions v99", "Produce v99"} {
		if errs[i] == nil || len(answers[i]) != 0 {
			t.Fatalf("%s: the connection is closed with no answer, got %d bytes (%v)", name, len(answers[i]), errs[i])
		}
	}
	var unsupported string
	closed := 0
	for _, ev := range events {
		if ro := ev.GetRequestObserved(); ro != nil && ro.ApiKey == 0 {
			if ro.ApiVersion != 99 {
				t.Fatalf("the only Produce observed is the one at v99: %v", ro)
			}
			unsupported = ro.RequestId
		}
		if cc := ev.GetConnectionClosed(); cc != nil {
			closed++
		}
	}
	if unsupported == "" {
		t.Fatal("the request is observed with the version it carried, so a scenario can see what was refused")
	}
	for _, ev := range events {
		if rw := ev.GetResponseWritten(); rw != nil && rw.RequestId == unsupported {
			t.Fatalf("a request at an unsupported version is never answered: %v", rw)
		}
	}
	if closed < 2 {
		t.Fatalf("each refused connection is closed and the close is recorded: %d closes in %d events", closed, len(events))
	}
	if records != 0 {
		t.Fatalf("a Produce at an unsupported version wrote %d record(s)", records)
	}
}
