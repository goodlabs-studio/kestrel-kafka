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
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// G05: the answers of SaslHandshake (17), PushTelemetry (72), DescribeConfigs (32) and OffsetForLeaderEpoch (23) carry the error
// identity of the frame that was written, on the ResponseWritten event of the request they answer.

// plainExchange writes one request with the plain (not flexible) header and reads its answer past the correlation id. The
// connection is closed by the caller's cleanup; closed says whether the broker closed it after the answer.
func plainExchange(t *testing.T, addr string, req kmsg.Request, version int16) (body []byte, closedAfter bool) {
	t.Helper()
	return plainExchangeVia(t, func(a string) (net.Conn, error) { return net.DialTimeout("tcp", a, 5*time.Second) }, addr, req, version)
}

// plainExchange is plainExchange on the harness's network.
func (h *harness) plainExchange(addr string, req kmsg.Request, version int16) (body []byte, closedAfter bool) {
	h.t.Helper()
	if h.vnet == nil {
		return plainExchange(h.t, addr, req, version)
	}
	return plainExchangeVia(h.t, func(a string) (net.Conn, error) { return h.vnet.DialContext(context.Background(), "tcp", a) }, addr, req, version)
}

func plainExchangeVia(t *testing.T, dial func(string) (net.Conn, error), addr string, req kmsg.Request, version int16) (body []byte, closedAfter bool) {
	t.Helper()
	req.SetVersion(version)
	frame := binary.BigEndian.AppendUint16(nil, uint16(req.Key()))
	frame = binary.BigEndian.AppendUint16(frame, uint16(version))
	frame = binary.BigEndian.AppendUint32(frame, 79)
	frame = binary.BigEndian.AppendUint16(frame, 0xffff) // a null client id
	frame = append(frame, req.AppendTo(nil)...)
	c, err := dial(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := c.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(frame))), frame...)); err != nil {
		t.Fatal(err)
	}
	size := make([]byte, 4)
	if _, err := io.ReadFull(c, size); err != nil {
		t.Fatalf("the broker answered nothing: %v", err)
	}
	answer := make([]byte, binary.BigEndian.Uint32(size))
	if _, err := io.ReadFull(c, answer); err != nil {
		t.Fatal(err)
	}
	one := make([]byte, 1)
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, rerr := c.Read(one)
	return answer[4:], rerr == io.EOF
}

// answered collects the events of a session until n responses to requests of api have been recorded.
func (h *harness) answered(id string, api int32, n int) []*wire.ScenarioEvent_ResponseWritten {
	h.t.Helper()
	requests := map[string]int32{}
	var out []*wire.ScenarioEvent_ResponseWritten
	h.collectUntil(id, func(ev *wire.ScenarioEvent) bool {
		if ro := ev.GetRequestObserved(); ro != nil {
			requests[ro.RequestId] = ro.ApiKey
		}
		if rw := ev.GetResponseWritten(); rw != nil && requests[rw.RequestId] == api {
			out = append(out, rw)
		}
		return len(out) >= n
	})
	return out
}

func topLevel(t *testing.T, rw *wire.ScenarioEvent_ResponseWritten) int32 {
	t.Helper()
	if rw.GetErrors() == nil || rw.GetErrors().TopLevelErrorCode == nil {
		t.Fatalf("the response reports no top-level code: %+v", rw)
	}
	return *rw.GetErrors().TopLevelErrorCode
}

func TestASaslHandshakeIsReportedWithTheCodeItWasAnswered(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))

	accepted := kmsg.NewPtrSASLHandshakeRequest()
	accepted.Mechanism = "PLAIN"
	if body, _ := plainExchange(t, started.BootstrapAddresses[0], accepted, 1); binary.BigEndian.Uint16(body[:2]) != 0 {
		t.Fatalf("premise: kfake accepts PLAIN at the handshake: %d", binary.BigEndian.Uint16(body[:2]))
	}
	refused := kmsg.NewPtrSASLHandshakeRequest()
	refused.Mechanism = "NO-SUCH-MECHANISM"
	if body, _ := plainExchange(t, started.BootstrapAddresses[0], refused, 1); binary.BigEndian.Uint16(body[:2]) != 33 {
		t.Fatalf("premise: kfake refuses an unknown mechanism: %d", binary.BigEndian.Uint16(body[:2]))
	}

	got := h.answered("s1", 17, 2)
	if topLevel(t, got[0]) != 0 || len(got[0].GetErrors().Entities) != 0 {
		t.Fatalf("an accepted handshake reports a carried NONE and nothing else: %+v", got[0])
	}
	if topLevel(t, got[1]) != 33 {
		t.Fatalf("a refused mechanism reports UNSUPPORTED_SASL_MECHANISM: %+v", got[1])
	}
}

// The transport itself answers a handshake for a mechanism the cluster does not offer (kfake would have accepted it) and then
// closes the connection: the event reports the code of the frame written, and is attributed to that handshake.
// It runs over the in-memory network in a bubble, where the two seconds the helper waits to see whether the broker closes are virtual.
// Over real TCP the handshake answer is TestASaslHandshakeIsReportedWithTheCodeItWasAnswered.
func TestASubstitutedUnsupportedMechanismAnswerIsReportedAsWrittenAndAttributedToItsRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newVirtualHarness(t, control.Options{})
		s := vspec(1)
		s.Security = &wire.SecuritySpec{Sasl: &wire.SaslSpec{Users: []*wire.SaslUser{
			{Mechanism: wire.SaslMechanism_SASL_MECHANISM_PLAIN, Name: "alice", Password: "pw"}}}}
		started := h.start("s1", s)

		notOffered := kmsg.NewPtrSASLHandshakeRequest()
		notOffered.Mechanism = "SCRAM-SHA-256" // a mechanism kfake supports, that no user of this cluster has
		body, closed := h.plainExchange(started.BootstrapAddresses[0], notOffered, 1)
		if binary.BigEndian.Uint16(body[:2]) != 33 || !closed {
			t.Fatalf("premise: the transport answers 33 and closes the connection (code %d, closed %v)", binary.BigEndian.Uint16(body[:2]), closed)
		}
		offered := kmsg.NewPtrSASLHandshakeRequest()
		offered.Mechanism = "PLAIN"
		if body, _ := h.plainExchange(started.BootstrapAddresses[0], offered, 1); binary.BigEndian.Uint16(body[:2]) != 0 {
			t.Fatalf("premise: a mechanism the cluster offers is accepted: %d", binary.BigEndian.Uint16(body[:2]))
		}

		var ids []string
		apis := map[string]int32{}
		var writtenFor []*wire.ScenarioEvent_ResponseWritten
		h.collectUntil("s1", func(ev *wire.ScenarioEvent) bool {
			if ro := ev.GetRequestObserved(); ro != nil {
				apis[ro.RequestId] = ro.ApiKey
				if ro.ApiKey == 17 {
					ids = append(ids, ro.RequestId)
				}
			}
			if rw := ev.GetResponseWritten(); rw != nil && apis[rw.RequestId] == 17 {
				writtenFor = append(writtenFor, rw)
			}
			return len(writtenFor) >= 2
		})
		if len(ids) != 2 {
			t.Fatalf("two handshakes were observed, got %v", ids)
		}
		if writtenFor[0].RequestId != ids[0] || writtenFor[1].RequestId != ids[1] {
			t.Fatalf("each answer is attributed to its own handshake: %v vs %v/%v", ids, writtenFor[0].RequestId, writtenFor[1].RequestId)
		}
		if topLevel(t, writtenFor[0]) != 33 {
			t.Fatalf("the substituted answer reports the code of the frame written (33): %+v", writtenFor[0].GetErrors())
		}
		if topLevel(t, writtenFor[1]) != 0 {
			t.Fatalf("an offered mechanism is accepted and reports NONE: %+v", writtenFor[1].GetErrors())
		}
	})
}

func TestAPushTelemetryUnderAnUnknownSubscriptionIsReportedWithItsTopLevelCode(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, &wire.KafkaRelease{Major: 4, Minor: 0}))
	push := kmsg.NewPtrPushTelemetryRequest()
	push.ClientInstanceID = [16]byte{9}
	push.SubscriptionID = 987654
	resp := kmsg.NewPtrPushTelemetryResponse()
	resp.SetVersion(0)
	if err := resp.ReadFrom(flexibleExchange(t, started.BootstrapAddresses[0], push, 0)); err != nil || resp.ErrorCode != 117 {
		t.Fatalf("premise: kfake answers UNKNOWN_SUBSCRIPTION_ID: %+v, %v", resp, err)
	}

	got := h.answered("s1", 72, 1)
	if topLevel(t, got[0]) != 117 || len(got[0].GetErrors().Entities) != 0 {
		t.Fatalf("the push reports its top-level code and no entities: %+v", got[0].GetErrors())
	}
}

func TestADescribeConfigsIsReportedPerResourceWithItsTypeAndName(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	req := kmsg.NewPtrDescribeConfigsRequest()
	for _, name := range []string{"t", "no-such-topic"} {
		r := kmsg.NewDescribeConfigsRequestResource()
		r.ResourceType = kmsg.ConfigResourceTypeTopic
		r.ResourceName = name
		req.Resources = append(req.Resources, r)
	}
	req.SetVersion(4)
	resp := kmsg.NewPtrDescribeConfigsResponse()
	resp.SetVersion(4)
	if err := resp.ReadFrom(flexibleExchange(t, started.BootstrapAddresses[0], req, 4)); err != nil || len(resp.Resources) != 2 ||
		resp.Resources[0].ErrorCode != 0 || resp.Resources[1].ErrorCode != 3 {
		t.Fatalf("premise: the existing topic is described and the missing one is UNKNOWN_TOPIC_OR_PARTITION: %+v, %v", resp.Resources, err)
	}

	got := h.answered("s1", 32, 1)[0].GetErrors()
	if got == nil || got.TopLevelErrorCode != nil {
		t.Fatalf("a DescribeConfigs response has no top-level code: %+v", got)
	}
	want := []struct {
		name string
		code int32
	}{{"t", 0}, {"no-such-topic", 3}}
	if len(got.Entities) != len(want) {
		t.Fatalf("one entity per resource: %+v", got.Entities)
	}
	for i, w := range want {
		r := got.Entities[i].GetConfigResource()
		if r == nil || r.Name != w.name || r.ResourceType != int32(kmsg.ConfigResourceTypeTopic) || got.Entities[i].ErrorCode != w.code {
			t.Fatalf("resource %d = %+v, want topic %q code %d", i, got.Entities[i], w.name, w.code)
		}
	}
}

func TestAnOffsetForLeaderEpochIsReportedPerPartition(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	req := kmsg.NewPtrOffsetForLeaderEpochRequest()
	req.ReplicaID = -1
	for _, name := range []string{"t", "no-such-topic"} {
		rt := kmsg.NewOffsetForLeaderEpochRequestTopic()
		rt.Topic = name
		rp := kmsg.NewOffsetForLeaderEpochRequestTopicPartition()
		rp.Partition = 0
		rp.CurrentLeaderEpoch = -1
		rp.LeaderEpoch = 0
		rt.Partitions = append(rt.Partitions, rp)
		req.Topics = append(req.Topics, rt)
	}
	req.SetVersion(4)
	resp := kmsg.NewPtrOffsetForLeaderEpochResponse()
	resp.SetVersion(4)
	if err := resp.ReadFrom(flexibleExchange(t, started.BootstrapAddresses[0], req, 4)); err != nil || len(resp.Topics) != 2 ||
		resp.Topics[0].Partitions[0].ErrorCode != 0 || resp.Topics[1].Partitions[0].ErrorCode != 3 {
		t.Fatalf("premise: the existing partition answers and the missing topic is UNKNOWN_TOPIC_OR_PARTITION: %+v, %v", resp.Topics, err)
	}

	got := h.answered("s1", 23, 1)[0].GetErrors()
	if got == nil || got.TopLevelErrorCode != nil || len(got.Entities) != 2 {
		t.Fatalf("one entity per partition and no top-level code: %+v", got)
	}
	for i, w := range []struct {
		topic string
		code  int32
	}{{"t", 0}, {"no-such-topic", 3}} {
		p := got.Entities[i].GetPartition()
		if p == nil || p.GetTopicName() != w.topic || p.Partition != 0 || got.Entities[i].ErrorCode != w.code {
			t.Fatalf("partition %d = %+v, want %q/0 code %d", i, got.Entities[i], w.topic, w.code)
		}
	}
}
