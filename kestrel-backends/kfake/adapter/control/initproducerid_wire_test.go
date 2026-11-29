// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// initProducerIDAnswer is one InitProducerId response frame as it is on the wire, decoded by hand (not by a Kafka client).
type initProducerIDAnswer struct {
	correlation   int32
	errorCode     int16
	producerID    int64
	producerEpoch int16
	size          int
}

// initProducerIDExchange sends one InitProducerId v4 request of an idempotent producer (no transactional id) on c and reads
// the response frame. Response header v1 (flexible) is the correlation id and tagged fields; body v4 is the throttle time
// (int32), error code (int16), producer id (int64) and producer epoch (int16).
func initProducerIDExchange(t *testing.T, c net.Conn, corr int32) initProducerIDAnswer {
	t.Helper()
	req := kmsg.NewPtrInitProducerIDRequest()
	req.SetVersion(4)
	req.TransactionalID = nil
	req.TransactionTimeoutMillis = 2147483647
	header := binary.BigEndian.AppendUint16(nil, uint16(req.Key()))
	header = binary.BigEndian.AppendUint16(header, uint16(req.GetVersion()))
	header = binary.BigEndian.AppendUint32(header, uint32(corr))
	header = binary.BigEndian.AppendUint16(header, 0xffff) // null client id
	header = append(header, 0)                             // tagged fields
	body := req.AppendTo(nil)
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(header)+len(body)))
	if _, err := c.Write(append(append(frame, header...), body...)); err != nil {
		t.Fatal(err)
	}
	_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
	var size [4]byte
	if _, err := io.ReadFull(c, size[:]); err != nil {
		t.Fatal(err)
	}
	resp := make([]byte, binary.BigEndian.Uint32(size[:]))
	if _, err := io.ReadFull(c, resp); err != nil {
		t.Fatal(err)
	}
	const wantLen = 4 + 1 + 4 + 2 + 8 + 2 + 1 // header, throttle, error, producer id, epoch, body tagged fields
	if len(resp) != wantLen || resp[4] != 0 {
		t.Fatalf("an InitProducerId v4 response is %d bytes with no header tags, got %d bytes: % x", wantLen, len(resp), resp)
	}
	return initProducerIDAnswer{
		correlation:   int32(binary.BigEndian.Uint32(resp[0:4])),
		errorCode:     int16(binary.BigEndian.Uint16(resp[9:11])),
		producerID:    int64(binary.BigEndian.Uint64(resp[11:19])),
		producerEpoch: int16(binary.BigEndian.Uint16(resp[19:21])),
		size:          len(resp),
	}
}

// An InitProducerId error is, on the wire and whatever a client does with it afterwards, a single synthetic answer: the response
// of the first request carries exactly the code, the request's correlation id and a response that names no producer (id and epoch -1: evidence of the response fields, not of the producer-id state, which rests on the typed-answer control returning the response as handled, adapter/cluster/cluster.go); the
// rule fires once; the next request on the same connection is processed normally and is given a producer id; and the trace
// attributes the answer to the request, the match and the fault (#282). What a Kafka client then does with the code (the Java
// producer re-initialises on 31 and 53, and fails only a record already buffered when the answer is handled) is client recovery,
// shown by the contract's client scenarios, not a property of the backend's fault.
func TestAnInitProducerIdErrorIsAnsweredOnTheWireWithTheCodeOnceAndTheConnectionStaysUsable(t *testing.T) {
	for _, code := range []int32{15, 31, 51, 53} {
		code := code
		t.Run(errName(code), func(t *testing.T) {
			h := newHarness(t, control.Options{})
			started := h.start("s1", spec(1, nil))
			h.arm("s1", &wire.FaultRule{
				RuleId: "initpid",
				Selector: &wire.RequestSelector{
					ApiKey: 22, OccurrenceNth: 1, OccurrenceScope: wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER,
				},
				Phase:  wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY,
				Action: returnError(code),
			})

			var first, second initProducerIDAnswer
			events := h.closeAndCollect("s1", func() {
				c, err := net.Dial("tcp", started.BootstrapAddresses[0])
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()
				first = initProducerIDExchange(t, c, 7)
				second = initProducerIDExchange(t, c, 8)
			})

			if first.correlation != 7 || int32(first.errorCode) != code || first.producerID != -1 || first.producerEpoch != -1 {
				t.Fatalf("the first InitProducerId is answered with its own correlation id, error %d and a response naming no producer, got %+v", code, first)
			}
			if second.correlation != 8 || second.errorCode != 0 || second.producerID < 0 || second.producerEpoch < 0 {
				t.Fatalf("the rule fired once, so the next request on the same connection is processed normally and given a producer id, got %+v", second)
			}

			var requests []string
			var matched, applied int
			var faulted string
			var written = map[string]*wire.ScenarioEvent{}
			for _, ev := range events {
				switch {
				case ev.GetRequestObserved() != nil && ev.GetRequestObserved().ApiKey == 22:
					requests = append(requests, ev.GetRequestObserved().RequestId)
				case ev.GetRuleMatched() != nil:
					matched++
					faulted = ev.GetRuleMatched().RequestId
				case ev.GetFaultApplied() != nil:
					applied++
					if ev.GetFaultApplied().RequestId != faulted || ev.GetFaultApplied().Phase != wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY {
						t.Fatalf("the fault is applied to the request that matched, before apply: %v", ev)
					}
				case ev.GetResponseWritten() != nil:
					written[ev.GetResponseWritten().RequestId] = ev
				}
			}
			if len(requests) != 2 || matched != 1 || applied != 1 || faulted != requests[0] {
				t.Fatalf("one rule match and one applied fault, on the first of two InitProducerId requests: requests %v, matched %d, applied %d, faulted %q", requests, matched, applied, faulted)
			}
			w := written[requests[0]]
			if w == nil || w.GetResponseWritten().ErrorCode == nil || *w.GetResponseWritten().ErrorCode != code {
				t.Fatalf("the response written for the faulted request records error %d: %v", code, w)
			}
			if cause := causeOf(t, events, w); cause.GetFaultApplied() == nil {
				t.Fatalf("a response a fault produced is caused by that fault, got %v", cause)
			}
			if w2 := written[requests[1]]; w2 == nil || w2.GetResponseWritten().ErrorCode != nil {
				t.Fatalf("the second request is answered without an error: %v", w2)
			}
		})
	}
}

func errName(code int32) string {
	switch code {
	case 15:
		return "COORDINATOR_NOT_AVAILABLE"
	case 31:
		return "CLUSTER_AUTHORIZATION_FAILED"
	case 51:
		return "CONCURRENT_TRANSACTIONS"
	case 53:
		return "TRANSACTIONAL_ID_AUTHORIZATION_FAILED"
	}
	return "code"
}
