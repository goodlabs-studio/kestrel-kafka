// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// Request holds and response holds (#125, #58, ADR-0015 section 3a), end to end over the control protocol:
// raw Kafka clients decide exactly when to send, to close and how, and the trace of the session is what the
// assertions read. Nothing here sleeps to wait for something: every wait polls a condition with a generous
// bound that is only ever spent on a failure.

const holdSettle = 30 * time.Second

func holdRequestAction() *wire.RuleAction {
	return &wire.RuleAction{Action: &wire.RuleAction_HoldRequest_{HoldRequest: &wire.RuleAction_HoldRequest{}}}
}

func withholdResponseAction() *wire.RuleAction {
	return &wire.RuleAction{Action: &wire.RuleAction_WithholdResponse_{WithholdResponse: &wire.RuleAction_WithholdResponse{}}}
}

// --- a raw Kafka client ---

func holdBatch(value string) []byte {
	var rec []byte
	rec = append(rec, 0)
	rec = binary.AppendVarint(rec, 0)
	rec = binary.AppendVarint(rec, 0)
	rec = binary.AppendVarint(rec, -1)
	rec = binary.AppendVarint(rec, int64(len(value)))
	rec = append(rec, value...)
	rec = binary.AppendVarint(rec, 0)
	record := binary.AppendVarint(nil, int64(len(rec)))
	record = append(record, rec...)

	now := uint64(time.Now().UnixMilli())
	var covered []byte
	covered = binary.BigEndian.AppendUint16(covered, 0)
	covered = binary.BigEndian.AppendUint32(covered, 0)
	covered = binary.BigEndian.AppendUint64(covered, now)
	covered = binary.BigEndian.AppendUint64(covered, now)
	covered = binary.BigEndian.AppendUint64(covered, ^uint64(0))
	covered = binary.BigEndian.AppendUint16(covered, 0xffff)
	covered = binary.BigEndian.AppendUint32(covered, 0xffffffff)
	covered = binary.BigEndian.AppendUint32(covered, 1)
	covered = append(covered, record...)

	var b []byte
	b = binary.BigEndian.AppendUint64(b, 0)
	b = binary.BigEndian.AppendUint32(b, uint32(4+1+4+len(covered)))
	b = binary.BigEndian.AppendUint32(b, 0xffffffff)
	b = append(b, 2)
	b = binary.BigEndian.AppendUint32(b, crc32.Checksum(covered, crc32.MakeTable(crc32.Castagnoli)))
	return append(b, covered...)
}

func rawFrame(corr int32, req kmsg.Request) []byte {
	header := binary.BigEndian.AppendUint16(nil, uint16(req.Key()))
	header = binary.BigEndian.AppendUint16(header, uint16(req.GetVersion()))
	header = binary.BigEndian.AppendUint32(header, uint32(corr))
	header = binary.BigEndian.AppendUint16(header, 0xffff)
	body := req.AppendTo(nil)
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(header)+len(body)))
	return append(append(frame, header...), body...)
}

func rawProduceFrame(corr int32, value string) []byte {
	req := kmsg.NewPtrProduceRequest()
	req.SetVersion(7)
	req.Acks = 1
	req.TimeoutMillis = 5000
	tp := kmsg.NewProduceRequestTopic()
	tp.Topic = "t"
	part := kmsg.NewProduceRequestTopicPartition()
	part.Partition = 0
	part.Records = holdBatch(value)
	tp.Partitions = append(tp.Partitions, part)
	req.Topics = append(req.Topics, tp)
	return rawFrame(corr, req)
}

func rawOffsetCommitFrame(corr int32, group string, offset int64) []byte {
	req := kmsg.NewPtrOffsetCommitRequest()
	req.SetVersion(7)
	req.Group, req.Generation = group, -1
	rt := kmsg.NewOffsetCommitRequestTopic()
	rt.Topic = "t"
	rp := kmsg.NewOffsetCommitRequestTopicPartition()
	rp.Partition, rp.Offset = 0, offset
	rt.Partitions = append(rt.Partitions, rp)
	req.Topics = append(req.Topics, rt)
	return rawFrame(corr, req)
}

type rawClient struct {
	t    *testing.T
	conn net.Conn
}

func dialRaw(t *testing.T, addr string) *rawClient {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, holdSettle)
	if err != nil {
		t.Fatal(err)
	}
	rc := &rawClient{t: t, conn: c}
	t.Cleanup(func() { _ = rc.conn.Close() })
	return rc
}

func (r *rawClient) send(frames ...[]byte) {
	r.t.Helper()
	for _, f := range frames {
		if _, err := r.conn.Write(f); err != nil {
			r.t.Fatalf("send: %v", err)
		}
	}
}

// response reads one response frame and returns its correlation id.
func (r *rawClient) response(limit time.Duration) (int32, error) {
	_ = r.conn.SetReadDeadline(time.Now().Add(limit))
	head := make([]byte, 8)
	if _, err := io.ReadFull(r.conn, head); err != nil {
		return 0, err
	}
	rest := make([]byte, binary.BigEndian.Uint32(head[:4])-4)
	if _, err := io.ReadFull(r.conn, rest); err != nil {
		return 0, err
	}
	return int32(binary.BigEndian.Uint32(head[4:8])), nil
}

func (r *rawClient) closeGracefully() { _ = r.conn.Close() }

func (r *rawClient) reset() {
	if tc, ok := r.conn.(*net.TCPConn); ok {
		_ = tc.SetLinger(0) // an RST rather than a FIN; an in-memory connection has only the one kind of close
	}
	_ = r.conn.Close()
}

// --- a tail of the session's trace ---

type tail struct {
	t      *testing.T
	mu     sync.Mutex
	cond   *sync.Cond
	events []*wire.ScenarioEvent
	err    error
	done   bool
}

// follow tails the session from its first event until the test ends.
func (h *harness) follow(id string) *tail {
	h.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	h.t.Cleanup(cancel)
	stream := h.observe(ctx, id, int64(1), 1<<20)
	if first, err := stream.Recv(); err != nil || first.GetSubscribed() == nil {
		h.t.Fatalf("Subscribed first: %v (%v)", first, err)
	}
	tl := &tail{t: h.t}
	tl.cond = sync.NewCond(&tl.mu)
	go func() {
		for {
			msg, err := stream.Recv()
			tl.mu.Lock()
			switch {
			case errors.Is(err, io.EOF):
				tl.done = true
			case err != nil:
				tl.err, tl.done = err, true
			default:
				tl.events = append(tl.events, msg.GetEvent())
			}
			tl.cond.Broadcast()
			finished := tl.done
			tl.mu.Unlock()
			if finished {
				return
			}
		}
	}()
	return tl
}

func (tl *tail) snapshot() []*wire.ScenarioEvent {
	tl.mu.Lock()
	defer tl.mu.Unlock()
	return append([]*wire.ScenarioEvent(nil), tl.events...)
}

// await returns the first event for which match holds, waiting for it to be recorded.
func (tl *tail) await(what string, match func(*wire.ScenarioEvent) bool) *wire.ScenarioEvent {
	tl.t.Helper()
	deadline := time.AfterFunc(holdSettle, func() {
		tl.mu.Lock()
		tl.err = errors.New("timed out")
		tl.cond.Broadcast()
		tl.mu.Unlock()
	})
	defer deadline.Stop()
	tl.mu.Lock()
	defer tl.mu.Unlock()
	seen := 0
	for {
		for ; seen < len(tl.events); seen++ {
			if match(tl.events[seen]) {
				return tl.events[seen]
			}
		}
		if tl.done || tl.err != nil {
			tl.t.Fatalf("%s: never recorded (%v); trace: %v", what, tl.err, summary(tl.events))
		}
		tl.cond.Wait()
	}
}

// awaitDone returns once the stream has ended (the session it follows is released), and fails if it ended with an error.
func (tl *tail) awaitDone(what string) {
	tl.t.Helper()
	deadline := time.AfterFunc(holdSettle, func() { // a bound on a hung test, not a verdict
		tl.mu.Lock()
		tl.err = errors.New("timed out")
		tl.cond.Broadcast()
		tl.mu.Unlock()
	})
	defer deadline.Stop()
	tl.mu.Lock()
	defer tl.mu.Unlock()
	for !tl.done && tl.err == nil {
		tl.cond.Wait()
	}
	if tl.err != nil {
		tl.t.Fatalf("%s: the stream failed: %v", what, tl.err)
	}
}

// awaitCount returns once n events for which match holds have been recorded and delivered.
func (tl *tail) awaitCount(what string, n int, match func(*wire.ScenarioEvent) bool) {
	tl.t.Helper()
	deadline := time.AfterFunc(holdSettle, func() { // a bound on a hung test, not a verdict
		tl.mu.Lock()
		tl.err = errors.New("timed out")
		tl.cond.Broadcast()
		tl.mu.Unlock()
	})
	defer deadline.Stop()
	tl.mu.Lock()
	defer tl.mu.Unlock()
	for count(tl.events, match) < n {
		if tl.done || tl.err != nil {
			tl.t.Fatalf("%s: %d recorded, want %d (%v); trace: %v", what, count(tl.events, match), n, tl.err, summary(tl.events))
		}
		tl.cond.Wait()
	}
}

func summary(events []*wire.ScenarioEvent) []string {
	var out []string
	for _, ev := range events {
		switch b := ev.Body.(type) {
		case *wire.ScenarioEvent_RuleArmed_:
			out = append(out, "armed")
		case *wire.ScenarioEvent_RequestObserved_:
			out = append(out, "req("+b.RequestObserved.RequestId+",api="+string(rune('0'+b.RequestObserved.ApiKey%10))+")")
		case *wire.ScenarioEvent_RuleMatched_:
			out = append(out, "matched")
		case *wire.ScenarioEvent_FaultApplied_:
			out = append(out, "applied("+b.FaultApplied.ActionKind+")")
		case *wire.ScenarioEvent_ResponseWritten_:
			out = append(out, "written("+b.ResponseWritten.RequestId+")")
		case *wire.ScenarioEvent_ConnectionClosed_:
			out = append(out, "closed("+b.ConnectionClosed.Reason.String()+")")
		case *wire.ScenarioEvent_RequestHoldResolved_:
			out = append(out, "hold-resolved("+b.RequestHoldResolved.State.String()+","+b.RequestHoldResolved.Cause.String()+")")
		case *wire.ScenarioEvent_ResponseWithheld_:
			out = append(out, "withheld")
		case *wire.ScenarioEvent_ResponseReleased_:
			out = append(out, "released("+b.ResponseReleased.State.String()+","+b.ResponseReleased.Cause.String()+")")
		}
	}
	return out
}

func isHoldResolved(ev *wire.ScenarioEvent) bool { return ev.GetRequestHoldResolved() != nil }
func isWithheld(ev *wire.ScenarioEvent) bool     { return ev.GetResponseWithheld() != nil }
func isReleased(ev *wire.ScenarioEvent) bool     { return ev.GetResponseReleased() != nil }

func count(events []*wire.ScenarioEvent, pred func(*wire.ScenarioEvent) bool) int {
	n := 0
	for _, ev := range events {
		if pred(ev) {
			n++
		}
	}
	return n
}

func (h *harness) release(id, rule string) (*wire.ReleaseHoldResponse, error) {
	h.t.Helper()
	return h.client.ReleaseHold(context.Background(), &wire.ReleaseHoldRequest{SessionId: id, RuleId: rule})
}

func (h *harness) mustRelease(id, rule string) *wire.ReleaseHoldResponse {
	h.t.Helper()
	resp, err := h.release(id, rule)
	if err != nil {
		h.t.Fatalf("release %s: %v", rule, err)
	}
	return resp
}

// highWatermark is the end offset of partition 0 of t, read with a ListOffsets request by an independent client.
func highWatermark(t *testing.T, addrs []string) int64 {
	t.Helper()
	return highWatermarkWith(t, addrs)
}

func highWatermarkWith(t *testing.T, addrs []string, extra ...kgo.Opt) int64 {
	t.Helper()
	cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(addrs...), kgo.RequestRetries(0)}, extra...)...)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	req := kmsg.NewPtrListOffsetsRequest()
	req.ReplicaID = -1
	rt := kmsg.NewListOffsetsRequestTopic()
	rt.Topic = "t"
	rp := kmsg.NewListOffsetsRequestTopicPartition()
	rp.Partition, rp.Timestamp = 0, -1
	rt.Partitions = append(rt.Partitions, rp)
	req.Topics = append(req.Topics, rt)
	ctx, cancel := context.WithTimeout(context.Background(), holdSettle)
	defer cancel()
	resp, err := cl.Request(ctx, req)
	if err != nil {
		t.Fatalf("ListOffsets: %v", err)
	}
	return resp.(*kmsg.ListOffsetsResponse).Topics[0].Partitions[0].Offset
}

// awaitHighWatermark returns once the partition end offset is want. It never polls: while the log is short of want it parks a Fetch
// at the end offset, which the broker answers when data arrives (an event of the broker), and reads the end offset again. The
// Fetch's own wait is only the bound on a test that would otherwise hang.
func awaitHighWatermark(t *testing.T, addrs []string, want int64, what string) {
	t.Helper()
	var cl *kgo.Client
	for {
		got := highWatermark(t, addrs)
		if got == want {
			return
		}
		if got > want {
			t.Fatalf("%s: the end offset is %d, past %d", what, got, want)
		}
		if cl == nil {
			cl = newKgo(t, addrs)
		}
		if r := <-parkedFetchAt(cl, got, int32((holdSettle*2/3)/time.Millisecond)); r.err != nil || r.records == 0 {
			t.Fatalf("%s: the end offset is %d, want %d, and nothing arrived: %+v", what, got, want, r)
		}
	}
}

// held starts a session with a hold rule on the first Produce, sends one on a raw connection, and returns once the
// hold has been established (its FaultApplied recorded).
func heldProduce(t *testing.T) (*harness, *tail, *rawClient, []string, *wire.ScenarioEvent) {
	t.Helper()
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	h.arm("s1", produceRule("hold", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, holdRequestAction()))
	tl := h.follow("s1")
	rc := dialRaw(t, started.BootstrapAddresses[0])
	rc.send(rawProduceFrame(1, "held"))
	applied := tl.await("the hold is established", isApplied)
	return h, tl, rc, started.BootstrapAddresses, applied
}

// Given a hold rule on the first Produce, when a Produce arrives, then FaultApplied records the hold (request
// scheduling) and the request is not applied while it is held; released twice, the second release returns the
// established result, exactly one RequestHoldResolved(Released) exists, the record is applied once, the client
// gets its response and the response is attributed to the request (scenarios 1 and 8).
func TestAHeldProduceIsNotAppliedUntilReleasedAndAReleaseIsRepeatable(t *testing.T) {
	h, tl, rc, addrs, applied := heldProduce(t)

	if applied.GetFaultApplied().ActionKind != "hold-request" ||
		applied.GetFaultApplied().Phase != wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY {
		t.Fatalf("the hold is recorded at before-apply as a hold-request: %v", applied)
	}
	if got := highWatermark(t, addrs); got != 0 {
		t.Fatalf("a held request is not applied: the end offset is %d", got)
	}
	// That the client got no response while the request was held is concluded below from the trace, not from a silence: the response
	// is written after the resolution that the release records (resolved.Sequence < written.Sequence), and the request is unapplied.

	first := h.mustRelease("s1", "hold")
	second := h.mustRelease("s1", "hold")
	for i, resp := range []*wire.ReleaseHoldResponse{first, second} {
		if len(resp.Holds) != 1 || resp.Holds[0].State != wire.HoldState_HOLD_STATE_RELEASED ||
			resp.Holds[0].Cause != wire.HoldCause_HOLD_CAUSE_RELEASE_REQUESTED {
			t.Fatalf("release %d returns the one hold released by request: %v", i+1, resp)
		}
	}
	if first.Holds[0].HoldId != second.Holds[0].HoldId {
		t.Fatalf("a repeated release names the same hold: %v then %v", first, second)
	}
	if corr, err := rc.response(holdSettle); err != nil || corr != 1 {
		t.Fatalf("the client gets the response to its request after the release: %d %v", corr, err)
	}
	awaitHighWatermark(t, addrs, 1, "the released request is applied exactly once")

	resolved := tl.await("the resolution", isHoldResolved).GetRequestHoldResolved()
	written := tl.await("the response", func(ev *wire.ScenarioEvent) bool {
		return ev.GetResponseWritten() != nil && ev.GetResponseWritten().RequestId == resolved.RequestId
	})
	events := tl.snapshot()
	if n := count(events, isHoldResolved); n != 1 {
		t.Fatalf("exactly one RequestHoldResolved, got %d: %v", n, summary(events))
	}
	if resolved.State != wire.HoldState_HOLD_STATE_RELEASED || resolved.Cause != wire.HoldCause_HOLD_CAUSE_RELEASE_REQUESTED ||
		resolved.RuleId != "hold" || resolved.HoldId != first.Holds[0].HoldId || resolved.RequestId != first.Holds[0].RequestId {
		t.Fatalf("the resolution names the hold, the rule and the request: %v", resolved)
	}
	if resolved.ConnectionId == "" || written.GetResponseWritten().GetConnectionId() != resolved.ConnectionId {
		t.Fatalf("the response is written to the connection the held request arrived on: %v and %v", resolved, written)
	}
	var resolvedEvent *wire.ScenarioEvent
	for _, ev := range events {
		if isHoldResolved(ev) {
			resolvedEvent = ev
		}
	}
	if cause := causeOf(t, events, resolvedEvent); cause.EventId != applied.EventId {
		t.Fatalf("the resolution is caused by the FaultApplied that established the hold, got %v", cause)
	}
	if resolvedEvent.Sequence >= written.Sequence {
		t.Fatalf("a released request is processed after its resolution is recorded: %v then %v", resolvedEvent, written)
	}
}

// Given a held Produce, when the client's data-plane connection is lost (closed, or reset), then exactly one
// RequestHoldResolved(Discarded, connection lost) exists, the record never reaches the log, and a later release
// returns the discard and processes nothing (scenario 2). The loss is detected while the request is held, not
// only afterwards.
func TestTheLossOfTheConnectionOfAHeldProduceDiscardsItAndItIsNeverProcessed(t *testing.T) {
	for name, lose := range map[string]func(*rawClient){
		"closed": (*rawClient).closeGracefully,
		"reset":  (*rawClient).reset,
	} {
		t.Run(name, func(t *testing.T) {
			h, tl, rc, addrs, _ := heldProduce(t)

			lose(rc)

			resolved := tl.await("the discard", isHoldResolved).GetRequestHoldResolved()
			if resolved.State != wire.HoldState_HOLD_STATE_DISCARDED || resolved.Cause != wire.HoldCause_HOLD_CAUSE_CONNECTION_LOST {
				t.Fatalf("a lost connection discards the held request: %v", resolved)
			}
			late := h.mustRelease("s1", "hold")
			if len(late.Holds) != 1 || late.Holds[0].State != wire.HoldState_HOLD_STATE_DISCARDED ||
				late.Holds[0].Cause != wire.HoldCause_HOLD_CAUSE_CONNECTION_LOST {
				t.Fatalf("a release after the discard returns the discard: %v", late)
			}
			if got := highWatermark(t, addrs); got != 0 {
				t.Fatalf("a discarded request is never processed: the end offset is %d", got)
			}
			events := tl.snapshot()
			if n := count(events, isHoldResolved); n != 1 {
				t.Fatalf("exactly one resolution, got %d: %v", n, summary(events))
			}
			for _, ev := range events {
				if w := ev.GetResponseWritten(); w != nil && w.RequestId == resolved.RequestId {
					t.Fatalf("a discarded request has no ResponseWritten: %v", summary(events))
				}
			}
			// The connection's close does not name the held request: a peer close is not the rule's doing.
			closed := tl.await("the close of the lost connection", func(ev *wire.ScenarioEvent) bool {
				return ev.GetConnectionClosed() != nil && ev.GetConnectionClosed().GetConnectionId() == resolved.ConnectionId
			}).GetConnectionClosed()
			if closed.Reason != wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_PEER || closed.RequestId != nil {
				t.Fatalf("the close is the peer's and names no request: %v", closed)
			}
		})
	}
}

// A request pipelined behind the held one on the same connection does not hide the loss of the connection
// (ADR-0018 required test 2, in the mode production runs: out-of-order sleeping).
func TestTheLossIsDetectedWhileAnotherRequestIsPipelinedBehindTheHeldOne(t *testing.T) {
	h, tl, rc, addrs, _ := heldProduce(t)
	rc.send(rawProduceFrame(2, "behind"))
	// Both frames must be read by the broker before the connection is lost, or the second is simply never read.
	tl.awaitCount("both Produce requests are observed", 2, func(ev *wire.ScenarioEvent) bool {
		return ev.GetRequestObserved() != nil && ev.GetRequestObserved().ApiKey == 0
	})

	rc.reset()

	resolved := tl.await("the discard", isHoldResolved).GetRequestHoldResolved()
	if resolved.State != wire.HoldState_HOLD_STATE_DISCARDED || resolved.Cause != wire.HoldCause_HOLD_CAUSE_CONNECTION_LOST {
		t.Fatalf("the loss is detected with a request pipelined behind: %v", resolved)
	}
	// What a pipelining client gets with SleepOutOfOrder, which production sets: the request behind the held one is
	// not held (the rule fires once) and is applied while the first waits. The held one never is.
	awaitHighWatermark(t, addrs, 1, "only the request that was behind the held one is applied")
	if late := h.mustRelease("s1", "hold"); late.Holds[0].State != wire.HoldState_HOLD_STATE_DISCARDED {
		t.Fatalf("the held request stays discarded: %v", late)
	}
	if got := highWatermark(t, addrs); got != 1 {
		t.Fatalf("the discarded request is never processed, even after a release: %d", got)
	}
}

// A held request does not block unrelated requests: another connection's Produce to the same partition, and a
// Metadata request, are served while it is held (ADR-0018 required test 1). The hold reorders across
// connections, which is its point.
func TestAHeldRequestDoesNotBlockUnrelatedRequests(t *testing.T) {
	h, tl, rc, addrs, _ := heldProduce(t)

	other := newProducer(t, addrs)
	if err := produce(other, "unrelated"); err != nil {
		t.Fatalf("a Produce on another connection is served while one is held: %v", err)
	}
	meta := dialRaw(t, addrs[0])
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(8) // not a flexible version: the raw client sends no tagged header fields
	meta.send(rawFrame(77, req))
	if corr, err := meta.response(holdSettle); err != nil || corr != 77 {
		t.Fatalf("a Metadata request is served while one is held: %d %v", corr, err)
	}
	if got := highWatermark(t, addrs); got != 1 {
		t.Fatalf("only the unrelated record is applied while the held one waits: %d", got)
	}

	h.mustRelease("s1", "hold")
	if _, err := rc.response(holdSettle); err != nil {
		t.Fatal(err)
	}
	awaitHighWatermark(t, addrs, 2, "the held record lands after the unrelated one")
	// The resolution is recorded before the release returns, but it reaches this collector over the observation stream,
	// which is asynchronous: wait for it before counting, or a loaded machine counts zero (seen on CI and reproduced
	// under CPU load). What is counted afterwards is still exactly one.
	tl.await("the release", isHoldResolved)
	if n := count(tl.snapshot(), isHoldResolved); n != 1 {
		t.Fatalf("one resolution, got %d", n)
	}
}

// Closing the session discards an unresolved hold, records it with its cause, and applies nothing (scenario 5).
// A rule whose hold was lost to the close is released afterwards with the same result.
func TestClosingTheSessionDiscardsAnUnresolvedHoldAndRecordsIt(t *testing.T) {
	h, _, _, addrs, _ := heldProduce(t)

	events := h.closeAndCollect("s1", func() {})

	var resolved *wire.ScenarioEvent
	for _, ev := range events {
		if isHoldResolved(ev) {
			if resolved != nil {
				t.Fatalf("exactly one resolution: %v", summary(events))
			}
			resolved = ev
		}
	}
	if resolved == nil {
		t.Fatalf("the close recorded no resolution of the unresolved hold: %v", summary(events))
	}
	if r := resolved.GetRequestHoldResolved(); r.State != wire.HoldState_HOLD_STATE_DISCARDED || r.Cause != wire.HoldCause_HOLD_CAUSE_SESSION_CLOSED {
		t.Fatalf("a close discards an unresolved hold: %v", r)
	}
	_ = addrs
}

// Losing a control connection that did not start the session discards nothing (scenario 4). Losing the
// owner's ends the session, which discards the hold for that reason, never as a lost data-plane connection.
func TestLosingAControlConnectionDiscardsNothingButTheOwnersEndsTheSession(t *testing.T) {
	h, _, _, addrs, _ := heldProduce(t)
	// The trace is read over a connection of its own, because the owner's is the one that is lost.
	reader := &harness{t: t, srv: h.srv, addr: h.addr}
	reader.dial(h.addr)
	t.Cleanup(func() { _ = reader.conn.Close() })
	tl := reader.follow("s1")

	bystander, err := grpc.NewClient(h.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wire.NewKestrelControlClient(bystander).GetCapabilities(context.Background(), &wire.GetCapabilitiesRequest{}); err != nil {
		t.Fatal(err)
	}
	_ = bystander.Close()
	// Nothing to wait for: the absence of an effect has no event. A real client request round-trips behind the
	// loss, so whatever the loss would have caused has been given every chance to happen first.
	if _, err := reader.client.GetCapabilities(context.Background(), &wire.GetCapabilitiesRequest{}); err != nil {
		t.Fatal(err)
	}
	if n := count(tl.snapshot(), isHoldResolved); n != 0 {
		t.Fatalf("a control connection that is not the owner's was lost and discarded a hold: %v", summary(tl.snapshot()))
	}
	if got := highWatermark(t, addrs); got != 0 {
		t.Fatalf("nothing was applied: %d", got)
	}

	_ = h.conn.Close() // the owner
	resolved := tl.await("the owner's loss ends the session and discards the hold", isHoldResolved).GetRequestHoldResolved()
	if resolved.Cause != wire.HoldCause_HOLD_CAUSE_SESSION_CLOSED {
		t.Fatalf("the cause is the session's close: %v", resolved)
	}
}

// A hold on a request nothing selects never fires: a rule for another partition, or another occurrence, holds
// nothing and the request is applied and answered at once.
func TestAHoldRuleThatSelectsNothingNeverHolds(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	rule := produceRule("never", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, holdRequestAction())
	rule.Selector.OccurrenceNth = 5
	h.arm("s1", rule)
	rc := dialRaw(t, started.BootstrapAddresses[0])
	rc.send(rawProduceFrame(1, "a"))
	if _, err := rc.response(holdSettle); err != nil {
		t.Fatalf("an unselected request is answered: %v", err)
	}
	if _, err := h.release("s1", "never"); status.Code(err) != codes.NotFound {
		t.Fatalf("a rule that holds nothing has nothing to release: %v", err)
	}
}

func TestAReleaseOfAnUnknownRuleOrSessionIsNotFound(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	for name, session := range map[string]string{"rule": "s1", "session": "nope"} {
		var trailer metadata.MD
		_, err := h.client.ReleaseHold(context.Background(), &wire.ReleaseHoldRequest{SessionId: session, RuleId: "ghost"}, grpc.Trailer(&trailer))
		if status.Code(err) != codes.NotFound || typed(t, err, trailer).Kind != wire.ControlError_KIND_NOT_FOUND {
			t.Errorf("an unknown %s is a typed not-found, got %v", name, err)
		}
	}
}

// What the backend cannot prove is refused naming exactly the missing ids: a hold on an API no contract proves
// (scenario 7); and a hold at the wrong phase is invalid, not another phase.
func TestHoldsOnWhatIsNotProvenAreRefusedWithTheExactMissingIds(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	for _, tc := range []struct {
		name   string
		api    int32
		action *wire.RuleAction
		phase  wire.RequestPhase
		want   string
	}{
		{"hold on CreatePartitions", int32(kmsg.CreatePartitions), holdRequestAction(), wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, "fault.before-apply.hold.api-37.signal"},
		{"withhold on CreatePartitions", int32(kmsg.CreatePartitions), withholdResponseAction(), wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, "fault.before-send.withhold.api-37.signal"},
	} {
		rule := produceRule("r-"+strings.ReplaceAll(tc.name, " ", "-"), tc.phase, tc.action)
		rule.Selector.ApiKey, rule.Selector.Topic, rule.Selector.Partition = tc.api, nil, nil
		rule.Selector.OccurrenceScope = wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER
		var trailer metadata.MD
		_, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: rule}, grpc.Trailer(&trailer))
		if err == nil {
			t.Errorf("%s: armed, but nothing proves it", tc.name)
			continue
		}
		detail := typed(t, err, trailer)
		if detail.Kind != wire.ControlError_KIND_CAPABILITY_MISSING || len(detail.MissingCapabilityIds) != 1 || detail.MissingCapabilityIds[0] != tc.want {
			t.Errorf("%s: want the single missing id %s, got %v", tc.name, tc.want, detail)
		}
	}
	for name, rule := range map[string]*wire.FaultRule{
		"hold at after-apply":      produceRule("w1", wire.RequestPhase_REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE, holdRequestAction()),
		"withhold at before-apply": produceRule("w2", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, withholdResponseAction()),
	} {
		_, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: rule})
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s is invalid, never moved to another phase: %v", name, err)
		}
	}
}

// The hold works for OffsetCommit, selected by the group it carries: a held commit does not advance the committed
// offset; released it does; a lost connection discards it and the offset still never moves.
func TestAHeldOffsetCommitDoesNotAdvanceTheOffsetUntilReleasedAndIsDiscardedOnLoss(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	rule := offsetCommitRule("hold-commit", "g1", 2, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, holdRequestAction())
	h.arm("s1", rule)
	tl := h.follow("s1")
	cl := committer(t, started.BootstrapAddresses)
	if code := commitOffset(t, cl, "g1", 5); code != 0 {
		t.Fatalf("the first commit of g1 is not held: %d", code)
	}

	rc := dialRaw(t, started.BootstrapAddresses[0])
	rc.send(rawOffsetCommitFrame(9, "g1", 9))
	applied := tl.await("the commit is held", isApplied)
	if applied.GetFaultApplied().ActionKind != "hold-request" {
		t.Fatalf("a hold: %v", applied)
	}
	if offset := committed(t, cl, "g1"); offset != 5 {
		t.Fatalf("a held commit does not advance the offset: %d", offset)
	}
	h.mustRelease("s1", "hold-commit")
	if _, err := rc.response(holdSettle); err != nil {
		t.Fatal(err)
	}
	if offset := committed(t, cl, "g1"); offset != 9 {
		t.Fatalf("a released commit is applied: %d", offset)
	}

	// A second rule, a second hold, lost with its connection.
	h.arm("s1", offsetCommitRule("hold-lost", "g2", 1, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, holdRequestAction()))
	lost := dialRaw(t, started.BootstrapAddresses[0])
	lost.send(rawOffsetCommitFrame(1, "g2", 7))
	tl.await("the second commit is held", func(ev *wire.ScenarioEvent) bool {
		return ev.GetFaultApplied() != nil && ev.GetFaultApplied().RuleId == "hold-lost"
	})
	lost.reset()
	discarded := tl.await("the discard", func(ev *wire.ScenarioEvent) bool {
		return isHoldResolved(ev) && ev.GetRequestHoldResolved().RuleId == "hold-lost"
	}).GetRequestHoldResolved()
	if discarded.State != wire.HoldState_HOLD_STATE_DISCARDED || discarded.Cause != wire.HoldCause_HOLD_CAUSE_CONNECTION_LOST {
		t.Fatalf("%v", discarded)
	}
	if offset := committedOrNone(t, cl, "g2"); offset != -1 {
		t.Fatalf("a discarded commit never moves the offset: %d", offset)
	}
}

// --- response holds ---

func heldResponse(t *testing.T) (*harness, *tail, *rawClient, []string) {
	t.Helper()
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	h.arm("s1", produceRule("withhold", wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, withholdResponseAction()))
	tl := h.follow("s1")
	rc := dialRaw(t, started.BootstrapAddresses[0])
	rc.send(rawProduceFrame(1, "held-response"))
	tl.await("the response is withheld", isWithheld)
	return h, tl, rc, started.BootstrapAddresses
}

// Given a response hold on the first Produce, when a Produce arrives, then the effect is applied exactly once and
// visible in the log, the client never sees the response until the release, and the trace shows
// FaultApplied, ResponseWithheld, ResponseReleased and then ResponseWritten, each caused by the one before.
func TestAWithheldResponseIsNotSeenUntilReleasedButItsEffectIsAppliedOnce(t *testing.T) {
	h, tl, rc, addrs := heldResponse(t)

	awaitHighWatermark(t, addrs, 1, "the effect of a withheld response is applied")
	// That the client got no response while it was withheld is concluded below from the trace, not from a silence: the response is
	// written after the release that the trace records (released.Sequence < written.Sequence).
	resp := h.mustRelease("s1", "withhold")
	again := h.mustRelease("s1", "withhold")
	if len(resp.Holds) != 1 || resp.Holds[0].State != wire.HoldState_HOLD_STATE_RELEASED ||
		len(again.Holds) != 1 || again.Holds[0].State != wire.HoldState_HOLD_STATE_RELEASED {
		t.Fatalf("released, and repeatably: %v %v", resp, again)
	}
	if corr, err := rc.response(holdSettle); err != nil || corr != 1 {
		t.Fatalf("the response arrives after the release: %d %v", corr, err)
	}
	written := tl.await("the response is written", func(ev *wire.ScenarioEvent) bool {
		return ev.GetResponseWritten() != nil && ev.GetResponseWritten().RequestId == resp.Holds[0].RequestId
	})
	released := tl.await("the release", isReleased)
	events := tl.snapshot()

	if got := highWatermark(t, addrs); got != 1 {
		t.Fatalf("the effect is applied exactly once: %d", got)
	}
	var applied, withheld *wire.ScenarioEvent
	for _, ev := range events {
		if isApplied(ev) {
			applied = ev
		}
		if isWithheld(ev) {
			withheld = ev
		}
	}
	if applied.GetFaultApplied().ActionKind != "withhold-response" ||
		applied.GetFaultApplied().Phase != wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND {
		t.Fatalf("the fault is a withhold-response at before-send: %v", applied)
	}
	if w := withheld.GetResponseWithheld(); w.RuleId != "withhold" || w.HoldId != resp.Holds[0].HoldId || w.RequestId != resp.Holds[0].RequestId {
		t.Fatalf("ResponseWithheld names the rule, the hold and the request: %v", w)
	}
	if causeOf(t, events, withheld).EventId != applied.EventId {
		t.Fatalf("ResponseWithheld is caused by FaultApplied")
	}
	if causeOf(t, events, released).EventId != withheld.EventId {
		t.Fatalf("ResponseReleased is caused by ResponseWithheld")
	}
	if r := released.GetResponseReleased(); r.State != wire.HoldState_HOLD_STATE_RELEASED ||
		r.Cause != wire.HoldCause_HOLD_CAUSE_RELEASE_REQUESTED || r.HoldId != resp.Holds[0].HoldId {
		t.Fatalf("the response was released by request: %v", r)
	}
	if released.Sequence >= written.Sequence {
		t.Fatalf("the response is written after its release is recorded")
	}
	if n := count(events, isReleased); n != 1 {
		t.Fatalf("exactly one ResponseReleased, got %d", n)
	}
}

// A response hold whose connection is lost drops the response and never undoes the effect: the record stays in
// the log, ResponseReleased says discarded with the connection lost, and no ResponseWritten exists for it.
func TestTheLossOfTheConnectionOfAWithheldResponseDropsItAndNeverUndoesTheEffect(t *testing.T) {
	h, tl, rc, addrs := heldResponse(t)
	awaitHighWatermark(t, addrs, 1, "the effect is applied before the loss")

	rc.reset()

	released := tl.await("the drop", isReleased).GetResponseReleased()
	if released.State != wire.HoldState_HOLD_STATE_DISCARDED || released.Cause != wire.HoldCause_HOLD_CAUSE_CONNECTION_LOST {
		t.Fatalf("a lost connection drops the withheld response: %v", released)
	}
	if got := highWatermark(t, addrs); got != 1 {
		t.Fatalf("the loss never undoes the effect: %d", got)
	}
	late := h.mustRelease("s1", "withhold")
	if len(late.Holds) != 1 || late.Holds[0].State != wire.HoldState_HOLD_STATE_DISCARDED {
		t.Fatalf("a release after the drop returns the drop: %v", late)
	}
	for _, ev := range tl.snapshot() {
		if w := ev.GetResponseWritten(); w != nil && w.RequestId == released.RequestId {
			t.Fatalf("a dropped response was never written: %v", summary(tl.snapshot()))
		}
	}
}

// Closing the session with a response withheld drops it, records it, and the close does not hang on the
// blocked write.
func TestClosingTheSessionWithAWithheldResponseDropsItAndDoesNotHang(t *testing.T) {
	h, _, _, _ := heldResponse(t)

	done := make(chan []*wire.ScenarioEvent, 1)
	go func() { done <- h.closeAndCollect("s1", func() {}) }()
	select {
	case events := <-done:
		var released *wire.ScenarioEvent
		for _, ev := range events {
			if isReleased(ev) {
				released = ev
			}
		}
		if released == nil || released.GetResponseReleased().State != wire.HoldState_HOLD_STATE_DISCARDED ||
			released.GetResponseReleased().Cause != wire.HoldCause_HOLD_CAUSE_SESSION_CLOSED {
			t.Fatalf("the close drops and records the withheld response: %v", summary(events))
		}
	case <-time.After(holdSettle): // a watchdog that bounds a hung test, never part of a verdict
		t.Fatal("closing the session hung on a withheld response")
	}
}

// A withheld response blocks only its own connection: another connection is served while one response is held.
func TestAWithheldResponseBlocksOnlyItsOwnConnection(t *testing.T) {
	h, _, rc, addrs := heldResponse(t)
	other := newProducer(t, addrs)
	if err := produce(other, "unrelated"); err != nil {
		t.Fatalf("another connection is served while a response is withheld: %v", err)
	}
	h.mustRelease("s1", "withhold")
	if _, err := rc.response(holdSettle); err != nil {
		t.Fatal(err)
	}
}

// committedOrNone is committed for a group that may have no offset at all: -1 then.
func committedOrNone(t *testing.T, cl *kgo.Client, group string) int64 {
	t.Helper()
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Group = group
	rt := kmsg.NewOffsetFetchRequestTopic()
	rt.Topic = "t"
	rt.Partitions = []int32{0}
	req.Topics = append(req.Topics, rt)
	ctx, cancel := context.WithTimeout(context.Background(), holdSettle)
	defer cancel()
	resp, err := cl.Request(ctx, req)
	if err != nil {
		t.Fatalf("OffsetFetch of %s: %v", group, err)
	}
	topics := resp.(*kmsg.OffsetFetchResponse).Topics
	if len(topics) == 0 || len(topics[0].Partitions) == 0 {
		return -1
	}
	return topics[0].Partitions[0].Offset
}

// Acceptance scenario 3, end to end: an explicit release raced against the loss of the connection, many times,
// leaves every hold with exactly one resolution, and that resolution agrees with the log: a released request is
// processed once, a discarded one never.
func TestReleaseRacedAgainstConnectionLossLeavesEveryHoldWithOneResolutionThatAgreesWithTheLog(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	tl := h.follow("s1")
	addrs := started.BootstrapAddresses
	var released, discarded int64
	for round := 0; round < 40; round++ {
		rule := fmt.Sprintf("race-%d", round)
		h.arm("s1", produceRule(rule, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, holdRequestAction()))
		rc := dialRaw(t, addrs[0])
		rc.send(rawProduceFrame(1, "raced"))
		tl.await("held "+rule, func(ev *wire.ScenarioEvent) bool {
			return ev.GetFaultApplied() != nil && ev.GetFaultApplied().RuleId == rule
		})
		before := highWatermark(t, addrs)

		switch round % 3 {
		case 0: // the race itself: whoever wins, the other learns it
			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(2)
			go func() { defer wg.Done(); <-start; _, _ = h.release("s1", rule) }()
			go func() { defer wg.Done(); <-start; rc.reset() }()
			close(start)
			wg.Wait()
		case 1: // release wins: a loss afterwards touches only the response and never undoes the effect
			h.mustRelease("s1", rule)
			rc.reset()
		default: // loss wins: a release afterwards processes nothing
			rc.reset()
			tl.await("the loss of "+rule, func(ev *wire.ScenarioEvent) bool {
				return isHoldResolved(ev) && ev.GetRequestHoldResolved().RuleId == rule
			})
			h.mustRelease("s1", rule)
		}

		resolved := tl.await("resolution of "+rule, func(ev *wire.ScenarioEvent) bool {
			return isHoldResolved(ev) && ev.GetRequestHoldResolved().RuleId == rule
		}).GetRequestHoldResolved()
		later := h.mustRelease("s1", rule)
		if len(later.Holds) != 1 || later.Holds[0].State != resolved.State || later.Holds[0].Cause != resolved.Cause {
			t.Fatalf("round %d: a later release returns the established %v, got %v", round, resolved, later)
		}
		want := before
		if resolved.State == wire.HoldState_HOLD_STATE_RELEASED {
			want = before + 1
			released++
		} else {
			discarded++
		}
		awaitHighWatermark(t, addrs, want, "round "+rule+": the log agrees with the resolution "+resolved.State.String())
		n := 0
		for _, ev := range tl.snapshot() {
			if isHoldResolved(ev) && ev.GetRequestHoldResolved().RuleId == rule {
				n++
			}
		}
		if n != 1 {
			t.Fatalf("round %d: %d resolutions of one hold", round, n)
		}
	}
	if released == 0 || discarded == 0 {
		t.Fatalf("both outcomes are exercised: %d released, %d discarded", released, discarded)
	}
	t.Logf("40 rounds: %d released, %d discarded, each agreeing with the log", released, discarded)
}

// A request kfake read before its connection was reset and handled after it is held as lost, discarded and never
// applied; the session is not failed for want of a binding (ADR-0013's in-flight request, now with a hold).
//
// What the test may and may not assume (the flake of #125's first CI run, found by repeating it under load): kfake
// can read an orphan arbitrarily late, after later rounds, so which armed rule an orphan meets is not the round's
// own: a rule is matched once, and an orphan that meets none is not held and is applied like any request (a hold
// is the only thing that discards, and there is none to discard). The invariants are therefore the ones about
// holds, read from the completed trace, and never "the log is empty": no hold on a lost connection is ever
// released, not even by a release that arrives while the hold begins, and what the log holds is at most the
// requests that were not held.
func TestARequestWhoseConnectionWasResetBeforeItWasHandledIsNeverApplied(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	tl := h.follow("s1")
	addrs := started.BootstrapAddresses
	const rounds = 20
	valueOfSize := map[uint32]string{} // request frame size (no length prefix) -> the payload of that round
	for round := 0; round < rounds; round++ {
		rule := fmt.Sprintf("orphan-%d", round)
		h.arm("s1", produceRule(rule, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, holdRequestAction()))
		rc := dialRaw(t, addrs[0])
		// Unique bytes keep each round's request distinguishable in the trace. The payload grows with the round, so the size of the frame (which RequestObserved reports)
		// names the round, and so the payload, of every request in the trace.
		value := orphanValue(round)
		frame := rawProduceFrame(int32(round+1), value)
		valueOfSize[uint32(len(frame)-4)] = value
		rc.send(frame)
		if round%2 == 0 {
			rc.closeGracefully()
		} else {
			rc.reset()
		}
		// A barrier through kfake's loop: most of the time a request handled after it was read after the orphan.
		// It is only a nudge towards the interleaving; nothing below relies on it.
		meta := dialRaw(t, addrs[0])
		req := kmsg.NewPtrMetadataRequest()
		req.SetVersion(8)
		meta.send(rawFrame(1, req))
		if _, err := meta.response(holdSettle); err != nil {
			t.Fatal(err)
		}
		meta.closeGracefully()
		if tl.snapshotErr() != nil {
			t.Fatalf("round %d: the observation failed: %v", round, tl.snapshotErr())
		}
	}

	// Every hold made so far is on a connection that has been closed for a while: wait until the trace says the
	// loss of each was recorded (the loss signal closes before ConnectionClosed is recorded), then release its
	// rule. A release that follows a recorded loss is a discard, whatever the hold's watcher is doing.
	connOf := map[string]string{} // request id -> connection id
	var holds []*wire.ScenarioEvent_FaultApplied
	for _, ev := range tl.snapshot() {
		if r := ev.GetRequestObserved(); r != nil {
			connOf[r.RequestId] = r.GetConnectionId()
		}
		if a := ev.GetFaultApplied(); a != nil {
			holds = append(holds, a)
		}
	}
	for _, a := range holds {
		conn := connOf[a.RequestId]
		tl.await("the loss of "+conn, func(ev *wire.ScenarioEvent) bool {
			return ev.GetConnectionClosed() != nil && ev.GetConnectionClosed().GetConnectionId() == conn
		})
		resp, err := h.release("s1", a.RuleId)
		if err != nil {
			t.Fatalf("releasing %s after the loss of its connection: %v", a.RuleId, err)
		}
		for _, held := range resp.Holds {
			if held.State != wire.HoldState_HOLD_STATE_DISCARDED || held.Cause != wire.HoldCause_HOLD_CAUSE_CONNECTION_LOST {
				t.Fatalf("a release after the loss of the connection of %s reported %v, want a discard for the lost connection", a.RuleId, held)
			}
		}
	}

	// What the log holds, read before the trace is completed (so every applied request is in it).
	applied := highWatermark(t, addrs)
	logValues := readLogValues(t, addrs, applied)
	events := h.closeAndCollect("s1", func() {})

	for _, ev := range events {
		if r := ev.GetRequestHoldResolved(); r != nil && r.State != wire.HoldState_HOLD_STATE_DISCARDED {
			t.Fatalf("a hold of a request whose connection was gone was %v (%v), summary %v", r.State, r.Cause, summary(events))
		}
	}
	held, err := checkHeldRequestsNeverApplied(events, valueOfSize, logValues)
	if err != nil {
		t.Fatalf("%v (summary %v)", err, summary(events))
	}
	if held == 0 {
		t.Fatalf("no request was held, so nothing was tested (summary %v)", summary(events))
	}
}

// orphanValue is the payload of round's orphan: unique, and longer with every round.
func orphanValue(round int) string {
	return fmt.Sprintf("orphan-%d-%s", round, strings.Repeat("x", round*3))
}

// readLogValues reads the values of the first n records of partition 0 of t.
func readLogValues(t *testing.T, addrs []string, n int64) []string {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(addrs...), kgo.RequestRetries(0),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{"t": {0: kgo.NewOffset().AtStart()}}))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), holdSettle)
	defer cancel()
	var out []string
	for int64(len(out)) < n {
		fetches := cl.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			t.Fatalf("reading the log (%d of %d records): %v", len(out), n, err)
		}
		fetches.EachRecord(func(r *kgo.Record) { out = append(out, string(r.Value)) })
	}
	return out
}

// checkHeldRequestsNeverApplied reads the completed trace against the log: a Produce is held when it has a
// FaultApplied, and its payload (named by the size of its frame) must not be in the log. Counting records is not
// enough: a held request applied while an unheld one was not leaves the counts looking right. It returns how many
// Produces were held, and an error naming the payload of a held request found in the log, or a payload in the log
// that no request of the test carried.
func checkHeldRequestsNeverApplied(events []*wire.ScenarioEvent, valueOfSize map[uint32]string, logValues []string) (int, error) {
	valueOfRequest := map[string]string{}
	for _, ev := range events {
		if r := ev.GetRequestObserved(); r != nil && r.ApiKey == 0 && r.RequestBytes != nil {
			if v, ok := valueOfSize[*r.RequestBytes]; ok {
				valueOfRequest[r.RequestId] = v
			}
		}
	}
	inLog := map[string]bool{}
	for _, v := range logValues {
		inLog[v] = true
	}
	known := map[string]bool{}
	for _, v := range valueOfSize {
		known[v] = true
	}
	for _, v := range logValues {
		if !known[v] {
			return 0, fmt.Errorf("the log holds %q, which no request of the test carried", v)
		}
	}
	held := 0
	for _, ev := range events {
		a := ev.GetFaultApplied()
		if a == nil {
			continue
		}
		v, ok := valueOfRequest[a.RequestId]
		if !ok {
			continue // not a Produce of the test
		}
		held++
		if inLog[v] {
			return held, fmt.Errorf("the held request %s (payload %q) was applied: it is in the log", a.RequestId, v)
		}
	}
	return held, nil
}

// The check bites: it fails when a held request is applied even though an unheld one is not (the counts would
// look right), and passes when only unheld requests were applied.
func TestTheHeldRequestCheckDetectsAHeldRequestThatWasApplied(t *testing.T) {
	size := func(n uint32) *uint32 { return &n }
	observed := func(id string, bytes uint32) *wire.ScenarioEvent {
		return &wire.ScenarioEvent{Body: &wire.ScenarioEvent_RequestObserved_{RequestObserved: &wire.ScenarioEvent_RequestObserved{RequestId: id, ApiKey: 0, RequestBytes: size(bytes)}}}
	}
	appliedFault := func(id string) *wire.ScenarioEvent {
		return &wire.ScenarioEvent{Body: &wire.ScenarioEvent_FaultApplied_{FaultApplied: &wire.ScenarioEvent_FaultApplied{RequestId: id}}}
	}
	// r1 (payload A) is held; r2 (payload B) was not.
	events := []*wire.ScenarioEvent{observed("r1", 10), observed("r2", 20), appliedFault("r1")}
	sizes := map[uint32]string{10: "A", 20: "B"}

	if held, err := checkHeldRequestsNeverApplied(events, sizes, []string{"B"}); err != nil || held != 1 {
		t.Fatalf("only the unheld request applied: held=%d err=%v", held, err)
	}
	if held, err := checkHeldRequestsNeverApplied(events, sizes, nil); err != nil || held != 1 {
		t.Fatalf("nothing applied: held=%d err=%v", held, err)
	}
	// The mutation: the host applies the held request and not the unheld one. One record and one unheld request,
	// so the old "applied <= unheld" holds, and this check still fails.
	if _, err := checkHeldRequestsNeverApplied(events, sizes, []string{"A"}); err == nil {
		t.Fatal("a held request that was applied went unnoticed")
	}
	if _, err := checkHeldRequestsNeverApplied(events, sizes, []string{"A", "B"}); err == nil {
		t.Fatal("a held request that was applied went unnoticed")
	}
	if _, err := checkHeldRequestsNeverApplied(events, sizes, []string{"stray"}); err == nil {
		t.Fatal("a payload nobody sent went unnoticed")
	}
}

func (tl *tail) snapshotErr() error {
	tl.mu.Lock()
	defer tl.mu.Unlock()
	return tl.err
}

// Given a held request of one arming of a rule, when the rule is disarmed and armed again under the same id and
// held again, then a release releases only what the new arming holds: the earlier request stays held (not
// applied, no response) until its connection is lost or the session closes, where it is discarded and recorded
// once. A release never crosses the lifetime of an arming (ADR-0015 section 3a, arm generations).
func TestAReleaseAfterAReArmResolvesOnlyTheHoldsOfTheNewArming(t *testing.T) {
	h, tl, old, addrs, _ := heldProduce(t)
	oldHold := tl.await("the first hold", isApplied).GetFaultApplied()

	if err, _ := h.tryDisarm("hold", "s1"); err != nil {
		t.Fatal(err)
	}
	h.arm("s1", produceRule("hold", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, holdRequestAction()))
	fresh := dialRaw(t, addrs[0])
	fresh.send(rawProduceFrame(1, "second"))
	tl.await("the second hold", func(ev *wire.ScenarioEvent) bool {
		a := ev.GetFaultApplied()
		return a != nil && a.RequestId != oldHold.RequestId
	})

	resp := h.mustRelease("s1", "hold")
	if len(resp.Holds) != 1 || resp.Holds[0].RequestId == oldHold.RequestId ||
		resp.Holds[0].State != wire.HoldState_HOLD_STATE_RELEASED {
		t.Fatalf("a release names only the hold of the new arming, released: %v (old request %s)", resp, oldHold.RequestId)
	}
	if corr, err := fresh.response(holdSettle); err != nil || corr != 1 {
		t.Fatalf("the new arming's request is answered: %d %v", corr, err)
	}
	awaitHighWatermark(t, addrs, 1, "only the new arming's request was applied")
	// The earlier arming's request was not released by it: the release named one hold (above), and the earlier request, whose
	// answer can only follow its application, is unapplied (the end offset below).
	if got := highWatermark(t, addrs); got != 1 {
		t.Fatalf("the earlier request is still held and unapplied: the end offset is %d", got)
	}

	// It is resolved at the session's end, once.
	events := h.closeAndCollect("s1", func() {})
	// The session's end closes the earlier request's connection, so this read ends (with the close, not with a pause) and it never
	// carried a response: the earlier request was not released by the new arming's release.
	if corr, err := old.response(holdSettle); err == nil {
		t.Fatalf("the earlier arming's request was answered (correlation %d)", corr)
	}
	var discards int
	for _, ev := range events {
		if r := ev.GetRequestHoldResolved(); r != nil && r.RequestId == oldHold.RequestId {
			discards++
			if r.State != wire.HoldState_HOLD_STATE_DISCARDED || r.Cause != wire.HoldCause_HOLD_CAUSE_SESSION_CLOSED {
				t.Fatalf("the earlier hold is discarded by the session close: %v", r)
			}
		}
	}
	if discards != 1 {
		t.Fatalf("the earlier hold is resolved exactly once at the close, got %d: %v", discards, summary(events))
	}
	// Every rule-bound event states the generation of its arming: 1 for the first, 2 for the second.
	var armings []uint64
	for _, ev := range events {
		if a := ev.GetRuleArmed(); a != nil && a.RuleId == "hold" {
			armings = append(armings, a.GetArming())
		}
		if a := ev.GetFaultApplied(); a != nil && a.RequestId == oldHold.RequestId && a.GetArming() != 1 {
			t.Fatalf("the earlier hold's FaultApplied states the first arming: %v", ev)
		}
		if r := ev.GetRequestHoldResolved(); r != nil && r.RequestId == oldHold.RequestId && r.GetArming() != 1 {
			t.Fatalf("the earlier hold's resolution states the first arming, even though it is recorded after the second began: %v", ev)
		}
	}
	if len(armings) != 2 || armings[0] != 1 || armings[1] != 2 {
		t.Fatalf("the two armings of the rule are generations 1 and 2: %v", armings)
	}
}
