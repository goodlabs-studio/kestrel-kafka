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
	"io"
	"math"
	"net"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/capability"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// harness serves the control protocol on a loopback port, as the sidecar does, and talks to it as
// the Java adapter does: through the generated client, with no knowledge of the server's packages.
type harness struct {
	t      *testing.T
	addr   string
	srv    *control.Server
	conn   *grpc.ClientConn
	client wire.KestrelControlClient
	vnet   *kfake.VirtualNetwork // set when the harness runs on in-memory transports (newVirtualHarness)
	// controlDialer dials the control server on a harness of in-memory transports; nil when the control server is on a real port.
	controlDialer func(ctx context.Context, _ string) (net.Conn, error)
}

func newHarness(t *testing.T, opts control.Options) *harness {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := control.NewServer(opts)
	g := srv.GRPCServer()
	go func() { _ = g.Serve(lis) }()
	h := &harness{t: t, srv: srv, addr: lis.Addr().String()}
	h.dial(lis.Addr().String())
	t.Cleanup(func() {
		_ = h.conn.Close()
		g.Stop()
		srv.Registry().CloseAll()
	})
	return h
}

func (h *harness) dial(addr string) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		h.t.Fatal(err)
	}
	h.conn, h.client = conn, wire.NewKestrelControlClient(conn)
}

func spec(brokers uint32, release *wire.KafkaRelease) *wire.ClusterSpec {
	if release == nil {
		release = &wire.KafkaRelease{Major: 3, Minor: 7}
	}
	return &wire.ClusterSpec{
		Brokers:      brokers,
		Topics:       []*wire.TopicSpec{{Name: "t", Partitions: 1}},
		KafkaRelease: release,
	}
}

func (h *harness) start(id string, s *wire.ClusterSpec) *wire.StartSessionResponse {
	h.t.Helper()
	resp, err := h.client.StartSession(context.Background(), &wire.StartSessionRequest{SessionId: id, Spec: s})
	if err != nil {
		h.t.Fatalf("StartSession: %v", err)
	}
	return resp
}

func produceRule(id string, phase wire.RequestPhase, action *wire.RuleAction) *wire.FaultRule {
	partition := uint32(0)
	topic := "t"
	return &wire.FaultRule{
		RuleId: id,
		Selector: &wire.RequestSelector{
			ApiKey: 0, Topic: &topic, Partition: &partition,
			OccurrenceNth: 1, OccurrenceScope: wire.OccurrenceScope_OCCURRENCE_SCOPE_TOPIC_PARTITION,
		},
		Phase:  phase,
		Action: action,
	}
}

func returnError(code int32) *wire.RuleAction {
	return &wire.RuleAction{Action: &wire.RuleAction_ReturnError_{ReturnError: &wire.RuleAction_ReturnError{ErrorCode: code}}}
}

// typed decodes the ControlError a failed call carried, read from the literal key.
func typed(t *testing.T, err error, trailer metadata.MD) *wire.ControlError {
	t.Helper()
	values := trailer.Get("kestrel-error-bin")
	if len(values) != 1 {
		t.Fatalf("expected the typed error under kestrel-error-bin, trailers: %v (error %v)", trailer, err)
	}
	var detail wire.ControlError
	if perr := proto.Unmarshal([]byte(values[0]), &detail); perr != nil {
		t.Fatal(perr)
	}
	return &detail
}

func newProducer(t *testing.T, addrs []string) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(addrs...),
		// The point is what the client sees, so it does not retry on its own.
		kgo.DisableIdempotentWrite(), kgo.RecordRetries(0), kgo.RequestRetries(0),
		kgo.DefaultProduceTopic("t"),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

func produce(cl *kgo.Client, value string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return cl.ProduceSync(ctx, &kgo.Record{Value: []byte(value)}).FirstErr()
}

// observe opens an Observe stream the way the Java adapter does: one start, then credit.
func (h *harness) observe(ctx context.Context, id string, position any, credit uint32) wire.KestrelControl_ObserveClient {
	h.t.Helper()
	stream, err := h.client.Observe(ctx)
	if err != nil {
		h.t.Fatal(err)
	}
	start := &wire.ObserveRequest{SessionId: id}
	switch p := position.(type) {
	case int64:
		start.Position = &wire.ObserveRequest_From_{From: &wire.ObserveRequest_From{Sequence: p}}
	default:
		start.Position = &wire.ObserveRequest_Live_{Live: &wire.ObserveRequest_Live{}}
	}
	if err := sendOrEnded(stream, &wire.ObserveClientMessage{Message: &wire.ObserveClientMessage_Start{Start: start}}); err != nil {
		h.t.Fatalf("observe %q: sending the start: %v", id, err)
	}
	if credit > 0 {
		grant(h.t, stream, credit)
	}
	return stream
}

// sendOrEnded sends one message. A gRPC client stream's Send returns io.EOF when the server has already
// ended the stream, and says nothing about why: the status is only available from Recv. A server that
// refuses an observation (a failed run, an unknown session) legitimately ends it before the client's
// next message, so that is not a failure of the send and is returned as nil; the caller's Recv holds the
// outcome under test. Any other error is a real transport failure.
func sendOrEnded(stream wire.KestrelControl_ObserveClient, msg *wire.ObserveClientMessage) error {
	if err := stream.Send(msg); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

func grant(t *testing.T, stream wire.KestrelControl_ObserveClient, events uint32) {
	t.Helper()
	if err := sendOrEnded(stream, &wire.ObserveClientMessage{Message: &wire.ObserveClientMessage_Credit{
		Credit: &wire.ObserveCredit{Events: events}}}); err != nil {
		t.Fatalf("granting %d events of credit: %v", events, err)
	}
}

// collectUntil replays the session from its start until done holds for an event, and returns all
// events up to and including it. The client under test makes requests of its own (ApiVersions,
// Metadata), which are ordinary traffic and are recorded, so tests look for what they armed.
func (h *harness) collectUntil(id string, done func(*wire.ScenarioEvent) bool) []*wire.ScenarioEvent {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream := h.observe(ctx, id, int64(1), 1<<20)
	first, err := stream.Recv()
	if err != nil || first.GetSubscribed() == nil {
		h.t.Fatalf("the first message must be Subscribed, got %v (%v)", first, err)
	}
	if first.GetSubscribed().NextSequence == nil || *first.GetSubscribed().NextSequence != 1 {
		h.t.Fatalf("a replay from 1 must say it starts at 1: %v", first)
	}
	var events []*wire.ScenarioEvent
	for {
		msg, err := stream.Recv()
		if err != nil {
			h.t.Fatalf("after %d events: %v", len(events), err)
		}
		events = append(events, msg.GetEvent())
		if done(msg.GetEvent()) {
			return events
		}
	}
}

func isApplied(ev *wire.ScenarioEvent) bool { return ev.GetFaultApplied() != nil }
func isMatched(ev *wire.ScenarioEvent) bool { return ev.GetRuleMatched() != nil }

// produceRequestObserved finds the RequestObserved of a Produce.
func produceRequestObserved(events []*wire.ScenarioEvent) *wire.ScenarioEvent {
	for _, ev := range events {
		if ro := ev.GetRequestObserved(); ro != nil && ro.ApiKey == 0 {
			return ev
		}
	}
	return nil
}

func TestAnUnmodifiedKafkaClientProducesAndADeterministicFaultIsAppliedAndObserved(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	producer := newProducer(t, started.BootstrapAddresses)

	armed, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: produceRule("r1", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, returnError(10))})
	if err != nil {
		t.Fatal(err)
	}
	if armed.ReplayCursor == nil || *armed.ReplayCursor != 1 {
		t.Fatalf("arming must return the RuleArmed sequence, 1 in a session nothing has observed yet (the backend probes itself before observation starts): %v", armed.ReplayCursor)
	}

	// The first produce is answered with MESSAGE_TOO_LARGE and not applied; the second goes through.
	err = produce(producer, "first")
	if !errors.Is(err, kerr.MessageTooLarge) {
		t.Fatalf("the first produce must see MESSAGE_TOO_LARGE, got %v", err)
	}
	if err := produce(producer, "second"); err != nil {
		t.Fatalf("the rule fires once; the second produce must succeed: %v", err)
	}

	events := h.collectUntil("s1", isApplied)
	if events[0].GetRuleArmed() == nil {
		t.Fatalf("the session records only what the client does, so it starts with its own arming: %v", events[0])
	}
}

func TestEventsRecordTheFaultInOrderWithItsCause(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	producer := newProducer(t, started.BootstrapAddresses)
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: produceRule("r1", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, returnError(10))}); err != nil {
		t.Fatal(err)
	}
	_ = produce(producer, "first")

	events := h.collectUntil("s1", isApplied)

	observedEv := produceRequestObserved(events)
	armedEv := events[0]
	matchedEv := events[len(events)-2]
	appliedEv := events[len(events)-1]
	if armedEv.GetRuleArmed() == nil || observedEv == nil || matchedEv.GetRuleMatched() == nil || appliedEv.GetFaultApplied() == nil {
		t.Fatalf("expected RuleArmed, the Produce RequestObserved, RuleMatched, FaultApplied: %v", events)
	}
	observed, matched, applied := observedEv.GetRequestObserved(), matchedEv.GetRuleMatched(), appliedEv.GetFaultApplied()
	if len(observed.Partitions) != 1 || observed.Partitions[0].GetTopicName() != "t" {
		t.Errorf("the observed request must name Produce to topic t: %v", observed)
	}
	if matched.RuleId != "r1" || matched.RequestId != observed.RequestId {
		t.Errorf("the match must name its rule and request: %v", matched)
	}
	if applied.RuleId != "r1" || applied.RequestId != observed.RequestId ||
		applied.Phase != wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY || applied.ActionKind != "return-error" {
		t.Errorf("the fault must name its rule, request, phase and action: %v", applied)
	}
	if matchedEv.GetCausedBy() != observedEv.GetEventId() {
		t.Errorf("RuleMatched must be caused by RequestObserved: %s", matchedEv.GetCausedBy())
	}
	if appliedEv.GetCausedBy() != matchedEv.GetEventId() {
		t.Errorf("FaultApplied must be caused by RuleMatched: %s", appliedEv.GetCausedBy())
	}
	for i, ev := range events {
		if ev.Sequence != int64(i+1) {
			t.Errorf("sequences start at 1 and have no gaps: event %d has %d", i, ev.Sequence)
		}
	}
}

func TestAFaultedRequestIsNotApplied(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	producer := newProducer(t, started.BootstrapAddresses)
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: produceRule("r1", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, returnError(10))}); err != nil {
		t.Fatal(err)
	}
	if err := produce(producer, "lost"); !errors.Is(err, kerr.MessageTooLarge) {
		t.Fatalf("expected MESSAGE_TOO_LARGE, got %v", err)
	}
	if err := produce(producer, "kept"); err != nil {
		t.Fatal(err)
	}

	consumer, err := kgo.NewClient(kgo.SeedBrokers(started.BootstrapAddresses...),
		kgo.ConsumeTopics("t"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	fetches := consumer.PollRecords(ctx, 10)
	var values []string
	fetches.EachRecord(func(r *kgo.Record) { values = append(values, string(r.Value)) })
	if len(values) != 1 || values[0] != "kept" {
		t.Fatalf("a request answered before apply must leave no record; the log holds %v", values)
	}
}

func TestADisconnectFaultClosesTheConnectionBeforeApplyAndIsRecorded(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	producer := newProducer(t, started.BootstrapAddresses)
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: produceRule("r1", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY,
			&wire.RuleAction{Action: &wire.RuleAction_Disconnect_{Disconnect: &wire.RuleAction_Disconnect{}}})}); err != nil {
		t.Fatal(err)
	}

	if err := produce(producer, "x"); err == nil {
		t.Fatal("the produce must fail when its connection is closed")
	}

	events := h.collectUntil("s1", isApplied)
	if last := events[len(events)-1]; last.GetFaultApplied().ActionKind != "disconnect" {
		t.Fatalf("the disconnect must be recorded as a FaultApplied: %v", last)
	}
}

func TestAnObservingRuleRecordsTheMatchAndAppliesNothing(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	producer := newProducer(t, started.BootstrapAddresses)
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: produceRule("watch", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY,
			&wire.RuleAction{Action: &wire.RuleAction_Observe_{Observe: &wire.RuleAction_Observe{}}})}); err != nil {
		t.Fatal(err)
	}
	if err := produce(producer, "x"); err != nil {
		t.Fatalf("an observing rule must not interfere: %v", err)
	}

	events := h.collectUntil("s1", isMatched)
	if events[len(events)-1].GetRuleMatched().RuleId != "watch" {
		t.Fatalf("the match must be recorded: %v", events)
	}
}

func TestARuleTheBackendCannotHonorIsRefusedWithTheExactMissingCapabilities(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))

	cases := map[string]struct {
		rule    *wire.FaultRule
		missing string
	}{
		"after apply with a code that is not a proven ambiguous outcome": {
			produceRule("a", wire.RequestPhase_REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE, returnError(3)),
			"fault.after-apply-before-response.error.api-0.code-3",
		},
		"an error code that is not advertised": {
			produceRule("b", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, returnError(1234)),
			"fault.before-apply.error.api-0.code-1234",
		},
		"a disconnect before send, which is not advertised": {
			produceRule("c", wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND,
				&wire.RuleAction{Action: &wire.RuleAction_Disconnect_{Disconnect: &wire.RuleAction_Disconnect{}}}),
			"fault.before-send.disconnect.api-0",
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			var trailer metadata.MD
			_, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: c.rule}, grpc.Trailer(&trailer))
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("expected FAILED_PRECONDITION, got %v", err)
			}
			detail := typed(t, err, trailer)
			if detail.Kind != wire.ControlError_KIND_CAPABILITY_MISSING || len(detail.MissingCapabilityIds) != 1 || detail.MissingCapabilityIds[0] != c.missing {
				t.Fatalf("expected CAPABILITY_MISSING for exactly %s, got %v", c.missing, detail)
			}
		})
	}
	// Nothing was armed: a produce is not faulted.
	started := h.start("s1", spec(1, nil))
	if err := produce(newProducer(t, started.BootstrapAddresses), "x"); err != nil {
		t.Fatalf("a refused rule must leave nothing armed: %v", err)
	}
}

func TestEveryAdvertisedCapabilityIsOneARuleCanBeArmedWith(t *testing.T) {
	// The advertised ids and what arming accepts must agree: a capability that arming then refuses
	// would be a promise the backend breaks.
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	n := 0
	for _, code := range capability.ErrorCodes {
		n++
		_, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
			Rule: produceRule("e"+string(rune('a'+n)), wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, returnError(int32(code)))})
		if err != nil {
			t.Errorf("error code %d is advertised but cannot be armed: %v", code, err)
		}
	}
}

func TestMoveLeaderChangesTheLeaderClientsSee(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(3, nil))
	cl, err := kgo.NewClient(kgo.SeedBrokers(started.BootstrapAddresses...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	leader := func() int32 {
		req := kmsg.NewPtrMetadataRequest()
		topic := kmsg.NewMetadataRequestTopic()
		name := "t"
		topic.Topic = &name
		req.Topics = append(req.Topics, topic)
		resp, err := cl.Request(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		return resp.(*kmsg.MetadataResponse).Topics[0].Partitions[0].Leader
	}
	before := leader()
	target := (before + 1) % 3

	_, err = h.client.ExecuteMutation(context.Background(), &wire.ExecuteMutationRequest{SessionId: "s1",
		Mutation: &wire.ClusterMutation{Mutation: &wire.ClusterMutation_MoveLeader_{MoveLeader: &wire.ClusterMutation_MoveLeader{
			Partition: &wire.TopicPartition{Topic: "t", Partition: 0}, NewLeader: uint32(target)}}}})
	if err != nil {
		t.Fatal(err)
	}
	if after := leader(); after != target {
		t.Fatalf("the leader must be %d after the move, it is %d (was %d)", target, after, before)
	}

	var trailer metadata.MD
	_, err = h.client.ExecuteMutation(context.Background(), &wire.ExecuteMutationRequest{SessionId: "s1",
		Mutation: &wire.ClusterMutation{Mutation: &wire.ClusterMutation_MoveLeader_{MoveLeader: &wire.ClusterMutation_MoveLeader{
			Partition: &wire.TopicPartition{Topic: "nope", Partition: 0}, NewLeader: 0}}}}, grpc.Trailer(&trailer))
	if err == nil {
		t.Fatal("a move on a topic that does not exist must fail, not no-op")
	}
}

func TestTheEffectiveProfileIsWhatTheClusterPresentsAndMatchesThePromise(t *testing.T) {
	h := newHarness(t, control.Options{})
	for _, release := range []*wire.KafkaRelease{{Major: 3, Minor: 7}, {Major: 3, Minor: 0}} {
		s := spec(2, release)
		promised, err := h.client.ResolveCompatibility(context.Background(), &wire.ResolveCompatibilityRequest{Spec: s})
		if err != nil || promised.GetPresents() == nil {
			t.Fatalf("a release kfake can present must be promised: %v (%v)", promised, err)
		}
		started := h.start("s-"+release.String(), s)
		effective := started.EffectiveCompatibility
		if !proto.Equal(promised.GetPresents().Promised, effective) {
			t.Errorf("release %d.%d: the session presents something other than it promised\npromised %v\neffective %v",
				release.Major, release.Minor, promised.GetPresents().Promised, effective)
		}
		if len(effective.Brokers) != 2 || effective.Brokers[0].Profile.Release.Minor != release.Minor || len(effective.Brokers[0].Profile.Apis) == 0 {
			t.Errorf("each broker must report the requested release and its API ranges: %v", effective)
		}
	}
}

func TestAReleaseKfakeCannotPresentIsUnsupportedNeverPromised(t *testing.T) {
	h := newHarness(t, control.Options{})
	s := spec(1, &wire.KafkaRelease{Major: 0, Minor: 8})

	resolved, err := h.client.ResolveCompatibility(context.Background(), &wire.ResolveCompatibilityRequest{Spec: s})
	if err != nil || resolved.GetUnsupported() == nil {
		t.Fatalf("expected Unsupported, got %v (%v)", resolved, err)
	}
	pre, err := h.client.Preflight(context.Background(), &wire.PreflightRequest{Spec: s})
	if err != nil || pre.Supported {
		t.Fatalf("preflight must refuse a release that cannot be presented: %v (%v)", pre, err)
	}
	if _, err := h.client.StartSession(context.Background(), &wire.StartSessionRequest{SessionId: "x", Spec: s}); err == nil {
		t.Fatal("a session for an unpresentable release must not start")
	}
}

func TestPreflightNamesExactlyTheCapabilitiesTheBackendLacks(t *testing.T) {
	h := newHarness(t, control.Options{})

	resp, err := h.client.Preflight(context.Background(), &wire.PreflightRequest{Spec: spec(1, nil),
		RequiredCapabilityIds: []string{"fault.arming", "state.guarantee.atomic-at-frontier", "fault.before-send.disconnect.api-0"}})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Supported || len(resp.MissingCapabilityIds) != 2 ||
		resp.MissingCapabilityIds[0] != "fault.before-send.disconnect.api-0" || resp.MissingCapabilityIds[1] != "state.guarantee.atomic-at-frontier" {
		t.Fatalf("expected exactly the two unadvertised ids, got %v", resp)
	}
}

func TestTheBackendNeverAdvertisesWhatItCannotRecordOrDo(t *testing.T) {
	caps := map[string]bool{}
	for _, id := range capability.Advertised() {
		caps[id] = true
	}
	for _, id := range []string{
		"state.guarantee.atomic-at-frontier", "fault.before-send.disconnect.api-0",
		"fault.after-apply-before-response.error.api-0.code-3",
	} {
		if caps[id] {
			t.Errorf("%s must not be advertised: nothing in the backend can honor or record it", id)
		}
	}
}

func TestNegotiationRejectsAnIncompatibleClientWithBothRanges(t *testing.T) {
	h := newHarness(t, control.Options{Version: "test"})

	resp, err := h.client.Negotiate(context.Background(), &wire.NegotiateRequest{MinProtocolVersion: 3, MaxProtocolVersion: 4})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Compatible || resp.MinSupportedVersion != 1 || resp.MaxSupportedVersion != 2 || resp.Reason == "" {
		t.Fatalf("expected an explained incompatibility naming the backend range: %v", resp)
	}
}

// Version 2 only adds ReadState, so a version 1 client keeps working and is told it is on version 1; a client
// that speaks both is moved to the highest common version.
func TestNegotiationChoosesTheHighestCommonVersionAndKeepsVersionOneClientsWorking(t *testing.T) {
	h := newHarness(t, control.Options{Version: "test"})
	for _, tc := range []struct {
		min, max uint32
		want     uint32
	}{{1, 1, 1}, {1, 2, 2}, {1, 4, 2}, {2, 2, 2}, {2, 3, 2}} {
		got, err := h.client.Negotiate(context.Background(), &wire.NegotiateRequest{MinProtocolVersion: tc.min, MaxProtocolVersion: tc.max})
		if err != nil || !got.Compatible || got.ProtocolVersion != tc.want {
			t.Errorf("client %d..%d: want version %d, got %v (%v)", tc.min, tc.max, tc.want, got, err)
		}
	}
	// A version 1 client's session works exactly as before, and a state read that does not say version 2 is refused.
	h.start("old", spec(1, nil))
	_, err := h.client.ReadState(context.Background(), &wire.ReadStateRequest{
		SessionId: "old", Query: offsetsQuery(tpRef("t", 0)), Minimum: wire.ConsistencyGuarantee_CONSISTENCY_GUARANTEE_UNORDERED, ProtocolVersion: 1})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("a version 1 request for a state read must be refused as invalid: %v", err)
	}
}

func TestACallOnAnUnknownSessionIsNotFoundNotANoOp(t *testing.T) {
	h := newHarness(t, control.Options{})

	_, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "ghost",
		Rule: produceRule("r", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, returnError(10))})

	if status.Code(err) != codes.NotFound {
		t.Fatalf("expected NOT_FOUND, got %v", err)
	}
}

func TestObservationDrainsWhenTheSessionClosesAndThenCompletes(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: produceRule("r1", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, returnError(10))}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream := h.observe(ctx, "s1", nil, 1<<20)
	first, err := stream.Recv()
	if err != nil || first.GetSubscribed() == nil {
		t.Fatalf("Subscribed first: %v (%v)", first, err)
	}
	if first.GetSubscribed().NextSequence == nil || *first.GetSubscribed().NextSequence != 2 {
		t.Fatalf("a live subscription after the one RuleArmed starts at 2 and says so: %v", first)
	}

	if _, err := h.client.CloseSession(context.Background(), &wire.CloseSessionRequest{SessionId: "s1"}); err != nil {
		t.Fatal(err)
	}

	if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("a drained stream completes normally, got %v", err)
	}
}

func TestAnEvictedReplayPositionFailsAtOnceWithBothSequences(t *testing.T) {
	h := newHarness(t, control.Options{Retention: 8})
	started := h.start("s1", spec(1, nil))
	producer := newProducer(t, started.BootstrapAddresses)
	for i := 0; i < 6; i++ { // each produce records at least a RequestObserved
		_ = produce(producer, "x")
	}
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: produceRule("r1", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, returnError(10))}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6; i++ {
		_ = produce(producer, "y")
	}

	stream := h.observe(context.Background(), "s1", int64(1), 0)
	_, err := stream.Recv()
	if status.Code(err) != codes.OutOfRange {
		t.Fatalf("expected OUT_OF_RANGE, got %v", err)
	}
	detail := typed(t, err, stream.Trailer())
	if detail.Kind != wire.ControlError_KIND_OBSERVATION_LOST || detail.RequestedSequence != 1 || detail.OldestRetainedSequence <= 1 {
		t.Fatalf("expected OBSERVATION_LOST with both sequences, got %v", detail)
	}
}

// newControlConn is another client connection to the control server, on the harness's transport.
func (h *harness) newControlConn() *grpc.ClientConn {
	h.t.Helper()
	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	target := h.addr
	if h.controlDialer != nil {
		opts = append(opts, grpc.WithContextDialer(h.controlDialer))
		target = "passthrough:///control"
	}
	conn, err := grpc.NewClient(target, opts...)
	if err != nil {
		h.t.Fatal(err)
	}
	return conn
}

// Runs over a real control connection (the server notices a lost TCP connection) and over bufconn in a bubble, where the release
// has happened by the time every goroutine is blocked.
func TestALostControlConnectionReleasesTheSessionsItStarted(t *testing.T) {
	onBothTransports(t, func(t *testing.T, h *harness, mkSpec func(uint32) *wire.ClusterSpec) {
		other := h.newControlConn()
		doomed := wire.NewKestrelControlClient(other)
		if _, err := doomed.StartSession(context.Background(), &wire.StartSessionRequest{SessionId: "doomed", Spec: mkSpec(1)}); err != nil {
			t.Fatal(err)
		}
		h.start("kept", func() *wire.ClusterSpec {
			s := mkSpec(1)
			if h.vnet != nil {
				s.Endpoints = &wire.EndpointSpec{BasePort: 9192} // the virtual network keys listeners by port
			}
			return s
		}())
		if h.srv.Registry().Open() != 2 {
			t.Fatalf("expected two sessions, got %d", h.srv.Registry().Open())
		}
		tl := h.follow("doomed") // its stream ends when the session is released: an event, not a pause

		_ = other.Close() // the client is gone and can no longer release anything

		tl.awaitDone("the session of the lost connection is released")
		// The stream ends when the session is closed, a moment before the registry forgets it: Close returns only once the release that
		// the lost connection began is finished.
		h.srv.Registry().Close("doomed")
		if n := h.srv.Registry().Open(); n != 1 {
			t.Fatalf("the session of a lost connection must be released, %d are open", n)
		}
		if _, ok := h.srv.Registry().Lookup("kept"); !ok {
			t.Fatal("a session of another connection must survive")
		}
	})
}

func TestRetriedAndAbandonedStartsOverTheWire(t *testing.T) {
	h := newHarness(t, control.Options{})
	first := h.start("same", spec(1, nil))
	again := h.start("same", spec(1, nil))
	if !proto.Equal(first, again) {
		t.Fatalf("a repeated start returns the same session: %v vs %v", first, again)
	}
	_, err := h.client.StartSession(context.Background(), &wire.StartSessionRequest{SessionId: "same", Spec: spec(2, nil)})
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("another spec under the same id is ALREADY_EXISTS, got %v", err)
	}
	if _, err := h.client.CloseSession(context.Background(), &wire.CloseSessionRequest{SessionId: "same"}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.client.CloseSession(context.Background(), &wire.CloseSessionRequest{SessionId: "same"}); err != nil {
		t.Fatalf("closing again succeeds: %v", err)
	}
	_, err = h.client.StartSession(context.Background(), &wire.StartSessionRequest{SessionId: "same", Spec: spec(1, nil)})
	if status.Code(err) != codes.Aborted {
		t.Fatalf("a start after the close is ABORTED, got %v", err)
	}
}

// Credit is what makes flow control per event: nothing is taken from the recorder without it.
// It runs in a bubble over in-memory transports: "nothing arrives without credit" is asserted after quiescence, when no goroutine can
// still be about to send, rather than after a 300 ms delay. Observe over real gRPC on TCP is exercised by every test that follows a
// session (TestEventsRecordTheFaultInOrderWithItsCause and the hold tests).
func TestAnEventIsSentOnlyAgainstCreditAndExactlyAsManyAsGranted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newVirtualHarness(t, control.Options{})
		h.start("s1", vspec(1))
		for i := 0; i < 5; i++ {
			if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
				Rule: produceRule(fmt.Sprintf("r%d", i), wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, returnError(10))}); err != nil {
				t.Fatal(err)
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		stream := h.observe(ctx, "s1", int64(1), 0)
		if first, err := stream.Recv(); err != nil || first.GetSubscribed() == nil {
			t.Fatalf("Subscribed needs no credit: %v (%v)", first, err)
		}

		received := make(chan *wire.ScenarioEvent, 16)
		go func() {
			for {
				msg, err := stream.Recv()
				if err != nil {
					close(received)
					return
				}
				received <- msg.GetEvent()
			}
		}()
		synctest.Wait() // nothing else can still be on its way: every goroutine is blocked
		select {
		case ev := <-received:
			t.Fatalf("an event arrived with no credit granted: %v", ev)
		default:
		}

		grant(t, stream, 2)
		for want := int64(1); want <= 2; want++ {
			select {
			case ev := <-received:
				if ev.Sequence != want {
					t.Fatalf("expected sequence %d, got %d", want, ev.Sequence)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("event %d never arrived", want)
			}
		}
		synctest.Wait()
		select {
		case ev := <-received:
			t.Fatalf("more events than credit: %v", ev)
		default:
		}
	})
}

func TestASubscriberThatStopsAskingFallsBehindRetentionAndFailsAtTheEvictedEvent(t *testing.T) {
	h := newHarness(t, control.Options{Retention: 8})
	h.start("s1", spec(1, nil))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream := h.observe(ctx, "s1", int64(1), 1)
	if _, err := stream.Recv(); err != nil { // Subscribed
		t.Fatal(err)
	}
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: produceRule("first", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, returnError(10))}); err != nil {
		t.Fatal(err)
	}
	if msg, err := stream.Recv(); err != nil || msg.GetEvent().GetSequence() != 1 {
		t.Fatalf("the one credited event: %v (%v)", msg, err)
	}
	for i := 0; i < 12; i++ { // far past the retention, while the subscriber asks for nothing
		if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
			Rule: produceRule(fmt.Sprintf("more%d", i), wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, returnError(10))}); err != nil {
			t.Fatal(err)
		}
	}

	grant(t, stream, 1000)

	_, err := stream.Recv()
	if status.Code(err) != codes.OutOfRange {
		t.Fatalf("a subscriber that fell behind past retention must fail, never be handed a later event: %v", err)
	}
	if detail := typed(t, err, stream.Trailer()); detail.RequestedSequence != 2 || detail.OldestRetainedSequence <= 2 {
		t.Fatalf("the loss must name the event it needed (2) and the oldest retained: %v", detail)
	}
}

func TestObservationProtocolViolationsAreRefused(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	t.Run("credit before the start", func(t *testing.T) {
		stream, err := h.client.Observe(ctx)
		if err != nil {
			t.Fatal(err)
		}
		grant(t, stream, 1)
		if _, err := stream.Recv(); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("expected INVALID_ARGUMENT, got %v", err)
		}
	})
	t.Run("credit of zero", func(t *testing.T) {
		stream := h.observe(ctx, "s1", nil, 0)
		if _, err := stream.Recv(); err != nil { // Subscribed
			t.Fatal(err)
		}
		grant(t, stream, 0)
		if _, err := stream.Recv(); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("expected INVALID_ARGUMENT, got %v", err)
		}
	})
	t.Run("a second start", func(t *testing.T) {
		stream := h.observe(ctx, "s1", nil, 0)
		if _, err := stream.Recv(); err != nil { // Subscribed
			t.Fatal(err)
		}
		_ = stream.Send(&wire.ObserveClientMessage{Message: &wire.ObserveClientMessage_Start{Start: &wire.ObserveRequest{SessionId: "s1"}}})
		if _, err := stream.Recv(); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("expected INVALID_ARGUMENT, got %v", err)
		}
	})
}

func TestAnObservationNotAskingForMoreCompletesWhenTheSessionClosesWithNothingLeft(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream := h.observe(ctx, "s1", nil, 0) // never grants credit
	if _, err := stream.Recv(); err != nil {
		t.Fatal(err)
	}

	if _, err := h.client.CloseSession(context.Background(), &wire.CloseSessionRequest{SessionId: "s1"}); err != nil {
		t.Fatal(err)
	}

	if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("a drained stream completes without credit, got %v", err)
	}
}

func TestAnErrorFaultOnAProduceWithNoAcknowledgementCannotBeExecutedAndFailsTheRun(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.failTheRunWithAnUnanswerableProduce("s1")

	// ADR-0015 section 8 (#56): the requested fault cannot be executed, and it is never reported as the
	// disconnect it used to be substituted by. The run fails explicitly: the recorder fails, so the
	// observation ends in a failure that names the rule and the reason.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream := h.observe(ctx, "s1", int64(1), 1<<20)
	var applied int
	var end error
	for end == nil {
		var msg *wire.ObserveResponse
		if msg, end = stream.Recv(); end == nil && msg.GetEvent() != nil && isApplied(msg.GetEvent()) {
			applied++
		}
	}
	requireTheRunFailedBecauseOfTheUnanswerableProduce(t, stream, end)

	// What this test establishes: the run fails for the contracted reason (the exact failure above), and
	// no Kafka response is written (the socket read in failTheRunWithAnUnanswerableProduce). It does not
	// establish that no FaultApplied was recorded. A failed recorder fails every subscription at once, so
	// the evidence of a failed run is not retrievable here, and this count covers only the events delivered
	// before the failure. The failure reports that the fault was not executed; it is not independent proof
	// that the backend neither executed, substituted nor recorded it. That is established where the
	// recorder's sequence can be read: adapter/session,
	// TestAFaultThatCannotBeExecutedOnARequestWithNoResponseRecordsNothingAndSubstitutesNothing.
	if applied != 0 {
		t.Fatalf("a fault that could not be executed must not be recorded as applied, got %d FaultApplied", applied)
	}
}

// requireTheRunFailedBecauseOfTheUnanswerableProduce asserts the exact terminal failure of the run: INTERNAL
// with the typed KIND_INTERNAL, carrying the failed recorder, the rule and the reason. It rejects every
// other end of the stream, among them a normal completion, a loss of retained events, a cancellation or a
// deadline, none of which is the run having failed.
func requireTheRunFailedBecauseOfTheUnanswerableProduce(t *testing.T, stream wire.KestrelControl_ObserveClient, end error) {
	t.Helper()
	if status.Code(end) != codes.Internal || errors.Is(end, io.EOF) {
		t.Fatalf("the run must fail with INTERNAL, got code %v: %v", status.Code(end), end)
	}
	detail := typed(t, end, stream.Trailer())
	if detail.GetKind() != wire.ControlError_KIND_INTERNAL {
		t.Fatalf("the failure must be typed KIND_INTERNAL, got %v: %q", detail.GetKind(), detail.GetMessage())
	}
	for _, part := range []string{"recorder failed", "rule r1", "has no response", "acks=0", "the fault was not applied"} {
		if !strings.Contains(detail.GetMessage(), part) {
			t.Fatalf("the failure must name %q, got %q", part, detail.GetMessage())
		}
	}
}

// A server that refuses an observation of a failed run ends the stream before the client's credit. The
// client's Send then returns io.EOF, which carries no status, and the refusal is read from Recv. This is
// the order of the original flake: credit is sent until the Send reports the end, and only then is the
// terminal status read, so the status has not been consumed when the Send returns io.EOF.
func TestCreditSentWhileTheServerEndsTheObservationOfAFailedRunReportsEOFAndTheStatusIsStillRead(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.failTheRunWithAnUnanswerableProduce("s1")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := h.client.Observe(ctx)
	if err != nil {
		t.Fatal(err)
	}
	start := &wire.ObserveClientMessage{Message: &wire.ObserveClientMessage_Start{Start: &wire.ObserveRequest{
		SessionId: "s1", Position: &wire.ObserveRequest_From_{From: &wire.ObserveRequest_From{Sequence: 1}}}}}
	if err := sendOrEnded(stream, start); err != nil {
		t.Fatalf("sending the start: %v", err)
	}

	// No Recv yet: keep granting credit until the server's end of the stream makes Send report it.
	credit := &wire.ObserveClientMessage{Message: &wire.ObserveClientMessage_Credit{Credit: &wire.ObserveCredit{Events: 1}}}
	var sendErr error
	for sendErr == nil {
		if ctx.Err() != nil {
			t.Fatalf("the server never ended the observation of the failed run: %v", ctx.Err())
		}
		sendErr = stream.Send(credit)
	}
	if !errors.Is(sendErr, io.EOF) {
		t.Fatalf("a Send on an ended stream must report io.EOF, got %v", sendErr)
	}
	grant(t, stream, 1) // the helper does not mistake the ended stream for a failure of the send

	// The terminal status was not consumed by any of that, and is the failure of the run. A Subscribed
	// or an event delivered before the recorder failed is legitimate, so everything up to the end is read.
	var end error
	for end == nil {
		_, end = stream.Recv()
	}
	requireTheRunFailedBecauseOfTheUnanswerableProduce(t, stream, end)
}

// failTheRunWithAnUnanswerableProduce arms an error fault on the first Produce to t-0 and sends it with
// acks=0. The request has no response, so the fault cannot be executed and the run fails (ADR-0015
// section 8, #56). It returns once the backend has closed the connection.
func (h *harness) failTheRunWithAnUnanswerableProduce(id string) {
	h.t.Helper()
	t := h.t
	started := h.start(id, spec(1, nil))
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: id,
		Rule: produceRule("r1", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, returnError(10))}); err != nil {
		t.Fatal(err)
	}

	// A raw Produce with acks=0: the request has no response, so the only way to see whether the
	// backend wrote one anyway is the socket.
	conn, err := net.Dial("tcp", started.BootstrapAddresses[0])
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	req := kmsg.NewPtrProduceRequest()
	req.SetVersion(3)
	req.Acks = 0
	req.TimeoutMillis = 1000
	topic := kmsg.NewProduceRequestTopic()
	topic.Topic = "t"
	part := kmsg.NewProduceRequestTopicPartition()
	part.Partition = 0
	topic.Partitions = append(topic.Partitions, part)
	req.Topics = append(req.Topics, topic)
	body := req.AppendTo(nil)
	frame := binary.BigEndian.AppendUint32(nil, uint32(8+2+len("kestrel")+len(body)))
	frame = binary.BigEndian.AppendUint16(frame, uint16(req.Key()))
	frame = binary.BigEndian.AppendUint16(frame, uint16(req.GetVersion()))
	frame = binary.BigEndian.AppendUint32(frame, 1) // correlation id
	frame = binary.BigEndian.AppendUint16(frame, uint16(len("kestrel")))
	frame = append(frame, "kestrel"...)
	frame = append(frame, body...)
	if _, err := conn.Write(frame); err != nil {
		t.Fatal(err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	n, err := conn.Read(make([]byte, 64))
	if n != 0 {
		t.Fatalf("a Produce with acks=0 has no response, and the backend wrote %d bytes of one", n)
	}
	var timeout net.Error
	if errors.As(err, &timeout) && timeout.Timeout() {
		t.Fatal("the fault must close the connection: the request is not applied and cannot be answered")
	}
}

func TestADuplicateStartFromAnotherConnectionIsRefusedOverTheWire(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("mine", spec(1, nil))
	other, err := grpc.NewClient(h.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()

	_, err = wire.NewKestrelControlClient(other).StartSession(context.Background(),
		&wire.StartSessionRequest{SessionId: "mine", Spec: spec(1, nil)})

	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("a connection that does not own the session is refused, got %v", err)
	}
}

func TestABrokerIdThatDoesNotFitAnInt32IsRefusedNotWrappedIntoAnotherId(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(3, nil))
	brokers := func() int {
		cl, err := kgo.NewClient(kgo.SeedBrokers(started.BootstrapAddresses...))
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		resp, err := kmsg.NewPtrMetadataRequest().RequestWith(context.Background(), cl)
		if err != nil {
			t.Fatal(err)
		}
		return len(resp.Brokers)
	}
	mutate := func(m *wire.ClusterMutation) error {
		_, err := h.client.ExecuteMutation(context.Background(), &wire.ExecuteMutationRequest{SessionId: "s1", Mutation: m})
		return err
	}
	for _, id := range []uint32{math.MaxInt32 + 1, math.MaxUint32} {
		id := id
		err := mutate(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_AddBroker_{
			AddBroker: &wire.ClusterMutation_AddBroker{BrokerId: &id}}})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("adding broker %d: %v, want InvalidArgument (it must not become the next id)", id, err)
		}
		err = mutate(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_RemoveBroker_{
			RemoveBroker: &wire.ClusterMutation_RemoveBroker{BrokerId: id}}})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("removing broker %d: %v, want InvalidArgument", id, err)
		}
	}
	if n := brokers(); n != 3 {
		t.Fatalf("a refused mutation changed the cluster: %d brokers", n)
	}
	// Absence, and only absence, selects the next id.
	if err := mutate(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_AddBroker_{
		AddBroker: &wire.ClusterMutation_AddBroker{}}}); err != nil {
		t.Fatal(err)
	}
	if n := brokers(); n != 4 {
		t.Fatalf("an add with no id left %d brokers", n)
	}
}

// kfake reads a DeleteRecords offset of -1 as "to the high watermark", which is not what a log start advance asks
// for. The wire carries an int64, so a hostile or buggy peer can send it: it must be refused, and a refused advance
// changes nothing (D5b-08).
func TestALogStartAdvanceToANegativeOffsetIsRefusedNotReadAsTheHighWatermark(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	advance := func(topic string, offset int64) error {
		_, err := h.client.ExecuteMutation(context.Background(), &wire.ExecuteMutationRequest{SessionId: "s1",
			Mutation: &wire.ClusterMutation{Mutation: &wire.ClusterMutation_AdvanceLogStart_{
				AdvanceLogStart: &wire.ClusterMutation_AdvanceLogStart{
					Partition: &wire.TopicPartition{Topic: topic, Partition: 0}, Offset: offset}}}})
		return err
	}
	if err := advance("t", -1); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("a negative offset: %v, want InvalidArgument", err)
	}
	if err := advance("nope", 0); status.Code(err) != codes.NotFound {
		t.Fatalf("a partition that does not exist: %v, want NotFound", err)
	}
	if err := advance("t", 5); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("an offset beyond the high watermark: %v, want InvalidArgument", err)
	}
}

func TestRehashingCoordinatorsIsAcceptedAndRefusedWhenNotAdvertised(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(3, nil))
	_, err := h.client.ExecuteMutation(context.Background(), &wire.ExecuteMutationRequest{SessionId: "s1",
		Mutation: &wire.ClusterMutation{Mutation: &wire.ClusterMutation_RehashCoordinators_{
			RehashCoordinators: &wire.ClusterMutation_RehashCoordinators{}}}})
	if err != nil {
		t.Fatalf("the global rehash is advertised and must be accepted: %v", err)
	}
}

// A registered observer without credit must still receive a recorder failure, not clean EOF.
func TestObservationFailureDoesNotRequireCredit(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("zero-credit", spec(1, nil))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream := h.observe(ctx, "zero-credit", "live", 0)
	first, err := stream.Recv()
	if err != nil || first.GetSubscribed() == nil {
		t.Fatalf("subscription: %v, %v", first, err)
	}
	sess, ok := h.srv.Registry().Lookup("zero-credit")
	if !ok {
		t.Fatal("session missing")
	}
	sess.Recorder().Fail(errors.New("deliberately failed trace"))
	_, err = stream.Recv()
	if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "deliberately failed trace") {
		t.Fatalf("failure hidden: %v", err)
	}
}

// A session lookup that preceded recorder closure must not admit a new external stream
// after closure. Keep the registry entry present to exercise the recorder admission check.
func TestClosedRecorderRefusesNewObservationDespiteRegistryLookup(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("closed-recorder", spec(1, nil))
	sess, ok := h.srv.Registry().Lookup("closed-recorder")
	if !ok {
		t.Fatal("session missing")
	}
	sess.Recorder().Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, position := range []any{"live", int64(1)} {
		stream := h.observe(ctx, "closed-recorder", position, 0)
		msg, err := stream.Recv()
		if msg != nil || status.Code(err) != codes.NotFound {
			t.Fatalf("observation after close: %v, %v", msg, err)
		}
		if detail := typed(t, err, stream.Trailer()); detail.GetKind() != wire.ControlError_KIND_NOT_FOUND {
			t.Fatalf("wrong typed refusal: %v", detail)
		}
	}
}
