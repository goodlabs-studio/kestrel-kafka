// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"bytes"
	"context"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The shared consumer contract (contracts/contracts.tsv), as the Go suite implements it: a real host, the real kfake
// sidecar, an unmodified Kafka client for the traffic, and nothing of KESTREL's but the generated bindings. Each row has
// exactly one test named TestCNN_..., the Java suite implements the same ids, and TestEveryContractRowHasATestAndEveryTestARow
// fails the build on a row without one.

const sessionKeyPrefix = "k"

type fixture struct {
	h       *host
	sess    string // the session secret
	tally   *tally // what a fixture of the shared host has opened and ended; nil on a host of its own
	clients struct {
		sessions remotev1.SessionsClient
		ops      remotev1.OperationsClient
		events   remotev1.EventsClient
		host     remotev1.HostClient
		state    remotev1.StateClient
	}
}

// fixtureOn is a consumer of a started host that holds the given session secret.
func fixtureOn(h *host, sessionSecret string) *fixture {
	f := &fixture{h: h, sess: sessionSecret}
	f.wire()
	return f
}

// wire builds the clients of the fixture on its host's connection.
func (f *fixture) wire() {
	f.clients.sessions = remotev1.NewSessionsClient(f.h.conn)
	f.clients.ops = remotev1.NewOperationsClient(f.h.conn)
	f.clients.events = remotev1.NewEventsClient(f.h.conn)
	f.clients.host = remotev1.NewHostClient(f.h.conn)
	f.clients.state = remotev1.NewStateClient(f.h.conn)
}

func (f *fixture) create(t *testing.T, key string) *remotev1.Opened {
	t.Helper()
	began := time.Now()
	op, err := f.clients.sessions.CreateSession(f.h.principal(), createRequest(key, f.sess))
	if err != nil {
		t.Fatalf("creating a session: %v", err)
	}
	t.Logf("kestrel-timing session-open %d ms", time.Since(began).Milliseconds())
	if op.GetState() != remotev1.OperationState_SUCCEEDED || op.GetCreateSession().GetOpened() == nil {
		t.Fatalf("the cluster did not open: %v", op)
	}
	return op.GetCreateSession().GetOpened()
}

func (f *fixture) closeSession(t *testing.T, id, key string) *remotev1.Operation {
	t.Helper()
	op, err := f.clients.sessions.CloseSession(as(f.sess), &remotev1.CloseSessionRequest{SessionId: id, IdempotencyKey: key})
	if err != nil {
		t.Fatalf("closing the session: %v", err)
	}
	return op
}

// produce sends one record with an unmodified Kafka client (franz-go) and waits for the acknowledgment.
func produce(t *testing.T, bootstrap string) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(bootstrap), kgo.DefaultProduceTopic("t"))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := cl.ProduceSync(ctx, &kgo.Record{Value: []byte("hello")}).FirstErr(); err != nil {
		t.Fatalf("producing through the cluster the host opened: %v", err)
	}
}

// stream reads a subscription one message at a time; a message is nil when none came within the wait.
type stream struct {
	messages chan *remotev1.SubscribeResponse
	failure  chan error
	cancel   context.CancelFunc
}

func (f *fixture) subscribe(t *testing.T, secret string, req *remotev1.SubscribeRequest) *stream {
	t.Helper()
	ctx, cancel := context.WithCancel(as(secret))
	t.Cleanup(cancel)
	c, err := f.clients.events.Subscribe(ctx, req)
	s := &stream{messages: make(chan *remotev1.SubscribeResponse, 1024), failure: make(chan error, 1), cancel: cancel}
	if err != nil {
		s.failure <- err
		return s
	}
	go func() {
		for {
			m, err := c.Recv()
			if err != nil {
				s.failure <- err
				return
			}
			s.messages <- m
		}
	}()
	return s
}

func (s *stream) next(wait time.Duration) (*remotev1.SubscribeResponse, error) {
	// A message already received is read before the end of the call is reported, so Completed is never lost to the EOF after it.
	select {
	case m := <-s.messages:
		return m, nil
	default:
	}
	select {
	case m := <-s.messages:
		return m, nil
	case err := <-s.failure:
		s.failure <- err
		return nil, err
	case <-time.After(wait):
		return nil, errNoEvent
	}
}

// C218 over the real sidecar: kfake has one listener, and it is the system under test's, so a session returns no witness address and
// the host does not make one up; the host says it can carry one (the feature). The Java suite shows the same row with a backend that has
// such a listener, and the real Kafka backend returns its own.
func TestC218_aSessionWhoseBackendHasNoListenerNoFaultReachesReturnsNoWitnessAddressAndTheHostAdvertisesThatItCanCarryOne(t *testing.T) {
	f := newFixture(t)
	caps, err := f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	carries := false
	for _, feature := range caps.GetSupportedFeatures() {
		carries = carries || feature == "session.witness-endpoints.v1"
	}
	if !carries {
		t.Fatalf("the host does not advertise that it carries a witness address: %v", caps.GetSupportedFeatures())
	}

	op, err := f.clients.sessions.CreateSession(f.h.principal(), createRequest("k218", f.sess))
	if err != nil {
		t.Fatal(err)
	}
	opened := op.GetCreateSession().GetOpened()
	if opened == nil || len(opened.GetBootstrapServers()) != 1 {
		t.Fatalf("not opened: %v", op)
	}
	if len(opened.GetWitnessBootstrapServers()) != 0 {
		t.Fatalf("kfake has a single listener, so there is no witness address to return, and none may be made up: %v", opened)
	}
}

func TestC01_creatingASessionOpensAClusterAndReturnsItsEndpointsAndCapabilities(t *testing.T) {
	f := newFixture(t)
	// A port is chosen free and bound later, so another process of a busy machine can take it in between (modules run in parallel in
	// CI): "address already in use" from the backend is that race and nothing about the contract, and a fresh port is tried. Any other
	// outcome, and the fifth collision in a row, is reported as it is.
	var port uint32
	var op *remotev1.Operation
	for attempt := 1; ; attempt++ {
		key := "k1"
		if attempt > 1 {
			// the earlier attempt's outcome is remembered under its key: a new attempt is a new request
			key = "k1-attempt-" + itoa(uint32(attempt))
		}
		req := createRequest(key, f.sess)
		port = freePort(t)
		req.Specification.Endpoints = &remotev1.EndpointSpec{BindHost: "127.0.0.1", AdvertisedHost: "127.0.0.1", BasePort: port}
		var err error
		op, err = f.clients.sessions.CreateSession(f.h.principal(), req)
		if err != nil {
			t.Fatal(err)
		}
		if attempt < 5 && strings.Contains(op.String(), "address already in use") {
			continue
		}
		break
	}
	opened := op.GetCreateSession().GetOpened()
	if op.GetState() != remotev1.OperationState_SUCCEEDED || opened == nil {
		t.Fatalf("not opened: %v", op)
	}
	if opened.GetSessionId() == "" || len(opened.GetBootstrapServers()) != 1 || !strings.HasSuffix(opened.GetBootstrapServers()[0], ":"+itoa(port)) {
		t.Fatalf("the explicit endpoint was not honoured: %v", opened)
	}
	found := false
	for _, id := range opened.GetCapabilityIds() {
		found = found || id == "observation.events"
	}
	if !found {
		t.Fatalf("observation.events is not among %v", opened.GetCapabilityIds())
	}
	produce(t, opened.GetBootstrapServers()[0]) // an unmodified Kafka client reaches the cluster
}

func itoa(v uint32) string { return strconv.FormatUint(uint64(v), 10) }

func TestC02_aRetriedCreateWithTheSameKeyAndRequestReturnsTheEstablishedSessionAndCreatesNoSecondOne(t *testing.T) {
	f := newFixture(t)
	req := createRequest("k1", f.sess)

	first, err := f.clients.sessions.CreateSession(f.h.principal(), req)
	if err != nil {
		t.Fatal(err)
	}
	retry := proto.Clone(req).(*remotev1.CreateSessionRequest)
	retry.RequiredFeatures = []string{"operations.v1"}
	retry.HostInstanceId = f.h.instance
	second, err := f.clients.sessions.CreateSession(f.h.principal(), retry)
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(first, second) {
		t.Fatalf("the retry did not return the established operation:\n%v\n%v", first, second)
	}
}

func TestC03_theSameKeyWithADifferentRequestIsRefusedAndCreatesNothing(t *testing.T) {
	f := newFixture(t)
	f.create(t, "k1")
	different := createRequest("k1", f.sess)
	different.Specification.Brokers = 3

	_, err := f.clients.sessions.CreateSession(f.h.principal(), different)

	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST)
}

func TestC04_operationGetByTheCreationKeyReconcilesALostAcknowledgment(t *testing.T) {
	f := newFixture(t)
	original, err := f.clients.sessions.CreateSession(f.h.principal(), createRequest("k1", f.sess))
	if err != nil {
		t.Fatal(err)
	}

	reconciled, err := f.clients.ops.Get(f.h.principal(), &remotev1.GetOperationRequest{
		Scope: &remotev1.GetOperationRequest_CreationScope{CreationScope: "principal"}, IdempotencyKey: "k1"})

	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(original, reconciled) || reconciled.GetCreateSession().GetOpened().GetSessionId() == "" {
		t.Fatalf("Operation.Get did not return the recorded operation: %v", reconciled)
	}
}

func TestC05_anUnknownKeyAndAnUnauthorisedCallerGetTheSameRefusal(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	byKey := &remotev1.GetOperationRequest{Scope: &remotev1.GetOperationRequest_SessionId{SessionId: opened.GetSessionId()}, IdempotencyKey: "never-used"}
	bySession := &remotev1.GetOperationRequest{Scope: &remotev1.GetOperationRequest_SessionId{SessionId: "s-nope"}, IdempotencyKey: "never-used"}

	_, unknownKey := f.clients.ops.Get(as(f.sess), byKey)
	_, wrongCredential := f.clients.ops.Get(as(secret()), byKey)
	_, unknownSession := f.clients.ops.Get(as(f.sess), bySession)

	mustBeRefusedWith(t, unknownKey, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	mustBeRefusedWith(t, wrongCredential, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	mustBeRefusedWith(t, unknownSession, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	if errorDetail(wrongCredential).GetHint() != errorDetail(unknownSession).GetHint() {
		t.Fatalf("something tells a missing session from one that is not the caller's: %q vs %q",
			errorDetail(wrongCredential).GetHint(), errorDetail(unknownSession).GetHint())
	}
}

func TestC06_aRequiredFeatureTheHostLacksIsRefusedBeforeAnyChange(t *testing.T) {
	f := newFixture(t)
	req := createRequest("k1", f.sess)
	req.RequiredFeatures = []string{"teleport.v1"}

	_, err := f.clients.sessions.CreateSession(f.h.principal(), req)

	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if got := errorDetail(err).GetMissingCapabilityIds(); len(got) != 1 || got[0] != "teleport.v1" {
		t.Fatalf("the refusal does not name what is missing: %v", got)
	}
	// Nothing was changed: the key is not consumed, so the same key still opens a cluster.
	opened := f.create(t, "k1")
	_, err = f.clients.sessions.CloseSession(as(f.sess), &remotev1.CloseSessionRequest{
		SessionId: opened.GetSessionId(), IdempotencyKey: "c", RequiredFeatures: []string{"teleport.v1"}})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	_, err = f.clients.events.Await(as(f.sess), &remotev1.AwaitRequest{
		SessionId: opened.GetSessionId(), FromStart: true, TimeoutMillis: 50, RequiredFeatures: []string{"teleport.v1"}})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	_, err = f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{RequiredFeatures: []string{"teleport.v1"}})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	// The refused close changed nothing: the cluster is still reachable.
	produce(t, opened.GetBootstrapServers()[0])
}

func TestC07_aMissingOrWrongCredentialIsRefusedAndAWrongSessionCredentialIsTheUnknownSessionRefusal(t *testing.T) {
	f := newFixture(t)
	req := createRequest("k1", f.sess)

	_, none := f.clients.sessions.CreateSession(context.Background(), req)
	_, wrong := f.clients.sessions.CreateSession(as(secret()), req)
	mustBeRefusedWith(t, none, remotev1.ErrorKind_ERROR_KIND_UNAUTHENTICATED)
	mustBeRefusedWith(t, wrong, remotev1.ErrorKind_ERROR_KIND_UNAUTHENTICATED)

	opened := f.create(t, "k1")
	// The principal's secret does not confer the session's rights, and neither does knowing its id.
	_, err := f.clients.sessions.CloseSession(f.h.principal(), &remotev1.CloseSessionRequest{SessionId: opened.GetSessionId(), IdempotencyKey: "c"})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	_, err = f.clients.host.GetCapabilities(context.Background(), &remotev1.GetCapabilitiesRequest{})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNAUTHENTICATED)
	produce(t, opened.GetBootstrapServers()[0]) // still open: the refused close did nothing
}

func TestC08_theObservationStreamStartsWithSubscribedCarriesTypedFieldsThatAreAbsentNotDefaultedAndIsALivePrefix(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	produce(t, opened.GetBootstrapServers()[0])

	s := f.subscribe(t, f.sess, &remotev1.SubscribeRequest{SessionId: opened.GetSessionId(), FromStart: true})

	first, err := s.next(20 * time.Second)
	if err != nil || first.GetSubscribed() == nil || len(first.GetSubscribed().GetNextCursor()) == 0 {
		t.Fatalf("the stream does not start with Subscribed and a cursor: %v %v", first, err)
	}
	var sawProduce, sawWithout bool
	var last *remotev1.ObservedEvent
	for i := 0; i < 400 && !(sawProduce && sawWithout); i++ {
		m, err := s.next(2 * time.Second)
		if err != nil {
			break
		}
		e := m.GetEvent()
		if e == nil {
			t.Fatalf("a message of the live prefix that is not an event: %v", m)
		}
		if last != nil && e.GetSequence() != last.GetSequence()+1 {
			t.Fatalf("the stream is not contiguous: %d after %d", e.GetSequence(), last.GetSequence())
		}
		if last != nil && bytes.Equal(e.GetCursor(), last.GetCursor()) {
			t.Fatalf("the cursor did not advance")
		}
		last = e
		ro := e.GetRequestObserved()
		if ro == nil {
			continue
		}
		if ro.GetApiKey() == 0 && ro.Producer != nil {
			sawProduce = true // the producer identity, read from the wire for the request that carries it
		}
		if ro.GetApiKey() != 0 && ro.Producer == nil {
			sawWithout = true // absent means not reported: never an identity of zeros
		}
	}
	if !sawProduce {
		t.Fatalf("no Produce request with a producer identity was observed")
	}
	if !sawWithout {
		t.Fatalf("every request carried a producer identity: a typed field was defaulted rather than left absent")
	}
	// An open session's stream is a live prefix: it does not complete. Bounded absence, inherent: "the stream has not ended" is
	// shown only by no completion arriving within the bound; the close below is the positive control (the same stream then
	// completes), so a stream that could not complete would fail there.
	for {
		m, err := s.next(500 * time.Millisecond)
		if err != nil {
			if err != errNoEvent {
				t.Fatalf("the stream ended while the session was open: %v", err)
			}
			break
		}
		if m.GetCompleted() != nil {
			t.Fatalf("an open session's stream completed")
		}
	}
	f.closeSession(t, opened.GetSessionId(), "c")
	for i := 0; i < 1000; i++ {
		m, err := s.next(20 * time.Second)
		if err != nil {
			t.Fatalf("the stream did not complete after the session closed: %v", err)
		}
		if m.GetCompleted() != nil {
			return
		}
	}
	t.Fatal("no Completed after the session closed")
}

func TestC09_awaitReturnsAnEventThatAlreadyHappenedAndATimeoutSaysNothingAboutAbsence(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	produce(t, opened.GetBootstrapServers()[0])
	apiProduce := int32(0)

	matched, err := f.clients.events.Await(as(f.sess), &remotev1.AwaitRequest{
		SessionId: opened.GetSessionId(), FromStart: true, TimeoutMillis: 20000,
		Match: &remotev1.EventMatch{Type: remotev1.EventType_EVENT_TYPE_REQUEST_OBSERVED, ApiKey: &apiProduce}})
	if err != nil {
		t.Fatal(err)
	}
	if !isMatch(matched) || matched.GetMatched().GetRequestObserved().GetApiKey() != 0 {
		t.Fatalf("an event that already happened was not matched: %v", matched)
	}
	timedOut, err := f.clients.events.Await(as(f.sess), &remotev1.AwaitRequest{
		SessionId: opened.GetSessionId(), FromStart: true, TimeoutMillis: 300,
		Match: &remotev1.EventMatch{Type: remotev1.EventType_EVENT_TYPE_FAULT_APPLIED}})
	if err != nil {
		t.Fatal(err)
	}
	if timedOut.GetTimedOut() == nil || len(timedOut.GetTimedOut().GetLastObservedCursor()) == 0 || isMatch(timedOut) {
		t.Fatalf("a timeout must say nothing about absence and carry where to resume: %v", timedOut)
	}
	_, err = f.clients.events.Await(as(f.sess), &remotev1.AwaitRequest{SessionId: opened.GetSessionId(), FromStart: true})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
}

func TestC10_finishClosesTheClusterAndReturnsACompleteTraceAndASecondCallUnderTheSameKeyReturnsTheSameResult(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	produce(t, opened.GetBootstrapServers()[0])
	req := &remotev1.FinishSessionRequest{SessionId: opened.GetSessionId(), IdempotencyKey: "f"}

	first, err := f.clients.sessions.FinishSession(as(f.sess), req)
	if err != nil {
		t.Fatal(err)
	}
	second, err := f.clients.sessions.FinishSession(as(f.sess), req)
	if err != nil {
		t.Fatal(err)
	}

	if first.GetState() != remotev1.OperationState_SUCCEEDED || !isCompleteTrace(first.GetFinishSession()) {
		t.Fatalf("no complete trace: %v", first)
	}
	events := first.GetFinishSession().GetComplete().GetEvents()
	sawProduce := false
	for i, e := range events {
		if e.GetSequence() != int64(i+1) {
			t.Fatalf("a complete trace is gap free from 1: event %d has sequence %d", i, e.GetSequence())
		}
		if ro := e.GetRequestObserved(); ro != nil && ro.GetApiKey() == 0 {
			sawProduce = true
		}
	}
	if !sawProduce {
		t.Fatalf("the trace does not hold the Produce request")
	}
	if !proto.Equal(first, second) {
		t.Fatalf("a second finish under the same key did not return the same result")
	}
	_, err = f.clients.sessions.CloseSession(as(f.sess), &remotev1.CloseSessionRequest{SessionId: opened.GetSessionId(), IdempotencyKey: "f"})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST)
}

func TestC11_closeIsValidInAnyStateARepeatedCloseReturnsTheEstablishedStateAndTheSameKeyTheRecordedOperation(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")

	first := f.closeSession(t, opened.GetSessionId(), "c1")
	again := f.closeSession(t, opened.GetSessionId(), "c1")
	withNewKey := f.closeSession(t, opened.GetSessionId(), "c2")

	if first.GetCloseSession().GetEnd() != remotev1.SessionEnd_SESSION_END_CLOSED {
		t.Fatalf("not closed: %v", first)
	}
	if !proto.Equal(first, again) {
		t.Fatalf("the same key did not return the recorded operation")
	}
	if withNewKey.GetState() != remotev1.OperationState_SUCCEEDED || withNewKey.GetCloseSession().GetEnd() != remotev1.SessionEnd_SESSION_END_CLOSED {
		t.Fatalf("a repeated close did not return the established state: %v", withNewKey)
	}
}

func TestC12_afterTheSessionClosedSubscribingAndAwaitingAreRefusedAsEnded(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	f.closeSession(t, opened.GetSessionId(), "c")

	s := f.subscribe(t, f.sess, &remotev1.SubscribeRequest{SessionId: opened.GetSessionId(), FromStart: true})
	_, err := s.next(10 * time.Second)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_SESSION_ENDED)
	_, err = f.clients.events.Await(as(f.sess), &remotev1.AwaitRequest{SessionId: opened.GetSessionId(), FromStart: true, TimeoutMillis: 100})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_SESSION_ENDED)
	op, err := f.clients.ops.Get(as(f.sess), &remotev1.GetOperationRequest{
		Scope: &remotev1.GetOperationRequest_SessionId{SessionId: opened.GetSessionId()}, IdempotencyKey: "c"})
	if err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("the operation records outlive the session: %v %v", op, err)
	}
}

func TestC13_anUnknownEventBodyIsIgnoredButCountedTheCursorAdvancesAndANegativeClaimIsUndecided(t *testing.T) {
	r := &reader{}
	known1 := &remotev1.ObservedEvent{Cursor: []byte("c2"), Sequence: 1, Type: "request-observed",
		Body: &remotev1.ObservedEvent_RequestObserved_{RequestObserved: &remotev1.ObservedEvent_RequestObserved{RequestId: "r1"}}}
	newer := &remotev1.ObservedEvent{Cursor: []byte("c3"), Sequence: 2, Type: "a-type-from-the-future"}
	newer.ProtoReflect().SetUnknown(unknownField(40)) // a body member of a newer schema

	if r.event(known1) != known || !r.neverIsDecidable() {
		t.Fatalf("a known event was not read as known")
	}
	if r.event(newer) != ignoredAndCounted {
		t.Fatalf("an unknown body must be ignored and counted")
	}
	if r.unrecognisedEvents != 1 || !bytes.Equal(r.cursor, newer.GetCursor()) {
		t.Fatalf("ignoring is not a gap: count=%d cursor=%q", r.unrecognisedEvents, r.cursor)
	}
	if r.neverIsDecidable() {
		t.Fatalf("'never happened' must be undecided once an unrecognised event was seen")
	}
	if len(newer.ProtoReflect().GetUnknown()) == 0 {
		t.Fatalf("the unknown body was not preserved")
	}
}

func TestC14_anUnknownSubscriptionEndingMessageOrTerminalStateFailsClosedAndIsNeverAPass(t *testing.T) {
	r := &reader{}
	newer := &remotev1.SubscribeResponse{}
	newer.ProtoReflect().SetUnknown(unknownField(9)) // a stream message of a newer schema
	unknownEnd := &remotev1.Ended{Reason: remotev1.SessionEnd(77)}

	if r.stream(newer) != unrecognised {
		t.Fatalf("an unknown subscription message must be unrecognised, not ignored")
	}
	if _, ok := remotev1.SessionEnd_name[int32(unknownEnd.GetReason())]; ok {
		t.Fatalf("number 77 was meant to be unknown")
	}
	if unknownEnd.GetReason() == remotev1.SessionEnd_SESSION_END_CLOSED || unknownEnd.GetReason() == remotev1.SessionEnd_SESSION_END_UNSPECIFIED {
		t.Fatalf("an unknown session end must not read as a clean close or as open")
	}
	if r.stream(&remotev1.SubscribeResponse{Message: &remotev1.SubscribeResponse_Completed{Completed: &remotev1.Completed{}}}) != known {
		t.Fatalf("Completed is a known message")
	}
	if isCompleteTrace(&remotev1.FinishSessionResult{}) || isMatch(&remotev1.AwaitResponse{}) {
		t.Fatalf("an unset result is never a complete trace or a match")
	}
}

func TestC15_anOpeningTheBackendCannotHonourIsASuccessfulOperationWithAnUnsupportedResult(t *testing.T) {
	f := newFixture(t)
	req := createRequest("k1", f.sess)
	req.DeclaredCapabilityIds = []string{"cluster.mutation.expand-partitions"} // kfake does not advertise it

	op, err := f.clients.sessions.CreateSession(f.h.principal(), req)
	if err != nil {
		t.Fatal(err)
	}

	if op.GetState() != remotev1.OperationState_SUCCEEDED || op.GetError() != nil {
		t.Fatalf("a negative answer is a successful operation, not an error: %v", op)
	}
	u := op.GetCreateSession().GetUnsupported()
	if u == nil || isOpened(op.GetCreateSession()) {
		t.Fatalf("expected an unsupported result: %v", op)
	}
	if len(u.GetMissingCapabilityIds()) != 1 || u.GetMissingCapabilityIds()[0] != "cluster.mutation.expand-partitions" {
		t.Fatalf("the missing capability is not named: %v", u)
	}
	if u.GetStage() != remotev1.UnsupportedStage_UNSUPPORTED_STAGE_PREFLIGHT {
		t.Fatalf("expected PREFLIGHT: %v", u.GetStage())
	}
	retry, err := f.clients.sessions.CreateSession(f.h.principal(), req)
	if err != nil || !proto.Equal(op, retry) {
		t.Fatalf("the negative answer is recorded like any other: %v %v", retry, err)
	}
}

func TestC16_atTheCapANewKeyIsRefusedAndEveryRecordedKeyIsStillAnswered(t *testing.T) {
	f := newFixture(t, "--max-sessions", "2")
	one, err := f.clients.sessions.CreateSession(f.h.principal(), createRequest("k1", f.sess))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.clients.sessions.CreateSession(f.h.principal(), createRequest("k2", f.sess)); err != nil {
		t.Fatal(err)
	}

	_, err = f.clients.sessions.CreateSession(f.h.principal(), createRequest("k3", f.sess))

	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED)
	again, err := f.clients.sessions.CreateSession(f.h.principal(), createRequest("k1", f.sess))
	if err != nil || !proto.Equal(one, again) {
		t.Fatalf("an existing key is still answered at the cap: %v %v", again, err)
	}
	id := one.GetCreateSession().GetOpened().GetSessionId()
	if op := f.closeSession(t, id, "c"); op.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("termination must stay available at the cap: %v", op)
	}
	caps, err := f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{})
	if err != nil || caps.GetLimits().GetMaxSessionsCreatedPerPrincipal() != 2 {
		t.Fatalf("the host must advertise its limit: %v %v", caps, err)
	}
}

func TestC17_anUnsetOrUnknownOperationStateOpeningMemberOrErrorKindIsNeverASuccessAndTheEffectIsUnknown(t *testing.T) {
	unspecified := &remotev1.Operation{}
	futureState := &remotev1.Operation{State: remotev1.OperationState(42)}
	noResult := &remotev1.Operation{State: remotev1.OperationState_SUCCEEDED}
	unresolved := &remotev1.Operation{State: remotev1.OperationState_UNRESOLVED}
	opened := &remotev1.Operation{State: remotev1.OperationState_SUCCEEDED, Result: &remotev1.Operation_CreateSession{
		CreateSession: &remotev1.CreateSessionResult{Opening: &remotev1.CreateSessionResult_Opened{Opened: &remotev1.Opened{SessionId: "s"}}}}}

	for _, op := range []*remotev1.Operation{unspecified, futureState, noResult, unresolved} {
		if isSuccess(op) {
			t.Fatalf("%v must not be a success", op)
		}
	}
	for _, op := range []*remotev1.Operation{unspecified, futureState, unresolved} {
		if !effectUnknown(op) {
			t.Fatalf("the effect of %v must be unknown", op)
		}
	}
	if knownState(futureState.GetState()) || knownState(unspecified.GetState()) {
		t.Fatalf("an unknown or unspecified state must not be a known one")
	}
	if !isSuccess(opened) {
		t.Fatalf("a recognised success was not read as one")
	}
	fromFuture := &remotev1.CreateSessionResult{}
	fromFuture.ProtoReflect().SetUnknown(unknownField(60))
	if isOpened(&remotev1.CreateSessionResult{}) || isOpened(fromFuture) {
		t.Fatalf("an unset or newer member is not an open cluster")
	}
	if isKnownKind(&remotev1.ErrorDetail{Kind: remotev1.ErrorKind(99)}) || isKnownKind(&remotev1.ErrorDetail{}) {
		t.Fatalf("an unknown or unspecified error kind is a failure of unknown cause")
	}
}

func TestC18_aRequestThatNamesAnotherHostInstanceIsRefusedAsARestart(t *testing.T) {
	f := newFixture(t)

	_, err := f.clients.sessions.CreateSession(f.h.principal(), func() *remotev1.CreateSessionRequest {
		r := createRequest("k1", f.sess)
		r.HostInstanceId = "an-earlier-instance"
		return r
	}())
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_HOST_RESTARTED)
	_, err = f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{HostInstanceId: "an-earlier-instance"})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_HOST_RESTARTED)
	caps, err := f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{HostInstanceId: f.h.instance})
	if err != nil || caps.GetHostInstanceId() != f.h.instance {
		t.Fatalf("the host's own instance id was refused: %v %v", caps, err)
	}
	found := false
	for _, b := range caps.GetBackends() {
		found = found || b == "kfake"
	}
	if !found {
		t.Fatalf("the kfake backend is not registered: %v", caps.GetBackends())
	}
}

func TestC19_aCreateWithoutAValidSessionCredentialVerifierIsRefusedAndAnUnknownAlgorithmIsUnsupported(t *testing.T) {
	f := newFixture(t)
	none := createRequest("k1", f.sess)
	none.SessionCredentialVerifier = nil
	md5 := createRequest("k2", f.sess)
	md5.SessionCredentialVerifier = &remotev1.CredentialVerifier{Algorithm: "md5", Digest: make([]byte, 16)}
	short := createRequest("k3", f.sess)
	short.SessionCredentialVerifier = &remotev1.CredentialVerifier{Algorithm: "sha-256", Digest: []byte{1, 2, 3}}
	noKey := createRequest("", f.sess)
	unknownBackend := createRequest("k5", f.sess)
	unknownBackend.Backend = "no-such"

	for _, c := range []struct {
		req  *remotev1.CreateSessionRequest
		want remotev1.ErrorKind
	}{
		{none, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{md5, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED},
		{short, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{noKey, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{unknownBackend, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	} {
		_, err := f.clients.sessions.CreateSession(f.h.principal(), c.req)
		mustBeRefusedWith(t, err, c.want)
	}
}

func TestC20_closingASessionReleasesTheClusterAndTheHostLeavesNoSessionOpenAtShutdown(t *testing.T) {
	f := newDedicatedFixture(t)
	one := f.create(t, "k1")
	two := f.create(t, "k2")
	f.closeSession(t, one.GetSessionId(), "c")

	if !eventuallyUnreachable(one.GetBootstrapServers()[0], 10*time.Second) {
		t.Fatalf("the closed cluster is still reachable at %s", one.GetBootstrapServers()[0])
	}
	if !canDial(two.GetBootstrapServers()[0]) {
		t.Fatalf("the open cluster is not reachable")
	}
	f.h.stop() // the owner's input ends: the host releases what it holds and exits with status 0

	if !eventuallyUnreachable(two.GetBootstrapServers()[0], 10*time.Second) {
		t.Fatalf("a host that stopped left a cluster behind at %s", two.GetBootstrapServers()[0])
	}
}

func canDial(address string) bool {
	c, err := net.DialTimeout("tcp", address, time.Second)
	if err != nil {
		return false
	}
	_ = c.Close()
	return true
}

// eventuallyUnreachable: a cluster that was just released stops listening a moment later.
func eventuallyUnreachable(address string, within time.Duration) bool {
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if !canDial(address) {
			return true
		}
		time.Sleep(100 * time.Millisecond)
	}
	return false
}

// ---- beyond the catalogue ---------------------------------------------------------------------------------------------

func TestTheCatalogueIsHonest_everyContractRowHasATestAndEveryTestARow(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "contracts", "contracts.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	rows := map[string]bool{}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.TrimSpace(line) == "" || strings.HasPrefix(line, "#") {
			continue
		}
		rows[strings.Split(line, "\t")[0]] = true
	}
	tests := map[string]bool{}
	files, _ := filepath.Glob("*_test.go")
	named := regexp.MustCompile(`(?m)^func Test(C\d{2,3})_`)
	for _, file := range files {
		src, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range named.FindAllStringSubmatch(string(src), -1) {
			tests[m[1]] = true
		}
	}
	var missing, extra []string
	for id := range rows {
		if !tests[id] {
			missing = append(missing, id)
		}
	}
	for id := range tests {
		if !rows[id] {
			extra = append(extra, id)
		}
	}
	sort.Strings(missing)
	sort.Strings(extra)
	if len(rows) == 0 || len(missing) > 0 || len(extra) > 0 {
		t.Fatalf("the shared contract and the Go suite disagree: rows without a test %v, tests without a row %v", missing, extra)
	}
}

func TestAnUnmodifiedKafkaClientReachesTheClusterTheHostOpenedAndTheHostLeavesNothingRunning(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	for i := 0; i < 3; i++ {
		produce(t, opened.GetBootstrapServers()[0])
	}
}

func TestC21_aLifecycleCommandThatFindsAnotherInFlightIsRefusedBusyAndCreatesNoRecord(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	type result struct {
		op  *remotev1.Operation
		err error
	}
	closeDone := make(chan result, 1)
	finishDone := make(chan result, 1)
	go func() {
		op, err := f.clients.sessions.CloseSession(as(f.sess), &remotev1.CloseSessionRequest{SessionId: id, IdempotencyKey: "a"})
		closeDone <- result{op, err}
	}()
	go func() {
		op, err := f.clients.sessions.FinishSession(as(f.sess), &remotev1.FinishSessionRequest{SessionId: id, IdempotencyKey: "b"})
		finishDone <- result{op, err}
	}()
	c, fin := <-closeDone, <-finishDone
	// Either order is legal. What is not: both dispatched at once, or a refusal that is not busy, or a record behind a refusal.
	if c.err != nil {
		mustBeRefusedWith(t, c.err, remotev1.ErrorKind_ERROR_KIND_BUSY)
		if _, err := f.clients.ops.Get(as(f.sess), &remotev1.GetOperationRequest{Scope: &remotev1.GetOperationRequest_SessionId{SessionId: id}, IdempotencyKey: "a"}); err == nil {
			t.Fatalf("a busy refusal created a record")
		}
	} else if c.op.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("close: %v", c.op)
	}
	if fin.err != nil {
		mustBeRefusedWith(t, fin.err, remotev1.ErrorKind_ERROR_KIND_BUSY)
		if _, err := f.clients.ops.Get(as(f.sess), &remotev1.GetOperationRequest{Scope: &remotev1.GetOperationRequest_SessionId{SessionId: id}, IdempotencyKey: "b"}); err == nil {
			t.Fatalf("a busy refusal created a record")
		}
	} else if fin.op.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("finish: %v", fin.op)
	}
	if c.err != nil && fin.err != nil {
		t.Fatalf("both commands were refused: nothing ran")
	}
	// Busy is retried with the same key once the boundary is free, and the session ends closed.
	op, err := f.clients.sessions.CloseSession(as(f.sess), &remotev1.CloseSessionRequest{SessionId: id, IdempotencyKey: "z"})
	if err != nil || op.GetCloseSession().GetEnd() != remotev1.SessionEnd_SESSION_END_CLOSED {
		t.Fatalf("the session did not end closed: %v %v", op, err)
	}
}

func TestC22_closingAnAlreadyEndedSessionWithANewKeyAtTheCapIsAnsweredNotRefused(t *testing.T) {
	f := newFixture(t, "--max-records", "1")
	id := f.create(t, "k1").GetSessionId()
	f.closeSession(t, id, "c1")

	again := f.closeSession(t, id, "c2")

	if again.GetState() != remotev1.OperationState_SUCCEEDED || again.GetCloseSession().GetEnd() != remotev1.SessionEnd_SESSION_END_CLOSED {
		t.Fatalf("an ended session was not answered at the cap: %v", again)
	}
	_, err := f.clients.sessions.FinishSession(as(f.sess), &remotev1.FinishSessionRequest{SessionId: id, IdempotencyKey: "c1"})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST)
	// The answer is stateless: no record was inserted, so reading the key is NOT_FOUND.
	getOp := func(key string) error {
		_, err := f.clients.ops.Get(as(f.sess), &remotev1.GetOperationRequest{
			Scope: &remotev1.GetOperationRequest_SessionId{SessionId: id}, IdempotencyKey: key})
		return err
	}
	mustBeRefusedWith(t, getOp("c2"), remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	// Repeated closes at and after the cap record nothing and spend no quota.
	for i := 0; i < 50; i++ {
		key := "again-" + strconv.Itoa(i)
		if op := f.closeSession(t, id, key); op.GetState() != remotev1.OperationState_SUCCEEDED {
			t.Fatalf("close %s: %v", key, op)
		}
		mustBeRefusedWith(t, getOp(key), remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	}
	// The recorded key is still answered as recorded.
	if err := getOp("c1"); err != nil {
		t.Fatalf("the recorded close is not readable: %v", err)
	}
}

func TestC23_aFinishResultTooLargeForAMessageIsIncompleteAndStaysRetrievable(t *testing.T) {
	f := newFixture(t, "--max-finish-bytes", "300")
	opened := f.create(t, "k1")
	produce(t, opened.GetBootstrapServers()[0])

	finished, err := f.clients.sessions.FinishSession(as(f.sess), &remotev1.FinishSessionRequest{SessionId: opened.GetSessionId(), IdempotencyKey: "f"})
	if err != nil {
		t.Fatal(err)
	}
	read, err := f.clients.ops.Get(as(f.sess), &remotev1.GetOperationRequest{
		Scope: &remotev1.GetOperationRequest_SessionId{SessionId: opened.GetSessionId()}, IdempotencyKey: "f"})
	if err != nil {
		t.Fatal(err)
	}

	inc := finished.GetFinishSession().GetIncomplete()
	if inc == nil || inc.GetReason() != remotev1.IncompleteReason_INCOMPLETE_REASON_TOO_LARGE_FOR_MESSAGE || isCompleteTrace(finished.GetFinishSession()) {
		t.Fatalf("a trace too large was not reported incomplete: %v", finished)
	}
	if !proto.Equal(finished, read) {
		t.Fatalf("the finished operation is not retrievable as it was returned")
	}
}
