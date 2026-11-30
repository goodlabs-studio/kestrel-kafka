// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The cluster mutation rows of the shared consumer contract (C139 onwards): a real host, the real kfake sidecar and
// an unmodified Kafka client for the traffic. A mutation is executed through the Cluster service, and what it did is read
// through a witness and the finished complete trace.

func (f *fixture) clusterClient() remotev1.ClusterClient { return remotev1.NewClusterClient(f.h.conn) }

func setAvailability(broker int32, a remotev1.BrokerAvailability) *remotev1.MutateStep {
	return &remotev1.MutateStep{Mutation: &remotev1.MutateStep_SetBrokerAvailability{
		SetBrokerAvailability: &remotev1.SetBrokerAvailabilityMutation{BrokerId: &broker, Availability: a}}}
}

func closeConnections(broker int32) *remotev1.MutateStep {
	return &remotev1.MutateStep{Mutation: &remotev1.MutateStep_CloseBrokerConnections{
		CloseBrokerConnections: &remotev1.CloseBrokerConnectionsMutation{BrokerId: &broker}}}
}

const (
	available   = remotev1.BrokerAvailability_BROKER_AVAILABILITY_AVAILABLE
	unavailable = remotev1.BrokerAvailability_BROKER_AVAILABILITY_UNAVAILABLE
)

func (f *fixture) mutateRaw(id, key string, m *remotev1.MutateStep) (*remotev1.Operation, error) {
	return f.clusterClient().ExecuteMutation(as(f.sess), &remotev1.ExecuteMutationRequest{SessionId: id, IdempotencyKey: key, Mutation: m})
}

func (f *fixture) mutate(t *testing.T, id, key string, m *remotev1.MutateStep) *remotev1.Operation {
	t.Helper()
	op, err := f.mutateRaw(id, key, m)
	if err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED || op.GetExecuteMutation() == nil {
		t.Fatalf("the mutation did not succeed: %v %v", op, err)
	}
	return op
}

func connectionStatsQuery(brokers ...int32) *remotev1.StateQuery {
	return &remotev1.StateQuery{Kind: &remotev1.StateQuery_ConnectionStats{
		ConnectionStats: &remotev1.ConnectionStatsQuery{Brokers: brokers}}}
}

type counts struct{ accepted, rejected, open int64 }

func (f *fixture) connectionStats(t *testing.T, id string, broker int32) counts {
	t.Helper()
	w := f.mustRead(t, id, connectionStatsQuery(broker), atLeast)
	brokers := w.GetPresent().GetConnectionStats().GetBrokers()
	if len(brokers) != 1 || brokers[0].GetBrokerId() != broker || brokers[0].Accepted == nil || brokers[0].Rejected == nil || brokers[0].Open == nil {
		t.Fatalf("one entry for the broker asked for, stating every counter: %v", w)
	}
	return counts{brokers[0].GetAccepted(), brokers[0].GetRejected(), brokers[0].GetOpen()}
}

// closedWithoutService dials addr and says whether the connection was closed on us without a byte of service: a listener that
// stays bound accepts the TCP connection, and an unavailable broker closes it at once.
func closedWithoutService(t *testing.T, addr string) bool {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("an unavailable broker keeps its listener bound, so its endpoint still accepts: %v", err)
	}
	defer c.Close()
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, err = c.Read(make([]byte, 1))
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		return false
	}
	return err == io.EOF || err != nil
}

// liveClient is an unmodified Kafka client that has produced one record and stays connected until the caller closes it, so the
// broker has admitted connections when something happens to it.
func liveClient(t *testing.T, bootstrap string) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(bootstrap), kgo.DefaultProduceTopic("t"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := cl.ProduceSync(ctx, &kgo.Record{Value: []byte("hello")}).FirstErr(); err != nil {
		cl.Close()
		t.Fatal(err)
	}
	return cl
}

func TestC139_aClusterMutationIsExecutedOncePerKeyTheBackendReceivesExactlyWhatWasSentAndADifferentRequestUnderTheKeyIsRefused(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	addr := opened.GetBootstrapServers()[0]

	first := f.mutate(t, id, "m1", setAvailability(0, unavailable))
	if first.GetExecuteMutation().GetKind() != "set-broker-availability" {
		t.Fatalf("the result names the kind that took effect: %v", first)
	}
	if !closedWithoutService(t, addr) {
		t.Fatalf("the broker is unavailable: the backend received exactly the mutation that was sent")
	}
	f.mutate(t, id, "m2", setAvailability(0, available))
	// Replaying the first key must return the record and never execute again: a second execution would make the broker
	// unavailable once more.
	repeat, err := f.mutateRaw(id, "m1", setAvailability(0, unavailable))
	if err != nil || !proto.Equal(repeat, first) {
		t.Fatalf("a repeat of the key and an equal request returns the record: %v %v", repeat, err)
	}
	if err := produceOnce(t, addr); err != nil {
		t.Fatalf("the repeat never executed twice, so the restored broker still serves: %v", err)
	}
	_, err = f.mutateRaw(id, "m1", setAvailability(0, available))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST)
}

func TestC140_aMutationTheSessionCannotHonourIsRefusedUnsupportedNamingTheMissingIdsBeforeAnyRecordAndNothingIsExecuted(t *testing.T) {
	f := newFixture(t)
	id := f.create(t, "k1").GetSessionId()
	two := uint32(2)

	// kfake cannot grow a topic outside the request path (#90): it is refused naming the id, never simulated.
	_, err := f.mutateRaw(id, "m1", &remotev1.MutateStep{Mutation: &remotev1.MutateStep_ExpandPartitions{
		ExpandPartitions: &remotev1.ExpandPartitionsMutation{Topic: "t", Partitions: &two}}})

	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if d := errorDetail(err); d == nil || !contains(d.GetMissingCapabilityIds(), "cluster.mutation.expand-partitions") {
		t.Fatalf("the refusal names the capability the session lacks: %v", err)
	}
	f.assertNoRecord(t, id, "m1")
}

func TestC141_aMutationThatStatesNoKindNoBrokerOrNoAvailabilityIsRefusedInvalidBeforeAnyRecordAndTheBackendIsNotCalled(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()

	_, err := f.mutateRaw(id, "m1", &remotev1.MutateStep{})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	_, err = f.mutateRaw(id, "m2", setAvailability(0, remotev1.BrokerAvailability_BROKER_AVAILABILITY_UNSPECIFIED))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	_, err = f.mutateRaw(id, "m3", &remotev1.MutateStep{Mutation: &remotev1.MutateStep_SetBrokerAvailability{
		SetBrokerAvailability: &remotev1.SetBrokerAvailabilityMutation{Availability: unavailable}}})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	for _, key := range []string{"m1", "m2", "m3"} {
		f.assertNoRecord(t, id, key)
	}
	if closedWithoutService(t, opened.GetBootstrapServers()[0]) {
		t.Fatalf("nothing was executed: the broker still serves")
	}
}

func TestC142_anAvailabilityChangeIsWitnessedByTheConnectionStatsAndTheFinishedTraceShowsOneCloseWithTheReasonOfTheOutage(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	addr := opened.GetBootstrapServers()[0]
	live := liveClient(t, addr)
	defer live.Close()
	served := f.connectionStats(t, id, 0)
	if served.accepted < 1 || served.open < 1 || served.rejected != 0 {
		t.Fatalf("a served client was admitted and is open, and nothing was refused yet: %+v", served)
	}

	f.mutate(t, id, "m1", setAvailability(0, unavailable))
	down := f.connectionStats(t, id, 0)
	if down.open != 0 {
		t.Fatalf("completion means every admitted connection is closed locally: %+v", down)
	}
	for i := 0; i < 2; i++ {
		if !closedWithoutService(t, addr) {
			t.Fatalf("an unavailable broker closes a new connection without serving it")
		}
	}
	refused := f.connectionStats(t, id, 0)
	if refused.rejected != 2 || refused.accepted != down.accepted {
		t.Fatalf("a refused connection is Rejected and never Accepted: before %+v, after %+v", down, refused)
	}

	f.mutate(t, id, "m2", setAvailability(0, available))
	if err := produceOnce(t, addr); err != nil {
		t.Fatalf("a restored broker serves at the same endpoint: %v", err)
	}
	back := f.connectionStats(t, id, 0)
	if back.rejected != 2 || back.accepted <= refused.accepted {
		t.Fatalf("restoring keeps the cumulative counters and admits again: %+v then %+v", refused, back)
	}

	finished := f.finish(t, id, "f")
	if finished.GetFinishSession().GetComplete() == nil {
		t.Fatalf("the finished trace must be complete: %v", finished)
	}
	closedByOutage, ids := 0, map[string]bool{}
	for _, e := range eventsOf(t, finished) {
		c := e.GetConnectionClosed()
		if c == nil {
			continue
		}
		if c.GetConnectionId() == "" || ids[c.GetConnectionId()] {
			t.Fatalf("exactly one terminal close per connection, each naming it: %v", c)
		}
		ids[c.GetConnectionId()] = true
		switch c.GetReason() {
		case remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_BROKER_UNAVAILABLE:
			closedByOutage++
		case remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_BROKER_REMOVED, remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_REFUSED:
			t.Fatalf("an outage is neither a removal nor a refusal: %v", c)
		}
	}
	if closedByOutage == 0 {
		t.Fatalf("the connections the outage closed are recorded with its reason")
	}
}

type closeReading int

const (
	closeUnrecognised closeReading = iota
	closePeer
	closeOutage
	closeCrash
	closeOther
	closeConnectionsClosed
)

// readClose: tier 2. Only a reason this reader knows is a reading; an unspecified or newer one is unrecognised, never a peer
// close, an outage or a crash.
func readClose(r remotev1.ConnectionCloseReason) closeReading {
	switch r {
	case remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_PEER:
		return closePeer
	case remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_BROKER_UNAVAILABLE:
		return closeOutage
	case remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_BROKER_CRASHED:
		return closeCrash
	case remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_CONNECTIONS_CLOSED:
		return closeConnectionsClosed
	case remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_FAULT, remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_SHUTDOWN,
		remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_BROKER_REMOVED, remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_REFUSED:
		return closeOther
	}
	return closeUnrecognised
}

func TestC143_anUnspecifiedOrUnknownCloseReasonIsNeverReadAsAPeerCloseAnOutageOrACrash(t *testing.T) {
	if readClose(remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_BROKER_UNAVAILABLE) != closeOutage ||
		readClose(remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_BROKER_CRASHED) != closeCrash {
		t.Fatalf("the reasons of an outage and of a crash are read as exactly those")
	}
	for name, reason := range map[string]remotev1.ConnectionCloseReason{
		"unspecified":     remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_UNSPECIFIED,
		"a newer schema": remotev1.ConnectionCloseReason(99),
	} {
		if got := readClose(reason); got != closeUnrecognised {
			t.Fatalf("%s must be unrecognised, never a cause: %v", name, got)
		}
	}
}

func TestC144_aMutationWhoseEffectIsUnknownIsUnresolvedNeverASuccessAndHoldsTheMutationBoundaryUntilTheSessionEnds(t *testing.T) {
	f := newDedicatedFixture(t)
	id := f.create(t, "k1").GetSessionId()
	f.killTheBackend(t)

	unknown, err := f.mutateRaw(id, "m1", setAvailability(0, unavailable))

	if err != nil || unknown.GetState() != remotev1.OperationState_UNRESOLVED {
		t.Fatalf("a mutation that cannot say whether it took effect is unresolved: %v %v", unknown, err)
	}
	if isSuccess(unknown) || !effectUnknown(unknown) || unknown.GetExecuteMutation() != nil {
		t.Fatalf("an unresolved mutation is never a success: %v", unknown)
	}
	retry, err := f.mutateRaw(id, "m1", setAvailability(0, unavailable))
	if err != nil || !proto.Equal(retry, unknown) {
		t.Fatalf("the same key returns the record and never executes twice: %v %v", retry, err)
	}
	_, err = f.mutateRaw(id, "m2", setAvailability(0, available))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNRESOLVED_CONFLICT)
	f.assertNoRecord(t, id, "m2")
}

// produceViaLive produces one more record through a client that has been connected since before the ceiling.
func produceViaLive(cl *kgo.Client) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return cl.ProduceSync(ctx, &kgo.Record{Value: []byte("again")}).FirstErr()
}

func TestC166_aCloseOfABrokersConnectionsIsExecutedOncePerKeyReachesTheBackendExactlyAsSentAndIsRefusedWithoutABrokerOrForAnUnknownOne(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	addr := opened.GetBootstrapServers()[0]
	live := liveClient(t, addr)
	defer live.Close()
	before := f.connectionStats(t, id, 0)

	first := f.mutate(t, id, "m1", closeConnections(0))
	if first.GetExecuteMutation().GetKind() != "close-broker-connections" {
		t.Fatalf("the result names the kind that took effect: %v", first)
	}
	afterFirst := f.connectionStats(t, id, 0)
	if afterFirst.open >= before.open {
		t.Fatalf("the backend received the mutation that was sent: open %d then %d", before.open, afterFirst.open)
	}
	// A repeat of the key returns the record and never executes again: a second execution would close the connection the
	// client opened after the first.
	if err := produceViaLive(live); err != nil {
		t.Fatalf("the broker stayed available: the client works again at once: %v", err)
	}
	reopened := f.connectionStats(t, id, 0)
	repeat, err := f.mutateRaw(id, "m1", closeConnections(0))
	if err != nil || !proto.Equal(repeat, first) {
		t.Fatalf("a repeat of the key and an equal request returns the record: %v %v", repeat, err)
	}
	if got := f.connectionStats(t, id, 0); got.open != reopened.open {
		t.Fatalf("the repeat never executed twice: open %d then %d", reopened.open, got.open)
	}
	_, err = f.mutateRaw(id, "m1", closeConnections(1))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST)

	_, err = f.mutateRaw(id, "m2", &remotev1.MutateStep{Mutation: &remotev1.MutateStep_CloseBrokerConnections{
		CloseBrokerConnections: &remotev1.CloseBrokerConnectionsMutation{}}})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	f.assertNoRecord(t, id, "m2")

	unknown, err := f.mutateRaw(id, "m3", closeConnections(97))
	if err != nil || unknown.GetState() != remotev1.OperationState_FAILED || unknown.GetError().GetKind() != remotev1.ErrorKind_ERROR_KIND_NOT_FOUND {
		t.Fatalf("a broker the cluster does not have is a failed operation (not-found), never a no-op: %v %v", unknown, err)
	}
}

func TestC167_closingABrokersConnectionsIsWitnessedByTheConnectionStatsAndTheFinishedTraceShowsOneCloseEachWithTheReasonConnectionsClosed(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	addr := opened.GetBootstrapServers()[0]
	live := liveClient(t, addr)
	defer live.Close()
	served := f.connectionStats(t, id, 0)
	if served.accepted < 1 || served.open < 1 || served.rejected != 0 {
		t.Fatalf("a served client was admitted and is open, and nothing was refused yet: %+v", served)
	}

	f.mutate(t, id, "m1", closeConnections(0))
	closed := f.connectionStats(t, id, 0)
	if closed.open != 0 || closed.rejected != 0 || closed.accepted != served.accepted {
		t.Fatalf("every admitted connection is closed locally, nothing was Rejected and the cumulative Accepted is as it was: %+v then %+v", served, closed)
	}
	if err := produceViaLive(live); err != nil {
		t.Fatalf("the unmodified client works again at once at the same endpoint: %v", err)
	}
	if err := produceOnce(t, addr); err != nil {
		t.Fatalf("a new client is served: %v", err)
	}
	back := f.connectionStats(t, id, 0)
	if back.rejected != 0 || back.accepted <= closed.accepted || back.open < 1 {
		t.Fatalf("the broker stayed available: connections dialled afterwards are Accepted and none is Rejected: %+v then %+v", closed, back)
	}

	finished := f.finish(t, id, "f")
	if finished.GetFinishSession().GetComplete() == nil {
		t.Fatalf("the finished trace must be complete: %v", finished)
	}
	byMutation, ids := 0, map[string]bool{}
	for _, e := range eventsOf(t, finished) {
		c := e.GetConnectionClosed()
		if c == nil {
			continue
		}
		if c.GetConnectionId() == "" || ids[c.GetConnectionId()] {
			t.Fatalf("exactly one terminal close per connection, each naming it: %v", c)
		}
		ids[c.GetConnectionId()] = true
		switch c.GetReason() {
		case remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_CONNECTIONS_CLOSED:
			byMutation++
		case remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_BROKER_UNAVAILABLE, remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_BROKER_CRASHED,
			remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_BROKER_REMOVED, remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_REFUSED:
			t.Fatalf("closing connections is not an outage, a removal or a refusal: %v", c)
		}
	}
	if int64(byMutation) != served.open {
		t.Fatalf("one close with the reason connections-closed for each of the %d connections that were open, got %d", served.open, byMutation)
	}
}

func TestC168_theCloseReasonConnectionsClosedIsReadAsExactlyThatAndNeverAsAnOutageAPeerCloseOrAFault(t *testing.T) {
	if readClose(remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_CONNECTIONS_CLOSED) != closeConnectionsClosed {
		t.Fatalf("connections-closed is read as exactly that")
	}
	for name, reason := range map[string]remotev1.ConnectionCloseReason{
		"unspecified":    remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_UNSPECIFIED,
		"a newer schema": remotev1.ConnectionCloseReason(99),
	} {
		if got := readClose(reason); got != closeUnrecognised {
			t.Fatalf("%s must stay unrecognised, never a cause: %v", name, got)
		}
	}
	for _, other := range []remotev1.ConnectionCloseReason{
		remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_BROKER_UNAVAILABLE,
		remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_PEER,
		remotev1.ConnectionCloseReason_CONNECTION_CLOSE_REASON_FAULT,
	} {
		if readClose(other) == closeConnectionsClosed {
			t.Fatalf("%v must not be read as connections-closed", other)
		}
	}
}
