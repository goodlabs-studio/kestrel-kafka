// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The state witness rows of the shared consumer contract (C24 to C34, B4b): a real host, the real kfake sidecar,
// an unmodified Kafka client for the traffic and the commits, and nothing of KESTREL's but the generated bindings.

const (
	unordered   = remotev1.StateGuarantee_STATE_GUARANTEE_UNORDERED
	atLeast     = remotev1.StateGuarantee_STATE_GUARANTEE_AT_LEAST_FRONTIER
	atomic      = remotev1.StateGuarantee_STATE_GUARANTEE_ATOMIC_AT_FRONTIER
	unspecified = remotev1.StateGuarantee_STATE_GUARANTEE_UNSPECIFIED
)

func ref(topic string, partition uint32) *remotev1.TopicPartitionRef {
	return &remotev1.TopicPartitionRef{Topic: topic, Partition: partition}
}

func committedQuery(group string, partitions ...*remotev1.TopicPartitionRef) *remotev1.StateQuery {
	return &remotev1.StateQuery{Kind: &remotev1.StateQuery_CommittedOffsets{
		CommittedOffsets: &remotev1.CommittedOffsetsQuery{Group: group, Partitions: partitions}}}
}

func offsetsQuery(partitions ...*remotev1.TopicPartitionRef) *remotev1.StateQuery {
	return &remotev1.StateQuery{Kind: &remotev1.StateQuery_PartitionOffsets{
		PartitionOffsets: &remotev1.PartitionOffsetsQuery{Partitions: partitions}}}
}

func logQuery(partition *remotev1.TopicPartitionRef, max uint32, isolation remotev1.ReadIsolation) *remotev1.StateQuery {
	return &remotev1.StateQuery{Kind: &remotev1.StateQuery_Log{
		Log: &remotev1.LogReadQuery{Partition: partition, MaxRecords: max, Isolation: isolation}}}
}

func (f *fixture) readState(id string, q *remotev1.StateQuery, minimum remotev1.StateGuarantee) (*remotev1.StateWitness, error) {
	return f.clients.state.ReadState(as(f.sess), &remotev1.ReadStateRequest{SessionId: id, Query: q, Minimum: minimum})
}

func (f *fixture) mustRead(t *testing.T, id string, q *remotev1.StateQuery, minimum remotev1.StateGuarantee) *remotev1.StateWitness {
	t.Helper()
	w, err := f.readState(id, q, minimum)
	if err != nil {
		t.Fatalf("reading a witness: %v", err)
	}
	return w
}

// consumeAndCommit reads every record of the topic as a member of the group with an unmodified Kafka client and commits
// what it read, so the cluster holds a committed offset for the group.
func consumeAndCommit(t *testing.T, bootstrap, group, topic string, records int) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(bootstrap), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	seen := 0
	for seen < records {
		fetches := cl.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			t.Fatalf("consuming through the cluster the host opened: %v", err)
		}
		var batch []*kgo.Record
		fetches.EachRecord(func(r *kgo.Record) { batch = append(batch, r) })
		seen += len(batch)
		if len(batch) > 0 {
			if err := cl.CommitRecords(ctx, batch...); err != nil {
				t.Fatalf("committing: %v", err)
			}
		}
	}
}

func TestC24_readingCommittedOffsetsListsACommittedPartitionLeavesAnUncommittedOneAbsentAndStatesItsGuaranteeFrontierAndProvenance(t *testing.T) {
	f := newFixture(t)
	req := createRequest("k1", f.sess)
	req.Specification.Topics = []*remotev1.TopicSpec{{Name: "t", Partitions: 2}}
	op, err := f.clients.sessions.CreateSession(f.h.principal(), req)
	if err != nil || op.GetCreateSession().GetOpened() == nil {
		t.Fatalf("the cluster did not open: %v %v", op, err)
	}
	opened := op.GetCreateSession().GetOpened()
	produce(t, opened.GetBootstrapServers()[0])
	consumeAndCommit(t, opened.GetBootstrapServers()[0], "g", "t", 1)

	committed := f.mustRead(t, opened.GetSessionId(), committedQuery("g", ref("t", 0), ref("t", 1)), atLeast)
	never := f.mustRead(t, opened.GetSessionId(), committedQuery("nobody"), atLeast)

	if readWitness(committed) != witnessPresent {
		t.Fatalf("the witness is not present: %v", committed)
	}
	entries := committed.GetPresent().GetCommittedOffsets().GetOffsets()
	if len(entries) != 1 {
		t.Fatalf("exactly one of the two partitions has a commit and only it is listed: %v", entries)
	}
	if entries[0].GetOffset() != 1 {
		t.Fatalf("one record was consumed and committed, so the committed offset is 1: %v", entries[0])
	}
	other := uint32(1 - entries[0].GetPartition().GetPartition())
	if _, ok := committedOffset(committed, "t", other); ok {
		t.Fatalf("a partition with no commit is absent, never zero")
	}
	if frontier, ok := frontierOf(committed); !ok || frontier < 1 {
		t.Fatalf("the trace holds events, so the witness must state a frontier: %v", committed)
	}
	if committed.GetGuarantee() != atLeast || !meets(committed, atLeast) {
		t.Fatalf("the witness gives %v, but at least the frontier was asked", committed.GetGuarantee())
	}
	if strings.TrimSpace(committed.GetProvenance()) == "" {
		t.Fatalf("a witness states its provenance")
	}
	if committed.GetQuery().GetCommittedOffsets().GetGroup() != "g" {
		t.Fatalf("a witness is self describing: %v", committed.GetQuery())
	}
	if readWitness(never) != witnessPresent || len(never.GetPresent().GetCommittedOffsets().GetOffsets()) != 0 {
		t.Fatalf("a group with no commit is present and empty: %v", never)
	}
}

func TestC25_readingPartitionOffsetsReturnsLogStartAndHighWatermarkWithTheFrontierAndNeverAWeakerGuaranteeThanAsked(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	produce(t, opened.GetBootstrapServers()[0])

	w := f.mustRead(t, opened.GetSessionId(), offsetsQuery(ref("t", 0)), atLeast)
	weak := f.mustRead(t, opened.GetSessionId(), offsetsQuery(ref("t", 0)), unordered)

	if readWitness(w) != witnessPresent {
		t.Fatalf("the witness is not present: %v", w)
	}
	entries := w.GetPresent().GetPartitionOffsets().GetOffsets()
	if len(entries) != 1 || entries[0].GetPartition().GetTopic() != "t" || entries[0].GetPartition().GetPartition() != 0 {
		t.Fatalf("one entry for t-0 was asked: %v", entries)
	}
	if entries[0].GetLogStart() != 0 || entries[0].GetHighWatermark() != 1 {
		t.Fatalf("one record was produced to an empty log: %v", entries[0])
	}
	if lso := entries[0].LastStableOffset; lso != nil && (*lso < 0 || *lso > entries[0].GetHighWatermark()) {
		t.Fatalf("a last stable offset that is stated is within the log: %v", entries[0])
	}
	if _, ok := frontierOf(w); !ok || !meets(w, atLeast) {
		t.Fatalf("at least the frontier was asked: %v", w)
	}
	if !meets(weak, unordered) {
		t.Fatalf("a witness never gives less than was asked: %v", weak)
	}
	if _, ok := frontierOf(weak); !ok && weak.GetGuarantee() != unordered {
		t.Fatalf("a witness with no frontier gives only unordered: %v", weak)
	}
}

func TestC26_logWitnessIsAdvertisedButAtomicLogReadIsRefused(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")

	w, err := f.readState(opened.GetSessionId(), logQuery(ref("t", 0), 10, remotev1.ReadIsolation_READ_ISOLATION_READ_COMMITTED), atomic) // atomic remains unsupported

	if w != nil {
		t.Fatalf("a kind the session cannot read is never answered, not even emptily: %v", w)
	}
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if !contains(errorDetail(err).GetMissingCapabilityIds(), "state.guarantee.atomic-at-frontier") {
		t.Fatalf("the refusal names the missing capability: %v", errorDetail(err))
	}
	// The cluster is untouched: an ordinary log read is present and complete.
	log := f.mustRead(t, opened.GetSessionId(), logQuery(ref("t", 0), 10, remotev1.ReadIsolation_READ_ISOLATION_READ_COMMITTED), unordered)
	if !log.GetPresent().GetLog().GetComplete() {
		t.Fatalf("empty log must be complete: %v", log)
	}
	f.mustRead(t, opened.GetSessionId(), offsetsQuery(ref("t", 0)), unordered)
}

func TestC27_aGuaranteeTheSessionCannotGiveIsRefusedUnsupportedWithTheMissingIdsNeverAWeakerWitness(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")

	w, err := f.readState(opened.GetSessionId(), offsetsQuery(ref("t", 0)), atomic)

	if w != nil {
		t.Fatalf("a guarantee the session cannot give is never answered with a weaker witness: %v", w)
	}
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if !contains(errorDetail(err).GetMissingCapabilityIds(), "state.guarantee.atomic-at-frontier") {
		t.Fatalf("the refusal names the missing guarantee: %v", errorDetail(err))
	}
}

func TestC28_aWitnessOfAPartitionThatDoesNotExistIsRefusedNotFoundNeverZeroOffsets(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")

	w, err := f.readState(opened.GetSessionId(), offsetsQuery(ref("t", 7)), unordered)

	if w != nil {
		t.Fatalf("an unknown partition is not answered with zero offsets: %v", w)
	}
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
}

func TestC29_afterTheSessionEndedReadingAWitnessIsRefusedAsEnded(t *testing.T) {
	f := newFixture(t)
	id := f.create(t, "k1").GetSessionId()
	f.closeSession(t, id, "c")

	_, err := f.readState(id, offsetsQuery(ref("t", 0)), unordered)

	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_SESSION_ENDED)
}

func TestC30_aWitnessRequestWithoutAQueryAMinimumOrWithAnUnspecifiedOrEmptyArgumentIsRefusedAndNothingIsRead(t *testing.T) {
	f := newFixture(t)
	id := f.create(t, "k1").GetSessionId()
	cases := map[string]*remotev1.ReadStateRequest{
		"no query":              {SessionId: id, Minimum: unordered},
		"no minimum":            {SessionId: id, Query: offsetsQuery(ref("t", 0)), Minimum: unspecified},
		"a blank group":         {SessionId: id, Query: committedQuery(""), Minimum: unordered},
		"no partitions":         {SessionId: id, Query: offsetsQuery(), Minimum: unordered},
		"no record bound":       {SessionId: id, Query: logQuery(ref("t", 0), 0, remotev1.ReadIsolation_READ_ISOLATION_READ_COMMITTED), Minimum: unordered},
		"no isolation":          {SessionId: id, Query: logQuery(ref("t", 0), 10, remotev1.ReadIsolation_READ_ISOLATION_UNSPECIFIED), Minimum: unordered},
		"an unknown guarantee":  {SessionId: id, Query: offsetsQuery(ref("t", 0)), Minimum: remotev1.StateGuarantee(77)},
		"an out of range index": {SessionId: id, Query: offsetsQuery(ref("t", 1<<31)), Minimum: unordered},
	}

	for name, request := range cases {
		w, err := f.clients.state.ReadState(as(f.sess), request)
		if w != nil {
			t.Fatalf("%s: an invalid request must not be answered: %v", name, w)
		}
		if kind, ok := errorKind(err); !ok || kind != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("%s: refused with %v (%v), want invalid-argument", name, kind, err)
		}
	}
}

func TestC31_aClientThatRequiresAWitnessFeatureTheHostLacksOrTalksToAHostWithoutWitnessesIsRefusedBeforeAnyReadAndB1StillWorks(t *testing.T) {
	f := newFixture(t)
	id := f.create(t, "k1").GetSessionId()
	caps, err := f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, feature := range []string{"witness.v1", "witness.query.committed-offsets.v1", "witness.query.partition-offsets.v1", "witness.query.log.v1"} {
		if !contains(caps.GetSupportedFeatures(), feature) {
			t.Fatalf("the host does not advertise %s: %v", feature, caps.GetSupportedFeatures())
		}
	}

	// A feature this host does not know is refused unsupported, and names it.
	_, err = f.clients.state.ReadState(as(f.sess), &remotev1.ReadStateRequest{
		SessionId: id, Query: offsetsQuery(ref("t", 0)), Minimum: unordered, RequiredFeatures: []string{"witness.v99"}})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if got := errorDetail(err).GetMissingCapabilityIds(); len(got) != 1 || got[0] != "witness.v99" {
		t.Fatalf("the refusal names the feature the host lacks: %v", got)
	}

	// A host of the B1 surface only: no advertisement, a typed refusal for a client that requires the feature, no service,
	// and every B1 call served to a client that does not.
	old := newFixture(t, "--no-witnesses")
	oldCaps, err := old.clients.host.GetCapabilities(old.h.principal(), &remotev1.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, feature := range oldCaps.GetSupportedFeatures() {
		if strings.HasPrefix(feature, "witness.") {
			t.Fatalf("a host without witnesses advertises %s", feature)
		}
	}
	_, err = old.clients.host.GetCapabilities(old.h.principal(), &remotev1.GetCapabilitiesRequest{RequiredFeatures: []string{"witness.v1"}})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	required := createRequest("k1", old.sess)
	required.RequiredFeatures = []string{"witness.v1"}
	_, err = old.clients.sessions.CreateSession(old.h.principal(), required)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	b1 := old.create(t, "k2").GetSessionId()
	_, err = old.readState(b1, offsetsQuery(ref("t", 0)), unordered)
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("a host without witnesses does not serve the service: %v", err)
	}
	finished, err := old.clients.sessions.FinishSession(as(old.sess), &remotev1.FinishSessionRequest{SessionId: b1, IdempotencyKey: "f"})
	if err != nil || finished.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("a B1 call must still be served: %v %v", finished, err)
	}
}

func TestC32_readingAWitnessIsAReadItCreatesNoOperationRecordAndTakesNoConflictBoundary(t *testing.T) {
	f := newFixture(t, "--max-records", "1")
	id := f.create(t, "k1").GetSessionId()

	for i := 0; i < 5; i++ {
		f.mustRead(t, id, offsetsQuery(ref("t", 0)), unordered)
	}

	// With a cap of one record a finish is refused once a record was used: five reads left the one slot free.
	finished, err := f.clients.sessions.FinishSession(as(f.sess), &remotev1.FinishSessionRequest{SessionId: id, IdempotencyKey: "f"})
	if err != nil || finished.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("a read consumed an operation record: %v %v", finished, err)
	}
	_, err = f.clients.ops.Get(as(f.sess), &remotev1.GetOperationRequest{Scope: &remotev1.GetOperationRequest_SessionId{SessionId: id}, IdempotencyKey: "read-1"})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
}

func TestC33_anUnsupportedOrUnavailableWitnessIsNeverReadAsPresentEmptyOrZeroAndAnUnsetOrUnknownAnswerValueOrGuaranteeIsUnrecognised(t *testing.T) {
	unsupportedW := &remotev1.StateWitness{Guarantee: unordered, Provenance: "p",
		Answer: &remotev1.StateWitness_Unsupported{Unsupported: &remotev1.StateRefusal{Reason: "a group type the backend does not model"}}}
	unavailableW := &remotev1.StateWitness{Guarantee: unordered, Provenance: "p",
		Answer: &remotev1.StateWitness_Unavailable{Unavailable: &remotev1.StateRefusal{Reason: "a transition"}}}
	noAnswer := &remotev1.StateWitness{Guarantee: unordered}
	futureAnswer := &remotev1.StateWitness{Guarantee: unordered}
	futureAnswer.ProtoReflect().SetUnknown(protowire.AppendBytes(protowire.AppendTag(nil, 30, protowire.BytesType), nil))
	presentNoValue := &remotev1.StateWitness{Guarantee: unordered, Answer: &remotev1.StateWitness_Present{Present: &remotev1.StateValue{}}}
	committedValue := &remotev1.StateValue{Value: &remotev1.StateValue_CommittedOffsets{CommittedOffsets: &remotev1.CommittedOffsetsValue{}}}
	futureGuarantee := &remotev1.StateWitness{Guarantee: remotev1.StateGuarantee(77), Answer: &remotev1.StateWitness_Present{Present: committedValue}}
	unspecifiedGuarantee := &remotev1.StateWitness{Answer: &remotev1.StateWitness_Present{Present: committedValue}}

	if readWitness(unsupportedW) != witnessUnsupported || readWitness(unavailableW) != witnessUnavailable {
		t.Fatalf("an unsupported or unavailable witness must be read as exactly that")
	}
	if unsupportedW.GetPresent() != nil || unavailableW.GetPresent() != nil {
		t.Fatalf("neither carries a value to mistake for an empty one")
	}
	if _, ok := committedOffset(unsupportedW, "t", 0); ok {
		t.Fatalf("an unsupported witness holds no offset, not even a zero")
	}
	for name, bad := range map[string]*remotev1.StateWitness{
		"no answer": noAnswer, "a future answer": futureAnswer, "a present answer with no value": presentNoValue,
		"a future guarantee": futureGuarantee, "an unspecified guarantee": unspecifiedGuarantee} {
		if readWitness(bad) != witnessUnrecognised {
			t.Fatalf("%s must be unrecognised, never present", name)
		}
		if meets(bad, unordered) {
			t.Fatalf("%s must never satisfy a requirement", name)
		}
	}
	if _, known := remotev1.StateGuarantee_name[int32(futureGuarantee.GetGuarantee())]; known {
		t.Fatalf("77 was meant to be an unknown guarantee")
	}
}

func TestC34_aFrontierThatIsNotSetIsNotZeroAndGivesOnlyUnorderedAPartitionWithNoCommitIsAbsentAndANullKeyIsNotAnEmptyOne(t *testing.T) {
	value := &remotev1.StateValue{Value: &remotev1.StateValue_CommittedOffsets{CommittedOffsets: &remotev1.CommittedOffsetsValue{
		Offsets: []*remotev1.CommittedOffsetsValue_Entry{{Partition: ref("t", 0), Offset: 0}}}}}
	frontierless := &remotev1.StateWitness{Answer: &remotev1.StateWitness_Present{Present: value}, Guarantee: unordered, Provenance: "p"}
	zero := int64(0)
	frontierAtZero := &remotev1.StateWitness{Answer: &remotev1.StateWitness_Present{Present: value}, Guarantee: atLeast, Frontier: &zero, Provenance: "p"}
	claimsOrder := &remotev1.StateWitness{Answer: &remotev1.StateWitness_Present{Present: value}, Guarantee: atLeast, Provenance: "p"}
	nullKey := &remotev1.LogValue_Record{Offset: 0, Value: []byte("v")}
	emptyKey := &remotev1.LogValue_Record{Offset: 0, Key: []byte{}, Value: []byte("v")}

	if _, ok := frontierOf(frontierless); ok {
		t.Fatalf("a frontier that is not set is not stated, and is not zero")
	}
	if f, ok := frontierOf(frontierAtZero); !ok || f != 0 {
		t.Fatalf("a stated zero is a stated zero")
	}
	if !meets(frontierless, unordered) || meets(frontierless, atLeast) || !meets(frontierAtZero, atLeast) {
		t.Fatalf("a frontier-less witness gives only unordered")
	}
	if readWitness(claimsOrder) != witnessUnrecognised {
		t.Fatalf("an ordering claimed with no frontier is malformed")
	}
	if o, ok := committedOffset(frontierless, "t", 0); !ok || o != 0 {
		t.Fatalf("a commit of zero is a commit")
	}
	if _, ok := committedOffset(frontierless, "t", 1); ok {
		t.Fatalf("a partition with no commit is absent, not zero")
	}
	// A null key survives the wire as absent, and an empty one as present: check through a real round trip.
	for name, rec := range map[string]*remotev1.LogValue_Record{"null": nullKey, "empty": emptyKey} {
		bytes, err := proto.Marshal(rec)
		if err != nil {
			t.Fatal(err)
		}
		back := &remotev1.LogValue_Record{}
		if err := proto.Unmarshal(bytes, back); err != nil {
			t.Fatal(err)
		}
		if (name == "null") != (back.Key == nil) {
			t.Fatalf("a %s key came back as %v", name, back.Key)
		}
	}
}

func contains(list []string, want string) bool {
	for _, s := range list {
		if s == want {
			return true
		}
	}
	return false
}
