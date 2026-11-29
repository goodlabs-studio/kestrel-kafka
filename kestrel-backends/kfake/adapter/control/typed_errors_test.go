// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"math"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// These are the typed refusals of the control protocol (#160, ADR-0010): a call the backend refuses
// carries a kind the caller can act on, never the catch-all KIND_INTERNAL, which is reserved for what
// the backend could not do for its own reasons. The gRPC status stays what it was.

// expectKind requires err to be a refusal of the given kind and status code.
func expectKind(t *testing.T, what string, err error, trailer metadata.MD, code codes.Code, kind wire.ControlError_Kind) {
	t.Helper()
	if status.Code(err) != code {
		t.Fatalf("%s: status %v, want %v (%v)", what, status.Code(err), code, err)
	}
	if got := typed(t, err, trailer).Kind; got != kind {
		t.Fatalf("%s: kind %v, want %v", what, got, kind)
	}
}

func (h *harness) tryArm(rule *wire.FaultRule, session string) (error, metadata.MD) {
	var trailer metadata.MD
	_, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: session, Rule: rule}, grpc.Trailer(&trailer))
	return err, trailer
}

func (h *harness) tryDisarm(rule, session string) (error, metadata.MD) {
	var trailer metadata.MD
	_, err := h.client.DisarmRule(context.Background(), &wire.DisarmRuleRequest{SessionId: session, RuleId: rule}, grpc.Trailer(&trailer))
	return err, trailer
}

func (h *harness) tryMutate(session string, m *wire.ClusterMutation) (error, metadata.MD) {
	var trailer metadata.MD
	_, err := h.client.ExecuteMutation(context.Background(), &wire.ExecuteMutationRequest{SessionId: session, Mutation: m}, grpc.Trailer(&trailer))
	return err, trailer
}

func observeRule(id string) *wire.FaultRule {
	return produceRule(id, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY,
		&wire.RuleAction{Action: &wire.RuleAction_Observe_{Observe: &wire.RuleAction_Observe{}}})
}

func TestARuleIdThatIsAlreadyArmedIsAlreadyExistsAndTheFirstRuleStaysArmed(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	if err, _ := h.tryArm(observeRule("r"), "s1"); err != nil {
		t.Fatal(err)
	}

	err, trailer := h.tryArm(observeRule("r"), "s1")

	expectKind(t, "a duplicate rule id", err, trailer, codes.AlreadyExists, wire.ControlError_KIND_ALREADY_EXISTS)
	if err, _ := h.tryDisarm("r", "s1"); err != nil {
		t.Fatalf("the first rule is still armed and can be disarmed: %v", err)
	}
}

func TestADisarmOfARuleThatIsNotArmedIsNotFound(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))

	err, trailer := h.tryDisarm("never-armed", "s1")
	expectKind(t, "an unknown rule", err, trailer, codes.NotFound, wire.ControlError_KIND_NOT_FOUND)

	if err, _ := h.tryArm(observeRule("r"), "s1"); err != nil {
		t.Fatal(err)
	}
	if err, _ := h.tryDisarm("r", "s1"); err != nil {
		t.Fatal(err)
	}
	err, trailer = h.tryDisarm("r", "s1")
	expectKind(t, "a rule disarmed already", err, trailer, codes.NotFound, wire.ControlError_KIND_NOT_FOUND)
}

func TestARuleThatIsInvalidIsInvalidArgumentNotInternal(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))

	noOccurrence := observeRule("a")
	noOccurrence.Selector.OccurrenceNth = 0
	noID := observeRule("")
	noPhase := observeRule("c")
	noPhase.Phase = wire.RequestPhase_REQUEST_PHASE_UNSPECIFIED
	noSelector := &wire.FaultRule{RuleId: "d"}

	for name, rule := range map[string]*wire.FaultRule{
		"an occurrence that is not 1-based": noOccurrence,
		"a rule with no id":                 noID,
		"an unspecified phase":              noPhase,
		"a rule with no selector":           noSelector,
	} {
		err, trailer := h.tryArm(rule, "s1")
		expectKind(t, name, err, trailer, codes.InvalidArgument, wire.ControlError_KIND_INVALID_ARGUMENT)
	}
}

func TestACallOnASessionThatDoesNotExistIsNotFoundOnEveryOperation(t *testing.T) {
	h := newHarness(t, control.Options{})

	err, trailer := h.tryArm(observeRule("r"), "ghost")
	expectKind(t, "arm", err, trailer, codes.NotFound, wire.ControlError_KIND_NOT_FOUND)
	err, trailer = h.tryDisarm("r", "ghost")
	expectKind(t, "disarm", err, trailer, codes.NotFound, wire.ControlError_KIND_NOT_FOUND)
	err, trailer = h.tryMutate("ghost", &wire.ClusterMutation{Mutation: &wire.ClusterMutation_DeleteTopic_{
		DeleteTopic: &wire.ClusterMutation_DeleteTopic{Topic: "t"}}})
	expectKind(t, "mutation", err, trailer, codes.NotFound, wire.ControlError_KIND_NOT_FOUND)
}

func TestAMutationThatCannotBeAppliedSaysWhy(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	h.start("s3", spec(3, nil))

	createTopic := func(name string) *wire.ClusterMutation {
		return &wire.ClusterMutation{Mutation: &wire.ClusterMutation_CreateTopic{
			CreateTopic: &wire.TopicSpec{Name: name, Partitions: 1}}}
	}
	deleteTopic := func(name string) *wire.ClusterMutation {
		return &wire.ClusterMutation{Mutation: &wire.ClusterMutation_DeleteTopic_{
			DeleteTopic: &wire.ClusterMutation_DeleteTopic{Topic: name}}}
	}
	addBroker := func(id uint32) *wire.ClusterMutation {
		return &wire.ClusterMutation{Mutation: &wire.ClusterMutation_AddBroker_{
			AddBroker: &wire.ClusterMutation_AddBroker{BrokerId: &id}}}
	}
	removeBroker := func(id uint32) *wire.ClusterMutation {
		return &wire.ClusterMutation{Mutation: &wire.ClusterMutation_RemoveBroker_{
			RemoveBroker: &wire.ClusterMutation_RemoveBroker{BrokerId: id}}}
	}

	cases := []struct {
		name    string
		session string
		m       *wire.ClusterMutation
		code    codes.Code
		kind    wire.ControlError_Kind
	}{
		{"a topic that exists", "s1", createTopic("t"), codes.AlreadyExists, wire.ControlError_KIND_ALREADY_EXISTS},
		{"a topic that does not exist", "s1", deleteTopic("nope"), codes.NotFound, wire.ControlError_KIND_NOT_FOUND},
		{"a topic with no partitions", "s1", &wire.ClusterMutation{Mutation: &wire.ClusterMutation_CreateTopic{
			CreateTopic: &wire.TopicSpec{Name: "x", Partitions: 0}}},
			codes.InvalidArgument, wire.ControlError_KIND_INVALID_ARGUMENT},
		{"a broker id in use", "s3", addBroker(0), codes.AlreadyExists, wire.ControlError_KIND_ALREADY_EXISTS},
		{"a broker that is not in the cluster", "s3", removeBroker(99), codes.NotFound, wire.ControlError_KIND_NOT_FOUND},
		{"the last broker", "s1", removeBroker(0), codes.InvalidArgument, wire.ControlError_KIND_INVALID_ARGUMENT},
		{"a broker id that does not fit an int32", "s3", addBroker(math.MaxInt32 + 1), codes.InvalidArgument, wire.ControlError_KIND_INVALID_ARGUMENT},
		{"a mutation of no kind", "s1", &wire.ClusterMutation{}, codes.InvalidArgument, wire.ControlError_KIND_INVALID_ARGUMENT},
		{"a leader move of a partition that does not exist", "s3", &wire.ClusterMutation{Mutation: &wire.ClusterMutation_MoveLeader_{
			MoveLeader: &wire.ClusterMutation_MoveLeader{
				Partition: &wire.TopicPartition{Topic: "nope", Partition: 0}, NewLeader: 1}}},
			codes.NotFound, wire.ControlError_KIND_NOT_FOUND},
	}
	for _, c := range cases {
		err, trailer := h.tryMutate(c.session, c.m)
		expectKind(t, c.name, err, trailer, c.code, c.kind)
	}
}

func TestAStartRefusedBecauseTheBackendRemembersTooManyClosedSessionsIsResourceExhausted(t *testing.T) {
	h := newHarness(t, control.Options{MaxRemembered: 1})
	if _, err := h.client.CloseSession(context.Background(), &wire.CloseSessionRequest{SessionId: "old"}); err != nil {
		t.Fatal(err)
	}
	var trailer metadata.MD

	_, err := h.client.StartSession(context.Background(),
		&wire.StartSessionRequest{SessionId: "new", Spec: spec(1, nil)}, grpc.Trailer(&trailer))

	expectKind(t, "too many remembered sessions", err, trailer, codes.ResourceExhausted, wire.ControlError_KIND_RESOURCE_EXHAUSTED)
}

func TestAStartForAnIdThatWasClosedIsClosedNotInternal(t *testing.T) {
	h := newHarness(t, control.Options{})
	if _, err := h.client.CloseSession(context.Background(), &wire.CloseSessionRequest{SessionId: "gone"}); err != nil {
		t.Fatal(err)
	}
	var trailer metadata.MD

	_, err := h.client.StartSession(context.Background(),
		&wire.StartSessionRequest{SessionId: "gone", Spec: spec(1, nil)}, grpc.Trailer(&trailer))

	expectKind(t, "a start after the close", err, trailer, codes.Aborted, wire.ControlError_KIND_CLOSED)
}

func TestAStartFromAnotherConnectionIsAlreadyExistsOverTheWire(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("mine", spec(1, nil))
	other, err := grpc.NewClient(h.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	var trailer metadata.MD

	_, err = wire.NewKestrelControlClient(other).StartSession(context.Background(),
		&wire.StartSessionRequest{SessionId: "mine", Spec: spec(1, nil)}, grpc.Trailer(&trailer))

	expectKind(t, "a start of someone else's session", err, trailer, codes.AlreadyExists, wire.ControlError_KIND_ALREADY_EXISTS)
}

func TestNothingTheBackendRefusesOnPurposeIsSentAsInternal(t *testing.T) {
	// KIND_INTERNAL stays what it was: a failure the backend could not explain. A refusal the caller can act
	// on must have a kind of its own, so the Java side never reads it as a transport failure.
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	for _, m := range []*wire.ClusterMutation{
		{Mutation: &wire.ClusterMutation_DeleteTopic_{DeleteTopic: &wire.ClusterMutation_DeleteTopic{Topic: "nope"}}},
		{Mutation: &wire.ClusterMutation_RemoveBroker_{RemoveBroker: &wire.ClusterMutation_RemoveBroker{BrokerId: 0}}},
	} {
		err, trailer := h.tryMutate("s1", m)
		if typed(t, err, trailer).Kind == wire.ControlError_KIND_INTERNAL {
			t.Fatalf("a refusal was sent as KIND_INTERNAL: %v", err)
		}
	}
}
