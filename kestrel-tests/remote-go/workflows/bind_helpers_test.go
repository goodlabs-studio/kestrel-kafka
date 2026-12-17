// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

const (
	bindingFeature = "scenario.binding-session.v1"
	eventsFeature  = "scenario.events.v1"
)

// reference names a catalogue experiment: the host selects and sequences it, and the binding never learns which one it is serving.
type reference struct{ id, revision string }

// features is what the host offers, which a request lists so that what the definition needs is never forgotten.
func (s *session) features(t *testing.T) []string {
	t.Helper()
	capabilities, err := remotev1.NewHostClient(s.conn).GetCapabilities(s.ctx, &remotev1.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatalf("capabilities: %v", err)
	}
	return withContract(capabilities.GetSupportedFeatures())
}

func (s *session) instantiate(t *testing.T, experiment reference) *remotev1.ScenarioDefinition {
	t.Helper()
	entry, err := remotev1.NewCatalogueClient(s.conn).InstantiateScenario(s.ctx, &remotev1.InstantiateScenarioRequest{
		Id: experiment.id, Revision: experiment.revision, RequiredFeatures: s.features(t)})
	if err != nil {
		t.Fatalf("instantiating %s: %v", experiment.id, err)
	}
	return entry.GetDefinition()
}

// preflightBound asks the host, at target depth, whether the declared operations can perform the definition.
func (s *session) preflightBound(t *testing.T, d *remotev1.ScenarioDefinition, declaration *remotev1.BindingDeclaration) *remotev1.PreflightRunResponse {
	t.Helper()
	answer, err := s.scenarios.PreflightRun(s.ctx, &remotev1.PreflightRunRequest{Definition: d, Target: target(), RequiredFeatures: s.features(t),
		Binding: &remotev1.PreflightRunRequest_RemoteBinding{RemoteBinding: declaration}})
	if err != nil {
		t.Fatalf("preflight: %v", err)
	}
	return answer
}

// canProceed is the fail-closed remote admit check: only ESTABLISHED or UNDETERMINABLE may proceed.
// Unspecified and unrecognized statuses must not be treated as proceedable.
func canProceed(status remotev1.PreflightStatus) bool {
	switch status {
	case remotev1.PreflightStatus_PREFLIGHT_STATUS_ESTABLISHED, remotev1.PreflightStatus_PREFLIGHT_STATUS_UNDETERMINABLE:
		return true
	default:
		return false
	}
}

// createBound creates the run whose operations the consumer performs; the host provisions nothing until the consumer attaches.
func (s *session) createBound(t *testing.T, key string, d *remotev1.ScenarioDefinition, declaration *remotev1.BindingDeclaration) bs.Run {
	t.Helper()
	op, err := s.scenarios.CreateBoundRun(s.ctx, &remotev1.CreateBoundRunRequest{IdempotencyKey: key, Definition: d, Target: target(), Binding: declaration,
		RequiredFeatures: s.features(t), EvidencePolicy: remotev1.RunEvidencePolicy_RUN_EVIDENCE_POLICY_RETAIN_TERMINAL})
	if err != nil || op.GetCreateRun().GetRunId() == "" {
		t.Fatalf("creating the bound run: %v %v", op, err)
	}
	id := op.GetCreateRun().GetRunId()
	run, err := s.scenarios.GetRun(s.ctx, &remotev1.GetRunRequest{RunId: id})
	if err != nil {
		t.Fatal(err)
	}
	return bs.Run{ID: id, HostInstanceID: s.instance, Digest: run.GetExecution().GetBinding().GetDigest()}
}

// serve serves the run with a binding in a goroutine of its own, as a consumer's process does; the channel carries how serving ended.
func (s *session) serve(client remotev1.ScenariosClient, run bs.Run, binding *bs.Binding, journal *bs.Journal) <-chan error {
	ended := make(chan error, 1)
	go func() { ended <- binding.Serve(s.ctx, client, run, journal) }()
	return ended
}

// finish reads the run's events to its end and returns the run, the one place a consumer learns the verdict. It never polls.
func (s *session) finish(t *testing.T, id string) (*remotev1.Run, []*remotev1.RunEvent) {
	t.Helper()
	events, err := s.scenarios.StreamRunEvents(s.ctx, &remotev1.StreamRunEventsRequest{RunId: id, RequiredFeatures: []string{eventsFeature}})
	if err != nil {
		t.Fatalf("streaming the run's events: %v", err)
	}
	var all []*remotev1.RunEvent
	for {
		event, err := events.Recv()
		if err != nil {
			t.Fatalf("the run's events ended before its outcome: %v", err)
		}
		all = append(all, event)
		if event.GetTerminal() != nil {
			break
		}
	}
	run, err := s.scenarios.GetRun(s.ctx, &remotev1.GetRunRequest{RunId: id})
	if err != nil {
		t.Fatal(err)
	}
	return run, all
}

func passed(run *remotev1.Run) bool {
	if run.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED || len(run.GetOutcome().GetAssertions()) == 0 {
		return false
	}
	for _, a := range run.GetOutcome().GetAssertions() {
		if !a.GetPassed() {
			return false
		}
	}
	return true
}

func outcomeIs(t *testing.T, run *remotev1.Run, want remotev1.RunOutcomeKind) {
	t.Helper()
	if run.GetOutcome().GetKind() != want {
		t.Fatalf("the run ended %v, want %v: %v", run.GetOutcome().GetKind(), want, run.GetOutcome())
	}
}

// story is the binding session as the run's events record it, with the run's id taken out of each subject.
func story(run string, events []*remotev1.RunEvent) []string {
	strip := func(subject string) string { return strings.TrimPrefix(subject, run+"/") }
	var out []string
	for _, event := range events {
		switch body := event.GetBody().(type) {
		case *remotev1.RunEvent_BindingAttached:
			out = append(out, "attached@"+strconv.FormatUint(body.BindingAttached.GetEpoch(), 10))
		case *remotev1.RunEvent_BindingLost:
			out = append(out, "lost@"+strconv.FormatUint(body.BindingLost.GetEpoch(), 10))
		case *remotev1.RunEvent_BindingReattached:
			out = append(out, "reattached@"+strconv.FormatUint(body.BindingReattached.GetEpoch(), 10))
		case *remotev1.RunEvent_InvocationSent:
			out = append(out, "sent:"+strip(body.InvocationSent.GetSubjectId())+"#"+strconv.FormatUint(uint64(body.InvocationSent.GetDelivery()), 10))
		case *remotev1.RunEvent_ReceiptAdmitted:
			out = append(out, "admitted:"+strip(body.ReceiptAdmitted.GetSubjectId()))
		case *remotev1.RunEvent_ReceiptLate:
			out = append(out, "late:"+strip(body.ReceiptLate.GetSubjectId()))
		case *remotev1.RunEvent_InvocationUnknown:
			out = append(out, "unknown:"+strip(body.InvocationUnknown.GetSubjectId()))
		case *remotev1.RunEvent_InterventionRecorded:
			out = append(out, "intervention:"+body.InterventionRecorded.GetCheckpoint())
		case *remotev1.RunEvent_WorkloadCheckpointChanged:
			if body.WorkloadCheckpointChanged.GetResumed() {
				out = append(out, "resumed:"+body.WorkloadCheckpointChanged.GetName())
			} else {
				out = append(out, "arrived:"+body.WorkloadCheckpointChanged.GetName())
			}
		}
	}
	return out
}

func inOrder(have, want []string) bool {
	at := 0
	for _, s := range have {
		if at < len(want) && s == want[at] {
			at++
		}
	}
	return at == len(want)
}

func contains(have []string, want string) bool {
	for _, s := range have {
		if s == want {
			return true
		}
	}
	return false
}

// counting records how many times the product was asked to perform each invocation: the quantity a lost stream must never raise above one.
type counting struct {
	mu    sync.Mutex
	calls map[string]int
}

func count(b *bs.Binding) *counting {
	c := &counting{calls: map[string]int{}}
	for kind, operation := range b.Operations {
		operation := operation
		b.Operations[kind] = func(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
			c.hit(call.Invocation)
			return operation(ctx, call)
		}
	}
	for action, intervention := range b.Interventions {
		intervention := intervention
		b.Interventions[action] = func(ctx context.Context, call *bs.InterventionCall) error {
			c.hit(call.RunID + "/" + action)
			return intervention(ctx, call)
		}
	}
	return c
}

func (c *counting) hit(subject string) {
	c.mu.Lock()
	c.calls[subject]++
	c.mu.Unlock()
}

func (c *counting) most() (string, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	worst, n := "", 0
	for subject, calls := range c.calls {
		if calls > n {
			worst, n = subject, calls
		}
	}
	return worst, n
}

func (c *counting) total() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, calls := range c.calls {
		n += calls
	}
	return n
}

// network is a connection the test can make misbehave: a stream that is cut after the Nth message the host sent, and a host message that is
// delivered twice. It stands for the transport, never for the host or the consumer.
type network struct {
	mu        sync.Mutex
	cutAfter  int
	duplicate func(*remotev1.BindingHostMessage) bool
	streams   atomic.Int32
}

func (s *session) through(t *testing.T, n *network) remotev1.ScenariosClient {
	t.Helper()
	conn, err := grpc.NewClient(s.address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithChainStreamInterceptor(n.intercept))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return remotev1.NewScenariosClient(conn)
}

func (n *network) intercept(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	ctx, cancel := context.WithCancel(ctx)
	stream, err := streamer(ctx, desc, cc, method, opts...)
	if err != nil {
		cancel()
		return nil, err
	}
	n.mu.Lock()
	cut := 0
	if n.streams.Add(1) == 1 { // only the first stream is cut: the reattach is on a connection that holds
		cut = n.cutAfter
	}
	duplicate := n.duplicate
	n.mu.Unlock()
	return &flaky{ClientStream: stream, cancel: cancel, cutAfter: cut, duplicate: duplicate}, nil
}

type flaky struct {
	grpc.ClientStream
	cancel    context.CancelFunc
	cutAfter  int
	received  int
	duplicate func(*remotev1.BindingHostMessage) bool
	repeat    *remotev1.BindingHostMessage
}

func (f *flaky) RecvMsg(m any) error {
	if f.repeat != nil {
		proto.Merge(m.(proto.Message), f.repeat)
		f.repeat = nil
		return nil
	}
	if err := f.ClientStream.RecvMsg(m); err != nil {
		return err
	}
	f.received++
	if message, ok := m.(*remotev1.BindingHostMessage); ok && f.duplicate != nil && f.duplicate(message) {
		f.repeat = proto.Clone(message).(*remotev1.BindingHostMessage)
	}
	if f.cutAfter > 0 && f.received == f.cutAfter {
		f.cancel() // the connection drops after this message reached the consumer
	}
	return nil
}
