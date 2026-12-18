// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"errors"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// Rows C244 to C250 (#525, S7b; feature scenario.binding-session.v1): the remote operation binding. KESTREL owns the sequence, the
// synchronization, the faults and the verdict of an experiment; a consumer registers the operations it can perform, is invoked one at a time
// over a stream it opens, with the INPUTS of each operation, and answers with what it actually observed. The Java suite implements the same ids
// over a scripted backend; here the traffic is a real Kafka client's, against the real kfake sidecar, and nothing is KESTREL's but the generated
// bindings. The consumer in these tests is a script (a raw stream): the consumer with a product, a journal and a reconnect loop is the reference
// binding of reference-binding/, which the workflows run.

const bindingFeature = "scenario.binding-session.v1"

func action(id string) *remotev1.ActorAction { return &remotev1.ActorAction{Id: id} }

// boundDefinition is the plan a consumer's registered operations perform: open, a produce, [the pause the product acts at,] a readback and
// close, every action named.
func boundDefinition(name string, intervene bool) *remotev1.ScenarioDefinition {
	atLeast, api := uint32(1), int32(0)
	writer := &remotev1.ActorRef{Actor: "writer"}
	open, produce, readback, closeAction := action("open-writer"), action("produce-a"), action("readback"), action("close-writer")
	open.Kind = &remotev1.ActorAction_Open{Open: writer}
	produce.Kind = &remotev1.ActorAction_Produce{Produce: &remotev1.ActorProduce{Actor: "writer", TimeoutMillis: 5000,
		Records: []*remotev1.ActorRecordInput{{Partition: &remotev1.WorkloadPartition{Selector: &remotev1.WorkloadPartition_Fixed{Fixed: 0}}, Value: "a"}}}}
	readback.Kind = &remotev1.ActorAction_Readback{Readback: &remotev1.CatalogueReadback{Isolation: remotev1.ReadIsolation_READ_ISOLATION_READ_UNCOMMITTED,
		Extent: []*remotev1.ReadExtent{{Partition: 0, Records: 1}}}}
	closeAction.Kind = &remotev1.ActorAction_Close{Close: writer}
	plan := &remotev1.ActorWorkload{Topic: "t", Actors: []*remotev1.WorkloadActor{{Id: "writer", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_PRODUCER, MaxInflight: 1}},
		Actions: []*remotev1.ActorAction{open, produce}}
	steps := []*remotev1.ScenarioStep{startWorkloadStep()}
	if intervene {
		pause := action("pause")
		pause.Kind = &remotev1.ActorAction_Checkpoint{Checkpoint: &remotev1.AwaitWorkloadCheckpointStep{Name: "cut"}}
		plan.Actions = append(plan.Actions, pause)
		plan.InterventionCheckpoints = []string{"cut"}
		steps = append(steps,
			&remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_AwaitWorkloadCheckpoint{AwaitWorkloadCheckpoint: &remotev1.AwaitWorkloadCheckpointStep{Name: "cut"}}},
			&remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_ResumeWorkload{ResumeWorkload: &remotev1.ResumeWorkloadStep{Name: "cut"}}})
	}
	plan.Actions = append(plan.Actions, readback, closeAction)
	steps = append(steps, awaitWorkloadStep())
	judged := &remotev1.ActorReadAssertion{Reads: []*remotev1.ActorReadExpectation{{Action: named("readback"), Kind: remotev1.ActorReadKind_ACTOR_READ_KIND_READBACK,
		Isolation: remotev1.ReadIsolation_READ_ISOLATION_READ_UNCOMMITTED,
		Topics:    []*remotev1.ActorTopicPrefix{{Topic: "t", Records: []*remotev1.CatalogueExpectedRecord{{Partition: 0, Offset: 0, Value: "a"}}}}}}}
	return &remotev1.ScenarioDefinition{SchemaVersion: 1, Name: name, DeadlineMillis: 120000, Steps: steps,
		Cluster:  &remotev1.ClusterSpec{Brokers: 1, Topics: []*remotev1.TopicSpec{{Name: "t", Partitions: 1}}, KafkaRelease: &remotev1.KafkaRelease{Major: 3, Minor: 7}},
		Workload: &remotev1.WorkloadContract{Kind: &remotev1.WorkloadContract_ActorPlan{ActorPlan: plan}},
		Assertions: []*remotev1.ScenarioAssertion{
			{Kind: &remotev1.ScenarioAssertion_RequestObserved{RequestObserved: &remotev1.RequestObservedAssertion{ApiKey: &api, AtLeast: &atLeast}}},
			{Kind: &remotev1.ScenarioAssertion_ActorRead{ActorRead: judged}},
			sendOutcomes(mustAcknowledge, named("produce-a"))}}
}

func flushChoice() *remotev1.InterventionBinding {
	return &remotev1.InterventionBinding{Checkpoint: "cut", Mode: remotev1.InterventionMode_INTERVENTION_MODE_EXTERNAL, ActionId: "flush-cache"}
}

// boundDeclaration is what the consumer says it can perform: the operations of the plan above and, when asked, the one product intervention.
func boundDeclaration(intervene bool, operations ...string) *remotev1.BindingDeclaration {
	if len(operations) == 0 {
		operations = []string{"open", "produce", "readback", "close"}
	}
	declaration := &remotev1.BindingDeclaration{Operations: operations, ImplementationName: "order-publisher", ImplementationVersion: "1.2.3"}
	if intervene {
		declaration.Interventions = []*remotev1.InterventionBinding{flushChoice()}
	}
	return declaration
}

func (f *fixture) boundRequest(t *testing.T, key string, d *remotev1.ScenarioDefinition, declaration *remotev1.BindingDeclaration) *remotev1.CreateBoundRunRequest {
	t.Helper()
	return &remotev1.CreateBoundRunRequest{IdempotencyKey: key, Definition: d, Target: kfakeTarget(), Binding: declaration,
		RequiredFeatures: withContract(f.hostFeatures(t))}
}

func (f *fixture) createBound(t *testing.T, key string, d *remotev1.ScenarioDefinition, declaration *remotev1.BindingDeclaration) string {
	t.Helper()
	op, err := f.scenarios().CreateBoundRun(f.h.principal(), f.boundRequest(t, key, d, declaration))
	if err != nil {
		t.Fatalf("creating the bound run: %v", err)
	}
	return runIDOf(t, op)
}

// boundStream is one stream a consumer opened to serve a bound run, read one message at a time.
type boundStream struct {
	t      *testing.T
	stream remotev1.Scenarios_OpenBindingSessionClient
	cancel context.CancelFunc
	in     chan boundMessage
	epoch  uint64
}

type boundMessage struct {
	host *remotev1.BindingHostMessage
	err  error
}

func (f *fixture) openBound(t *testing.T, epoch uint64) *boundStream {
	t.Helper()
	ctx, cancel := context.WithCancel(f.h.principal())
	t.Cleanup(cancel)
	stream, err := f.scenarios().OpenBindingSession(ctx)
	if err != nil {
		t.Fatalf("opening the binding session: %v", err)
	}
	b := &boundStream{t: t, stream: stream, cancel: cancel, in: make(chan boundMessage, 256), epoch: epoch}
	go func() {
		for {
			m, err := stream.Recv()
			b.in <- boundMessage{host: m, err: err}
			if err != nil {
				return
			}
		}
	}()
	return b
}

// attachBound opens a stream and sends Attach for a run, as the consumer that created it does.
func (f *fixture) attachBound(t *testing.T, run string, epoch uint64, instance string) *boundStream {
	t.Helper()
	got := f.getRun(t, run)
	return f.attachWith(t, epoch, &remotev1.BindingAttach{RunId: run, HostInstanceId: f.h.instance, DeclarationDigest: got.GetExecution().GetBinding().GetDigest(),
		ConsumerInstanceId: instance, RequiredFeatures: []string{bindingFeature}})
}

func (f *fixture) attachWith(t *testing.T, epoch uint64, attach *remotev1.BindingAttach) *boundStream {
	t.Helper()
	b := f.openBound(t, epoch)
	b.say(&remotev1.BindingClientMessage{Epoch: epoch, Body: &remotev1.BindingClientMessage_Attach{Attach: attach}})
	return b
}

func (b *boundStream) say(m *remotev1.BindingClientMessage) {
	b.t.Helper()
	if err := b.stream.Send(m); err != nil {
		// Send ends with io.EOF when the stream is already over, and says nothing of why: the host's answer (a refusal, or the run's end that the
		// consumer is told) is what Recv returns, and the reader goroutine has queued it for the test to read. A host that ended the stream before this
		// message was written is not a failure of the sender; only another error is.
		if errors.Is(err, io.EOF) {
			return
		}
		b.t.Fatalf("sending to the host: %v", err)
	}
}

func (b *boundStream) body(body interface{}) {
	b.t.Helper()
	m := &remotev1.BindingClientMessage{Epoch: b.epoch}
	switch x := body.(type) {
	case *remotev1.BindingClientMessage_DeliveryAck:
		m.Body = x
	case *remotev1.BindingClientMessage_Opened:
		m.Body = x
	case *remotev1.BindingClientMessage_Receipt:
		m.Body = x
	case *remotev1.BindingClientMessage_Failure:
		m.Body = x
	case *remotev1.BindingClientMessage_InterventionReceipt:
		m.Body = x
	case *remotev1.BindingClientMessage_Pong:
		m.Body = x
	case *remotev1.BindingClientMessage_Resume:
		m.Body = x
	case *remotev1.BindingClientMessage_Closed:
		m.Body = x
	default:
		b.t.Fatalf("unknown message %T", body)
	}
	b.say(m)
}

func (b *boundStream) ack(subject string, delivery uint32) {
	b.body(&remotev1.BindingClientMessage_DeliveryAck{DeliveryAck: &remotev1.BindingDeliveryAck{SubjectId: subject, Delivery: delivery}})
}
func (b *boundStream) opened(id string) {
	b.body(&remotev1.BindingClientMessage_Opened{Opened: &remotev1.BindingOpened{OpenId: id}})
}
func (b *boundStream) done(invocation string) {
	b.body(&remotev1.BindingClientMessage_Receipt{Receipt: &remotev1.BindingReceipt{InvocationId: invocation, Body: &remotev1.BindingReceipt_Done{Done: &remotev1.BindingDone{}}}})
}
func (b *boundStream) receipt(invocation string, report *remotev1.ActorCompletionReport) {
	b.body(&remotev1.BindingClientMessage_Receipt{Receipt: &remotev1.BindingReceipt{InvocationId: invocation, Body: &remotev1.BindingReceipt_Report{Report: report}}})
}
func (b *boundStream) intervened(choice *remotev1.InterventionBinding) {
	b.body(&remotev1.BindingClientMessage_InterventionReceipt{InterventionReceipt: &remotev1.InterventionReceipt{Binding: choice}})
}
func (b *boundStream) failed(invocation string, kind remotev1.BindingFailureKind, detail string) {
	b.body(&remotev1.BindingClientMessage_Failure{Failure: &remotev1.BindingFailure{InvocationId: invocation, Kind: kind, Detail: detail}})
}
func (b *boundStream) pong(nonce uint64) {
	b.body(&remotev1.BindingClientMessage_Pong{Pong: &remotev1.BindingPong{Nonce: nonce}})
}
func (b *boundStream) closed() {
	b.body(&remotev1.BindingClientMessage_Closed{Closed: &remotev1.BindingClosed{}})
}
func (b *boundStream) resume(subject string, state remotev1.BindingResumeState) {
	b.body(&remotev1.BindingClientMessage_Resume{Resume: &remotev1.BindingResume{SubjectId: subject, State: state}})
}

// drop is the connection failing: the consumer's side cancels the call.
func (b *boundStream) drop() { b.cancel() }

// nextOrEnd is the host's next message or the end of its stream, within a bound that only keeps a failed test from hanging.
func (b *boundStream) nextOrEnd() boundMessage {
	b.t.Helper()
	select {
	case m := <-b.in:
		return m
	case <-time.After(90 * time.Second):
		b.t.Fatal("the host sent nothing within 90s")
		return boundMessage{}
	}
}

func (b *boundStream) next() *remotev1.BindingHostMessage {
	b.t.Helper()
	m := b.nextOrEnd()
	if m.err != nil {
		b.t.Fatalf("the host ended the stream: %v", m.err)
	}
	return m.host
}

// nextExceptPing answers the host's heartbeat, which a test about something else does not care for.
func (b *boundStream) nextExceptPing() *remotev1.BindingHostMessage {
	b.t.Helper()
	for {
		m := b.next()
		if ping := m.GetPing(); ping != nil {
			b.pong(ping.GetNonce())
			continue
		}
		return m
	}
}

func (b *boundStream) expectCancel(why string) {
	b.t.Helper()
	if m := b.nextExceptPing(); m.GetCancel() == nil {
		b.t.Fatalf("%s: expected the host to tell the consumer to stop and release, got %v", why, m)
	}
}

func (b *boundStream) expectRefusal(want remotev1.ErrorKind) {
	b.t.Helper()
	m := b.nextOrEnd()
	if m.err == nil {
		b.t.Fatalf("the stream was served, and was to be refused %v: %v", want, m.host)
	}
	if got := errorKindOf(m.err); got != want {
		b.t.Fatalf("the stream was refused %v, want %v: %v", got, want, m.err)
	}
}

func errorKindOf(err error) remotev1.ErrorKind {
	for _, d := range status.Convert(err).Details() {
		if detail, ok := d.(*remotev1.ErrorDetail); ok {
			return detail.GetKind()
		}
	}
	return remotev1.ErrorKind_ERROR_KIND_UNSPECIFIED
}

// readReceipt is what the product observed when it read back: the record the plan wrote, at the offset it landed on.
func readReceipt(action, value string) *remotev1.ActorCompletionReport {
	v := value
	return &remotev1.ActorCompletionReport{Reads: []*remotev1.ActorReadObservation{{Action: named(action), Kind: remotev1.ActorReadKind_ACTOR_READ_KIND_READBACK,
		Isolation: remotev1.ReadIsolation_READ_ISOLATION_READ_UNCOMMITTED, Records: []*remotev1.ActorObservedRecord{{Topic: "t", Partition: 0, Offset: 0, Value: &v}}}}}
}

// produceReceipt is what the product observed when it produced: the record the plan sends, acknowledged at the first offset of its partition.
func produceReceipt(action string) *remotev1.ActorCompletionReport {
	offset := int64(0)
	return &remotev1.ActorCompletionReport{OperationReceipts: []*remotev1.ActorClientOperationReceipt{{Action: named(action),
		Operation: &remotev1.ActorClientOperationReceipt_Produce{Produce: &remotev1.ActorProduceReceipt{Actor: "writer",
			Records: []*remotev1.ActorSentRecord{{Topic: "t", Partition: 0, Offset: &offset, Value: "a"}}}}}}}
}

// produceTo is the consumer's own Kafka client producing to the cluster the host provisioned for it.
func produceTo(t *testing.T, bootstrap, value string) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(bootstrap), kgo.DefaultProduceTopic("t"), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := client.ProduceSync(ctx, &kgo.Record{Value: []byte(value), Partition: 0}).FirstErr(); err != nil {
		t.Fatalf("producing through the cluster the host provisioned: %v", err)
	}
}

// openAndServe is the start of a session every row of a consumer shares: attached, told to open, opened (the product's own client produces to
// the cluster, which is the traffic the experiment judges).
func (b *boundStream) openAndServe(t *testing.T, produce bool) *remotev1.BindingOpen {
	t.Helper()
	if m := b.next(); m.GetAttached() == nil {
		t.Fatalf("expected Attached, got %v", m)
	}
	m := b.nextExceptPing()
	open := m.GetOpen()
	if open == nil {
		t.Fatalf("expected Open, got %v", m)
	}
	b.ack(open.GetOpenId(), open.GetDelivery())
	if produce {
		produceTo(t, open.GetBootstrapServers()[0], "a")
	}
	b.opened(open.GetOpenId())
	return open
}

// serve answers every delivery as a product would, honestly, until the host releases it; it returns the invocations it was handed.
func (b *boundStream) serve(t *testing.T, product map[string]int, observe func(*remotev1.BindingInvoke) *remotev1.ActorCompletionReport) []*remotev1.BindingInvoke {
	t.Helper()
	var handed []*remotev1.BindingInvoke
	for {
		m := b.nextExceptPing()
		switch {
		case m.GetInvoke() != nil:
			invoke := m.GetInvoke()
			handed = append(handed, invoke)
			b.ack(invoke.GetInvocationId(), invoke.GetDelivery())
			product[invoke.GetInvocationId()]++
			if report := observe(invoke); report != nil {
				b.receipt(invoke.GetInvocationId(), report)
			} else {
				b.done(invoke.GetInvocationId())
			}
		case m.GetIntervene() != nil:
			b.ack(m.GetIntervene().GetInterventionId(), m.GetIntervene().GetDelivery())
			product[m.GetIntervene().GetInterventionId()]++
			b.intervened(m.GetIntervene().GetChoice())
		case m.GetFinish() != nil, m.GetCancel() != nil:
			b.closed()
			return handed
		case m.GetAttached() != nil:
		default:
			t.Fatalf("the host sent %v", m)
		}
	}
}

func honestly(invoke *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
	if invoke.GetRequest().GetProduce() != nil {
		return produceReceipt(invoke.GetAction().GetId())
	}
	if invoke.GetRequest().GetReadback() != nil {
		return readReceipt(invoke.GetAction().GetId(), "a")
	}
	return nil
}

// bindingStory is the session as the run's events record it, one word each, with the run's own id taken out.
func (f *fixture) bindingStory(t *testing.T, run string) []string {
	t.Helper()
	events, err := f.scenarios().StreamRunEvents(f.h.principal(), &remotev1.StreamRunEventsRequest{RunId: run, RequiredFeatures: []string{"scenario.events.v1"}})
	if err != nil {
		t.Fatal(err)
	}
	strip := func(subject string) string { return strings.TrimPrefix(subject, run+"/") }
	var story []string
	for {
		event, err := events.Recv()
		if err != nil {
			break
		}
		switch body := event.GetBody().(type) {
		case *remotev1.RunEvent_BindingAttached:
			story = append(story, "attached@"+ustr(body.BindingAttached.GetEpoch()))
		case *remotev1.RunEvent_BindingLost:
			story = append(story, "lost@"+ustr(body.BindingLost.GetEpoch())+":"+body.BindingLost.GetState())
		case *remotev1.RunEvent_BindingReattached:
			story = append(story, "reattached@"+ustr(body.BindingReattached.GetEpoch()))
		case *remotev1.RunEvent_InvocationSent:
			story = append(story, "sent:"+strip(body.InvocationSent.GetSubjectId())+"#"+ustr(uint64(body.InvocationSent.GetDelivery())))
		case *remotev1.RunEvent_DeliveryAcked:
			story = append(story, "acked:"+strip(body.DeliveryAcked.GetSubjectId())+"#"+ustr(uint64(body.DeliveryAcked.GetDelivery())))
		case *remotev1.RunEvent_ReceiptAdmitted:
			story = append(story, "admitted:"+strip(body.ReceiptAdmitted.GetSubjectId()))
		case *remotev1.RunEvent_ReceiptLate:
			story = append(story, "late:"+strip(body.ReceiptLate.GetSubjectId()))
		case *remotev1.RunEvent_InvocationUnknown:
			story = append(story, "unknown:"+strip(body.InvocationUnknown.GetSubjectId()))
		case *remotev1.RunEvent_InterventionRecorded:
			story = append(story, "intervention:"+body.InterventionRecorded.GetCheckpoint())
		case *remotev1.RunEvent_WorkloadCheckpointChanged:
			if body.WorkloadCheckpointChanged.GetResumed() {
				story = append(story, "resumed:"+body.WorkloadCheckpointChanged.GetName())
			} else {
				story = append(story, "arrived:"+body.WorkloadCheckpointChanged.GetName())
			}
		}
	}
	return story
}

func ustr(n uint64) string { return strconv.FormatUint(n, 10) }

// cancelRunAsync cancels a run from a goroutine of its own: the call waits for the run to end, and the run ends when the consumer has released.
func (f *fixture) cancelRunAsync(id string) *remotev1.Run {
	run, err := f.scenarios().CancelRun(f.h.principal(), &remotev1.CancelRunRequest{RunId: id})
	if err != nil {
		return &remotev1.Run{}
	}
	return run
}

// subsequence says whether want appears in story in order, not necessarily next to each other.
func subsequence(story, want []string) bool {
	at := 0
	for _, s := range story {
		if at < len(want) && s == want[at] {
			at++
		}
	}
	return at == len(want)
}

func mustStartWith(t *testing.T, story, want []string) {
	t.Helper()
	if len(story) < len(want) {
		t.Fatalf("the session story %v does not start with %v", story, want)
	}
	for i, w := range want {
		if story[i] != w {
			t.Fatalf("the session story %v does not start with %v", story, want)
		}
	}
}

func hasOutcome(t *testing.T, run *remotev1.Run, want remotev1.RunOutcomeKind) {
	t.Helper()
	if run.GetOutcome().GetKind() != want {
		t.Fatalf("the run ended %v, want %v: %v", run.GetOutcome().GetKind(), want, run.GetOutcome())
	}
}

func TestC244_theRemoteBindingIsItsOwnCreationRpcInTheSharedKeySpaceAContradictoryDeclarationIsRefusedBeforeAnyRecordAndAnUnperformablePlanIsAnUnsupportedRunWithNothingProvisioned(t *testing.T) {
	f := newFixture(t)
	d := boundDefinition("c244", false)
	request := f.boundRequest(t, "lane-1", d, boundDeclaration(false))
	create := func(r *remotev1.CreateBoundRunRequest) error {
		_, err := f.scenarios().CreateBoundRun(f.h.principal(), r)
		return err
	}
	with := func(edit func(*remotev1.CreateBoundRunRequest)) *remotev1.CreateBoundRunRequest {
		c := f.boundRequest(t, "lane-1", d, boundDeclaration(false))
		edit(c)
		return c
	}
	// refused before any record exists: no declaration, an operation that is no kind of action, an extension the definition needs and the
	// request does not list, and intervention choices that are not the definition's checkpoints
	mustBeRefusedWith(t, create(with(func(r *remotev1.CreateBoundRunRequest) { r.Binding = nil })), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	mustBeRefusedWith(t, create(with(func(r *remotev1.CreateBoundRunRequest) { r.Binding = boundDeclaration(false, "open", "teleport") })), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	mustBeRefusedWith(t, create(with(func(r *remotev1.CreateBoundRunRequest) { r.RequiredFeatures = nil })), remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	mustBeRefusedWith(t, create(with(func(r *remotev1.CreateBoundRunRequest) { r.Binding = boundDeclaration(true) })), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	if _, err := f.getRunCreation(f.h.principal(), "lane-1"); err == nil {
		t.Fatalf("a refused creation recorded nothing")
	}

	// admitted and waiting for its consumer; a replay is the same operation and the one run
	created, err := f.scenarios().CreateBoundRun(f.h.principal(), request)
	if err != nil {
		t.Fatal(err)
	}
	id := runIDOf(t, created)
	replay, err := f.scenarios().CreateBoundRun(f.h.principal(), request)
	if err != nil || runIDOf(t, replay) != id {
		t.Fatalf("a replay is the original operation, never a second run: %v %v", replay, err)
	}
	f.awaitRun(t, id, func(r *remotev1.Run) bool { return readRun(r) == runRunning })
	if run := f.getRun(t, id); len(run.GetBootstrapServers()) != 0 {
		t.Fatalf("a run waits for its consumer before it provisions anything: %v", run.GetBootstrapServers())
	}
	// the key space is the one every lane shares: another declaration, or another lane, under the key is a conflict and never a second run
	other := f.boundRequest(t, "lane-1", d, boundDeclaration(false))
	other.Binding.ImplementationVersion = "9.9.9"
	mustBeRefusedWith(t, create(other), remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST)
	_, err = f.createRunRaw("lane-1", scenarioDefinition("c244-external"))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST)
	// a bound run is executed by its consumer's operations: it takes no external signal
	if _, err := f.signal(bareSignal(id)); err == nil {
		t.Fatalf("a bound run accepts no external signal")
	} else {
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	}

	// a plan the declaration cannot perform is a terminal UNSUPPORTED run, named by the actions it lacks, with nothing provisioned
	refused := f.awaitTerminal(t, f.createBound(t, "lane-2", d, boundDeclaration(false, "open", "close")))
	hasOutcome(t, refused, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED)
	if detail := refused.GetOutcome().GetDetail(); !strings.Contains(detail, "produce-a") || !strings.Contains(detail, "readback") {
		t.Fatalf("the refusal names the actions the declaration lacks: %q", detail)
	}
	if len(refused.GetBootstrapServers()) != 0 {
		t.Fatalf("nothing was provisioned for a plan the declaration cannot perform")
	}
	// the run still waiting for its consumer is cancelled: it ends cancelled
	hasOutcome(t, f.cancelRun(t, id), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_CANCELLED)
}

func TestC245_aDeclaredRemoteBindingIsJudgedBeforeARunExistsByTheAdmissionOfAnInProcessBindingAndARecipeWithNoTypedPlanIsUnsupportedAtPreflightWhateverIsDeclared(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	preflight := func(d *remotev1.ScenarioDefinition, declaration *remotev1.BindingDeclaration) *remotev1.PreflightRunResponse {
		t.Helper()
		answer, err := f.scenarios().PreflightRun(f.h.principal(), &remotev1.PreflightRunRequest{Definition: d, RequiredFeatures: withContract(features),
			Binding: &remotev1.PreflightRunRequest_RemoteBinding{RemoteBinding: declaration}})
		if err != nil {
			t.Fatal(err)
		}
		return answer
	}
	d := boundDefinition("c245", false)
	structural := preflight(d, boundDeclaration(false))
	if !canProceed(structural.GetStatus()) || structural.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_UNDETERMINABLE {
		t.Fatalf("structural depth does not ask the target; a plan the declaration performs is undeterminable and may proceed: %v", structural)
	}
	if target := checkOf(t, structural, remotev1.PreflightPart_PREFLIGHT_PART_TARGET); target.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_UNDETERMINABLE ||
		len(target.GetDiagnostics()) != 1 || target.GetDiagnostics()[0].GetCode() != "target.not-asked" {
		t.Fatalf("target.not-asked at structural depth: %v", structural)
	}
	if got := structural.GetRequiredFeatureIds(); !contains(got, bindingFeature) || !contains(got, "scenario.action-ids.v1") {
		t.Fatalf("the features a host needs to run it name the lane's: %v", got)
	}
	// an operation the plan needs and the declaration does not name: Unsupported at PREFLIGHT, naming the actions
	lacking := preflight(d, boundDeclaration(false, "open", "close"))
	if lacking.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_REFUSED || lacking.GetRefusalKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED ||
		lacking.GetRefusal().GetStage() != remotev1.UnsupportedStage_UNSUPPORTED_STAGE_PREFLIGHT {
		t.Fatalf("an operation the declaration lacks is unsupported at preflight: %v", lacking)
	}
	executor := checkOf(t, lacking, remotev1.PreflightPart_PREFLIGHT_PART_EXECUTOR)
	if len(executor.GetDiagnostics()) != 1 || executor.GetDiagnostics()[0].GetCode() != "executor.unsupported" ||
		!strings.Contains(executor.GetDiagnostics()[0].GetMessage(), "produce-a") || !strings.Contains(executor.GetDiagnostics()[0].GetMessage(), "readback") {
		t.Fatalf("the executor part names the actions it lacks: %v", executor)
	}
	// choices that are not the definition's checkpoints are a contradiction, and a hosted run has no control lane for a choice that names no action
	contradiction := preflight(d, boundDeclaration(true))
	if contradiction.GetRefusalKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID ||
		checkOf(t, contradiction, remotev1.PreflightPart_PREFLIGHT_PART_BINDING).GetDiagnostics()[0].GetCode() != "binding.interventions-mismatch" {
		t.Fatalf("choices that are not the definition's checkpoints are invalid: %v", contradiction)
	}
	paused := boundDefinition("c245-paused", true)
	direct := boundDeclaration(false)
	direct.Interventions = []*remotev1.InterventionBinding{{Checkpoint: "cut", Mode: remotev1.InterventionMode_INTERVENTION_MODE_DIRECT_CONTROL}}
	if got := checkOf(t, preflight(paused, direct), remotev1.PreflightPart_PREFLIGHT_PART_EXECUTOR).GetDiagnostics(); len(got) != 1 || got[0].GetCode() != "executor.interventions-unsupported" {
		t.Fatalf("a choice that names no product action is unsupported for a hosted run: %v", got)
	}
	if answer := preflight(paused, boundDeclaration(true)); answer.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_UNDETERMINABLE {
		t.Fatalf("a declaration with the definition's intervention choice is undeterminable at structural depth: %v", answer)
	}
	// a recipe with no typed actor plan has no remote binding: the executor part is refused whatever is declared, and the target is not asked
	untyped := scenarioDefinition("c245-untyped")
	legacy := preflight(untyped, boundDeclaration(false))
	if legacy.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_REFUSED || legacy.GetRefusalKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED ||
		legacy.GetRefusal().GetStage() != remotev1.UnsupportedStage_UNSUPPORTED_STAGE_PREFLIGHT {
		t.Fatalf("a definition with no typed plan has no remote binding: %v", legacy)
	}
	if got := checkOf(t, legacy, remotev1.PreflightPart_PREFLIGHT_PART_EXECUTOR).GetDiagnostics(); len(got) != 1 || got[0].GetCode() != "executor.no-typed-plan" {
		t.Fatalf("the executor part says why: %v", got)
	}
	if checkOf(t, legacy, remotev1.PreflightPart_PREFLIGHT_PART_TARGET).GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_UNDETERMINABLE {
		t.Fatalf("the target is not asked after a refusal")
	}
	// and creating one ends the same way, with nothing provisioned
	created := f.awaitTerminal(t, f.createBound(t, "legacy-1", untyped, boundDeclaration(false)))
	hasOutcome(t, created, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED)
	if !strings.Contains(created.GetOutcome().GetDetail(), "no typed actor plan") || len(created.GetBootstrapServers()) != 0 {
		t.Fatalf("a refused run says why and provisioned nothing: %v", created)
	}
	_, err := f.scenarios().PreflightRun(f.h.principal(), &remotev1.PreflightRunRequest{Definition: d, RequiredFeatures: withContract(features),
		Binding: &remotev1.PreflightRunRequest_RemoteBinding{RemoteBinding: boundDeclaration(false, "open", "teleport")}})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
}

func TestC246_theHostDrivesTheConsumersOperationsOneAtATimeInThePlansOrderWithTheirInputsOnlyAndJudgesWhatItReportsOnTheBackendsEvidence(t *testing.T) {
	f := newFixture(t)
	d := boundDefinition("c246", true)
	id := f.createBound(t, "drive-1", d, boundDeclaration(true))
	admitted := f.getRun(t, id)
	binding := admitted.GetExecution().GetBinding()
	if binding.GetKind() != remotev1.BindingKind_BINDING_KIND_REMOTE_SESSION || binding.GetImplementationName() != "order-publisher" || binding.GetDigest() == "" {
		t.Fatalf("the provenance names what performs the operations, as the consumer's own words: %v", binding)
	}

	consumer := f.attachBound(t, id, 1, "process-1")
	attached := consumer.next()
	if attached.GetAttached() == nil || attached.GetEpoch() != 1 || attached.GetAttached().GetHeartbeatIntervalMillis() == 0 || attached.GetAttached().GetReattachBoundMillis() == 0 {
		t.Fatalf("the consumer is told the bounds it is held to: %v", attached)
	}
	open := consumer.nextExceptPing().GetOpen()
	if open == nil || len(open.GetBootstrapServers()) == 0 || open.GetClientIdPrefix() == "" || open.GetDelivery() != 1 || open.GetTopic() != "t" {
		t.Fatalf("the host provisions and tells the consumer where, under which client id prefix and which topic: %v", open)
	}
	consumer.ack(open.GetOpenId(), 1)
	produceTo(t, open.GetBootstrapServers()[0], "a")
	consumer.opened(open.GetOpenId())

	product := map[string]int{}
	handed := consumer.serve(t, product, honestly)
	done := f.awaitTerminal(t, id)
	if !isRunPass(done) {
		t.Fatalf("every assertion passes on the backend's evidence: %v", done.GetOutcome())
	}
	var ids []string
	for _, invoke := range handed {
		ids = append(ids, invoke.GetInvocationId())
		if invoke.GetDelivery() != 1 {
			t.Fatalf("every invocation was delivered once: %v", invoke)
		}
		if invoke.GetRequest().GetCheckpoint() != nil {
			t.Fatalf("the pause is the engine's and never reaches the consumer as an action")
		}
	}
	if want := []string{id + "/open-writer", id + "/produce-a", id + "/readback", id + "/close-writer"}; strings.Join(ids, " ") != strings.Join(want, " ") {
		t.Fatalf("the plan's operations, one at a time, in its order: got %v want %v", ids, want)
	}
	// inputs only: the readback was asked for with its isolation and never told what is expected to be found
	if readback := handed[2].GetRequest().GetReadback(); readback.GetIsolation() != remotev1.ReadIsolation_READ_ISOLATION_READ_UNCOMMITTED || len(readback.GetExtent()) != 1 {
		t.Fatalf("the readback carries its inputs and no expectation: %v", readback)
	}
	for invocation, count := range product {
		if count != 1 {
			t.Fatalf("%s was performed %d times", invocation, count)
		}
	}
	if product[id+"/intervention/cut"] != 1 {
		t.Fatalf("the product action was invoked exactly once at the pause: %v", product)
	}
	story := f.bindingStory(t, id)
	mustStartWith(t, story, []string{"attached@1", "sent:open#1", "acked:open#1"})
	if !subsequence(story, []string{"sent:open-writer#1", "acked:open-writer#1", "admitted:open-writer", "sent:produce-a#1", "admitted:produce-a", "intervention:cut",
		"arrived:cut", "resumed:cut", "sent:readback#1", "admitted:readback", "sent:close-writer#1", "admitted:close-writer"}) {
		t.Fatalf("the run's events record the session in order: %v", story)
	}
	if proto := done.GetExecution().GetBinding(); proto.GetDigest() != binding.GetDigest() {
		t.Fatalf("the provenance is fixed at admission: %v then %v", binding, proto)
	}
}

func TestC247_aReceiptIsAClaimTheEngineAdmitsByTheOneReceiptContractAMissingOrMisattributedOneIsInvalidAContradictedOneFailsOnTheBackendsEvidenceAndABindingFailureIsAnInfrastructureError(t *testing.T) {
	f := newFixture(t)
	run := func(key string, observe func(*remotev1.BindingInvoke) *remotev1.ActorCompletionReport) *remotev1.Run {
		id := f.createBound(t, key, boundDefinition(key, false), boundDeclaration(false))
		consumer := f.attachBound(t, id, 1, "process-1")
		consumer.openAndServe(t, true)
		consumer.serve(t, map[string]int{}, observe)
		return f.awaitTerminal(t, id)
	}
	// a receipt is required of a readback: saying only that it was performed is an omitted observation, Invalid and never a pass
	hasOutcome(t, run("rcpt-1", func(*remotev1.BindingInvoke) *remotev1.ActorCompletionReport { return nil }), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
	// a receipt for another action's read is misattributed: refused by admission, Invalid
	hasOutcome(t, run("rcpt-2", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
		if i.GetRequest().GetProduce() != nil {
			return produceReceipt("produce-a")
		}
		if i.GetRequest().GetReadback() != nil {
			return readReceipt("close-writer", "a")
		}
		return nil
	}), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
	// what the product reports it read contradicts what the experiment wrote: the engine's own obligation fails on the backend's evidence
	contradicted := run("rcpt-3", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
		if i.GetRequest().GetProduce() != nil {
			return produceReceipt("produce-a")
		}
		if i.GetRequest().GetReadback() != nil {
			return readReceipt("readback", "something-else")
		}
		return nil
	})
	hasOutcome(t, contradicted, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED)
	failedOne := false
	for _, a := range contradicted.GetOutcome().GetAssertions() {
		failedOne = failedOne || !a.GetPassed()
	}
	if !failedOne || isRunPass(contradicted) {
		t.Fatalf("a contradiction fails an assertion and is never a pass: %v", contradicted.GetOutcome())
	}
	// the binding itself failing is never an observed Kafka error: it ends the run as an infrastructure error, the consumer told to stop
	id := f.createBound(t, "rcpt-4", boundDefinition("rcpt-4", false), boundDeclaration(false))
	consumer := f.attachBound(t, id, 1, "process-1")
	consumer.openAndServe(t, true)
	invoke := consumer.nextExceptPing().GetInvoke()
	consumer.ack(invoke.GetInvocationId(), 1)
	consumer.failed(invoke.GetInvocationId(), remotev1.BindingFailureKind_BINDING_FAILURE_KIND_INTERNAL, "my client library crashed")
	consumer.expectCancel("a failed binding")
	consumer.closed()
	infrastructure := f.awaitTerminal(t, id)
	hasOutcome(t, infrastructure, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INFRASTRUCTURE_ERROR)
	if !strings.Contains(infrastructure.GetOutcome().GetDetail(), "my client library crashed") {
		t.Fatalf("the failure the consumer reported is in the outcome: %v", infrastructure.GetOutcome())
	}
}

func TestC248_aLostSessionResumesWithoutASecondEffectOrEndsAsAnUnknownOutcomeAndAHigherEpochFencesTheSessionBeforeIt(t *testing.T) {
	f := newFixture(t)
	d := boundDefinition("c248", false)
	// the consumer acknowledged the produce and the stream dropped while it was running: it reattaches at a higher epoch, says it started, and its receipt is admitted
	id := f.createBound(t, "loss-1", d, boundDeclaration(false))
	first := f.attachBound(t, id, 1, "process-1")
	first.openAndServe(t, true)
	product := map[string]int{}
	for _, name := range []string{"open-writer", "produce-a"} {
		invoke := first.nextExceptPing().GetInvoke()
		if invoke.GetInvocationId() != id+"/"+name {
			t.Fatalf("the plan's next operation is %s: %v", name, invoke)
		}
		first.ack(invoke.GetInvocationId(), 1)
		product[invoke.GetInvocationId()]++
		if name == "open-writer" {
			first.done(invoke.GetInvocationId())
		}
	}
	// the drop is made after the host has recorded the acknowledgement: two things sent on two channels are not ordered, and the test fixes the order
	f.awaitEvent(t, id, func(e *remotev1.RunEvent) bool { return e.GetDeliveryAcked().GetSubjectId() == id+"/produce-a" })
	first.drop()
	second := f.attachBound(t, id, 2, "process-1")
	if m := second.next(); m.GetAttached() == nil || !m.GetAttached().GetResumeExpected() {
		t.Fatalf("a reattach is told it must say where it stands: %v", m)
	}
	second.resume(id+"/produce-a", remotev1.BindingResumeState_BINDING_RESUME_STATE_STARTED)
	second.receipt(id+"/produce-a", produceReceipt("produce-a"))
	// the session before it is fenced: it is told so, and nothing it says is admitted
	stale := f.attachBound(t, id, 1, "process-1")
	if m := stale.next(); m.GetFence() == nil || m.GetFence().GetCurrentEpoch() != 2 {
		t.Fatalf("a lower epoch is fenced and told the current one: %v", m)
	}
	rest := second.serve(t, product, honestly)
	done := f.awaitTerminal(t, id)
	if !isRunPass(done) {
		t.Fatalf("the run passes: %v", done.GetOutcome())
	}
	for invocation, count := range product {
		if count != 1 {
			t.Fatalf("no operation is performed twice, but %s was performed %d times", invocation, count)
		}
	}
	if len(rest) != 2 || rest[0].GetInvocationId() != id+"/readback" || rest[1].GetInvocationId() != id+"/close-writer" {
		t.Fatalf("the rest of the plan is invoked after the resumed one: %v", rest)
	}
	if story := f.bindingStory(t, id); !subsequence(story, []string{"attached@1", "lost@1:ACKED", "reattached@2", "admitted:produce-a", "sent:readback#1"}) {
		t.Fatalf("the events record the loss and the reattach: %v", story)
	}

	// a fresh process cannot attest from a journal it does not hold that it never acted: the effect is unknown, never repeated, an infrastructure error
	unknown := f.createBound(t, "loss-2", d, boundDeclaration(false))
	a := f.attachBound(t, unknown, 1, "process-A")
	a.openAndServe(t, true)
	invoke := a.nextExceptPing().GetInvoke()
	a.drop()
	// the stranger comes after the host has recorded the loss: two streams of two channels are not ordered, and a stranger the host meets while the
	// session still looks attached is refused and the session is left alone, which ends at the reattach bound as a plain loss and names nothing
	f.awaitEvent(t, unknown, func(e *remotev1.RunEvent) bool { return e.GetBindingLost().GetEpoch() == 1 })
	b := f.attachBound(t, unknown, 2, "process-B")
	// the clients and the producer identity were opened by process A: a different process is refused, and nothing is performed again
	b.expectRefusal(remotev1.ErrorKind_ERROR_KIND_UNRESOLVED_CONFLICT)
	ended := f.awaitTerminal(t, unknown)
	hasOutcome(t, ended, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INFRASTRUCTURE_ERROR)
	if !strings.Contains(ended.GetOutcome().GetDetail(), "unknown outcome: "+invoke.GetInvocationId()) {
		t.Fatalf("the invocation whose effect is unknown is named: %v", ended.GetOutcome())
	}
	story := f.bindingStory(t, unknown)
	if !subsequence(story, []string{"unknown:open-writer"}) || subsequence(story, []string{"sent:open-writer#2"}) {
		t.Fatalf("it is recorded as unknown and was never redelivered: %v", story)
	}
}

func TestC249_cancellingAndAnInvocationThatOverrunsItsBoundAndAConsumerThatNeverAttachesEndTheRunAsSpecifiedWithTheConsumerToldToReleaseAndNeverAdvanceTheLane(t *testing.T) {
	// The host's own bounds are shortened by its launch arguments; the tests read states, never durations.
	f := newFixture(t, "--binding-attach-millis", "1500", "--binding-action-millis", "2500", "--binding-cleanup-millis", "30000", "--binding-heartbeat-millis", "100000")
	d := boundDefinition("c249", false)
	// a consumer that never attaches: the run ends INFRASTRUCTURE_ERROR when the attach bound lapses, and nothing was provisioned
	never := f.awaitTerminal(t, f.createBound(t, "end-1", d, boundDeclaration(false)))
	hasOutcome(t, never, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INFRASTRUCTURE_ERROR)
	if !strings.Contains(never.GetOutcome().GetDetail(), "binding never attached") || len(never.GetBootstrapServers()) != 0 {
		t.Fatalf("it never attached and nothing was provisioned: %v", never)
	}

	// an invocation that overruns its bound: the run ends, the consumer is told to stop, and a receipt that arrives afterwards is recorded as late
	slow := f.createBound(t, "end-2", d, boundDeclaration(false))
	consumer := f.attachBound(t, slow, 1, "process-1")
	consumer.openAndServe(t, true)
	invoke := consumer.nextExceptPing().GetInvoke()
	if invoke.GetDeadlineMillis() != 2500 {
		t.Fatalf("the bound the host holds the consumer to is stated, relative: %v", invoke)
	}
	consumer.ack(invoke.GetInvocationId(), 1)
	consumer.expectCancel("an invocation past its bound")
	consumer.done(invoke.GetInvocationId())
	consumer.closed()
	overrun := f.awaitTerminal(t, slow)
	hasOutcome(t, overrun, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INFRASTRUCTURE_ERROR)
	if !strings.Contains(overrun.GetOutcome().GetDetail(), "binding exceeded bound") {
		t.Fatalf("the overrun is the reason: %v", overrun.GetOutcome())
	}
	if story := f.bindingStory(t, slow); !subsequence(story, []string{"late:open-writer"}) || subsequence(story, []string{"admitted:open-writer"}) {
		t.Fatalf("a receipt after the decision is late and never admitted: %v", story)
	}

	// CancelRun with an invocation outstanding: Cancelled, the consumer told to stop and release, no later action invoked
	cancelled := f.createBound(t, "end-3", d, boundDeclaration(false))
	c3 := f.attachBound(t, cancelled, 1, "process-1")
	c3.openAndServe(t, true)
	running := c3.nextExceptPing().GetInvoke()
	c3.ack(running.GetInvocationId(), 1)
	result := make(chan *remotev1.Run, 1)
	go func() { result <- f.cancelRunAsync(cancelled) }()
	c3.expectCancel("a cancelled run")
	c3.closed()
	c3.done(running.GetInvocationId())
	end := <-result
	if end.GetState() != remotev1.RunState_RUN_STATE_TERMINAL {
		end = f.awaitTerminal(t, cancelled)
	}
	hasOutcome(t, end, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_CANCELLED)
	if story := f.bindingStory(t, cancelled); subsequence(story, []string{"sent:produce-a#1"}) {
		t.Fatalf("no later action is invoked after the cancel: %v", story)
	}
}

func TestC250_aBindingSessionStartsWithAnAttachThatNamesThisHostAndARunOfTheCallerAndItsDeclarationAndAnAttachToAnEndedRunIsTold(t *testing.T) {
	f := newFixture(t)
	d := boundDefinition("c250", false)
	id := f.createBound(t, "attach-1", d, boundDeclaration(false))
	digest := f.getRun(t, id).GetExecution().GetBinding().GetDigest()
	attach := func(a *remotev1.BindingAttach) *boundStream {
		if a.RequiredFeatures == nil {
			a.RequiredFeatures = []string{bindingFeature}
		}
		return f.attachWith(t, 1, a)
	}
	// the first message must be an Attach
	notAttach := f.openBound(t, 1)
	notAttach.say(&remotev1.BindingClientMessage{Epoch: 1, Body: &remotev1.BindingClientMessage_Pong{Pong: &remotev1.BindingPong{}}})
	notAttach.expectRefusal(remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	// a run that is not known, another host instance, another declaration and a feature the host lacks
	attach(&remotev1.BindingAttach{RunId: "run-nope", DeclarationDigest: digest}).expectRefusal(remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	attach(&remotev1.BindingAttach{RunId: id, DeclarationDigest: digest, HostInstanceId: "another-host"}).expectRefusal(remotev1.ErrorKind_ERROR_KIND_HOST_RESTARTED)
	attach(&remotev1.BindingAttach{RunId: id, DeclarationDigest: "not-the-digest"}).expectRefusal(remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	attach(&remotev1.BindingAttach{RunId: id, DeclarationDigest: digest, RequiredFeatures: []string{"scenario.binding-session.v9"}}).expectRefusal(remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	// a run that is not a bound run is not found (the lanes are separate)
	external := f.createRun(t, "c250-external", scenarioDefinition("c250-external"))
	attach(&remotev1.BindingAttach{RunId: external, DeclarationDigest: digest}).expectRefusal(remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	f.cancelRun(t, external)
	// a caller that is not the principal is not authenticated
	ctx, cancel := context.WithCancel(as("not-the-principal-secret-0123456789"))
	t.Cleanup(cancel)
	stranger, err := f.scenarios().OpenBindingSession(ctx)
	if err == nil {
		err = stranger.Send(&remotev1.BindingClientMessage{Epoch: 1, Body: &remotev1.BindingClientMessage_Attach{Attach: &remotev1.BindingAttach{RunId: id, DeclarationDigest: digest}}})
		if err == nil {
			_, err = stranger.Recv()
		}
	}
	if status.Code(err) != codes.Unauthenticated && errorKindOf(err) != remotev1.ErrorKind_ERROR_KIND_UNAUTHENTICATED {
		t.Fatalf("a caller that is not the principal is not authenticated: %v", err)
	}

	// the same epoch of a live session is refused ALREADY_EXISTS
	live := f.attachBound(t, id, 1, "process-1")
	if m := live.next(); m.GetAttached() == nil {
		t.Fatalf("attached: %v", m)
	}
	f.attachBound(t, id, 1, "process-1").expectRefusal(remotev1.ErrorKind_ERROR_KIND_ALREADY_EXISTS)
	// the host provisions once the consumer is attached: the cluster is up when it asks the consumer to open, so the cancel below ends a run that is running
	if m := live.nextExceptPing(); m.GetOpen() == nil {
		t.Fatalf("an attached consumer is asked to open: %v", m)
	}
	// after the run ended an attach is answered with the run itself, nothing is redelivered and the stream ends
	type cancelled struct {
		run *remotev1.Run
		err error
	}
	result := make(chan cancelled, 1)
	go func() {
		run, err := f.scenarios().CancelRun(f.h.principal(), &remotev1.CancelRunRequest{RunId: id})
		result <- cancelled{run, err}
	}()
	for {
		m := live.nextExceptPing()
		if m.GetCancel() != nil {
			break
		}
	}
	live.closed()
	// The attach below is only a question about an ended run once the cancel has answered that the run ended: a cancel that failed in
	// transport says nothing about the run, so it is reported as that and never as a wrong answer of the host.
	if ended := <-result; ended.err != nil || ended.run.GetState() != remotev1.RunState_RUN_STATE_TERMINAL {
		t.Fatalf("the cancel did not answer that the run ended: %v %v", ended.run, ended.err)
	}
	late := f.attachBound(t, id, 2, "process-1")
	first := late.next()
	told := first.GetAttached()
	if told.GetRun().GetState() != remotev1.RunState_RUN_STATE_TERMINAL || told.GetRun().GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_CANCELLED || told.GetResumeExpected() {
		t.Fatalf("an attach after the end is told the terminal run: %v (first message %v)", told, first)
	}
	if m := late.nextOrEnd(); m.err == nil {
		t.Fatalf("the stream ends after it: %v", m.host)
	}
}

// endedStream is a session the host has already ended: Send says only io.EOF, and the status that ended it is what Recv returns.
type endedStream struct {
	remotev1.Scenarios_OpenBindingSessionClient
	status error
}

func (e *endedStream) Send(*remotev1.BindingClientMessage) error { return io.EOF }
func (e *endedStream) Recv() (*remotev1.BindingHostMessage, error) { return nil, e.status }

// A message written to a stream the host has already ended is not a failure of the writer: the answer is read from the stream, and it is the host's.
func TestASendToAStreamTheHostHasEndedLeavesTheHostsAnswerToBeRead(t *testing.T) {
	ended := status.Error(codes.FailedPrecondition, "the run has ended")
	b := &boundStream{t: t, stream: &endedStream{status: ended}, cancel: func() {}, in: make(chan boundMessage, 1), epoch: 1}
	b.closed() // would fail the test with "sending to the host: EOF" if the end of the stream were taken for the sender's failure
	_, err := b.stream.Recv()
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("the host's status is what the stream returns: %v", err)
	}
}
