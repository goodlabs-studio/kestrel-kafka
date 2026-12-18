// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Package bindingsession is the reusable session machinery of a consumer that binds its own implementation to a reusable experiment (consolidation
// design 8.8.1 and 8.9, #525 S7b and S11): the transport duties of the host-driven binding session, and nothing of any product. It is on the generated
// bindings alone, travels in the pinned distribution as the Go module of its own, version-aligned with the host that serves it, and is not a Go SDK: it
// has no published API and no promise beyond the protocol it implements.
//
// KESTREL owns the experiment: its sequence, its synchronization, its faults and its verdict. A consumer owns its operations: it registers them, is
// handed ONE invocation at a time (the inputs of an operation, never what is expected of it), performs it with its own client and answers with what it
// ACTUALLY observed. This package never sees a recipe, a catalogue id, a checkpoint list, a next action or an expectation, and it does not decide a verdict.
//
// What it does for every consumer, and is the point of keeping it whole: it journals each delivery BEFORE it acknowledges it and acknowledges it BEFORE
// the consumer acts; it never performs an operation twice because a delivery was repeated (it reports what was done); it answers pings while an operation
// runs; on a lost stream it reattaches at a higher epoch and says, from its journal, where it stands (and says UNKNOWN when it is a fresh process and
// holds no journal); a session of a higher epoch fences it; on Cancel it aborts what is in flight and releases the consumer's clients; on Finish it releases
// them and says so.
package bindingsession

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// Operation performs one invoked action of its kind and returns what it actually observed as the typed receipt of THAT action (nil: the action has
// no receipt family, it was performed). Return ErrUnknownOutcome (wrapped) when it cannot say whether it performed the operation.
type Operation func(ctx context.Context, call *Call) (*remotev1.ActorCompletionReport, error)

// InterventionCall is what a product action is given: the run's stable identity (so it can be idempotent) and where the cluster is.
type InterventionCall struct {
	RunID string
	// Checkpoint is the pause of the plan the product action is performed at (the consumer's explicit choice for it).
	Checkpoint string
	Opened     Opened
}

// Intervention is a product action performed at a checkpoint the consumer chose it for, at most once per run.
type Intervention func(ctx context.Context, call *InterventionCall) error

// ErrUnknownOutcome says the operation may or may not have been performed: the run ends as an unknown outcome and the operation is never repeated.
var ErrUnknownOutcome = errors.New("unknown outcome")

// ErrUnsupported says the operation, as it was asked (an API, a version, a route), is not one the application performs: the invocation fails as UNSUPPORTED naming it, and nothing
// is sent in its place.
var ErrUnsupported = errors.New("unsupported")

// ErrFenced says a session of a higher epoch replaced this one: it stops, and does not reconnect.
var ErrFenced = errors.New("fenced by a session of a higher epoch")

// Opened is what the host tells the consumer when it provisioned the cluster: where to connect, the client id prefix its traffic is attributed by
// (`<prefix>.<actor>`), and the topic the experiment's actions address.
type Opened struct {
	BootstrapServers []string
	ClientIDPrefix   string
	Topic            string
	// Actors is the configuration of the actors the plan declares (the group an actor commits for, its transactional identity, the topic it reads): the
	// same inputs an in-process binding is handed, never an expectation.
	Actors []*remotev1.BindingActor
	// ControllerServers is where an exchange that addresses the cluster's controller directly connects (BindingOpen.controller_bootstrap_servers): handed only to a binding that
	// declared it uses the endpoint, for a plan that needs it and a target that presents one; empty otherwise. Never one of BootstrapServers unless nothing sits between the two.
	ControllerServers []string
}

// Group is the consumer group the plan declares for the actor, empty when it declares none or the host sent no configuration.
func (o Opened) Group(actor string) string {
	for _, a := range o.Actors {
		if a.GetId() == actor {
			return a.GetGroup()
		}
	}
	return ""
}

// Cooperative says whether the plan declares the actor a member that rebalances cooperatively.
func (o Opened) Cooperative(actor string) bool {
	for _, a := range o.Actors {
		if a.GetId() == actor {
			return a.GetCooperative()
		}
	}
	return false
}

// TransactionalID is the transactional identity the plan declares for the actor, empty when it declares none or the host sent no configuration.
func (o Opened) TransactionalID(actor string) string {
	for _, a := range o.Actors {
		if a.GetId() == actor {
			return a.GetTransactionalId()
		}
	}
	return ""
}

// TransactionTimeoutMillis is the transaction timeout the plan declares for a transactional producer actor, zero for the client's default.
func (o Opened) TransactionTimeoutMillis(actor string) uint32 {
	for _, a := range o.Actors {
		if a.GetId() == actor {
			return a.GetTransactionTimeoutMillis()
		}
	}
	return 0
}

// MaxInflight is the limit of requests in flight the plan declares for a transactional producer actor, zero for the client's default.
func (o Opened) MaxInflight(actor string) uint32 {
	for _, a := range o.Actors {
		if a.GetId() == actor {
			return a.GetMaxInflight()
		}
	}
	return 0
}

// InputTopic is the topic the plan declares the actor consumes its input from (a transactional group client's), empty when it declares none or the host sent no configuration.
func (o Opened) InputTopic(actor string) string {
	for _, a := range o.Actors {
		if a.GetId() == actor {
			return a.GetInputTopic()
		}
	}
	return ""
}

// Role is the kind of client the plan declares the actor to be (a producer, a member of a consumer group, a directly assigned consumer, an exact-wire
// connection); unspecified when the host sent no configuration of it.
func (o Opened) Role(actor string) remotev1.WorkloadActorRole {
	for _, a := range o.Actors {
		if a.GetId() == actor {
			return a.GetRole()
		}
	}
	return remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_UNSPECIFIED
}

// Call is one invocation: the closed typed action with its inputs, and the reference its receipt answers to.
type Call struct {
	Invocation string
	Ref        *remotev1.ActionRef
	Action     *remotev1.ActorAction
	Delivery   uint32
	Opened     Opened
}

// Product is what the consumer owns beside its operations: opening its clients against the cluster and releasing them.
type Product interface {
	// Open opens the clients; it is idempotent (it closes any it already created under the prefix, then opens again).
	Open(ctx context.Context, opened Opened) error
	// Release closes every client.
	Release(ctx context.Context) error
}

// Binding is the consumer's registration: its operations, by the name of the ActorAction kind, and the product actions it can perform at a pause.
type Binding struct {
	Product       Product
	Operations    map[string]Operation
	Interventions map[string]Intervention
	// ControllerEndpoint is whether the consumer uses the controller endpoint the host hands it for an exchange that addresses the controller directly
	// (BindingDeclaration.controller_endpoint; the run must list the feature binding.controller-endpoint.v1).
	ControllerEndpoint bool
	// after is a seam of the tests: the bound of a wait, as a channel that fires when it has run out. Unset, it is the clock.
	after func(time.Duration) <-chan time.Time
}

// Declaration is what the consumer registers with the host: exactly the operations it can perform, and its own choice for every intervention
// checkpoint the experiment declares. The name and version are its own words.
func (b *Binding) Declaration(name, version string, choices ...*remotev1.InterventionBinding) *remotev1.BindingDeclaration {
	declaration := &remotev1.BindingDeclaration{Interventions: choices, ImplementationName: name, ImplementationVersion: version, ControllerEndpoint: b.ControllerEndpoint}
	for kind := range b.Operations {
		declaration.Operations = append(declaration.Operations, kind)
	}
	return declaration
}

// Run is the run the consumer serves, as CreateBoundRun answered.
type Run struct {
	ID             string
	HostInstanceID string
	Digest         string
}

// NewInstanceID is a random identity for a consumer process.
func NewInstanceID() string {
	raw := make([]byte, 8)
	_, _ = rand.Read(raw)
	return hex.EncodeToString(raw)
}

const (
	bindingFeature = "scenario.binding-session.v1"
	reconnectAfter = 50 * time.Millisecond
)

// Serve serves the run until it is finished or cancelled and the clients are released, reconnecting at a higher epoch when its stream is lost.
// The journal is this process's: a restarted process passes a new one, which cannot attest to what an earlier process did.
func (b *Binding) Serve(ctx context.Context, scenarios remotev1.ScenariosClient, run Run, journal *Journal) (served error) {
	s := &session{binding: b, scenarios: scenarios, run: run, journal: journal, after: b.after}
	s.operations, s.stopOperations = context.WithCancel(context.Background())
	// Every way serving ends (finished, cancelled, refused, fenced, the caller's own cancellation) leaves nothing open: what is in flight is
	// told to stop, waited for within a bound, and the clients are released, once. A release that fails is reported, never swallowed.
	defer func() {
		s.stopOperations()
		// What the stream already reported is not reported twice.
		if err := s.waitWork(); err != nil && !errors.Is(served, errOperationsActive) {
			served = errors.Join(served, err)
		}
		if err := s.release(); err != nil && !errors.Is(served, err) {
			served = errors.Join(served, err)
		}
	}()
	epoch := uint64(1)
	for {
		next, done, err := s.stream(ctx, epoch)
		if done {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		epoch = next
		select {
		case <-time.After(reconnectAfter):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// session is one Serve: the streams it goes through share the journal and the operations in flight, so an operation that finishes after the stream
// it was invoked on was lost reports on the stream that replaced it.
type session struct {
	binding        *Binding
	scenarios      remotev1.ScenariosClient
	run            Run
	journal        *Journal
	operations     context.Context
	stopOperations context.CancelFunc
	work           sync.WaitGroup
	// releasing is the one attempt at releasing the clients: it is made once, and what it came to is kept for every later call.
	releasing sync.Once
	released  error
	// after is the bound of a wait (a seam of the tests); unset it is the clock.
	after func(time.Duration) <-chan time.Time
	mu    sync.Mutex
	// ready says the handshake of the current stream is complete: only then may an application message (a receipt, a failure, an
	// acknowledgement) be written, because the host refuses them before it has heard where this consumer stands. What is not sent is journaled and
	// sent when the stream is ready.
	ready bool
	// handshake is a seam of the tests: it is called at the stages of a reattach.
	handshake func(stage string)
	current   remotev1.Scenarios_OpenBindingSessionClient
	epoch     uint64
	opened    Opened
}

// say writes to the stream that is current, under its epoch; with none it writes nothing, and what matters is in the journal.
func (s *session) say(body any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch body.(type) {
	case *remotev1.BindingClientMessage_Attach, *remotev1.BindingClientMessage_Resume, *remotev1.BindingClientMessage_Pong:
	default:
		if !s.ready {
			return errNotReady
		}
	}
	return s.sendLocked(body)
}

var errNotReady = errors.New("the stream has not completed its handshake")

func (s *session) sendLocked(body any) error {
	if s.current == nil {
		return errors.New("no stream")
	}
	message := &remotev1.BindingClientMessage{Epoch: s.epoch}
	switch b := body.(type) {
	case *remotev1.BindingClientMessage_Attach:
		message.Body = b
	case *remotev1.BindingClientMessage_Resume:
		message.Body = b
	case *remotev1.BindingClientMessage_DeliveryAck:
		message.Body = b
	case *remotev1.BindingClientMessage_Opened:
		message.Body = b
	case *remotev1.BindingClientMessage_Receipt:
		message.Body = b
	case *remotev1.BindingClientMessage_Failure:
		message.Body = b
	case *remotev1.BindingClientMessage_InterventionReceipt:
		message.Body = b
	case *remotev1.BindingClientMessage_Pong:
		message.Body = b
	case *remotev1.BindingClientMessage_Closed:
		message.Body = b
	default:
		return fmt.Errorf("unknown message %T", body)
	}
	return s.current.Send(message)
}

func (s *session) use(stream remotev1.Scenarios_OpenBindingSessionClient, epoch uint64) {
	s.mu.Lock()
	s.current, s.epoch, s.ready = stream, epoch, false
	s.mu.Unlock()
}

// becomeReady completes the handshake: from now application messages are written, and every observation journaled while it was going on is sent.
func (s *session) becomeReady() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ready = true
	for _, pending := range s.journal.undelivered() {
		if s.sendLocked(pending.message()) == nil {
			s.journal.delivered(pending.subject)
		}
	}
}

// report journals what an operation observed at once, and writes it only if the stream is ready: otherwise becomeReady will.
func (s *session) report(subject string, receipt *remotev1.BindingReceipt, intervention *remotev1.InterventionReceipt, failed *remotev1.BindingFailure) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if failed != nil {
		s.journal.fail(subject, failed)
	} else {
		s.journal.complete(subject, receipt, intervention)
	}
	if !s.ready {
		return
	}
	if unsent := s.journal.pendingOf(subject); unsent != nil && s.sendLocked(unsent.message()) == nil {
		s.journal.delivered(subject)
	}
}

func (s *session) bound() <-chan time.Time {
	if s.after != nil {
		return s.after(releaseBound)
	}
	return time.After(releaseBound)
}

var (
	// errOperationsActive says an operation did not stop within its bound: whether it still acts on the product is unknown.
	errOperationsActive = errors.New("an operation did not stop within its bound")
	// errReleaseUnresolved says the release of the clients did not finish within its bound: whether they are released is unknown.
	errReleaseUnresolved = errors.New("releasing the product's clients did not finish within its bound")
)

// waitWork waits, within a bound, for the operations in flight to end after they were told to stop. When one does not, it says so: the
// termination is unresolved, and nothing may claim the session ended cleanly.
func (s *session) waitWork() error {
	done := make(chan struct{})
	go func() { s.work.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-s.bound():
		return errOperationsActive
	}
}

const releaseBound = 10 * time.Second

// release closes the product's clients: one attempt, within a bound, whose result is kept. A second call (the deferred cleanup of Serve after a
// failed or timed-out one) returns that result and never starts another attempt, so two attempts never overlap and a late finish of an attempt
// that outlived its bound never turns an unresolved release into a success. A failed release is not retried: nothing says a second attempt is safe.
func (s *session) release() error {
	s.releasing.Do(func() {
		ctx, stop := context.WithCancel(context.Background())
		defer stop()
		failed := make(chan error, 1)
		go func() { failed <- s.binding.Product.Release(ctx) }()
		select {
		case err := <-failed:
			if err != nil {
				s.released = fmt.Errorf("releasing the product's clients: %w", err)
			}
		case <-s.bound():
			stop() // asks the attempt to give up; it is still not retried
			s.released = errReleaseUnresolved
		}
	})
	return s.released
}

// stream serves one stream of the session. It returns the epoch to reattach at and whether serving is over (and why).
func (s *session) stream(ctx context.Context, epoch uint64) (uint64, bool, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := s.scenarios.OpenBindingSession(ctx)
	if err != nil {
		return epoch + 1, false, nil
	}
	s.use(stream, epoch)
	defer s.use(nil, 0)
	attach := &remotev1.BindingAttach{RunId: s.run.ID, HostInstanceId: s.run.HostInstanceID, RequiredFeatures: []string{bindingFeature},
		DeclarationDigest: s.run.Digest, ConsumerInstanceId: s.journal.instance}
	if err := s.say(&remotev1.BindingClientMessage_Attach{Attach: attach}); err != nil {
		return epoch + 1, false, nil
	}
	for {
		message, err := stream.Recv()
		if err != nil {
			return s.lost(err, epoch)
		}
		switch body := message.GetBody().(type) {
		case *remotev1.BindingHostMessage_Attached:
			if body.Attached.GetRun().GetState() == remotev1.RunState_RUN_STATE_TERMINAL {
				return 0, true, nil // the run is over: nothing is redelivered and there is nothing to do
			}
			attests := s.journal.attached() // only a process that attached before holds the journal of the session before
			s.journal.attach()
			if body.Attached.GetResumeExpected() {
				s.stage("before-resume")
				resume := s.journal.resume(attests)
				s.stage("after-resume")
				if err := s.say(&remotev1.BindingClientMessage_Resume{Resume: resume}); err != nil {
					return epoch + 1, false, nil
				}
			}
			s.becomeReady()
		case *remotev1.BindingHostMessage_Fence:
			if !s.journal.attached() {
				return body.Fence.GetCurrentEpoch() + 1, false, nil // a fresh process taking over a session that had one
			}
			return 0, true, ErrFenced
		case *remotev1.BindingHostMessage_Open:
			s.open(body.Open)
		case *remotev1.BindingHostMessage_Invoke:
			s.invoke(body.Invoke)
		case *remotev1.BindingHostMessage_Intervene:
			s.intervene(body.Intervene)
		case *remotev1.BindingHostMessage_Ping:
			_ = s.say(&remotev1.BindingClientMessage_Pong{Pong: &remotev1.BindingPong{Nonce: body.Ping.GetNonce()}})
		case *remotev1.BindingHostMessage_Cancel:
			s.stopOperations() // what is in flight is aborted, and the clients are released
			return s.closed(stream, s.waitWork())
		case *remotev1.BindingHostMessage_Finish:
			return s.closed(stream, s.waitWork())
		}
	}
}

// lost says what a failed stream means: a refusal that cannot be recovered ends serving, anything else is a stream to reattach.
func (s *session) stage(name string) {
	if s.handshake != nil {
		s.handshake(name)
	}
}

func (s *session) lost(err error, epoch uint64) (uint64, bool, error) {
	if status.Code(err) == codes.AlreadyExists {
		return epoch + 1, false, nil // a session of this epoch is live: take over at a higher one
	}
	if code := status.Code(err); code == codes.NotFound || code == codes.InvalidArgument || code == codes.Unauthenticated || code == codes.Unimplemented {
		return 0, true, fmt.Errorf("the host refused the session: %w", err)
	}
	if kind := errorKind(err); kind == remotev1.ErrorKind_ERROR_KIND_HOST_RESTARTED || kind == remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED || kind == remotev1.ErrorKind_ERROR_KIND_UNRESOLVED_CONFLICT {
		return 0, true, fmt.Errorf("the host refused the session: %w", err)
	}
	return epoch + 1, false, nil // the stream was lost: reattach, and say where this consumer stands
}

// closed tells the host the clients are released and waits for it to end the stream, so what was said is not cut off.
func (s *session) closed(stream remotev1.Scenarios_OpenBindingSessionClient, stopped error) (uint64, bool, error) {
	// Closed says the operations ended and the clients are released, so it is sent only when both are resolved; otherwise the failure is, and the
	// host ends the run as an infrastructure error. The release is still attempted (once) when an operation is unresolved, so the clients are not left open.
	err := s.release()
	if stopped != nil {
		err = errors.Join(stopped, err)
	}
	if err != nil {
		_ = s.say(failure("", remotev1.BindingFailureKind_BINDING_FAILURE_KIND_INTERNAL, err.Error()))
		_ = stream.CloseSend()
		return 0, true, err
	}
	_ = s.say(&remotev1.BindingClientMessage_Closed{Closed: &remotev1.BindingClosed{}})
	_ = stream.CloseSend()
	for {
		if _, err := stream.Recv(); err != nil {
			if err == io.EOF || status.Code(err) != codes.OK {
				return 0, true, nil
			}
		}
	}
}

// open opens the clients against the cluster the host provisioned. It is idempotent: a repeated Open opens them again.
func (s *session) open(o *remotev1.BindingOpen) {
	s.opened = Opened{BootstrapServers: o.GetBootstrapServers(), ClientIDPrefix: o.GetClientIdPrefix(), Topic: o.GetTopic(), Actors: o.GetActors(), ControllerServers: o.GetControllerBootstrapServers()}
	s.journal.receive(o.GetOpenId(), o.GetDelivery())
	_ = s.say(&remotev1.BindingClientMessage_DeliveryAck{DeliveryAck: &remotev1.BindingDeliveryAck{SubjectId: o.GetOpenId(), Delivery: o.GetDelivery()}})
	if err := s.binding.Product.Open(s.operations, s.opened); err != nil {
		_ = s.say(failure(o.GetOpenId(), remotev1.BindingFailureKind_BINDING_FAILURE_KIND_INTERNAL, err.Error()))
		return
	}
	s.journal.openDone(o.GetOpenId())
	_ = s.say(&remotev1.BindingClientMessage_Opened{Opened: &remotev1.BindingOpened{OpenId: o.GetOpenId()}})
}

// invoke performs one operation: journal, acknowledge, act, report. A repeated delivery is never acted on again: it is answered from the journal.
func (s *session) invoke(in *remotev1.BindingInvoke) {
	id := in.GetInvocationId()
	switch s.journal.state(id) {
	case stateCompleted:
		_ = s.say(&remotev1.BindingClientMessage_Receipt{Receipt: s.journal.receiptOf(id)})
		return
	case stateStarted:
		return // it is running: its receipt follows
	}
	s.journal.receive(id, in.GetDelivery())
	_ = s.say(&remotev1.BindingClientMessage_DeliveryAck{DeliveryAck: &remotev1.BindingDeliveryAck{SubjectId: id, Delivery: in.GetDelivery()}})
	kind := actionKind(in.GetRequest())
	operation, ok := s.binding.Operations[kind]
	if !ok {
		_ = s.say(failure(id, remotev1.BindingFailureKind_BINDING_FAILURE_KIND_UNSUPPORTED, "no operation '"+kind+"' is registered"))
		return
	}
	s.journal.start(id)
	call := &Call{Invocation: id, Ref: in.GetAction(), Action: in.GetRequest(), Delivery: in.GetDelivery(), Opened: s.opened}
	s.work.Add(1)
	go func() {
		defer s.work.Done()
		report, err := operation(s.operations, call)
		if err != nil {
			kind := remotev1.BindingFailureKind_BINDING_FAILURE_KIND_INTERNAL
			if errors.Is(err, ErrUnknownOutcome) {
				kind = remotev1.BindingFailureKind_BINDING_FAILURE_KIND_UNKNOWN_OUTCOME
			}
			if errors.Is(err, ErrUnsupported) {
				kind = remotev1.BindingFailureKind_BINDING_FAILURE_KIND_UNSUPPORTED
			}
			s.report(id, nil, nil, failure(id, kind, err.Error()).Failure)
			return
		}
		receipt := &remotev1.BindingReceipt{InvocationId: id}
		if report == nil {
			receipt.Body = &remotev1.BindingReceipt_Done{Done: &remotev1.BindingDone{}}
		} else {
			receipt.Body = &remotev1.BindingReceipt_Report{Report: report}
		}
		s.report(id, receipt, nil, nil)
	}()
}

// intervene performs the product action bound to a checkpoint, at most once, and answers with the choice it performed.
func (s *session) intervene(in *remotev1.BindingIntervene) {
	id := in.GetInterventionId()
	switch s.journal.state(id) {
	case stateCompleted:
		_ = s.say(&remotev1.BindingClientMessage_InterventionReceipt{InterventionReceipt: s.journal.interventionOf(id)})
		return
	case stateStarted:
		return
	}
	s.journal.receive(id, in.GetDelivery())
	_ = s.say(&remotev1.BindingClientMessage_DeliveryAck{DeliveryAck: &remotev1.BindingDeliveryAck{SubjectId: id, Delivery: in.GetDelivery()}})
	action, ok := s.binding.Interventions[in.GetChoice().GetActionId()]
	if !ok {
		_ = s.say(failure(id, remotev1.BindingFailureKind_BINDING_FAILURE_KIND_UNSUPPORTED, "no product action '"+in.GetChoice().GetActionId()+"' is registered"))
		return
	}
	s.journal.start(id)
	s.work.Add(1)
	go func() {
		defer s.work.Done()
		if err := action(s.operations, &InterventionCall{RunID: in.GetRunId(), Checkpoint: in.GetChoice().GetCheckpoint(), Opened: s.opened}); err != nil {
			s.report(id, nil, nil, failure(id, remotev1.BindingFailureKind_BINDING_FAILURE_KIND_INTERNAL, err.Error()).Failure)
			return
		}
		s.report(id, nil, &remotev1.InterventionReceipt{Binding: in.GetChoice()}, nil)
	}()
}

func failure(id string, kind remotev1.BindingFailureKind, detail string) *remotev1.BindingClientMessage_Failure {
	return &remotev1.BindingClientMessage_Failure{Failure: &remotev1.BindingFailure{InvocationId: id, Kind: kind, Detail: detail}}
}

// actionKind is the name of the ActorAction kind field of an invocation: what the consumer registered the operation under.
func actionKind(action *remotev1.ActorAction) string {
	if action == nil {
		return ""
	}
	message := action.ProtoReflect()
	if oneof := message.Descriptor().Oneofs().ByName("kind"); oneof != nil {
		if set := message.WhichOneof(oneof); set != nil {
			return string(set.Name())
		}
	}
	return ""
}

func errorKind(err error) remotev1.ErrorKind {
	for _, detail := range status.Convert(err).Details() {
		if d, ok := detail.(*remotev1.ErrorDetail); ok {
			return d.GetKind()
		}
	}
	return remotev1.ErrorKind_ERROR_KIND_UNSPECIFIED
}
