// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Package session is one KESTREL session on the kfake backend: a cluster, a recorder, and the
// rules armed on them. It turns a rule into the three things the request engine needs (a
// selector, an occurrence and an action) and executes the action atomically with the request, at
// the phase the rule names, inside kfake's request loop (ADR-0003, ADR-0005).
//
// A rule is honored or refused when it is armed, against the capabilities the backend advertises,
// never ignored later: an unsupported rule is a *MissingError, not a rule that quietly does nothing.
package session

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/capability"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/cluster"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/hold"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/observe"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/recorder"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/requestmatch"
)

// MissingError says which advertised-capability ids an operation needs and the backend lacks.
type MissingError struct {
	IDs    []string
	Reason string
}

func (e *MissingError) Error() string { return fmt.Sprintf("%s: missing %v", e.Reason, e.IDs) }

// ActionKind is what a rule does when its occurrence is reached.
type ActionKind int

const (
	ActionObserve ActionKind = iota + 1
	ActionReturnError
	ActionDisconnect
	// ActionReset closes the connection with a TCP reset instead of an orderly close (D2-03).
	ActionReset
	ActionApplyMutation
	// ActionPatchResponse changes what the genuine response of the request reports, at before-send only (ADR-0015 amendment,
	// "typed response patches"); the cluster is never touched.
	ActionPatchResponse
	// ActionReturnPartitionError fails the selected partitions of the request with ErrorCode and lets the others execute
	// normally (before apply only; ADR-0015 amendment, scoped errors).
	ActionReturnPartitionError
	// ActionHoldRequest delays the request before it is applied until it is released or its connection is lost
	// (ADR-0015 section 3a). Only at before-apply.
	ActionHoldRequest
	// ActionWithholdResponse retains the genuine response, after the request was processed, until it is released or
	// its connection is lost. Only at before-send.
	ActionWithholdResponse
)

// MoveSpec is a leader move: where partition of topic is led afterwards.
type MoveSpec struct {
	Topic     string
	Partition int32
	Node      int32
}

// CoordinatorMove is a targeted coordinator move: Key is the group, or the transactional id when Transaction is set (the two are
// separate namespaces), To the destination broker or a negative number for the next broker after the current coordinator.
type CoordinatorMove struct {
	Key         string
	To          int32
	Transaction bool
}

// Rule is a fault rule in backend vocabulary.
type Rule struct {
	ID        string
	API       int16
	Topic     string // "" for any
	Partition *int32 // nil for any
	Group     string // "" for any; only requests that carry a consumer group id
	Broker    *int32 // nil for any; only requests the broker with this id received
	// IncludePending: the rule also acts on a request already pending (a parked Fetch) when it was armed, when that completes.
	IncludePending bool
	Nth            int
	// Times is how many matching requests the rule fires for from the Nth on: 0 and 1 once, N > 1 the next N, negative every one.
	Times     int
	Scope     requestmatch.Scope
	Phase     string // "before-apply", "after-apply-before-response", "before-send"
	Action    ActionKind
	ErrorCode int16 // ActionReturnError
	// MutationKind is the kind of the mutation an ActionApplyMutation applies (the Java side's ClusterMutation.kind()), and
	// Move its parameters when it is a leader move, the one kind the backend can trigger.
	MutationKind string
	Move         *MoveSpec
	// Coordinator is the parameters of the coordinator move a trigger of kind move-group-coordinator or
	// move-transaction-coordinator applies.
	Coordinator *CoordinatorMove
	// Patches are the operations of an ActionPatchResponse.
	Patches []cluster.PatchOp
	// HoldAnswers, for an ActionHoldRequest, makes the release of the hold answer the request with ErrorCode, never processing it: the
	// answer is decided from the request alone (ADR-0015 amendment, "a held request answered with an error").
	HoldAnswers bool
	// ReleaseAfter, if not zero, is the bound after which a hold or a withheld response is released by itself
	// (ActionHoldRequest, ActionWithholdResponse; D2-09, D2-10).
	ReleaseAfter time.Duration
	// RetainOnPeerClose, for an ActionWithholdResponse, is the retention bound of a response retained across the peer's close (ADR-0015
	// amendment): a close of the peer does not resolve the hold, and the response is dropped if nothing resolved it within the bound. 0 is
	// no retention.
	RetainOnPeerClose time.Duration
	// ReplaceWith, for an ActionWithholdResponse, names the snapshot the withheld response is replaced by when it is released: a
	// request held in flight that is then answered with what the cluster said earlier (a snapshot acquired or captured before).
	ReplaceWith string
}

// Required is the capability ids a rule needs: exactly the Java side's FaultCapabilities.required.
func (r Rule) Required() ([]string, error) {
	ids := []string{capability.FaultArming}
	if r.Times < 0 {
		ids = append(ids, capability.LifetimePersistent)
	} else if r.Times > 1 {
		ids = append(ids, capability.LifetimeCounted)
	}
	if r.Group != "" {
		ids = append(ids, capability.MatchID(r.API, capability.MatchGroup))
	}
	if r.Broker != nil {
		ids = append(ids, capability.MatchID(r.API, capability.MatchBroker))
	}
	if r.IncludePending {
		ids = append(ids, capability.MatchID(r.API, capability.MatchPending))
	}
	if r.Topic != "" && capability.NamesTopics(r.API) {
		ids = append(ids, capability.MatchID(r.API, capability.MatchTopic))
	}
	switch r.Action {
	case ActionObserve:
		ids = append(ids, capability.ObserveID(r.API))
	case ActionReturnError:
		ids = append(ids, capability.ErrorID(r.Phase, r.API, r.ErrorCode))
	case ActionReturnPartitionError:
		ids = append(ids, capability.PartialErrorID(r.Phase, r.API, r.ErrorCode))
	case ActionPatchResponse:
		for _, op := range r.Patches {
			ids = append(ids, capability.PatchID(r.Phase, r.API, string(op.Kind)))
			if op.Kind == cluster.PatchTruncate && op.KeepBytes > 0 {
				ids = append(ids, capability.PatchID(r.Phase, r.API, "truncate.keep-bytes"))
			}
		}
	case ActionDisconnect:
		ids = append(ids, capability.DisconnectID(r.Phase, r.API))
	case ActionReset:
		ids = append(ids, capability.ResetID(r.Phase, r.API))
	case ActionApplyMutation:
		ids = append(ids, capability.MutationID(r.Phase, r.API, r.MutationKind))
	case ActionHoldRequest:
		// A hold exists only at before-apply and a withheld response only at before-send: another phase is not
		// moved to the neighbour, it is not a rule (Arm refuses it).
		if r.ReleaseAfter > 0 {
			ids = append(ids, capability.HoldBoundID(r.API))
		} else {
			ids = append(ids, capability.HoldID(r.API))
		}
		if r.HoldAnswers {
			ids = append(ids, capability.HoldAnswerErrorID(r.API), capability.ErrorID(r.Phase, r.API, r.ErrorCode))
		}
	case ActionWithholdResponse:
		if r.ReleaseAfter > 0 {
			ids = append(ids, capability.WithholdBoundID(r.API))
		} else {
			ids = append(ids, capability.WithholdID(r.API))
		}
		if r.RetainOnPeerClose > 0 {
			ids = append(ids, capability.SurvivePeerCloseID(r.API))
		}
		if r.ReplaceWith != "" {
			ids = append(ids, capability.PatchID(r.Phase, r.API, "replay-response"))
		}
	default:
		return nil, fmt.Errorf("unknown action %d", r.Action)
	}
	return ids, nil
}

// Session is a cluster with its recorder and armed rules.
type Session struct {
	id        string
	cl        *cluster.Cluster
	rec       *recorder.Recorder
	obs       *observe.Observer
	effective map[int32][]cluster.APIRange

	done chan struct{} // closed by Close

	holds *hold.Registry // the requests held and the responses withheld, resolved once each

	// retaining are the rules armed to retain a response across a peer close that have not yet retained one and were not disarmed: with
	// the responses retained they are what the per-session limit counts, so arming past it is refused. Guarded by mu.
	retaining map[string]struct{}

	armMu   sync.Mutex // serialises the arming of rules, so a rule id is armed once across both kinds
	mu      sync.Mutex
	pending *pendingFault // set by a match and consumed by the executor in the same request-loop turn
	// companion is the one rule whose response patch composes with pending's typed error answer on the same request (see composes).
	companion *pendingFault
	closed    bool
}

type pendingFault struct {
	rule    string
	request string
	phase   string
	action  ActionKind
	code    int16
	after   time.Duration    // the release bound of a timed hold, 0 for none
	retain  time.Duration    // the retention bound of a response retained across a peer close, 0 for none
	move    *MoveSpec        // the leader move an ActionApplyMutation applies
	coord   *CoordinatorMove // the coordinator move an ActionApplyMutation applies
	patches []cluster.PatchOp
	// replaceWith is the snapshot a withheld response is replaced by once released; appliedSeq is the sequence of the FaultApplied the
	// withholding recorded, which is also the cause of the response that is then written.
	replaceWith string
	appliedSeq  uint64
	topic       string // what an ActionReturnPartitionError selects: the topic ("" for any) and the partition (-1 for any)
	part        int32
	answer      bool   // an ActionHoldRequest that answers with code when it is released, never processing the request
	group       string // what an ActionReturnPartitionError selects in a batched request of consumer groups: the group
	matched     uint64 // sequence of the RuleMatched event
	gen         uint64 // the arming of the rule that matched (a hold belongs to it)
}

// New starts a session on a fresh cluster. retention is the recorder's event capacity (0 for the default).
//
// The session asks its own brokers what API versions they present before anything observes them,
// so that probe is part of provisioning and never appears in the session's events: the stream holds
// what the system under test did, not what the backend did to check itself.
func New(ctx context.Context, id string, spec cluster.Spec, retention int) (*Session, error) {
	cl, err := cluster.Start(spec)
	if err != nil {
		return nil, err
	}
	effective, err := cl.Compatibility(ctx)
	if err != nil {
		cl.Close()
		return nil, err
	}
	var opts []recorder.Option
	if retention > 0 {
		opts = append(opts, recorder.WithCapacity(retention))
	}
	rec := recorder.New(opts...)
	s := &Session{id: id, cl: cl, rec: rec, effective: effective, done: make(chan struct{})}
	s.obs = observe.New(cl.Engine(), rec)
	s.holds = hold.NewRegistry(s.holdResolved)
	// Attached after the probe above, so the backend own connections are never reported.
	cl.Transport().Observe(transportObserver{s.obs})
	// The executor for Produce, registered after the engine's controls so it runs after the request
	// was counted and its matches were reported.
	cl.Execute(capability.ProduceAPI, s.decide)
	cl.Execute(capability.OffsetCommitAPI, s.decide)
	cl.Execute(capability.FindCoordinatorAPI, s.decide)
	cl.Execute(capability.OffsetFetchAPI, s.decide)
	cl.Execute(capability.ListOffsetsAPI, s.decide)
	cl.Execute(capability.HeartbeatAPI, s.decide)
	cl.Execute(capability.JoinGroupAPI, s.decide)
	cl.Execute(capability.InitProducerIdAPI, s.decide)
	cl.Execute(capability.AddPartitionsToTxnAPI, s.decide)
	cl.Execute(capability.AddOffsetsToTxnAPI, s.decide)
	cl.Execute(capability.EndTxnAPI, s.decide)
	cl.Execute(capability.TxnOffsetCommitAPI, s.decide)
	cl.Execute(capability.FetchAPI, s.decide)
	cl.Execute(capability.SyncGroupAPI, s.decide)
	cl.Execute(capability.ApiVersionsAPI, s.decide)
	cl.Execute(capability.MetadataAPI, s.decide)
	cl.Execute(capability.DescribeClusterAPI, s.decide)
	cl.Execute(capability.CreateTopicsAPI, s.decide)
	cl.Execute(capability.DeleteTopicsAPI, s.decide)
	cl.Execute(capability.CreatePartitionsAPI, s.decide)
	cl.Execute(capability.PushTelemetryAPI, s.decide)
	// A controller request a broker that is not the controller delegates, when delegation is on (delegation.go).
	cl.InstallControllerDelegation(s.obs.CurrentRequestID, func(d cluster.DelegationReport) {
		s.obs.RecordControllerRequestDelegated(d.Request, d.API, d.From, d.To)
	})
	return s, nil
}

// ID is the session id the client chose.
func (s *Session) ID() string { return s.id }

// Addrs are the bootstrap addresses of the session's brokers.
func (s *Session) Addrs() []string { return s.cl.Addrs() }

// Effective is what each broker presented when the session started (ADR-0007).
func (s *Session) Effective() map[int32][]cluster.APIRange { return s.effective }

// Recorder is the session's event recorder.
func (s *Session) Recorder() *recorder.Recorder { return s.rec }

// AwaitRecorded waits until every response write that had begun when it was called has been recorded, until ctx is done or for at most
// limit, and returns how many of those were still being recorded then. It covers a finite boundary, not global quiescence: later
// writes are not waited for. See Transport.AwaitRecorded.
func (s *Session) AwaitRecorded(ctx context.Context, limit time.Duration) int {
	return s.cl.Transport().AwaitRecorded(ctx, limit)
}

// Arm installs r and returns the sequence of its RuleArmed event. It returns only after the rule is
// active: a request that arrives afterwards is counted against it.
func (s *Session) Arm(r Rule) (uint64, error) {
	s.armMu.Lock()
	defer s.armMu.Unlock()
	if s.cl.Transport().HasRefuse(r.ID) {
		return 0, fmt.Errorf("rule %q: %w", r.ID, requestmatch.ErrDuplicateRule)
	}
	switch {
	case r.Action == ActionHoldRequest && r.Phase != capability.PhaseBeforeApply:
		return 0, fmt.Errorf("%w: a request is held before it is applied, not at %s", requestmatch.ErrInvalidRule, r.Phase)
	case r.Action == ActionPatchResponse && r.Phase != capability.PhaseBeforeSend:
		return 0, fmt.Errorf("%w: a response is patched before it is sent, not at %s", requestmatch.ErrInvalidRule, r.Phase)
	case r.Action == ActionPatchResponse && len(r.Patches) == 0:
		return 0, fmt.Errorf("%w: a patch names no operation", requestmatch.ErrInvalidRule)
	case r.Action == ActionPatchResponse && len(r.Patches) > 1 && (cluster.HasCorruption(r.Patches) || cluster.HasSnapshotOp(r.Patches)):
		return 0, fmt.Errorf("%w: a frame corruption, a capture or a replay is the only patch of its rule", requestmatch.ErrInvalidRule)
	case r.IncludePending && !(r.Action == ActionReturnError && r.Phase == capability.PhaseBeforeApply) && r.Action != ActionObserve:
		return 0, fmt.Errorf("%w: a rule that also acts on a pending request answers it with an error before it is applied, or observes it: nothing else is proven for a request that was already being handled", requestmatch.ErrInvalidRule)
	case r.HoldAnswers && r.Action != ActionHoldRequest:
		return 0, fmt.Errorf("%w: only a held request is answered with an error when it is released", requestmatch.ErrInvalidRule)
	case r.Action == ActionWithholdResponse && r.Phase != capability.PhaseBeforeSend:
		return 0, fmt.Errorf("%w: a response is withheld before it is sent, not at %s", requestmatch.ErrInvalidRule, r.Phase)
	case r.RetainOnPeerClose != 0 && r.Action != ActionWithholdResponse:
		return 0, fmt.Errorf("%w: only a withheld response is retained across the peer's close", requestmatch.ErrInvalidRule)
	case r.RetainOnPeerClose < 0 || r.RetainOnPeerClose > MaxRetentionBound || (r.RetainOnPeerClose > 0 && r.RetainOnPeerClose < time.Millisecond):
		return 0, fmt.Errorf("%w: a retention bound is 1 to %d ms: %s", requestmatch.ErrInvalidRule, MaxRetentionBound.Milliseconds(), r.RetainOnPeerClose)
	case r.RetainOnPeerClose > 0 && (r.ReleaseAfter > 0 || r.ReplaceWith != ""):
		return 0, fmt.Errorf("%w: a response retained across the peer's close is released on signal: it has no release bound and no replacement", requestmatch.ErrInvalidRule)
	}
	if r.Times != 0 && r.Times != 1 {
		switch r.Action {
		case ActionHoldRequest, ActionWithholdResponse, ActionApplyMutation:
			// A hold resolves once per hold and a trigger claims once: their contracts assume one firing, so a rule that
			// holds or triggers is never repeated.
			return 0, fmt.Errorf("%w: a hold or a mutation trigger fires once, not %d times", requestmatch.ErrInvalidRule, r.Times)
		}
	}
	required, err := r.Required()
	if err != nil {
		return 0, err
	}
	if missing := capability.Missing(required); len(missing) > 0 {
		return 0, &MissingError{IDs: missing, Reason: "rule " + r.ID + " cannot be honored by this backend"}
	}
	if !s.cl.Serves(r.API) {
		var cells []string
		for _, id := range required {
			if strings.Contains(id, fmt.Sprintf(".api-%d", r.API)) {
				cells = append(cells, id)
			}
		}
		return 0, &MissingError{IDs: cells, Reason: fmt.Sprintf("rule %s is on API %d, which the Kafka release of this cluster does not serve, so it could never match", r.ID, r.API)}
	}
	rule := requestmatch.Rule{
		ID:       r.ID,
		Selector: requestmatch.Selector{API: r.API, Topic: r.Topic, Partition: r.Partition, Group: r.Group, Broker: r.Broker, IncludePending: r.IncludePending},
		Nth:      r.Nth,
		Times:    r.Times,
		Scope:    r.Scope,
	}
	if r.RetainOnPeerClose > 0 {
		// The limit counts what is retained and what armed rules may still retain: arming past it is refused, naming it.
		s.mu.Lock()
		outstanding := s.holds.RetainedOutstanding() + len(s.retaining)
		if _, again := s.retaining[r.ID]; outstanding >= hold.MaxRetained && !again {
			s.mu.Unlock()
			return 0, fmt.Errorf("%w: at most %d responses are retained per session", hold.ErrRetentionLimit, hold.MaxRetained)
		}
		if s.retaining == nil {
			s.retaining = map[string]struct{}{}
		}
		s.retaining[r.ID] = struct{}{}
		s.mu.Unlock()
	}
	// Each arming is a distinct generation: the holds it makes are released only through it (ADR-0015 3a).
	gen := s.holds.NextGeneration(r.ID)
	cursor, err := s.obs.ArmWithAction(rule, gen, func(m requestmatch.Match, matched uint64) { s.matched(r, gen, m, matched) })
	if err != nil {
		s.retainFired(r.ID)
		return 0, err
	}
	s.holds.Armed(r.ID, gen)
	return cursor, nil
}

// ConnectionRule is a rule that acts on the next accepted connections, not on a request (ADR-0015 amendment, D2-01).
type ConnectionRule struct {
	ID     string
	Count  int    // the next Count connections accepted after the arming
	Broker *int32 // a broker-scoped rule needs fault.connection.match.broker
	// IncludeOpen also acts on the connections the selected broker (every broker when Broker is nil) already has open; only for a stall that
	// stops reading from the start. Needs fault.connection.match.open.
	IncludeOpen bool
	// Stall, when set, makes the rule a stall instead of a refusal (D2-04, D2-06 to D2-08).
	Stall *StallShape
	// Pace, when set, makes the rule a shaping of the broker's output (fragments or a throttle) instead of a refusal.
	Pace *PaceShape
}

// StallShape is where a stall stops bytes, and for how long. A nil boundary leaves that direction alone. The action
// (and so the capability) is derived from the shape: input only at 0 is stop-reading, input only after n is a
// stall of input, output only is a stall of output, both is a blackhole.
type StallShape struct {
	InputAfter  *uint64
	OutputAfter *uint64
	BoundMillis uint32
}

// PaceShape shapes the broker's output: ChunkBytes with GapMillis between pieces, or BytesPerSecond; exactly one of the two.
type PaceShape struct {
	ChunkBytes     *uint32
	GapMillis      *uint32
	BytesPerSecond *uint64
	BoundMillis    uint32
}

func (p *PaceShape) capabilityID() (string, error) {
	switch {
	case p.BytesPerSecond != nil && (p.ChunkBytes != nil || p.GapMillis != nil):
		return "", fmt.Errorf("%w: a pace is fragments or a throttle, not both", requestmatch.ErrInvalidRule)
	case p.BytesPerSecond != nil:
		if *p.BytesPerSecond < 1 || *p.BytesPerSecond > 1_000_000_000 {
			return "", fmt.Errorf("%w: a throttle is 1 to 1000000000 bytes per second: %d", requestmatch.ErrInvalidRule, *p.BytesPerSecond)
		}
		return capability.ThrottleOutputConnection, nil
	case p.ChunkBytes != nil && p.GapMillis != nil:
		if *p.ChunkBytes < 1 || *p.ChunkBytes > 1<<20 || *p.GapMillis < 1 || *p.GapMillis > 5000 {
			return "", fmt.Errorf("%w: a fragment is 1 to 1048576 bytes and the gap 1 to 5000 ms", requestmatch.ErrInvalidRule)
		}
		return capability.FragmentOutputConnection, nil
	}
	return "", fmt.Errorf("%w: a pace states fragments (chunk and gap) or a throttle (bytes per second)", requestmatch.ErrInvalidRule)
}

// MaxStallBoundMillis is the longest release bound of a stall: a stall that is never released is a leak, so it is
// always bounded, and the close of the session releases it earlier.
const MaxStallBoundMillis = 60000

func (sh *StallShape) capabilityID() (string, error) {
	switch {
	case sh.InputAfter == nil && sh.OutputAfter == nil:
		return "", fmt.Errorf("%w: a stall names no boundary", requestmatch.ErrInvalidRule)
	case sh.InputAfter != nil && sh.OutputAfter != nil:
		return capability.BlackholeConnection, nil
	case sh.InputAfter != nil && *sh.InputAfter == 0:
		return capability.StopReadingConnection, nil
	case sh.InputAfter != nil:
		return capability.StallInputConnection, nil
	}
	return capability.StallOutputConnection, nil
}

// ArmConnection installs a connection rule that refuses the next r.Count accepted connections and returns the
// sequence of its RuleArmed event, which is the cause of every refusal. A rule id is armed once across request
// rules and connection rules.
func (s *Session) ArmConnection(r ConnectionRule) (uint64, error) {
	action := capability.RefuseConnection
	if r.Pace != nil {
		id, err := r.Pace.capabilityID()
		if err != nil {
			return 0, err
		}
		if r.Pace.BoundMillis < 1 || r.Pace.BoundMillis > MaxStallBoundMillis {
			return 0, fmt.Errorf("%w: a pace is released after 1 to %d ms: %d", requestmatch.ErrInvalidRule, MaxStallBoundMillis, r.Pace.BoundMillis)
		}
		action = id
	} else if r.Stall != nil {
		id, err := r.Stall.capabilityID()
		if err != nil {
			return 0, err
		}
		if r.Stall.BoundMillis < 1 || r.Stall.BoundMillis > MaxStallBoundMillis {
			return 0, fmt.Errorf("%w: a stall is released after 1 to %d ms: %d", requestmatch.ErrInvalidRule, MaxStallBoundMillis, r.Stall.BoundMillis)
		}
		action = id
	}
	required := []string{capability.FaultArming, action}
	if r.Broker != nil {
		required = append(required, capability.ConnectionMatchBroker)
	}
	if r.IncludeOpen {
		if r.Stall == nil || r.Stall.InputAfter == nil || *r.Stall.InputAfter != 0 || r.Stall.OutputAfter != nil {
			return 0, fmt.Errorf("%w: include_open is for a stall that stops reading from the start (an input boundary of 0 and no output boundary): a boundary counted from accept has no meaning for a connection that is already open", requestmatch.ErrInvalidRule)
		}
		required = append(required, capability.ConnectionMatchOpen)
	}
	if missing := capability.Missing(required); len(missing) > 0 {
		return 0, &MissingError{IDs: missing, Reason: "connection rule " + r.ID + " cannot be honored by this backend"}
	}
	switch {
	case r.ID == "":
		return 0, fmt.Errorf("%w: rule needs an id", requestmatch.ErrInvalidRule)
	case len(r.ID) > requestmatch.MaxRuleIDBytes:
		return 0, fmt.Errorf("%w: rule id is %d bytes, over the %d byte limit", requestmatch.ErrInvalidRule, len(r.ID), requestmatch.MaxRuleIDBytes)
	case r.Count < 1 || r.Count > 1000:
		return 0, fmt.Errorf("%w: a connection rule acts on 1 to 1000 connections: %d", requestmatch.ErrInvalidRule, r.Count)
	}
	s.armMu.Lock()
	defer s.armMu.Unlock()
	tr := s.cl.Transport()
	port := ""
	if r.Broker != nil {
		p, err := s.cl.PortOf(*r.Broker)
		if err != nil {
			return 0, err
		}
		port = p
	}
	if tr.HasRefuse(r.ID) || s.obs.IsArmed(r.ID) {
		return 0, fmt.Errorf("rule %q: %w", r.ID, requestmatch.ErrDuplicateRule)
	}
	// RuleArmed is recorded before the rule is active, so it exists before the first refusal it causes.
	cursor, err := s.obs.RecordRuleArmed(r.ID, 0)
	if err != nil {
		return 0, err
	}
	if r.Pace != nil {
		spec := cluster.StallSpec{InputAfter: -1, OutputAfter: -1, Bound: time.Duration(r.Pace.BoundMillis) * time.Millisecond}
		if r.Pace.BytesPerSecond != nil {
			spec.BytesPerSecond = int64(*r.Pace.BytesPerSecond)
		} else {
			spec.Chunk = int(*r.Pace.ChunkBytes)
			spec.Gap = time.Duration(*r.Pace.GapMillis) * time.Millisecond
		}
		tr.ArmStallOn(r.ID, r.Count, cursor, spec, port, false)
		return cursor, nil
	}
	if r.Stall != nil {
		spec := cluster.StallSpec{InputAfter: -1, OutputAfter: -1, Bound: time.Duration(r.Stall.BoundMillis) * time.Millisecond}
		if r.Stall.InputAfter != nil {
			spec.InputAfter = int64(*r.Stall.InputAfter)
		}
		if r.Stall.OutputAfter != nil {
			spec.OutputAfter = int64(*r.Stall.OutputAfter)
		}
		tr.ArmStallOn(r.ID, r.Count, cursor, spec, port, r.IncludeOpen)
		return cursor, nil
	}
	tr.ArmRefuseOn(r.ID, r.Count, cursor, port)
	return cursor, nil
}

// ErrNoSuchRule is returned by Disarm for a rule that is not armed (never armed, or already disarmed).
var ErrNoSuchRule = errors.New("no such rule is armed")

// Disarm stops a rule from counting or matching. A rule that is not armed is ErrNoSuchRule, never a silent
// success.
func (s *Session) Disarm(id string) error {
	if s.cl.Transport().DisarmRefuse(id) {
		return nil
	}
	if !s.obs.Disarm(id) {
		return fmt.Errorf("rule %q: %w", id, ErrNoSuchRule)
	}
	s.retainFired(id)
	return nil
}

// retainFired takes a rule out of the count of the rules that may still retain a response: it retained one, or was disarmed.
func (s *Session) retainFired(rule string) {
	s.mu.Lock()
	delete(s.retaining, rule)
	s.mu.Unlock()
}

// MaxRetentionBound is the longest a response is retained across a peer close: as long as the longest stall (S4b), and never
// for the whole session.
const MaxRetentionBound = MaxStallBoundMillis * time.Millisecond

// matched runs in the request loop when a rule's occurrence is reached. An observing rule is done:
// its RuleMatched is the whole effect. A faulting rule hands its action to the executor, which runs
// next for the same request. Only one fault is applied to a request: a second matching rule is
// recorded as matched (visible in the stream) and applies nothing.
func (s *Session) matched(r Rule, gen uint64, m requestmatch.Match, matched uint64) {
	if r.Action == ActionObserve {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	p := &pendingFault{rule: r.ID, request: m.Request.ID, phase: r.Phase, action: r.Action, code: r.ErrorCode, after: r.ReleaseAfter, retain: r.RetainOnPeerClose, matched: matched, gen: gen, move: r.Move, coord: r.Coordinator, patches: r.Patches, replaceWith: r.ReplaceWith, topic: r.Topic, part: partitionOrAny(r.Partition), group: r.Group, answer: r.HoldAnswers}
	switch {
	case s.pending == nil:
		s.pending = p
	case s.companion == nil && composes(s.pending, p):
		s.companion = p
	}
}

// composes reports whether two rules matched by one request both act: a typed error answered before the request is applied and a response
// patch at before-send. The patch changes what the answer reports (its throttle, say) and not what the error says, so the answer is the
// error and the patch is applied to it as to any response; every other pair is the earliest armed rule alone, the other only matched
// (ADR-0015 section 8 and the amendment "an error answer and a response patch").
func composes(a, b *pendingFault) bool {
	isError := func(p *pendingFault) bool {
		return p.action == ActionReturnError && p.phase == capability.PhaseBeforeApply
	}
	isPatch := func(p *pendingFault) bool {
		return p.action == ActionPatchResponse && p.phase == capability.PhaseBeforeSend
	}
	return (isError(a) && isPatch(b)) || (isPatch(a) && isError(b))
}

// decide is the executor: it turns what the engine just matched into what happens to the request.
func (s *Session) decide(req cluster.Request) cluster.Decision {
	s.mu.Lock()
	p, companion := s.pending, s.companion
	s.pending, s.companion = nil, nil
	s.mu.Unlock()
	if p == nil {
		return cluster.Decision{Kind: cluster.Proceed}
	}
	if companion != nil && p.action == ActionPatchResponse {
		p, companion = companion, p // the typed error answer acts, the patch changes what that answer reports
	}
	tr := s.cl.Transport()
	switch p.action {
	case ActionReturnError:
		if req.NoResponse {
			// An error cannot be delivered for a request nobody answers, and an unsolicited frame would
			// desynchronise the client. The requested fault cannot be executed (ADR-0015 section 8, #56), so
			// it is not recorded as applied and no other action is substituted for it: the run fails. The
			// request is not applied; the connection is closed only so the client is not left waiting, and
			// that close is cleanup, never recorded as this fault.
			s.obs.Fail(fmt.Errorf("rule %s: a ReturnError cannot be executed on a request that has no response (a Produce with acks=0): the fault was not applied", p.rule))
			return cluster.Decision{Kind: cluster.Disconnect}
		}
		if p.phase == capability.PhaseAfterApply {
			// The request proceeds and is applied natively, so its effect stands. What is replaced is the answer: the
			// transport substitutes the codes of the genuine response when it is about to be written, which is where
			// FaultApplied is recorded, after the request took effect, and only if there is a response.
			tr.Substitute(p.request, p.code, func() uint64 {
				return s.obs.RecordFaultApplied(p.rule, p.request, p.phase, "return-error", recorder.MechanismResponseInjection, recorder.OriginSynthetic, p.matched, p.gen)
			})
			return cluster.Decision{Kind: cluster.Proceed}
		}
		seq := s.obs.RecordFaultApplied(p.rule, p.request, p.phase, "return-error", recorder.MechanismResponseInjection, recorder.OriginSynthetic, p.matched, p.gen)
		tr.AnsweredBy(p.request, seq, p.code)
		if companion != nil {
			// The synthetic answer is patched as a genuine one is, when it is written, where the patch's FaultApplied is recorded.
			c := companion
			tr.PatchResponse(c.request, c.patches, func() uint64 {
				return s.obs.RecordFaultApplied(c.rule, c.request, c.phase, "patch-response", recorder.MechanismResponseInjection, "", c.matched, c.gen)
			})
		}
		return cluster.Decision{Kind: cluster.Answer, ErrorCode: p.code}
	case ActionPatchResponse:
		if req.NoResponse {
			s.obs.Fail(fmt.Errorf("rule %s: a response patch cannot be executed on a request that has no response (a Produce with acks=0): the fault was not applied", p.rule))
			return cluster.Decision{Kind: cluster.Disconnect}
		}
		// The request is handled natively; the genuine response is patched when it is written, where FaultApplied is
		// recorded, after the request took effect and only if there is a response.
		ops := p.patches
		tr.PatchResponse(p.request, ops, func() uint64 {
			return s.obs.RecordFaultApplied(p.rule, p.request, p.phase, "patch-response", recorder.MechanismResponseInjection, "", p.matched, p.gen)
		})
		return cluster.Decision{Kind: cluster.Proceed}
	case ActionReturnPartitionError:
		if req.NoResponse {
			s.obs.Fail(fmt.Errorf("rule %s: a ReturnPartitionError cannot be executed on a request that has no response (a Produce with acks=0): the fault was not applied", p.rule))
			return cluster.Decision{Kind: cluster.Disconnect}
		}
		res := req.Rewrite(cluster.PartialSpec{Topic: p.topic, Partition: p.part, Code: p.code, Group: p.group})
		switch {
		case !res.OK:
			// Nothing in the request is selected, or the API cannot be rewritten: the requested fault cannot be executed. It is
			// never recorded as applied and nothing else is substituted for it.
			s.obs.Fail(fmt.Errorf("rule %s: no partition of the request is selected, or its API cannot be partially answered: the fault was not applied", p.rule))
			return cluster.Decision{Kind: cluster.Disconnect}
		case res.Whole:
			// Every partition is selected: the whole request is answered, which is the full error.
			seq := s.obs.RecordFaultApplied(p.rule, p.request, p.phase, "return-error", recorder.MechanismResponseInjection, recorder.OriginSynthetic, p.matched, p.gen)
			tr.AnsweredBy(p.request, seq, p.code)
			return cluster.Decision{Kind: cluster.Answer, ErrorCode: p.code}
		}
		// The selected partitions were removed from the request, so they are never applied; the others proceed natively, and
		// the answer for the removed ones is merged into the genuine response when it is written, where FaultApplied is
		// recorded, after the rest took effect and only if there is a response.
		tr.PartialAnswer(p.request, res.Removed, p.code, func() uint64 {
			return s.obs.RecordFaultApplied(p.rule, p.request, p.phase, "return-partition-error", recorder.MechanismResponseInjection, recorder.OriginSynthetic, p.matched, p.gen)
		})
		return cluster.Decision{Kind: cluster.Proceed}
	case ActionApplyMutation:
		// Triggered execution with a completion barrier: the request is handled natively, and the mutation runs in the
		// connection's writer just before its response is written (kfake's request loop is serialised, so a mutation run
		// inside it would deadlock). FaultApplied is recorded when the mutation has completed, so it precedes the response
		// that concludes the request and a wait for the rule's fire is the barrier; a mutation that fails fails the session's
		// observation, never a silent success. Other requests may be handled before it completes: this is not an
		// atomic-at-frontier guarantee and is never advertised as one.
		move := p.move
		tr.BeforeResponse(p.request, func() { s.runTrigger(p, move) })
		return cluster.Decision{Kind: cluster.Proceed}
	case ActionHoldRequest:
		return s.holdRequest(tr, p)
	case ActionWithholdResponse:
		// The request proceeds and is processed. Its response is retained when it is about to be written, which is
		// where the fault is recorded, only if there is a response to retain.
		if p.retain > 0 {
			tr.HoldResponseRetained(p.request, func(conn string, size int, closedAlready bool) (bool, func(hold.Delivery)) {
				return s.withholdRetained(p, conn, size, closedAlready)
			})
		} else {
			tr.HoldResponse(p.request, func(lost <-chan struct{}, conn string) bool { return s.withholdResponse(p, lost, conn) })
		}
		if p.replaceWith != "" {
			// Once released, the response that is written is the snapshot, not the answer the cluster gave when the request was
			// handled: a request held in flight while the cluster changed gets what the cluster said before. The write is the one
			// the withholding recorded, so its cause is that FaultApplied.
			ops := []cluster.PatchOp{{Kind: cluster.PatchReplayResponse, Snapshot: p.replaceWith}}
			tr.PatchResponse(p.request, ops, func() uint64 { return p.appliedSeq })
		}
		return cluster.Decision{Kind: cluster.Proceed}
	case ActionDisconnect:
		if p.phase == capability.PhaseAfterApply {
			// The request proceeds and is applied. Its acknowledgment is what is lost: the transport
			// runs this when the response is about to be written, so FaultApplied is recorded then,
			// after the request took effect, and only if there is a response to lose.
			tr.Withhold(p.request, func() uint64 {
				return s.obs.RecordFaultApplied(p.rule, p.request, p.phase, "disconnect", recorder.MechanismTransportInterference, "", p.matched, p.gen)
			})
			return cluster.Decision{Kind: cluster.Proceed}
		}
		tr.CloseBecause(p.request, s.obs.RecordFaultApplied(p.rule, p.request, p.phase, "disconnect", recorder.MechanismTransportInterference, "", p.matched, p.gen))
		return cluster.Decision{Kind: cluster.Disconnect}
	case ActionReset:
		if p.phase == capability.PhaseAfterApply {
			tr.WithholdAndReset(p.request, func() uint64 {
				return s.obs.RecordFaultApplied(p.rule, p.request, p.phase, "reset", recorder.MechanismTransportInterference, "", p.matched, p.gen)
			})
			return cluster.Decision{Kind: cluster.Proceed}
		}
		tr.ResetBecause(p.request, s.obs.RecordFaultApplied(p.rule, p.request, p.phase, "reset", recorder.MechanismTransportInterference, "", p.matched, p.gen))
		return cluster.Decision{Kind: cluster.Disconnect}
	}
	return cluster.Decision{Kind: cluster.Proceed}
}

func partitionOrAny(p *int32) int32 {
	if p == nil {
		return -1
	}
	return *p
}

// runTrigger applies the mutation of a claimed trigger and records its completion.
func (s *Session) runTrigger(p *pendingFault, move *MoveSpec) {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return
	}
	if p.coord != nil {
		if _, _, err := s.cl.MoveCoordinator(p.coord.Transaction, p.coord.Key, p.coord.To); err != nil {
			s.obs.Fail(fmt.Errorf("rule %s: the triggered coordinator move of %q failed: %w", p.rule, p.coord.Key, err))
			return
		}
		s.obs.RecordFaultApplied(p.rule, p.request, p.phase, "apply-mutation", recorder.MechanismBrokerStateMutation, "", p.matched, p.gen)
		return
	}
	if move == nil {
		s.obs.Fail(fmt.Errorf("rule %s: a mutation trigger carries no mutation the backend can run", p.rule))
		return
	}
	if err := s.cl.MoveLeader(move.Topic, move.Partition, move.Node); err != nil {
		s.obs.Fail(fmt.Errorf("rule %s: the triggered leader move of %s-%d to %d failed: %w", p.rule, move.Topic, move.Partition, move.Node, err))
		return
	}
	s.obs.RecordFaultApplied(p.rule, p.request, p.phase, "apply-mutation", recorder.MechanismBrokerStateMutation, "", p.matched, p.gen)
}

// transportObserver records what the transport reports.
type transportObserver struct{ obs *observe.Observer }

func (t transportObserver) ResponseWritten(requestID, connection string, errorCode *int16, errs *cluster.ResponseErrors, bytes int, cause uint64) {
	t.obs.RecordResponseWritten(requestID, connection, errorCode, responseErrorsRef(errs), bytes, cause)
}

// responseErrorsRef is the recorder's form of what a response reported.
func responseErrorsRef(errs *cluster.ResponseErrors) *recorder.ResponseErrorsRef {
	if errs == nil {
		return nil
	}
	out := &recorder.ResponseErrorsRef{TopLevel: errs.TopLevel, EntitiesOmitted: errs.EntitiesOmitted}
	for _, e := range errs.Entities {
		ref := recorder.EntityErrorRef{
			Topic:     recorder.TopicRef{Name: e.Topic, UnresolvedID: e.UnresolvedTopicID},
			Partition: e.Partition, Key: e.Key, Group: e.Group, ResourceType: e.ResourceType, Code: e.Code,
		}
		switch e.Kind {
		case cluster.EntityPartition:
			ref.Kind = recorder.EntityPartition
		case cluster.EntityTopic:
			ref.Kind = recorder.EntityTopic
		case cluster.EntityGroup:
			ref.Kind = recorder.EntityGroup
		case cluster.EntityResource:
			ref.Kind = recorder.EntityResource
		default:
			ref.Kind = recorder.EntityKey
		}
		out.Entities = append(out.Entities, ref)
	}
	return out
}

func (t transportObserver) ConnectionClosed(requestID, connection string, reason cluster.CloseReason, cause uint64) {
	name := "peer"
	switch reason {
	case cluster.CloseFault:
		name = "fault"
	case cluster.CloseShutdown:
		name = "shutdown"
	case cluster.CloseBrokerRemoved:
		name = "broker-removed"
	case cluster.CloseRefused:
		name = "refused"
	case cluster.CloseBrokerUnavailable:
		name = "broker-unavailable"
	case cluster.CloseBrokerCrashed:
		name = "broker-crashed"
	case cluster.CloseConnectionsClosed:
		name = "connections-closed"
	}
	t.obs.RecordConnectionClosed(requestID, connection, name, cause)
}

func (t transportObserver) ConnectionStalled(ruleID, connection string, cause uint64) {
	t.obs.RecordConnectionStalled(ruleID, connection, cause)
}

func (t transportObserver) Defect(err error) { t.obs.Fail(err) }

// MoveLeader executes the standalone leader-move mutation.
func (s *Session) MoveLeader(topic string, partition, node int32) error {
	if missing := capability.Missing([]string{capability.ClusterMutation, capability.MoveLeader}); len(missing) > 0 {
		return &MissingError{IDs: missing, Reason: "mutation cannot be honored by this backend"}
	}
	return s.cl.MoveLeader(topic, partition, node)
}

// AdvanceLogStart executes the log-start advance mutation.
func (s *Session) AdvanceLogStart(topic string, partition int32, offset int64) error {
	if missing := capability.Missing([]string{capability.ClusterMutation, capability.AdvanceLogStart}); len(missing) > 0 {
		return &MissingError{IDs: missing, Reason: "mutation cannot be honored by this backend"}
	}
	return s.cl.AdvanceLogStart(topic, partition, offset)
}

// SetBrokerAvailability makes a member broker available, unavailable or crashed (see cluster.SetBrokerAvailability).
func (s *Session) SetBrokerAvailability(broker int32, a cluster.Availability) error {
	required := []string{capability.ClusterMutation, capability.SetBrokerAvailability}
	if a == cluster.Crashed {
		required = append(required, capability.SetBrokerAvailabilityCrashed)
	}
	if missing := capability.Missing(required); len(missing) > 0 {
		return &MissingError{IDs: missing, Reason: "mutation cannot be honored by this backend"}
	}
	return s.cl.SetBrokerAvailability(broker, a)
}

// CloseBrokerConnections closes the connections a member broker had admitted, leaving it available (see cluster.CloseBrokerConnections).
func (s *Session) CloseBrokerConnections(broker int32) error {
	if missing := capability.Missing([]string{capability.ClusterMutation, capability.CloseBrokerConnections}); len(missing) > 0 {
		return &MissingError{IDs: missing, Reason: "mutation cannot be honored by this backend"}
	}
	return s.cl.CloseBrokerConnections(broker)
}

// SetApiVersionCeiling lowers (or, with a nil max, restores) the advertised maximum of api on broker (every broker when nil).
func (s *Session) SetApiVersionCeiling(broker *int32, api int16, max *int16) error {
	if missing := capability.Missing([]string{capability.ClusterMutation, capability.SetApiVersionCeiling}); len(missing) > 0 {
		return &MissingError{IDs: missing, Reason: "mutation cannot be honored by this backend"}
	}
	return s.cl.SetApiVersionCeiling(broker, api, max)
}

// ChangeScramCredential replaces the password of a SCRAM principal the cluster already has. The password is never kept: it
// is salted and hashed on its way to the cluster's own credential store.
func (s *Session) ChangeScramCredential(ctx context.Context, mechanism cluster.ScramMechanism, user, password string) error {
	required := []string{capability.ClusterMutation, capability.ChangeScramCredential}
	switch mechanism {
	case cluster.ScramSHA256:
		required = append(required, capability.SASLScram256)
	case cluster.ScramSHA512:
		required = append(required, capability.SASLScram512)
	}
	if missing := capability.Missing(required); len(missing) > 0 {
		return &MissingError{IDs: missing, Reason: "mutation cannot be honored by this backend"}
	}
	return s.cl.ChangeScramCredential(ctx, mechanism, user, password)
}

// AcquireResponseSnapshot keeps the cluster's answer to the request req describes, now, under name, and records that it did.
func (s *Session) AcquireResponseSnapshot(ctx context.Context, name string, req cluster.SnapshotRequest) error {
	if missing := capability.Missing([]string{capability.ClusterMutation, capability.AcquireResponseSnapshot, capability.ResponseSnapshotAcquired}); len(missing) > 0 {
		return &MissingError{IDs: missing, Reason: "mutation cannot be honored by this backend"}
	}
	api, version, err := s.cl.AcquireSnapshot(ctx, name, req)
	if err != nil {
		return err
	}
	s.obs.RecordSnapshotAcquired(name, api, version)
	return nil
}

// ReplaceTLSCertificate makes the TLS endpoints present the certificate chain and private key given, to every connection accepted
// from now on. The key is parsed and never kept; an unusable pair is refused with a reason that holds no key material.
func (s *Session) ReplaceTLSCertificate(chainPEM, keyPEM string) error {
	if missing := capability.Missing([]string{capability.ClusterMutation, capability.ReplaceTLSCertificate, capability.TLS}); len(missing) > 0 {
		return &MissingError{IDs: missing, Reason: "mutation cannot be honored by this backend"}
	}
	pair, err := tls.X509KeyPair([]byte(chainPEM), []byte(keyPEM))
	if err != nil {
		return fmt.Errorf("%w: the certificate chain and private key do not make a certificate", requestmatch.ErrInvalidRule)
	}
	return s.cl.Transport().ReplaceCertificate(pair)
}

// SetController chooses broker id as the controller.
func (s *Session) SetController(id int32) error {
	if missing := capability.Missing([]string{capability.ClusterMutation, capability.SetController}); len(missing) > 0 {
		return &MissingError{IDs: missing, Reason: "mutation cannot be honored by this backend"}
	}
	return s.cl.SetController(id)
}

// SetControllerForwarding turns the delegation of controller requests to the controller on or off.
func (s *Session) SetControllerForwarding(on bool) error {
	if missing := capability.Missing([]string{capability.ClusterMutation, capability.SetControllerForwarding, capability.ControllerRequestDelegated}); len(missing) > 0 {
		return &MissingError{IDs: missing, Reason: "mutation cannot be honored by this backend"}
	}
	s.cl.SetControllerForwarding(on)
	return nil
}

// SetAdvertisedHost changes (or, with a nil host, restores) the host the cluster advertises for broker id.
func (s *Session) SetAdvertisedHost(id int32, host *string) error {
	if missing := capability.Missing([]string{capability.ClusterMutation, capability.SetAdvertisedHost}); len(missing) > 0 {
		return &MissingError{IDs: missing, Reason: "mutation cannot be honored by this backend"}
	}
	return s.cl.SetAdvertisedHost(id, host)
}

// SetFollowers names the brokers that can serve Fetch for a partition besides its leader (see cluster.SetFollowers).
func (s *Session) SetFollowers(topic string, partition int32, followers []int32) error {
	if missing := capability.Missing([]string{capability.ClusterMutation, capability.SetFollowers}); len(missing) > 0 {
		return &MissingError{IDs: missing, Reason: "mutation cannot be honored by this backend"}
	}
	return s.cl.SetFollowers(topic, partition, followers)
}

// CompactLogs compacts every compact topic once and applies retention to every topic.
func (s *Session) CompactLogs() error {
	if missing := capability.Missing([]string{capability.ClusterMutation, capability.CompactLogs}); len(missing) > 0 {
		return &MissingError{IDs: missing, Reason: "mutation cannot be honored by this backend"}
	}
	return s.cl.CompactLogs()
}

// RehashCoordinators executes the global coordinator redistribution.
func (s *Session) RehashCoordinators() error {
	if missing := capability.Missing([]string{capability.ClusterMutation, capability.RehashCoordinators}); len(missing) > 0 {
		return &MissingError{IDs: missing, Reason: "mutation cannot be honored by this backend"}
	}
	return s.cl.RehashCoordinators()
}

// MoveGroupCoordinator makes another broker the coordinator of one group (see cluster.MoveCoordinator).
func (s *Session) MoveGroupCoordinator(group string, to int32) error {
	if missing := capability.Missing([]string{capability.ClusterMutation, capability.MoveGroupCoordinator}); len(missing) > 0 {
		return &MissingError{IDs: missing, Reason: "mutation cannot be honored by this backend"}
	}
	_, _, err := s.cl.MoveCoordinator(false, group, to)
	return err
}

// MoveTransactionCoordinator makes another broker the coordinator of one transactional id (see cluster.MoveCoordinator).
func (s *Session) MoveTransactionCoordinator(transactionalID string, to int32) error {
	if missing := capability.Missing([]string{capability.ClusterMutation, capability.MoveTransactionCoordinator}); len(missing) > 0 {
		return &MissingError{IDs: missing, Reason: "mutation cannot be honored by this backend"}
	}
	_, _, err := s.cl.MoveCoordinator(true, transactionalID, to)
	return err
}

// CreateTopic creates a topic while the session runs.
func (s *Session) CreateTopic(topic string, partitions int32, configs map[string]string) error {
	need := []string{capability.ClusterMutation, capability.CreateTopic}
	if len(configs) > 0 {
		need = append(need, capability.TopicConfig)
	}
	if missing := capability.Missing(need); len(missing) > 0 {
		return &MissingError{IDs: missing, Reason: "mutation cannot be honored by this backend"}
	}
	return s.cl.CreateTopic(topic, partitions, configs)
}

// DeleteTopic deletes a topic while the session runs.
func (s *Session) DeleteTopic(topic string) error {
	if missing := capability.Missing([]string{capability.ClusterMutation, capability.DeleteTopic}); len(missing) > 0 {
		return &MissingError{IDs: missing, Reason: "mutation cannot be honored by this backend"}
	}
	return s.cl.DeleteTopic(topic)
}

// AddBroker adds a broker to the running cluster; brokerID is -1 for the next id. It returns the id.
func (s *Session) AddBroker(brokerID int32, newEndpoint bool) (int32, error) {
	required := []string{capability.ClusterMutation, capability.AddBroker}
	if newEndpoint {
		required = append(required, capability.AddBrokerNewEndpoint)
	}
	if missing := capability.Missing(required); len(missing) > 0 {
		return 0, &MissingError{IDs: missing, Reason: "mutation cannot be honored by this backend"}
	}
	return s.cl.AddBrokerAt(brokerID, newEndpoint)
}

// RemoveBroker removes a broker from the running cluster.
func (s *Session) RemoveBroker(brokerID int32) error {
	if missing := capability.Missing([]string{capability.ClusterMutation, capability.RemoveBroker}); len(missing) > 0 {
		return &MissingError{IDs: missing, Reason: "mutation cannot be honored by this backend"}
	}
	moved, err := s.cl.RemoveBrokerMoving(brokerID)
	if moved != nil {
		s.obs.RecordControllerMoved(moved.From, moved.To)
	}
	return err
}

// ExpandPartitions is refused: kfake can grow a topic only through a CreatePartitions request, which would
// pass through the engine and be observed, counted and faulted like a client's. A sidecar request in the
// trace would break the premise that the trace holds only the system under test's traffic.
func (s *Session) ExpandPartitions(topic string, partitions int32) error {
	if missing := capability.Missing([]string{capability.ClusterMutation, capability.ExpandPartitions}); len(missing) > 0 {
		return &MissingError{IDs: missing, Reason: "kfake cannot expand a topic outside the request path"}
	}
	return errors.New("expand-partitions is advertised but not implemented")
}

// Done is closed once the session has been released and its recorder ended.
func (s *Session) Done() <-chan struct{} { return s.done }

// Closed reports whether Close has been called.
func (s *Session) Closed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// Close releases the cluster and then ends the recorder, so a subscription drains what it still
// needs and completes. It is idempotent.
func (s *Session) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		<-s.done
		return
	}
	s.closed = true
	s.mu.Unlock()
	// Whatever is still held is discarded, and recorded, before the cluster goes: the resolution is the evidence a
	// discarded request was never processed, and the recorder ends only after it. A held request or a blocked write
	// is woken by it, so releasing the cluster cannot hang on one.
	s.holds.DiscardAll(hold.CauseSessionClosed)
	s.cl.Close()
	s.rec.Close()
	close(s.done)
}
