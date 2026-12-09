// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Package control serves the KESTREL control protocol (ADR-0010) on top of the kfake backend.
// It is the only package that knows the generated wire types: everything below it speaks the
// backend's own vocabulary (session, cluster, capability), and all translation is here.
package control

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/capability"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/cluster"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/hold"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/recorder"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/requestmatch"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/session"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

const (
	// MinProtocolVersion and MaxProtocolVersion are the control-protocol versions this backend speaks. Version 2
	// adds ReadState and nothing else: every version 1 call is unchanged, so a version 1 client is served as it
	// always was.
	MinProtocolVersion = 1
	MaxProtocolVersion = 2
	// StateVersion is the first version that carries state witnesses.
	StateVersion = 2
	// ErrorKey is the trailing-metadata key carrying the typed error. It is part of the protocol.
	ErrorKey = "kestrel-error-bin"

	backendName = "kestrel-kfake"
)

// Options configure a Server.
type Options struct {
	// Version is reported to clients for diagnostics.
	Version string
	// Retention is how many events a session recorder keeps (0 for the default).
	Retention int
	// MaxRemembered bounds the closed session ids remembered (0 for the default).
	MaxRemembered int
	// Network, when set, is where every session's cluster listens and probes itself. The zero value is the operating system's
	// network, which is what the sidecar runs. It exists so a component test can run the control server and its clusters
	// over an in-memory network inside a testing/synctest bubble; it establishes nothing about real TCP.
	Network cluster.Network
}

// Server implements wire.KestrelControlServer.
type Server struct {
	wire.UnimplementedKestrelControlServer
	opts Options
	reg  *session.Registry
}

// NewServer returns a server that starts one kfake cluster per session.
func NewServer(opts Options) *Server {
	return &Server{opts: opts, reg: session.NewRegistry(opts.MaxRemembered)}
}

// Registry exposes the session registry, for shutdown and test support.
func (s *Server) Registry() *session.Registry { return s.reg }

// GRPCServer builds a gRPC server with s registered and sessions tied to their control connection:
// when a connection ends, the sessions it started are released.
func (s *Server) GRPCServer(extra ...grpc.ServerOption) *grpc.Server {
	g := grpc.NewServer(append([]grpc.ServerOption{grpc.StatsHandler(&connTracker{reg: s.reg})}, extra...)...)
	wire.RegisterKestrelControlServer(g, s)
	return g
}

// --- connection ownership ---

type connKey struct{ _ byte } // a distinct pointer per connection

type ctxKey struct{}

type connTracker struct{ reg *session.Registry }

func (t *connTracker) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }
func (t *connTracker) HandleRPC(context.Context, stats.RPCStats)                       {}
func (t *connTracker) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return context.WithValue(ctx, ctxKey{}, &connKey{})
}
func (t *connTracker) HandleConn(ctx context.Context, cs stats.ConnStats) {
	if _, ended := cs.(*stats.ConnEnd); ended {
		if owner, ok := ctx.Value(ctxKey{}).(*connKey); ok {
			// Off the stats goroutine: releasing a cluster must not hold up the transport.
			go t.reg.ConnectionClosed(owner)
		}
	}
}

func ownerOf(ctx context.Context) any {
	if owner, ok := ctx.Value(ctxKey{}).(*connKey); ok {
		return owner
	}
	return nil
}

// --- errors ---

// fail sends a status with the typed error in the trailing metadata. It works for unary calls and
// for streams (the stream context carries the transport stream).
func fail(ctx context.Context, code codes.Code, detail *wire.ControlError) error {
	if raw, err := proto.Marshal(detail); err == nil {
		_ = grpc.SetTrailer(ctx, metadata.Pairs(ErrorKey, string(raw)))
	}
	return status.Error(code, detail.GetMessage())
}

// internal is for what the backend could not do for its own reasons: nothing the caller can act on. A refusal
// the caller can act on has a kind of its own (refuse, and classify for what a session or a cluster returns), so
// that the Java side never reads it as a transport failure (#160).
func internal(ctx context.Context, code codes.Code, format string, args ...any) error {
	return fail(ctx, code, &wire.ControlError{Kind: wire.ControlError_KIND_INTERNAL, Message: fmt.Sprintf(format, args...)})
}

// refuse sends a refusal of the given kind. Nothing changed.
func refuse(ctx context.Context, code codes.Code, kind wire.ControlError_Kind, format string, args ...any) error {
	return fail(ctx, code, &wire.ControlError{Kind: kind, Message: fmt.Sprintf(format, args...)})
}

func invalid(ctx context.Context, format string, args ...any) error {
	return refuse(ctx, codes.InvalidArgument, wire.ControlError_KIND_INVALID_ARGUMENT, format, args...)
}

func missing(ctx context.Context, e *session.MissingError) error {
	return fail(ctx, codes.FailedPrecondition, &wire.ControlError{
		Kind: wire.ControlError_KIND_CAPABILITY_MISSING, Message: e.Reason, MissingCapabilityIds: e.IDs})
}

// classify maps a session, registry, engine or cluster failure to the status code and the typed detail a
// client reads. Every refusal the backend makes on purpose has a kind of its own; only what it cannot explain is
// KIND_INTERNAL.
func classify(err error) (codes.Code, *wire.ControlError) {
	var m *session.MissingError
	detail := func(kind wire.ControlError_Kind) *wire.ControlError {
		return &wire.ControlError{Kind: kind, Message: err.Error()}
	}
	switch {
	case errors.As(err, &m):
		return codes.FailedPrecondition, &wire.ControlError{
			Kind: wire.ControlError_KIND_CAPABILITY_MISSING, Message: m.Reason, MissingCapabilityIds: m.IDs}
	case errors.Is(err, session.ErrAborted), errors.Is(err, cluster.ErrClosed):
		return codes.Aborted, detail(wire.ControlError_KIND_CLOSED)
	case errors.Is(err, session.ErrAlreadyExists), errors.Is(err, session.ErrOwnedElsewhere),
		errors.Is(err, requestmatch.ErrDuplicateRule), errors.Is(err, cluster.ErrAlreadyExists):
		return codes.AlreadyExists, detail(wire.ControlError_KIND_ALREADY_EXISTS)
	case errors.Is(err, session.ErrNoSuchRule), errors.Is(err, cluster.ErrNotFound), errors.Is(err, hold.ErrNoSuchHold):
		return codes.NotFound, detail(wire.ControlError_KIND_NOT_FOUND)
	case errors.Is(err, requestmatch.ErrInvalidRule), errors.Is(err, requestmatch.ErrUnmatchable), errors.Is(err, cluster.ErrInvalid):
		return codes.InvalidArgument, detail(wire.ControlError_KIND_INVALID_ARGUMENT)
	case errors.Is(err, session.ErrExhausted), errors.Is(err, hold.ErrRetentionLimit):
		return codes.ResourceExhausted, detail(wire.ControlError_KIND_RESOURCE_EXHAUSTED)
	case errors.Is(err, cluster.ErrUnsupportedRelease):
		return codes.FailedPrecondition, detail(wire.ControlError_KIND_INVALID_ARGUMENT)
	case errors.Is(err, context.Canceled):
		return codes.Canceled, detail(wire.ControlError_KIND_CANCELLED)
	case errors.Is(err, context.DeadlineExceeded):
		return codes.DeadlineExceeded, detail(wire.ControlError_KIND_TIMEOUT)
	}
	return codes.Internal, detail(wire.ControlError_KIND_INTERNAL)
}

// translate maps a session, registry or cluster failure to the status a client reads.
func translate(ctx context.Context, err error) error {
	code, detail := classify(err)
	return fail(ctx, code, detail)
}

// --- negotiation and capabilities ---

func (s *Server) Negotiate(_ context.Context, req *wire.NegotiateRequest) (*wire.NegotiateResponse, error) {
	resp := &wire.NegotiateResponse{
		MinSupportedVersion: MinProtocolVersion, MaxSupportedVersion: MaxProtocolVersion,
		BackendName: backendName, BackendVersion: s.opts.Version,
	}
	// The highest version both sides speak.
	chosen := min(req.MaxProtocolVersion, uint32(MaxProtocolVersion))
	if chosen < MinProtocolVersion || chosen < req.MinProtocolVersion {
		resp.Reason = "no control protocol version is spoken by both sides"
		return resp, nil
	}
	resp.Compatible, resp.ProtocolVersion = true, chosen
	return resp, nil
}

func (s *Server) GetCapabilities(context.Context, *wire.GetCapabilitiesRequest) (*wire.GetCapabilitiesResponse, error) {
	return &wire.GetCapabilitiesResponse{CapabilityIds: capability.Advertised()}, nil
}

func (s *Server) Preflight(ctx context.Context, req *wire.PreflightRequest) (*wire.PreflightResponse, error) {
	spec, err := clusterSpec(req.GetSpec())
	if err != nil {
		return nil, invalid(ctx, "%v", err)
	}
	if _, err := cluster.Promise(ctx, cluster.Spec{Brokers: 1, Major: spec.Major, Minor: spec.Minor}); err != nil {
		return &wire.PreflightResponse{Supported: false, Reason: err.Error()}, nil
	}
	if gone := capability.Missing(req.GetRequiredCapabilityIds()); len(gone) > 0 {
		return &wire.PreflightResponse{Supported: false, MissingCapabilityIds: gone,
			Reason: "the kfake backend does not advertise these capabilities"}, nil
	}
	return &wire.PreflightResponse{Supported: true}, nil
}

func (s *Server) ResolveCompatibility(ctx context.Context, req *wire.ResolveCompatibilityRequest) (*wire.ResolveCompatibilityResponse, error) {
	spec, err := clusterSpec(req.GetSpec())
	if err != nil {
		return nil, invalid(ctx, "%v", err)
	}
	promised, err := cluster.Promise(ctx, spec)
	if err != nil {
		if errors.Is(err, cluster.ErrUnsupportedRelease) {
			return &wire.ResolveCompatibilityResponse{Answer: &wire.ResolveCompatibilityResponse_Unsupported_{
				Unsupported: &wire.ResolveCompatibilityResponse_Unsupported{Reason: err.Error()}}}, nil
		}
		return nil, translate(ctx, err)
	}
	// The backend states what it presents; whether that satisfies the requirements is decided by the
	// core's pure evaluator, which is the one place that decides it (ADR-0007).
	return &wire.ResolveCompatibilityResponse{Answer: &wire.ResolveCompatibilityResponse_Presents_{
		Presents: &wire.ResolveCompatibilityResponse_Presents{Promised: compatibilityOf(spec, promised)}}}, nil
}

// --- sessions ---

func (s *Server) StartSession(ctx context.Context, req *wire.StartSessionRequest) (*wire.StartSessionResponse, error) {
	id := req.GetSessionId()
	if id == "" {
		return nil, invalid(ctx, "a session needs an id chosen by the client")
	}
	spec, err := clusterSpec(req.GetSpec())
	if err != nil {
		return nil, invalid(ctx, "%v", err)
	}
	spec.Network = s.opts.Network
	sess, err := s.reg.Start(ctx, id, fingerprint(req.GetSpec()), ownerOf(ctx), func() (*session.Session, error) {
		return session.New(ctx, id, spec, s.opts.Retention)
	})
	if err != nil {
		return nil, translate(ctx, err)
	}
	return &wire.StartSessionResponse{
		SessionId:              id,
		BootstrapAddresses:     sess.Addrs(),
		RuntimeCapabilityIds:   capability.Advertised(),
		EffectiveCompatibility: compatibilityOf(spec, sess.Effective()),
	}, nil
}

func (s *Server) CloseSession(_ context.Context, req *wire.CloseSessionRequest) (*wire.CloseSessionResponse, error) {
	s.reg.Close(req.GetSessionId())
	return &wire.CloseSessionResponse{}, nil
}

func (s *Server) open(ctx context.Context, id string) (*session.Session, error) {
	sess, ok := s.reg.Lookup(id)
	if !ok {
		return nil, refuse(ctx, codes.NotFound, wire.ControlError_KIND_NOT_FOUND, "no session %q", id)
	}
	return sess, nil
}

func (s *Server) ArmRule(ctx context.Context, req *wire.ArmRuleRequest) (*wire.ArmRuleResponse, error) {
	sess, err := s.open(ctx, req.GetSessionId())
	if err != nil {
		return nil, err
	}
	if err := sess.Settle(ctx); err != nil {
		return nil, translate(ctx, err)
	}
	rule, err := ruleOf(req.GetRule())
	if err != nil {
		return nil, invalid(ctx, "%v", err)
	}
	cursor, err := sess.Arm(rule)
	if err != nil {
		var m *session.MissingError
		if errors.As(err, &m) {
			return nil, missing(ctx, m)
		}
		// A duplicate id is already-exists, a rule that cannot be armed is invalid-argument, and what the
		// backend could not do for its own reasons (the recorder failed) is internal.
		return nil, translate(ctx, err)
	}
	c := int64(cursor)
	return &wire.ArmRuleResponse{ReplayCursor: &c}, nil
}

// ArmConnectionRule installs a connection rule: a fault on the next accepted connections (ADR-0015 amendment, D2-01).
func (s *Server) ArmConnectionRule(ctx context.Context, req *wire.ArmConnectionRuleRequest) (*wire.ArmRuleResponse, error) {
	sess, err := s.open(ctx, req.GetSessionId())
	if err != nil {
		return nil, err
	}
	if err := sess.Settle(ctx); err != nil {
		return nil, translate(ctx, err)
	}
	r := req.GetRule()
	if r.GetRefuse() == nil && r.GetStall() == nil && r.GetPace() == nil {
		return nil, invalid(ctx, "the connection rule names no action")
	}
	rule := session.ConnectionRule{ID: r.GetRuleId(), Count: int(r.GetCount())}
	if st := r.GetStall(); st != nil {
		shape := &session.StallShape{BoundMillis: st.GetReleaseAfterMillis()}
		if st.InputAfterBytes != nil {
			v := st.GetInputAfterBytes()
			shape.InputAfter = &v
		}
		if st.OutputAfterBytes != nil {
			v := st.GetOutputAfterBytes()
			shape.OutputAfter = &v
		}
		rule.Stall = shape
	}
	if p := r.GetPace(); p != nil {
		shape := &session.PaceShape{BoundMillis: p.GetReleaseAfterMillis()}
		if p.ChunkBytes != nil {
			v := p.GetChunkBytes()
			shape.ChunkBytes = &v
		}
		if p.GapMillis != nil {
			v := p.GetGapMillis()
			shape.GapMillis = &v
		}
		if p.BytesPerSecond != nil {
			v := p.GetBytesPerSecond()
			shape.BytesPerSecond = &v
		}
		rule.Pace = shape
	}
	if r.BrokerId != nil {
		b := r.GetBrokerId()
		rule.Broker = &b
	}
	rule.IncludeOpen = r.GetIncludeOpen()
	cursor, err := sess.ArmConnection(rule)
	if err != nil {
		var m *session.MissingError
		if errors.As(err, &m) {
			return nil, missing(ctx, m)
		}
		return nil, translate(ctx, err)
	}
	c := int64(cursor)
	return &wire.ArmRuleResponse{ReplayCursor: &c}, nil
}

func (s *Server) DisarmRule(ctx context.Context, req *wire.DisarmRuleRequest) (*wire.DisarmRuleResponse, error) {
	sess, err := s.open(ctx, req.GetSessionId())
	if err != nil {
		return nil, err
	}
	if err := sess.Settle(ctx); err != nil {
		return nil, translate(ctx, err)
	}
	if err := sess.Disarm(req.GetRuleId()); err != nil {
		// A rule that is not armed is not-found, never a silent success.
		return nil, translate(ctx, err)
	}
	return &wire.DisarmRuleResponse{}, nil
}

// ReleaseHold releases what a hold rule holds now and reports the established resolution of every hold the rule has
// made (ADR-0015 section 3a). It is repeatable: a hold that was released earlier, or discarded by a lost connection or
// a closed session, reports what happened to it and is not touched again.
func (s *Server) ReleaseHold(ctx context.Context, req *wire.ReleaseHoldRequest) (*wire.ReleaseHoldResponse, error) {
	sess, err := s.open(ctx, req.GetSessionId())
	if err != nil {
		return nil, err
	}
	if err := sess.Settle(ctx); err != nil {
		return nil, translate(ctx, err)
	}
	resolved, err := sess.Release(req.GetRuleId())
	if err != nil {
		return nil, translate(ctx, err)
	}
	out := &wire.ReleaseHoldResponse{}
	for _, r := range resolved {
		resolution := &wire.HoldResolution{
			HoldId: r.Hold.ID(), RequestId: r.Hold.Request(), State: holdStateEnum(r.Resolution.State), Cause: holdCauseEnum(r.Resolution.Cause),
		}
		if d := r.Delivery; d != nil {
			resolution.Delivery = deliveryWire(d.Outcome, d.PeerClose, d.Attempt, d.ErrorClass)
		}
		out.Holds = append(out.Holds, resolution)
	}
	return out, nil
}

// retentionBound is the retention bound of a response retained across the peer's close: at least 1 ms and at most the longest
// stall, never 0 and never silently clamped.
func retentionBound(millis uint32) (time.Duration, error) {
	if millis < 1 || millis > session.MaxStallBoundMillis {
		return 0, fmt.Errorf("a retention bound is 1 to %d ms: %d", session.MaxStallBoundMillis, millis)
	}
	return time.Duration(millis) * time.Millisecond, nil
}

// deliveryWire is the wire form of what became of a retained response's write, nil for a response that was not retained.
func deliveryWire(outcome, peerClose, attempt, errorClass string) *wire.ResponseDelivery {
	if outcome == "" {
		return nil
	}
	out := &wire.ResponseDelivery{}
	switch outcome {
	case hold.DeliveryWritten:
		out.Outcome = wire.ResponseDeliveryOutcome_RESPONSE_DELIVERY_OUTCOME_WRITTEN
	case hold.DeliveryWriteFailed:
		out.Outcome = wire.ResponseDeliveryOutcome_RESPONSE_DELIVERY_OUTCOME_WRITE_FAILED
	case hold.DeliveryPeerClosed:
		out.Outcome = wire.ResponseDeliveryOutcome_RESPONSE_DELIVERY_OUTCOME_PEER_CLOSED
	}
	switch peerClose {
	case hold.PeerFIN:
		k := wire.PeerCloseKind_PEER_CLOSE_KIND_FIN
		out.PeerClose = &k
	case hold.PeerRST:
		k := wire.PeerCloseKind_PEER_CLOSE_KIND_RST
		out.PeerClose = &k
	case hold.PeerReadError:
		k := wire.PeerCloseKind_PEER_CLOSE_KIND_READ_ERROR
		out.PeerClose = &k
	}
	switch attempt {
	case hold.AttemptNone:
		out.Attempt = wire.WriteAttempt_WRITE_ATTEMPT_NOT_ATTEMPTED
	case hold.AttemptAccepted:
		out.Attempt = wire.WriteAttempt_WRITE_ATTEMPT_ACCEPTED
	case hold.AttemptFailed:
		out.Attempt = wire.WriteAttempt_WRITE_ATTEMPT_FAILED
	}
	if errorClass != "" {
		out.ErrorClass = &errorClass
	}
	return out
}

func holdStateEnum(s hold.State) wire.HoldState {
	switch s {
	case hold.Released:
		return wire.HoldState_HOLD_STATE_RELEASED
	case hold.Discarded:
		return wire.HoldState_HOLD_STATE_DISCARDED
	}
	return wire.HoldState_HOLD_STATE_UNSPECIFIED
}

func holdStateToken(token string) wire.HoldState {
	switch token {
	case hold.Released.String():
		return wire.HoldState_HOLD_STATE_RELEASED
	case hold.Discarded.String():
		return wire.HoldState_HOLD_STATE_DISCARDED
	}
	return wire.HoldState_HOLD_STATE_UNSPECIFIED
}

func holdCauseEnum(c hold.Cause) wire.HoldCause {
	switch c {
	case hold.CauseRelease:
		return wire.HoldCause_HOLD_CAUSE_RELEASE_REQUESTED
	case hold.CauseConnectionLost:
		return wire.HoldCause_HOLD_CAUSE_CONNECTION_LOST
	case hold.CauseSessionClosed:
		return wire.HoldCause_HOLD_CAUSE_SESSION_CLOSED
	case hold.CauseBoundExpired:
		return wire.HoldCause_HOLD_CAUSE_BOUND_EXPIRED
	case hold.CauseRetentionExpired:
		return wire.HoldCause_HOLD_CAUSE_RETENTION_EXPIRED
	}
	return wire.HoldCause_HOLD_CAUSE_UNSPECIFIED
}

func (s *Server) ExecuteMutation(ctx context.Context, req *wire.ExecuteMutationRequest) (*wire.ExecuteMutationResponse, error) {
	sess, err := s.open(ctx, req.GetSessionId())
	if err != nil {
		return nil, err
	}
	if err := sess.Settle(ctx); err != nil {
		return nil, translate(ctx, err)
	}
	mut := req.GetMutation()
	var err2 error
	// The id the add actually allocated, kept only so a result-bearing request can report it. Never guessed afterwards.
	allocated := int32(-1)
	if req.GetWantResult() {
		kind := mutationKind(mut)
		if !slices.Contains(capability.ResultKinds, kind) || len(capability.Missing([]string{capability.MutationResultID(kind)})) > 0 {
			// Before any change: the request for a result is refused, not run and then answered with a guess.
			return nil, missing(ctx, &session.MissingError{IDs: []string{capability.MutationResultID(kind)},
				Reason: "this backend does not report the established effect of this mutation"})
		}
	}
	switch {
	case mut.GetMoveLeader() != nil:
		p := mut.GetMoveLeader().GetPartition()
		if p == nil {
			return nil, invalid(ctx, "a leader move names no partition")
		}
		err2 = sess.MoveLeader(p.GetTopic(), int32(p.GetPartition()), int32(mut.GetMoveLeader().GetNewLeader()))
	case mut.GetAdvanceLogStart() != nil:
		p := mut.GetAdvanceLogStart().GetPartition()
		if p == nil {
			return nil, invalid(ctx, "a log start advance names no partition")
		}
		err2 = sess.AdvanceLogStart(p.GetTopic(), int32(p.GetPartition()), mut.GetAdvanceLogStart().GetOffset())
	case mut.GetRehashCoordinators() != nil:
		err2 = sess.RehashCoordinators()
	case mut.GetMoveGroupCoordinator() != nil:
		move := mut.GetMoveGroupCoordinator()
		to, err := coordinatorDestination(move.GetGroup(), "group", move.BrokerId)
		if err != nil {
			return nil, invalid(ctx, "%s", err.Error())
		}
		err2 = sess.MoveGroupCoordinator(move.GetGroup(), to)
	case mut.GetMoveTransactionCoordinator() != nil:
		move := mut.GetMoveTransactionCoordinator()
		to, err := coordinatorDestination(move.GetTransactionalId(), "transactional id", move.BrokerId)
		if err != nil {
			return nil, invalid(ctx, "%s", err.Error())
		}
		err2 = sess.MoveTransactionCoordinator(move.GetTransactionalId(), to)
	case mut.GetSetFollowers() != nil:
		set := mut.GetSetFollowers()
		p := set.GetPartition()
		if p == nil || p.GetTopic() == "" {
			return nil, invalid(ctx, "a follower change names no partition")
		}
		followers := make([]int32, 0, len(set.GetFollowerIds()))
		for _, id := range set.GetFollowerIds() {
			if id > math.MaxInt32 {
				return nil, invalid(ctx, "broker id %d is not a valid broker id", id)
			}
			followers = append(followers, int32(id))
		}
		err2 = sess.SetFollowers(p.GetTopic(), int32(p.GetPartition()), followers)
	case mut.GetCompactLogs() != nil:
		err2 = sess.CompactLogs()
	case mut.GetSetAdvertisedHost() != nil:
		set := mut.GetSetAdvertisedHost()
		if set.GetBrokerId() > math.MaxInt32 {
			return nil, invalid(ctx, "broker id %d is not a valid broker id", set.GetBrokerId())
		}
		var host *string
		if set.Host != nil {
			h := set.GetHost()
			host = &h
		}
		err2 = sess.SetAdvertisedHost(int32(set.GetBrokerId()), host)
	case mut.GetSetController() != nil:
		if mut.GetSetController().GetBrokerId() > math.MaxInt32 {
			return nil, invalid(ctx, "broker id %d is not a valid broker id", mut.GetSetController().GetBrokerId())
		}
		err2 = sess.SetController(int32(mut.GetSetController().GetBrokerId()))
	case mut.GetSetControllerForwarding() != nil:
		err2 = sess.SetControllerForwarding(mut.GetSetControllerForwarding().GetEnabled())
	case mut.GetAcquireResponseSnapshot() != nil:
		acq := mut.GetAcquireResponseSnapshot()
		if acq.GetSnapshot() == "" {
			return nil, invalid(ctx, "an acquisition names its snapshot")
		}
		var request cluster.SnapshotRequest
		switch {
		case acq.GetMetadata() != nil && acq.GetMetadata().GetTopic() != "":
			request.Topic = acq.GetMetadata().GetTopic()
		case acq.GetCoordinator() != nil && acq.GetCoordinator().GetGroup() != "":
			request.Group = acq.GetCoordinator().GetGroup()
		default:
			return nil, invalid(ctx, "an acquisition names the topic of a Metadata answer or the group of a FindCoordinator answer")
		}
		err2 = sess.AcquireResponseSnapshot(ctx, acq.GetSnapshot(), request)
	case mut.GetReplaceTlsCertificate() != nil:
		swap := mut.GetReplaceTlsCertificate()
		if swap.GetCertificateChainPem() == "" || swap.GetPrivateKeyPem() == "" {
			return nil, invalid(ctx, "a certificate replacement names a certificate chain and a private key")
		}
		err2 = sess.ReplaceTLSCertificate(swap.GetCertificateChainPem(), swap.GetPrivateKeyPem())
		if errors.Is(err2, cluster.ErrNoTLS) {
			return nil, invalid(ctx, "the cluster does not terminate TLS, so it has no certificate to replace")
		}
	case mut.GetChangeScramCredential() != nil:
		change := mut.GetChangeScramCredential()
		var mechanism cluster.ScramMechanism
		switch change.GetMechanism() {
		case wire.SaslMechanism_SASL_MECHANISM_SCRAM_SHA_256:
			mechanism = cluster.ScramSHA256
		case wire.SaslMechanism_SASL_MECHANISM_SCRAM_SHA_512:
			mechanism = cluster.ScramSHA512
		default:
			return nil, invalid(ctx, "a credential is changed for SCRAM-SHA-256 or SCRAM-SHA-512")
		}
		if change.GetUser() == "" || change.GetPassword() == "" {
			return nil, invalid(ctx, "a credential change names a user and a password")
		}
		err2 = sess.ChangeScramCredential(ctx, mechanism, change.GetUser(), change.GetPassword())
	case mut.GetSetApiVersionCeiling() != nil:
		set := mut.GetSetApiVersionCeiling()
		if set.GetApiKey() < 0 || set.GetApiKey() > math.MaxInt16 {
			return nil, invalid(ctx, "api key %d is not a Kafka API key", set.GetApiKey())
		}
		var broker *int32
		if set.BrokerId != nil {
			if set.GetBrokerId() > math.MaxInt32 {
				return nil, invalid(ctx, "broker id %d is not a valid broker id", set.GetBrokerId())
			}
			b := int32(set.GetBrokerId())
			broker = &b
		}
		var max *int16
		if set.MaxVersion != nil {
			if set.GetMaxVersion() < 0 || set.GetMaxVersion() > math.MaxInt16 {
				return nil, invalid(ctx, "max version %d is not a Kafka API version", set.GetMaxVersion())
			}
			m := int16(set.GetMaxVersion())
			max = &m
		}
		err2 = sess.SetApiVersionCeiling(broker, int16(set.GetApiKey()), max)
	case mut.GetSetBrokerAvailability() != nil:
		set := mut.GetSetBrokerAvailability()
		if set.GetBrokerId() > math.MaxInt32 {
			return nil, invalid(ctx, "broker id %d is not a valid broker id", set.GetBrokerId())
		}
		var a cluster.Availability
		switch set.GetAvailability() {
		case wire.BrokerAvailability_BROKER_AVAILABILITY_AVAILABLE:
			a = cluster.Available
		case wire.BrokerAvailability_BROKER_AVAILABILITY_UNAVAILABLE:
			a = cluster.Unavailable
		case wire.BrokerAvailability_BROKER_AVAILABILITY_CRASHED:
			a = cluster.Crashed
		default:
			return nil, invalid(ctx, "the broker availability is unspecified or not known to this version")
		}
		err2 = sess.SetBrokerAvailability(int32(set.GetBrokerId()), a)
	case mut.GetCloseBrokerConnections() != nil:
		if mut.GetCloseBrokerConnections().GetBrokerId() > math.MaxInt32 {
			return nil, invalid(ctx, "broker id %d is not a valid broker id", mut.GetCloseBrokerConnections().GetBrokerId())
		}
		err2 = sess.CloseBrokerConnections(int32(mut.GetCloseBrokerConnections().GetBrokerId()))
	case mut.GetCreateTopic() != nil:
		t := mut.GetCreateTopic()
		if t.GetName() == "" || t.GetPartitions() < 1 {
			return nil, invalid(ctx, "topic %q needs a name and at least one partition", t.GetName())
		}
		err2 = sess.CreateTopic(t.GetName(), int32(t.GetPartitions()), t.GetConfigs())
	case mut.GetAddBroker() != nil:
		id := int32(-1)
		if mut.GetAddBroker().BrokerId != nil {
			// Only absence selects the next id: an id that does not fit an int32 is never wrapped into one.
			if mut.GetAddBroker().GetBrokerId() > math.MaxInt32 {
				return nil, invalid(ctx, "broker id %d is not a valid broker id", mut.GetAddBroker().GetBrokerId())
			}
			id = int32(mut.GetAddBroker().GetBrokerId())
		}
		allocated, err2 = sess.AddBroker(id, mut.GetAddBroker().GetNewEndpoint())
	case mut.GetRemoveBroker() != nil:
		if mut.GetRemoveBroker().GetBrokerId() > math.MaxInt32 {
			return nil, invalid(ctx, "broker id %d is not a valid broker id", mut.GetRemoveBroker().GetBrokerId())
		}
		err2 = sess.RemoveBroker(int32(mut.GetRemoveBroker().GetBrokerId()))
	case mut.GetDeleteTopic() != nil:
		err2 = sess.DeleteTopic(mut.GetDeleteTopic().GetTopic())
	case mut.GetExpandPartitions() != nil:
		err2 = sess.ExpandPartitions(mut.GetExpandPartitions().GetTopic(), int32(mut.GetExpandPartitions().GetPartitions()))
	default:
		return nil, invalid(ctx, "the mutation names no known kind")
	}
	if err := err2; err != nil {
		var m *session.MissingError
		if errors.As(err, &m) {
			return nil, missing(ctx, m)
		}
		// not-found, already-exists and invalid-argument for what a mutation refuses; internal for the rest.
		return nil, translate(ctx, err)
	}
	if !req.GetWantResult() {
		return &wire.ExecuteMutationResponse{}, nil
	}
	// The mutation returned success, so its effect is established; an add reports the identity it allocated, zero included.
	if mut.GetAddBroker() != nil {
		return &wire.ExecuteMutationResponse{Effect: &wire.ExecuteMutationResponse_BrokerAdded{
			BrokerAdded: &wire.AddedBrokerEffect{BrokerId: &allocated}}}, nil
	}
	return &wire.ExecuteMutationResponse{Effect: &wire.ExecuteMutationResponse_Applied{Applied: &wire.AppliedEffect{}}}, nil
}

// mutationKind is the stable kebab-case kind of a mutation, as the Java side names it (ClusterMutation.kind()).
func mutationKind(mut *wire.ClusterMutation) string {
	switch {
	case mut.GetAddBroker() != nil:
		return "add-broker"
	case mut.GetRemoveBroker() != nil:
		return "remove-broker"
	case mut.GetCreateTopic() != nil:
		return "create-topic"
	case mut.GetDeleteTopic() != nil:
		return "delete-topic"
	case mut.GetMoveLeader() != nil:
		return "move-leader"
	default:
		return "unknown"
	}
}

// --- observation ---

// Observe serves one observation. The client opens the stream with a start and then grants credit;
// an event is taken from the recorder only against credit, so a subscriber that is slow, or has not
// asked for more, makes its own subscription lag and, once retention runs out, fail. Transport windows
// are measured in bytes and cannot do that for small events.
func (s *Server) Observe(stream grpc.BidiStreamingServer[wire.ObserveClientMessage, wire.ObserveResponse]) error {
	ctx := stream.Context()
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	start := first.GetStart()
	if start == nil {
		return invalid(ctx, "the first message of an observation must be its start")
	}
	sess, err := s.open(ctx, start.GetSessionId())
	if err != nil {
		return err
	}
	var pos recorder.Position
	switch p := start.GetPosition().(type) {
	case *wire.ObserveRequest_From_:
		if p.From.GetSequence() < 1 {
			return invalid(ctx, "sequences start at 1")
		}
		pos = recorder.From(uint64(p.From.GetSequence()))
	case *wire.ObserveRequest_Live_:
		pos = recorder.Live()
	default:
		return invalid(ctx, "an observation needs a position")
	}
	sub, err := sess.Recorder().SubscribeOpen(pos)
	if err != nil {
		return observationError(ctx, err)
	}
	defer sub.Close()

	// Subscribed is sent first and alone, with the position fixed when the subscription was registered.
	next := int64(sub.Position())
	if err := stream.Send(&wire.ObserveResponse{Message: &wire.ObserveResponse_Subscribed_{
		Subscribed: &wire.ObserveResponse_Subscribed{NextSequence: &next}}}); err != nil {
		return err
	}

	credit := newCredit()
	go func() {
		for {
			msg, err := stream.Recv()
			if err != nil {
				if errors.Is(err, io.EOF) {
					// Client half-close is not proof that the recorder drained.
					err = invalid(ctx, "observation credit stream ended before the recorder drained")
				}
				credit.stop(err)
				return
			}
			c := msg.GetCredit()
			if c == nil || c.GetEvents() == 0 {
				credit.stop(invalid(ctx, "after its start an observation sends only credit, and never zero"))
				return
			}
			credit.grant(uint64(c.GetEvents()))
		}
	}()

	for {
		if err := credit.take(ctx, sub); errors.Is(err, io.EOF) {
			return nil
		} else if err != nil {
			if ctx.Err() != nil {
				return status.FromContextError(ctx.Err()).Err()
			}
			if errors.Is(err, recorder.ErrRecorderFailed) || errors.Is(err, recorder.ErrObservationLost) {
				return observationError(ctx, err)
			}
			return err
		}
		ev, err := sub.Next(ctx)
		switch {
		case err == nil:
			if err := stream.Send(&wire.ObserveResponse{Message: &wire.ObserveResponse_Event{Event: eventOf(ev)}}); err != nil {
				return err
			}
		case errors.Is(err, io.EOF):
			return nil // the session closed and everything it recorded was delivered
		case ctx.Err() != nil:
			return status.FromContextError(ctx.Err()).Err()
		default:
			return observationError(ctx, err)
		}
	}
}

// credit is the number of events a client has allowed the backend to send. It saturates instead of
// overflowing, and take waits for it without holding anything the recorder needs.
type credit struct {
	mu   sync.Mutex
	n    uint64
	wake chan struct{}
	err  error
}

func newCredit() *credit { return &credit{wake: make(chan struct{})} }

func (c *credit) grant(n uint64) {
	c.mu.Lock()
	if c.n > math.MaxUint64-n {
		c.n = math.MaxUint64
	} else {
		c.n += n
	}
	c.signalLocked()
	c.mu.Unlock()
}

func (c *credit) stop(err error) {
	c.mu.Lock()
	if c.err == nil {
		c.err = err
	}
	c.signalLocked()
	c.mu.Unlock()
}

func (c *credit) signalLocked() {
	close(c.wake)
	c.wake = make(chan struct{})
}

// take spends event credit only after checking the recorder's terminal state. Terminal
// signals do not require credit. Waiting on the recorder's notification cannot miss a failure.
func (c *credit) take(ctx context.Context, sub *recorder.Subscription) error {
	for {
		terminal, changed := sub.TerminalOrChange()
		if terminal != nil {
			return terminal
		}
		c.mu.Lock()
		if c.err != nil {
			err := c.err
			c.mu.Unlock()
			return err
		}
		if c.n > 0 {
			if c.n != math.MaxUint64 {
				c.n--
			}
			c.mu.Unlock()
			return nil
		}
		wake := c.wake
		c.mu.Unlock()
		select {
		case <-wake:
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// observationError maps a recorder failure; a loss carries both sequences.
func observationError(ctx context.Context, err error) error {
	if errors.Is(err, recorder.ErrClosed) {
		return refuse(ctx, codes.NotFound, wire.ControlError_KIND_NOT_FOUND, "the session observation log is closed")
	}
	var lost *recorder.LostError
	if errors.As(err, &lost) {
		return fail(ctx, codes.OutOfRange, &wire.ControlError{
			Kind: wire.ControlError_KIND_OBSERVATION_LOST, Message: err.Error(),
			RequestedSequence: int64(lost.Requested), OldestRetainedSequence: int64(lost.Oldest)})
	}
	return internal(ctx, codes.Internal, "%v", err)
}

// partitionOf is the wire form of a partition an event refers to.
func partitionOf(p recorder.PartitionRef) *wire.PartitionReference {
	ref := &wire.PartitionReference{Partition: uint32(p.Partition)}
	if p.Topic.Name != "" {
		ref.Topic = &wire.PartitionReference_TopicName{TopicName: p.Topic.Name}
	} else {
		ref.Topic = &wire.PartitionReference_TopicId{TopicId: p.Topic.UnresolvedID}
	}
	return ref
}

// producerOf is the wire form of a request's producer identity: unset when none was reported.
func producerOf(p *recorder.ProducerRef) *wire.ProducerIdentity {
	if p == nil {
		return nil
	}
	out := &wire.ProducerIdentity{
		ProducerId:       p.ProducerID,
		ProducerEpoch:    int32(p.ProducerEpoch),
		TransactionalId:  p.TransactionalID,
		BatchesTruncated: p.BatchesTruncated,
	}
	for _, b := range p.Batches {
		out.Batches = append(out.Batches, &wire.ProducerIdentity_ProducedBatch{Partition: partitionOf(b.Partition), BaseSequence: b.BaseSequence})
	}
	return out
}

// fetchSessionOf is the wire form of a request's fetch session: unset when none was reported.
func fetchSessionOf(s *recorder.FetchSessionRef) *wire.FetchSession {
	if s == nil {
		return nil
	}
	return &wire.FetchSession{SessionId: s.ID, SessionEpoch: s.Epoch, ForgottenPartitions: uint32(s.Forgotten)}
}

// groupMemberOf is the wire form of a request's group identity: unset fields were not carried.
func groupMemberOf(g *recorder.GroupRef) *wire.GroupMember {
	if g == nil {
		return nil
	}
	return &wire.GroupMember{GroupId: g.Group, MemberId: g.MemberID, InstanceId: g.InstanceID, Generation: g.Generation, MemberEpoch: g.MemberEpoch, GenerationOrMemberEpoch: g.GenerationOrMemberEpoch}
}

// requestDetailsOf is the wire form of the details of a request: unset when none was reported, and a member is set exactly
// when the request kind and version carried it.
func requestDetailsOf(d *recorder.DetailsRef) *wire.RequestDetails {
	if d == nil {
		return nil
	}
	out := &wire.RequestDetails{}
	if k := d.CoordinatorKeys; k != nil {
		keys := &wire.CoordinatorKeys{Keys: k.Keys, Truncated: k.Truncated}
		if k.KeyType != nil {
			t := int32(*k.KeyType)
			keys.KeyType = &t
		}
		out.CoordinatorKeys = keys
	}
	if g := d.Groups; g != nil {
		out.Groups = &wire.RequestGroups{Groups: g.Groups, Truncated: g.Truncated}
	}
	if t := d.Topics; t != nil {
		topics := &wire.RequestTopics{AllTopics: t.AllTopics, Truncated: t.Truncated}
		for _, target := range t.Targets {
			w := &wire.RequestTopics_Target{}
			if target.Topic.Name != "" {
				w.Topic = &wire.RequestTopics_Target_TopicName{TopicName: target.Topic.Name}
			} else {
				w.Topic = &wire.RequestTopics_Target_TopicId{TopicId: target.Topic.UnresolvedID}
			}
			if target.Partition != nil {
				p := uint32(*target.Partition)
				w.Partition = &p
			}
			topics.Targets = append(topics.Targets, w)
		}
		out.Topics = topics
	}
	if c := d.ProduceCompression; c != nil {
		compression := &wire.ProduceCompression{Truncated: c.Truncated}
		for _, b := range c.Batches {
			compression.Batches = append(compression.Batches, &wire.ProduceCompression_BatchCodec{Partition: partitionOf(b.Partition), Codec: int32(b.Codec)})
		}
		out.ProduceCompression = compression
	}
	out.EndTxnCommit = d.EndTxnCommit
	return out
}

// responseErrorsOf is the wire form of what a response reported: unset when nothing was reported.
func responseErrorsOf(r *recorder.ResponseErrorsRef) *wire.ResponseErrors {
	if r == nil {
		return nil
	}
	out := &wire.ResponseErrors{EntitiesTruncated: r.EntitiesTruncated}
	if r.TopLevel != nil {
		code := int32(*r.TopLevel)
		out.TopLevelErrorCode = &code
	}
	topic := func(t recorder.TopicRef) *wire.ResponseErrors_TopicEntity {
		if t.Name != "" {
			return &wire.ResponseErrors_TopicEntity{Topic: &wire.ResponseErrors_TopicEntity_TopicName{TopicName: t.Name}}
		}
		return &wire.ResponseErrors_TopicEntity{Topic: &wire.ResponseErrors_TopicEntity_TopicId{TopicId: t.UnresolvedID}}
	}
	for _, e := range r.Entities {
		ent := &wire.ResponseErrors_EntityError{ErrorCode: int32(e.Code)}
		if e.Group != "" {
			group := e.Group
			ent.GroupScope = &group
		}
		switch e.Kind {
		case recorder.EntityPartition:
			ent.Entity = &wire.ResponseErrors_EntityError_Partition{Partition: partitionOf(recorder.PartitionRef{Topic: e.Topic, Partition: e.Partition})}
		case recorder.EntityTopic:
			ent.Entity = &wire.ResponseErrors_EntityError_Topic{Topic: topic(e.Topic)}
		case recorder.EntityGroup:
			ent.Entity = &wire.ResponseErrors_EntityError_GroupId{GroupId: e.Key}
		case recorder.EntityResource:
			ent.Entity = &wire.ResponseErrors_EntityError_ConfigResource{ConfigResource: &wire.ResponseErrors_ConfigResource{
				ResourceType: int32(e.ResourceType), Name: e.Key}}
		default:
			ent.Entity = &wire.ResponseErrors_EntityError_CoordinatorKey{CoordinatorKey: e.Key}
		}
		out.Entities = append(out.Entities, ent)
	}
	return out
}

func eventOf(e recorder.Event) *wire.ScenarioEvent {
	out := &wire.ScenarioEvent{
		EventId:   e.ID(),
		Sequence:  int64(e.Seq),
		Timestamp: timestamppb.New(e.Time),
	}
	if e.CausedBy > 0 {
		cause := "evt-" + strconv.FormatUint(e.CausedBy, 10)
		out.CausedBy = &cause
	}
	switch e.Kind {
	case recorder.KindRuleArmed:
		out.Body = &wire.ScenarioEvent_RuleArmed_{RuleArmed: &wire.ScenarioEvent_RuleArmed{RuleId: e.RuleID, Arming: armingOf(e.Arming)}}
	case recorder.KindRequestObserved:
		ro := &wire.ScenarioEvent_RequestObserved{
			RequestId: e.RequestID, ApiKey: int32(e.API), ApiVersion: int32(e.Version), Broker: e.Broker,
			PartitionsTruncated: e.PartitionsTruncated,
		}
		for _, p := range e.Partitions {
			ro.Partitions = append(ro.Partitions, partitionOf(p))
		}
		ro.Producer = producerOf(e.Producer)
		ro.FetchSession = fetchSessionOf(e.FetchSession)
		ro.GroupMember = groupMemberOf(e.Group)
		ro.Details = requestDetailsOf(e.Details)
		ro.ResponseAttributionUnknown = e.ResponseAttributionUnknown
		if e.ConnectionID != "" {
			ro.ConnectionId = &e.ConnectionID
		}
		if e.Bytes != nil {
			n := uint32(*e.Bytes)
			ro.RequestBytes = &n
		}
		if e.ProduceAcks != nil {
			acks := int32(*e.ProduceAcks)
			ro.ProduceAcks = &acks
		}
		out.Body = &wire.ScenarioEvent_RequestObserved_{RequestObserved: ro}
	case recorder.KindRuleMatched:
		out.Body = &wire.ScenarioEvent_RuleMatched_{RuleMatched: &wire.ScenarioEvent_RuleMatched{
			RuleId: e.RuleID, RequestId: e.RequestID, ScopeKey: e.ScopeKey, Arming: armingOf(e.Arming)}}
	case recorder.KindFaultApplied:
		fa := &wire.ScenarioEvent_FaultApplied{
			RuleId: e.RuleID, RequestId: e.RequestID, Phase: phaseEnum(e.Phase), ActionKind: e.ActionKind, Arming: armingOf(e.Arming)}
		switch e.Mechanism {
		case recorder.MechanismResponseInjection:
			fa.Mechanism = wire.FaultMechanism_FAULT_MECHANISM_RESPONSE_INJECTION.Enum()
		case recorder.MechanismTransportInterference:
			fa.Mechanism = wire.FaultMechanism_FAULT_MECHANISM_TRANSPORT_INTERFERENCE.Enum()
		case recorder.MechanismRequestScheduling:
			fa.Mechanism = wire.FaultMechanism_FAULT_MECHANISM_REQUEST_SCHEDULING.Enum()
		case recorder.MechanismBrokerStateMutation:
			fa.Mechanism = wire.FaultMechanism_FAULT_MECHANISM_BROKER_STATE_MUTATION.Enum()
		}
		switch e.ErrorOrigin {
		case recorder.OriginSynthetic:
			fa.ErrorOrigin = wire.FaultErrorOrigin_FAULT_ERROR_ORIGIN_SYNTHETIC.Enum()
		case recorder.OriginBroker:
			fa.ErrorOrigin = wire.FaultErrorOrigin_FAULT_ERROR_ORIGIN_BROKER.Enum()
		}
		out.Body = &wire.ScenarioEvent_FaultApplied_{FaultApplied: fa}
	case recorder.KindResponseWritten:
		rw := &wire.ScenarioEvent_ResponseWritten{RequestId: e.RequestID}
		if e.ErrorCode != nil {
			code := int32(*e.ErrorCode)
			rw.ErrorCode = &code
		}
		rw.Errors = responseErrorsOf(e.Errors)
		if e.ConnectionID != "" {
			rw.ConnectionId = &e.ConnectionID
		}
		if e.Bytes != nil {
			n := uint32(*e.Bytes)
			rw.ResponseBytes = &n
		}
		out.Body = &wire.ScenarioEvent_ResponseWritten_{ResponseWritten: rw}
	case recorder.KindRequestHoldResolved:
		out.Body = &wire.ScenarioEvent_RequestHoldResolved_{RequestHoldResolved: &wire.ScenarioEvent_RequestHoldResolved{
			HoldId: e.HoldID, RuleId: e.RuleID, RequestId: e.RequestID, ConnectionId: e.ConnectionID,
			State: holdStateToken(e.HoldState), Cause: holdCauseEnum(hold.Cause(e.HoldCause)), Arming: armingOf(e.Arming)}}
	case recorder.KindResponseWithheld:
		out.Body = &wire.ScenarioEvent_ResponseWithheld_{ResponseWithheld: &wire.ScenarioEvent_ResponseWithheld{
			HoldId: e.HoldID, RuleId: e.RuleID, RequestId: e.RequestID, Arming: armingOf(e.Arming)}}
	case recorder.KindResponseReleased:
		out.Body = &wire.ScenarioEvent_ResponseReleased_{ResponseReleased: &wire.ScenarioEvent_ResponseReleased{
			HoldId: e.HoldID, RequestId: e.RequestID, State: holdStateToken(e.HoldState), Cause: holdCauseEnum(hold.Cause(e.HoldCause)),
			Delivery: deliveryWire(e.DeliveryOutcome, e.DeliveryPeerClose, e.DeliveryAttempt, e.DeliveryErrorClass)}}
	case recorder.KindControllerRequestDelegated:
		out.Body = &wire.ScenarioEvent_ControllerRequestDelegated_{ControllerRequestDelegated: &wire.ScenarioEvent_ControllerRequestDelegated{
			RequestId: e.RequestID, ApiKey: int32(e.API), FromBroker: uint32(e.Broker), ToBroker: uint32(e.DelegatedTo)}}
	case recorder.KindControllerMoved:
		out.Body = &wire.ScenarioEvent_ControllerMoved_{ControllerMoved: &wire.ScenarioEvent_ControllerMoved{
			FromBroker: uint32(e.Broker), ToBroker: uint32(e.DelegatedTo)}}
	case recorder.KindResponseSnapshotAcquired:
		out.Body = &wire.ScenarioEvent_ResponseSnapshotAcquired_{ResponseSnapshotAcquired: &wire.ScenarioEvent_ResponseSnapshotAcquired{
			Snapshot: e.Snapshot, ApiKey: int32(e.API), ApiVersion: int32(e.Version)}}
	case recorder.KindConnectionStalled:
		out.Body = &wire.ScenarioEvent_ConnectionStalled_{ConnectionStalled: &wire.ScenarioEvent_ConnectionStalled{
			RuleId: e.RuleID, ConnectionId: &e.ConnectionID}}
	case recorder.KindConnectionClosed:
		cc := &wire.ScenarioEvent_ConnectionClosed{Reason: closeReasonEnum(e.CloseReason)}
		if e.RequestID != "" {
			cc.RequestId = &e.RequestID
		}
		if e.ConnectionID != "" {
			cc.ConnectionId = &e.ConnectionID
		}
		out.Body = &wire.ScenarioEvent_ConnectionClosed_{ConnectionClosed: cc}
	}
	return out
}

// --- translation of requests ---

func clusterSpec(s *wire.ClusterSpec) (cluster.Spec, error) {
	if s == nil {
		return cluster.Spec{}, errors.New("no cluster specification")
	}
	if s.GetKafkaRelease() == nil {
		return cluster.Spec{}, errors.New("the cluster specification names no Kafka release")
	}
	out := cluster.Spec{
		Brokers: int(s.GetBrokers()), Major: int(s.GetKafkaRelease().GetMajor()), Minor: int(s.GetKafkaRelease().GetMinor()),
		Settings: s.GetBrokerSettings(),
	}
	if e := s.GetEndpoints(); e != nil {
		out.Endpoints = cluster.Endpoints{BindHost: e.GetBindHost(), AdvertisedHost: e.GetAdvertisedHost(), BasePort: int(e.GetBasePort())}
	}
	if t := s.GetSecurity().GetTls(); t != nil {
		// The error never carries the material: crypto/tls reports what was wrong with the key pair, not the key.
		pair, err := tls.X509KeyPair([]byte(t.GetCertificateChainPem()), []byte(t.GetPrivateKeyPem()))
		if err != nil {
			return out, errors.New("the TLS certificate chain and private key are not a usable key pair")
		}
		out.TLS = &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12}
	}
	if sa := s.GetSecurity().GetSasl(); sa != nil {
		spec, err := saslSpec(sa)
		if err != nil {
			return out, err
		}
		out.SASL = spec
	}
	if out.Brokers < 1 {
		return out, errors.New("a cluster needs at least one broker")
	}
	if err := out.Endpoints.Validate(out.Brokers); err != nil {
		return out, err
	}
	for _, t := range s.GetTopics() {
		if t.GetName() == "" || t.GetPartitions() < 1 {
			return out, fmt.Errorf("topic %q needs a name and at least one partition", t.GetName())
		}
		out.Topics = append(out.Topics, cluster.Topic{Name: t.GetName(), Partitions: int32(t.GetPartitions()), Configs: t.GetConfigs()})
	}
	if a := s.GetTopicAutoCreation(); a.GetEnabled() {
		if a.GetPartitions() < 1 {
			return out, errors.New("an auto-created topic needs at least one partition")
		}
		out.AutoCreate = cluster.AutoCreate{Enabled: true, Partitions: int32(a.GetPartitions())}
	}
	return out, nil
}

// saslSpec translates the authentication and authorisation of a specification. Every refusal is worded without
// the user's secret: an error here reaches the client and the log.
func saslSpec(s *wire.SaslSpec) (*cluster.SASL, error) {
	if len(s.GetUsers()) == 0 {
		return nil, errors.New("SASL needs at least one user")
	}
	out := &cluster.SASL{Authorisation: s.GetAuthorisation()}
	seen := map[string]bool{}
	for _, u := range s.GetUsers() {
		if u.GetName() == "" || u.GetPassword() == "" {
			return nil, errors.New("a SASL user needs a name and a password")
		}
		if seen[u.GetName()] {
			return nil, fmt.Errorf("SASL user %q is listed twice", u.GetName())
		}
		seen[u.GetName()] = true
		var mech string
		switch u.GetMechanism() {
		case wire.SaslMechanism_SASL_MECHANISM_PLAIN:
			mech = "PLAIN"
		case wire.SaslMechanism_SASL_MECHANISM_SCRAM_SHA_256:
			mech = "SCRAM-SHA-256"
		case wire.SaslMechanism_SASL_MECHANISM_SCRAM_SHA_512:
			mech = "SCRAM-SHA-512"
		default:
			return nil, fmt.Errorf("SASL user %q has no known mechanism", u.GetName())
		}
		user := cluster.SASLUser{Mechanism: mech, Name: u.GetName(), Password: u.GetPassword(), Superuser: u.GetSuperuser()}
		if len(u.GetAcls()) > 0 && !s.GetAuthorisation() {
			return nil, fmt.Errorf("user %q has ACL entries but authorisation is off", u.GetName())
		}
		for _, a := range u.GetAcls() {
			entry, err := aclEntry(a)
			if err != nil {
				return nil, fmt.Errorf("user %q: %w", u.GetName(), err)
			}
			user.ACLs = append(user.ACLs, entry)
		}
		out.Users = append(out.Users, user)
	}
	return out, nil
}

func aclEntry(a *wire.AclEntry) (cluster.ACL, error) {
	var out cluster.ACL
	switch a.GetResource() {
	case wire.AclResource_ACL_RESOURCE_TOPIC:
		out.Resource = cluster.ACLTopic
	case wire.AclResource_ACL_RESOURCE_GROUP:
		out.Resource = cluster.ACLGroup
	case wire.AclResource_ACL_RESOURCE_CLUSTER:
		out.Resource = cluster.ACLCluster
	case wire.AclResource_ACL_RESOURCE_TRANSACTIONAL_ID:
		out.Resource = cluster.ACLTransactionalID
	default:
		return out, errors.New("an ACL entry has no known resource")
	}
	switch a.GetPattern() {
	case wire.AclPattern_ACL_PATTERN_LITERAL:
		out.Prefixed = false
	case wire.AclPattern_ACL_PATTERN_PREFIXED:
		out.Prefixed = true
	default:
		return out, errors.New("an ACL entry has no known pattern")
	}
	op, ok := aclOperations[a.GetOperation()]
	if !ok {
		return out, errors.New("an ACL entry has no known operation")
	}
	out.Operation = op
	out.Name = a.GetName()
	out.Allow = a.GetAllow()
	return out, nil
}

var aclOperations = map[wire.AclOperation]cluster.ACLOperation{
	wire.AclOperation_ACL_OPERATION_ALL:              cluster.ACLAll,
	wire.AclOperation_ACL_OPERATION_READ:             cluster.ACLRead,
	wire.AclOperation_ACL_OPERATION_WRITE:            cluster.ACLWrite,
	wire.AclOperation_ACL_OPERATION_CREATE:           cluster.ACLCreate,
	wire.AclOperation_ACL_OPERATION_DELETE:           cluster.ACLDelete,
	wire.AclOperation_ACL_OPERATION_ALTER:            cluster.ACLAlter,
	wire.AclOperation_ACL_OPERATION_DESCRIBE:         cluster.ACLDescribe,
	wire.AclOperation_ACL_OPERATION_CLUSTER_ACTION:   cluster.ACLClusterAction,
	wire.AclOperation_ACL_OPERATION_DESCRIBE_CONFIGS: cluster.ACLDescribeConfigs,
	wire.AclOperation_ACL_OPERATION_ALTER_CONFIGS:    cluster.ACLAlterConfigs,
	wire.AclOperation_ACL_OPERATION_IDEMPOTENT_WRITE: cluster.ACLIdempotentWrite,
}

// fingerprint identifies a specification so a repeated start can be told from a conflicting one. It is a digest, so the
// registry never keeps the secrets a specification carries (keys, passwords).
func fingerprint(s *wire.ClusterSpec) string {
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(s)
	if err != nil {
		return "unmarshalable"
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func ruleOf(r *wire.FaultRule) (session.Rule, error) {
	if r == nil || r.GetSelector() == nil || r.GetAction() == nil {
		return session.Rule{}, errors.New("a rule needs a selector and an action")
	}
	sel := r.GetSelector()
	if sel.GetApiKey() < 0 || sel.GetApiKey() > 32767 {
		return session.Rule{}, fmt.Errorf("API key %d is not a Kafka API key", sel.GetApiKey())
	}
	if sel.GetOccurrenceNth() < 1 {
		return session.Rule{}, errors.New("occurrence is 1-based")
	}
	rule := session.Rule{ID: r.GetRuleId(), API: int16(sel.GetApiKey()), Nth: int(sel.GetOccurrenceNth()), Topic: sel.GetTopic()}
	if sel.OccurrenceTimes != nil {
		times := sel.GetOccurrenceTimes()
		if times == 0 || times < -1 {
			return session.Rule{}, fmt.Errorf("occurrence_times is 1 or more, or -1 for every request: %d", times)
		}
		rule.Times = int(times)
	}
	if sel.Partition != nil {
		p := int32(sel.GetPartition())
		rule.Partition = &p
	}
	if sel.Group != nil {
		if sel.GetGroup() == "" {
			return session.Rule{}, errors.New("a group selector must name a group")
		}
		rule.Group = sel.GetGroup()
	}
	rule.IncludePending = sel.GetIncludePending()
	if sel.BrokerId != nil {
		if sel.GetBrokerId() > math.MaxInt32 {
			return session.Rule{}, errors.New("the broker id of a selector is not a valid broker id")
		}
		b := int32(sel.GetBrokerId())
		rule.Broker = &b
	}
	switch sel.GetOccurrenceScope() {
	case wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER:
		rule.Scope = requestmatch.ScopeCluster
	case wire.OccurrenceScope_OCCURRENCE_SCOPE_BROKER:
		rule.Scope = requestmatch.ScopeBroker
	case wire.OccurrenceScope_OCCURRENCE_SCOPE_TOPIC_PARTITION:
		rule.Scope = requestmatch.ScopeTopicPartition
	default:
		return session.Rule{}, errors.New("the occurrence scope is unspecified")
	}
	switch r.GetPhase() {
	case wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, wire.RequestPhase_REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE,
		wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND:
		rule.Phase = capability.Kebab(r.GetPhase().String(), "REQUEST_PHASE_")
	default:
		return session.Rule{}, errors.New("the request phase is unspecified")
	}
	switch a := r.GetAction().GetAction().(type) {
	case *wire.RuleAction_ReturnError_:
		code := a.ReturnError.GetErrorCode()
		if code < -32768 || code > 32767 {
			return session.Rule{}, fmt.Errorf("error code %d is not a Kafka error code", code)
		}
		rule.Action, rule.ErrorCode = session.ActionReturnError, int16(code)
	case *wire.RuleAction_PatchResponse_:
		if r.GetPhase() != wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND {
			return session.Rule{}, errors.New("a response is patched before it is sent: PatchResponse is valid only at the before-send phase")
		}
		rule.Action = session.ActionPatchResponse
		for _, patch := range a.PatchResponse.GetPatches() {
			op, err := patchOp(patch)
			if err != nil {
				return session.Rule{}, err
			}
			rule.Patches = append(rule.Patches, op)
		}
	case *wire.RuleAction_ReturnPartitionError_:
		code := a.ReturnPartitionError.GetErrorCode()
		if code < -32768 || code > 32767 {
			return session.Rule{}, fmt.Errorf("error code %d is not a Kafka error code", code)
		}
		rule.Action, rule.ErrorCode = session.ActionReturnPartitionError, int16(code)
	case *wire.RuleAction_Disconnect_:
		rule.Action = session.ActionDisconnect
	case *wire.RuleAction_Reset_:
		rule.Action = session.ActionReset
	case *wire.RuleAction_Observe_:
		rule.Action = session.ActionObserve
	case *wire.RuleAction_ApplyMutation_:
		rule.Action = session.ActionApplyMutation
		kind, move, coord, err := mutationOfRule(a.ApplyMutation.GetMutation())
		if err != nil {
			return session.Rule{}, err
		}
		rule.MutationKind, rule.Move, rule.Coordinator = kind, move, coord
	case *wire.RuleAction_HoldRequest_:
		if r.GetPhase() != wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY {
			return session.Rule{}, errors.New("a request is held before it is applied: HoldRequest is valid only at the before-apply phase")
		}
		rule.Action = session.ActionHoldRequest
		bound, err := releaseBound(a.HoldRequest.ReleaseAfterMillis)
		if err != nil {
			return session.Rule{}, err
		}
		rule.ReleaseAfter = bound
		if a.HoldRequest.AnswerOnReleaseErrorCode != nil {
			code := a.HoldRequest.GetAnswerOnReleaseErrorCode()
			if code < -32768 || code > 32767 {
				return session.Rule{}, fmt.Errorf("error code %d is not a Kafka error code", code)
			}
			rule.HoldAnswers, rule.ErrorCode = true, int16(code)
		}
	case *wire.RuleAction_WithholdResponse_:
		if r.GetPhase() != wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND {
			return session.Rule{}, errors.New("a response is withheld before it is sent: WithholdResponse is valid only at the before-send phase")
		}
		rule.Action = session.ActionWithholdResponse
		bound, err := releaseBound(a.WithholdResponse.ReleaseAfterMillis)
		if err != nil {
			return session.Rule{}, err
		}
		rule.ReleaseAfter = bound
		rule.ReplaceWith = a.WithholdResponse.GetReplaceWithSnapshot()
		if a.WithholdResponse.RetainOnPeerCloseMillis != nil {
			retain, err := retentionBound(a.WithholdResponse.GetRetainOnPeerCloseMillis())
			if err != nil {
				return session.Rule{}, err
			}
			rule.RetainOnPeerClose = retain
		}
	default:
		return session.Rule{}, errors.New("the rule names no action")
	}
	return rule, nil
}

// releaseBound is the release bound of a timed hold: not set is none, and a bound is at least 1 ms and at most
// ten minutes (the Java domain's limits), never 0 and never silently clamped.
func releaseBound(millis *uint32) (time.Duration, error) {
	if millis == nil {
		return 0, nil
	}
	if *millis < 1 || *millis > 10*60*1000 {
		return 0, fmt.Errorf("a release bound is between 1 ms and 10 minutes: %d ms", *millis)
	}
	return time.Duration(*millis) * time.Millisecond, nil
}

func phaseEnum(token string) wire.RequestPhase {
	switch token {
	case "before-apply":
		return wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY
	case "after-apply-before-response":
		return wire.RequestPhase_REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE
	case "before-send":
		return wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND
	}
	return wire.RequestPhase_REQUEST_PHASE_UNSPECIFIED
}

// compatibilityOf reports the API ranges each broker presents for the release asked for.
func compatibilityOf(spec cluster.Spec, brokers map[int32][]cluster.APIRange) *wire.ClusterCompatibility {
	out := &wire.ClusterCompatibility{}
	for id := int32(0); id < int32(len(brokers)); id++ {
		profile := &wire.CompatibilityProfile{
			Release: &wire.KafkaRelease{Major: uint32(spec.Major), Minor: uint32(spec.Minor)},
		}
		for _, r := range brokers[id] {
			profile.Apis = append(profile.Apis, &wire.CompatibilityProfile_Api{
				ApiKey: int32(r.Key), Versions: &wire.ApiVersionRange{Min: int32(r.Min), Max: int32(r.Max)}})
		}
		out.Brokers = append(out.Brokers, &wire.ClusterCompatibility_Broker{BrokerId: id, Profile: profile})
	}
	return out
}

// patchOp is the backend form of one patch of a rule.
func patchOp(p *wire.RuleAction_PatchResponse_Patch) (cluster.PatchOp, error) {
	switch {
	case p.GetDropBroker() != nil:
		return cluster.PatchOp{Kind: cluster.PatchDropBroker, Broker: p.GetDropBroker().GetBrokerId()}, nil
	case p.GetRewriteBroker() != nil:
		r := p.GetRewriteBroker()
		if r.GetHost() == "" || r.GetPort() < 1 || r.GetPort() > 65535 {
			return cluster.PatchOp{}, errors.New("a broker rewrite names a host and a port between 1 and 65535")
		}
		return cluster.PatchOp{Kind: cluster.PatchRewriteBroker, Broker: r.GetBrokerId(), Host: r.GetHost(), Port: r.GetPort()}, nil
	case p.GetSetPartitionLeader() != nil:
		l := p.GetSetPartitionLeader()
		if l.GetTopic() == "" || l.GetPartition() < 0 {
			return cluster.PatchOp{}, errors.New("a leader patch names a topic and a non-negative partition")
		}
		return cluster.PatchOp{Kind: cluster.PatchSetPartitionLeader, Topic: l.GetTopic(), Partition: l.GetPartition(), Leader: l.GetLeader()}, nil
	case p.GetSetPartitionReplicas() != nil:
		e := p.GetSetPartitionReplicas()
		if e.GetTopic() == "" || e.GetPartition() < 0 || len(e.GetReplicas()) == 0 {
			return cluster.PatchOp{}, errors.New("a replicas patch names a topic, a non-negative partition and at least one replica")
		}
		return cluster.PatchOp{Kind: cluster.PatchSetPartitionReplicas, Topic: e.GetTopic(), Partition: e.GetPartition(),
			Replicas: append([]int32(nil), e.GetReplicas()...), ISR: append([]int32(nil), e.GetIsr()...)}, nil
	case p.GetSetPartitionError() != nil:
		e := p.GetSetPartitionError()
		if e.GetTopic() == "" || e.GetPartition() < 0 || e.GetErrorCode() < -32768 || e.GetErrorCode() > 32767 {
			return cluster.PatchOp{}, errors.New("a partition error patch names a topic, a non-negative partition and a Kafka error code")
		}
		return cluster.PatchOp{Kind: cluster.PatchSetPartitionError, Topic: e.GetTopic(), Partition: e.GetPartition(), Code: int16(e.GetErrorCode())}, nil
	case p.GetSetCoordinatorError() != nil:
		e := p.GetSetCoordinatorError()
		if e.GetKey() == "" || e.GetErrorCode() < -32768 || e.GetErrorCode() > 32767 {
			return cluster.PatchOp{}, errors.New("a coordinator error patch names a key and a Kafka error code")
		}
		return cluster.PatchOp{Kind: cluster.PatchSetCoordinatorError, Key: e.GetKey(), Code: int16(e.GetErrorCode())}, nil
	case p.GetSetHighWatermark() != nil:
		w := p.GetSetHighWatermark()
		if w.GetTopic() == "" || w.GetPartition() < 0 {
			return cluster.PatchOp{}, errors.New("a watermark patch names a topic and a non-negative partition")
		}
		return cluster.PatchOp{Kind: cluster.PatchSetHighWatermark, Topic: w.GetTopic(), Partition: w.GetPartition(), Offset: w.GetOffset()}, nil
	case p.GetSetPreferredReadReplica() != nil:
		w := p.GetSetPreferredReadReplica()
		if w.GetTopic() == "" || w.GetPartition() < 0 || w.GetReplica() < 0 {
			return cluster.PatchOp{}, errors.New("a preferred read replica patch names a topic, a non-negative partition and a broker")
		}
		return cluster.PatchOp{Kind: cluster.PatchSetPreferredReadReplica, Topic: w.GetTopic(), Partition: w.GetPartition(), Leader: w.GetReplica()}, nil
	case p.GetSetLastStableOffset() != nil:
		w := p.GetSetLastStableOffset()
		if w.GetTopic() == "" || w.GetPartition() < 0 {
			return cluster.PatchOp{}, errors.New("a last stable offset patch names a topic and a non-negative partition")
		}
		return cluster.PatchOp{Kind: cluster.PatchSetLastStableOffset, Topic: w.GetTopic(), Partition: w.GetPartition(), Offset: w.GetOffset()}, nil
	case p.GetSetTopicError() != nil:
		e := p.GetSetTopicError()
		if e.GetTopic() == "" || e.GetErrorCode() < -32768 || e.GetErrorCode() > 32767 {
			return cluster.PatchOp{}, errors.New("a topic error patch names a topic and a Kafka error code")
		}
		return cluster.PatchOp{Kind: cluster.PatchSetTopicError, Topic: e.GetTopic(), Code: int16(e.GetErrorCode())}, nil
	case p.GetSetLeaderEpoch() != nil:
		e := p.GetSetLeaderEpoch()
		if e.GetTopic() == "" || e.GetPartition() < 0 || e.GetEpoch() < -1 {
			return cluster.PatchOp{}, errors.New("a leader epoch patch names a topic, a non-negative partition and an epoch (-1 or more)")
		}
		return cluster.PatchOp{Kind: cluster.PatchSetLeaderEpoch, Topic: e.GetTopic(), Partition: e.GetPartition(), Leader: e.GetEpoch()}, nil
	case p.GetAdvanceLeaderEpoch() != nil:
		e := p.GetAdvanceLeaderEpoch()
		if e.GetTopic() == "" || e.GetPartition() < 0 || e.GetDelta() <= 0 {
			return cluster.PatchOp{}, errors.New("an epoch advance names a topic, a non-negative partition and positive delta")
		}
		return cluster.PatchOp{Kind: cluster.PatchAdvanceLeaderEpoch, Topic: e.GetTopic(), Partition: e.GetPartition(), Leader: e.GetDelta()}, nil
	case p.GetAppendPartitionReplicas() != nil:
		e := p.GetAppendPartitionReplicas()
		if e.GetTopic() == "" || e.GetPartition() < 0 || len(e.GetReplicas()) == 0 {
			return cluster.PatchOp{}, errors.New("an append-replicas patch names a topic, a non-negative partition and at least one replica")
		}
		return cluster.PatchOp{Kind: cluster.PatchAppendPartitionReplicas, Topic: e.GetTopic(), Partition: e.GetPartition(),
			Replicas: append([]int32(nil), e.GetReplicas()...)}, nil
	case p.GetSetOfflineReplicas() != nil:
		e := p.GetSetOfflineReplicas()
		if e.GetTopic() == "" || e.GetPartition() < 0 || len(e.GetReplicas()) == 0 {
			return cluster.PatchOp{}, errors.New("an offline-replicas patch names a topic, a non-negative partition and at least one replica")
		}
		return cluster.PatchOp{Kind: cluster.PatchSetOfflineReplicas, Topic: e.GetTopic(), Partition: e.GetPartition(),
			Replicas: append([]int32(nil), e.GetReplicas()...)}, nil
	case p.GetSetLogStartOffset() != nil:
		e := p.GetSetLogStartOffset()
		if e.GetTopic() == "" || e.GetPartition() < 0 || e.GetOffset() < 0 {
			return cluster.PatchOp{}, errors.New("a log start offset patch names a topic, a non-negative partition and a non-negative offset")
		}
		return cluster.PatchOp{Kind: cluster.PatchSetLogStartOffset, Topic: e.GetTopic(), Partition: e.GetPartition(), Offset: e.GetOffset()}, nil
	case p.GetStripRecords() != nil:
		e := p.GetStripRecords()
		if e.GetTopic() == "" || e.GetPartition() < 0 {
			return cluster.PatchOp{}, errors.New("a strip-records patch names a topic and a non-negative partition")
		}
		return cluster.PatchOp{Kind: cluster.PatchStripRecords, Topic: e.GetTopic(), Partition: e.GetPartition()}, nil
	case p.GetSetControllerId() != nil:
		if p.GetSetControllerId().GetBrokerId() < 0 {
			return cluster.PatchOp{}, errors.New("a controller id patch names a broker id that is not negative")
		}
		return cluster.PatchOp{Kind: cluster.PatchSetControllerID, Leader: p.GetSetControllerId().GetBrokerId()}, nil
	case p.GetSetThrottle() != nil:
		if p.GetSetThrottle().GetMillis() < 0 {
			return cluster.PatchOp{}, errors.New("a throttle time is not negative")
		}
		return cluster.PatchOp{Kind: cluster.PatchSetThrottle, Millis: p.GetSetThrottle().GetMillis()}, nil
	}
	if c := p.GetCaptureResponse(); c != nil {
		if c.GetSnapshot() == "" {
			return cluster.PatchOp{}, errors.New("a capture names its snapshot")
		}
		return cluster.PatchOp{Kind: cluster.PatchCaptureResponse, Snapshot: c.GetSnapshot()}, nil
	}
	if c := p.GetReplayResponse(); c != nil {
		if c.GetSnapshot() == "" {
			return cluster.PatchOp{}, errors.New("a replay names its snapshot")
		}
		return cluster.PatchOp{Kind: cluster.PatchReplayResponse, Snapshot: c.GetSnapshot()}, nil
	}
	if c := p.GetCorruptFrame(); c != nil {
		if c.KeepBytes != nil && c.GetMode() != wire.RuleAction_PatchResponse_FRAME_CORRUPTION_TRUNCATE {
			return cluster.PatchOp{}, errors.New("keep_bytes belongs to a truncation only")
		}
		switch c.GetMode() {
		case wire.RuleAction_PatchResponse_FRAME_CORRUPTION_WRONG_CORRELATION_ID:
			return cluster.PatchOp{Kind: cluster.PatchWrongCorrelationID}, nil
		case wire.RuleAction_PatchResponse_FRAME_CORRUPTION_GARBAGE_BODY:
			return cluster.PatchOp{Kind: cluster.PatchGarbageBody}, nil
		case wire.RuleAction_PatchResponse_FRAME_CORRUPTION_TRUNCATE:
			op := cluster.PatchOp{Kind: cluster.PatchTruncate}
			if c.KeepBytes != nil {
				if *c.KeepBytes < 1 || *c.KeepBytes > MaxKeepBytes {
					return cluster.PatchOp{}, fmt.Errorf("keep_bytes is 1 to %d: %d", MaxKeepBytes, *c.KeepBytes)
				}
				op.KeepBytes = int(*c.KeepBytes)
			}
			return op, nil
		}

		return cluster.PatchOp{}, errors.New("a frame corruption names no mode, or one this version does not know")
	}
	return cluster.PatchOp{}, errors.New("a patch names no operation, or one this version does not know")
}

// MaxKeepBytes is the most bytes a truncation may keep of a frame.
const MaxKeepBytes = 1 << 20

// mutationOfRule names the kind of the mutation a rule applies (as the Java side's ClusterMutation.kind() does) and, for a
// leader move, its parameters. A kind the backend cannot trigger is still named, so arming refuses it with the exact
// capability id it lacks, never an invented one.
func mutationOfRule(m *wire.ClusterMutation) (string, *session.MoveSpec, *session.CoordinatorMove, error) {
	switch {
	case m.GetMoveGroupCoordinator() != nil:
		to, err := coordinatorDestination(m.GetMoveGroupCoordinator().GetGroup(), "group", m.GetMoveGroupCoordinator().BrokerId)
		if err != nil {
			return "", nil, nil, err
		}
		return "move-group-coordinator", nil, &session.CoordinatorMove{Key: m.GetMoveGroupCoordinator().GetGroup(), To: to}, nil
	case m.GetMoveTransactionCoordinator() != nil:
		to, err := coordinatorDestination(m.GetMoveTransactionCoordinator().GetTransactionalId(), "transactional id", m.GetMoveTransactionCoordinator().BrokerId)
		if err != nil {
			return "", nil, nil, err
		}
		return "move-transaction-coordinator", nil, &session.CoordinatorMove{Key: m.GetMoveTransactionCoordinator().GetTransactionalId(), To: to, Transaction: true}, nil
	}
	kind, move, err := leaderMutationOfRule(m)
	return kind, move, nil, err
}

// coordinatorDestination is the destination of a coordinator move: the broker named, or -1 for the next one. A move names its key.
func coordinatorDestination(key, what string, broker *uint32) (int32, error) {
	if key == "" {
		return 0, fmt.Errorf("a coordinator move names its %s", what)
	}
	if broker == nil {
		return -1, nil
	}
	if *broker > math.MaxInt32 {
		return 0, errors.New("the broker id of a coordinator move is not a valid broker id")
	}
	return int32(*broker), nil
}

// leaderMutationOfRule is mutationOfRule for every kind but a coordinator move.
func leaderMutationOfRule(m *wire.ClusterMutation) (string, *session.MoveSpec, error) {
	switch {
	case m.GetMoveLeader() != nil:
		p := m.GetMoveLeader().GetPartition()
		if p == nil || p.GetTopic() == "" {
			return "", nil, errors.New("a leader move names its partition")
		}
		if m.GetMoveLeader().GetNewLeader() > math.MaxInt32 {
			return "", nil, errors.New("the broker id of a leader move is not a valid broker id")
		}
		return "move-leader", &session.MoveSpec{Topic: p.GetTopic(), Partition: int32(p.GetPartition()), Node: int32(m.GetMoveLeader().GetNewLeader())}, nil
	case m.GetCreateTopic() != nil:
		return "create-topic", nil, nil
	case m.GetDeleteTopic() != nil:
		return "delete-topic", nil, nil
	case m.GetExpandPartitions() != nil:
		return "expand-partitions", nil, nil
	case m.GetAddBroker() != nil:
		return "add-broker", nil, nil
	case m.GetRemoveBroker() != nil:
		return "remove-broker", nil, nil
	case m.GetAdvanceLogStart() != nil:
		return "advance-log-start", nil, nil
	case m.GetRehashCoordinators() != nil:
		return "rehash-coordinators", nil, nil
	case m.GetSetFollowers() != nil:
		return "set-followers", nil, nil
	case m.GetCompactLogs() != nil:
		return "compact-logs", nil, nil
	case m.GetSetBrokerAvailability() != nil:
		return "set-broker-availability", nil, nil
	case m.GetCloseBrokerConnections() != nil:
		return "close-broker-connections", nil, nil
	}
	return "", nil, errors.New("a mutation rule names no mutation, or one this version does not know")
}

func closeReasonEnum(token string) wire.ConnectionCloseReason {
	switch token {
	case "fault":
		return wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_FAULT
	case "peer":
		return wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_PEER
	case "shutdown":
		return wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_SHUTDOWN
	case "broker-removed":
		return wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_BROKER_REMOVED
	case "refused":
		return wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_REFUSED
	case "broker-unavailable":
		return wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_BROKER_UNAVAILABLE
	case "broker-crashed":
		return wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_BROKER_CRASHED
	case "connections-closed":
		return wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_CONNECTIONS_CLOSED
	}
	return wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_UNSPECIFIED
}

// armingOf is the arming generation as the wire states it: 0 is not reported, so the field is left unset.
func armingOf(arming uint64) *uint64 {
	if arming == 0 {
		return nil
	}
	return &arming
}
