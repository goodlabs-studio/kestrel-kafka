// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// KESTREL remote control API, version 1 (ADR-0017, B1 walking skeleton, #54).
//
// This is the CONSUMER contract: what a test written in any language uses, through plain generated bindings, to open
// a cluster, reach it, read what was observed and release it. It is a namespace of its own and is NOT the backend
// wire (kestrel.control.v1, ADR-0010): no backend message is reused and no sidecar detail appears.
//
// Scope of this slice: the host, session creation and close, the finisher, one observation stream, one bounded
// await, Operation.Get, and (additive) the State service that reads a state witness (B4b) and the Faults
// service that arms a fault, waits for it, reads its counts and releases it (B5), with (C2b) the hold actions, the
// release of a hold and the hold events, and (D9) the Scenarios service that runs a portable scenario definition
// as a run, the Cluster service (mutations, including a mutation as a rule's action through apply_mutation), the run event stream
// and the witness reads of group state and topology. There is no separate topology resource. The whole schema is ACCEPTED by
// ADR-0017 as the EXPERIMENTAL, pre-1.0 kestrel.remote.v1 (baseline 2026-11-23, extensions of 2026-11-27): accepted is not stable,
// and it may still change by a reviewed, owner-approved change; the sections of ADR-0017 titled "Decisions for review (...)" keep
// those titles so references stay valid. Explicitly marked PROPOSED additions are a contract-only review candidate,
// not part of that acceptance and not advertised by this host until implemented and contract-verified.
//
// Rules of the schema (docs/design/java-remote-mapping.md, section 3, the tiered rule for unknown received items):
//  * Every enum has UNSPECIFIED = 0, which is never a valid value and never a pass.
//  * "TIER n" marks what an older reader must do with a member it does not know:
//      TIER 1  informational: ignore, but COUNT it and advance the cursor (it is neither a gap nor a loss), and a
//              claim that something never happened is undecided for anything it could satisfy.
//      TIER 2  fail closed: a subscription-ending signal, a terminal state, an outcome kind or an error kind it does
//              not know is an UNRECOGNISED, non-pass, non-success item; the effect of a mutation is then unknown.
//      TIER 3  refuse before change: a requested feature the host does not implement. Because protobuf drops unknown
//              request fields silently, every request states `required_features` and the host refuses any it lacks.
//  * Authentication is the standard `authorization` metadata: `Bearer <secret>`, an opaque high-entropy secret the
//    client chose. The host stores only a verifier (CredentialVerifier). The principal's secret authorises session
//    creation and the host's own calls; a session's secret authorises everything inside that session.
//  * Failures of a call are gRPC statuses carrying a typed ErrorDetail in the standard status details. A negative
//    answer that IS the answer (an opening that is unsupported) is a successful operation with a typed result.
//
// What a consumer needs to read the rest of this file correctly (ADR-0017 sections 3, 6 and 7 and the rows of
// kestrel-tests/remote-go/contracts/contracts.tsv; the per-RPC comments give the detail):
//  * Presence. Where 0, false or "" is a real answer (broker 0, acks 0, a null Kafka key against an empty one, an offset of 0)
//    the field is `optional` or a message, and NOT SET means "not stated" or "not reported", never the zero value: read it that
//    way and do not send 0 to mean "unset". On a request a field that must say something and does not is INVALID_ARGUMENT,
//    before any change. An empty `host_instance_id` states nothing; a non-empty one that is not this host's is HOST_RESTARTED.
//  * Enums on a request. UNSPECIFIED is never a default: a required value that is unspecified or that the host does not know
//    is refused before any change (UNSUPPORTED for an unknown event type or request phase), unless the field says otherwise
//    (EventMatch.type: UNSPECIFIED means any). A request is refused UNSUPPORTED, before any change, for any name in
//    `required_features` the host does not implement; an unknown request FIELD is dropped silently by protobuf, which is why
//    `required_features` exists.
//  * Enums in a response. A reader that meets UNSPECIFIED or a number it does not know for an OperationState, RunState,
//    StepState, RunOutcomeKind, WitnessAnswerKind, ErrorKind or a stream-ending message treats it as unrecognised: neither a
//    success nor a pass, and for a mutation the effect is unknown (tier 2 above; rows C17, C82, C89, C94).
//  * Mutations and retry. Every RPC that returns an `Operation` takes a non-blank `idempotency_key` (blank is INVALID_ARGUMENT)
//    and is the triple (scope, key, request). The scope is the session, except session creation and run creation, which are
//    scoped to the principal, each with a key space of its own. Retry with the IDENTICAL key and an equal request: the host
//    returns the recorded operation (PENDING while the first attempt still runs) and never executes twice. The same key with a
//    different request, or for another command, is KEY_REUSED_WITH_DIFFERENT_REQUEST and changes nothing. Equality is semantic
//    (a canonical fingerprint of the decoded request), never byte equality, so two languages agree. A NEW key is a new command:
//    the host does not enforce uniqueness across keys, so never mint a fresh key to retry. A refusal changes nothing and
//    creates no record; a failure that is not a refusal (INFRASTRUCTURE, a lost response, a deadline) leaves the effect to be
//    learned with the same key. Records are never evicted, so a key the host does not know is genuinely new (the one exception
//    is a close of an already ended session under a fresh key, which keeps no record).
//  * Outcomes. An operation settles as SUCCEEDED, FAILED (the effect is known not to have happened) or UNRESOLVED (the backend
//    could not say whether it happened). UNRESOLVED is never read as success or as failure; it keeps the resource's conflict
//    boundary locked until authoritative inspection resolves it or the session ends, and a command that needs that boundary
//    is refused UNRESOLVED_CONFLICT meanwhile.
//  * Deadlines and cancellation. A gRPC deadline or cancellation bounds only the client's wait. The host decides that a key is
//    new and reserves it before it calls the backend, and a deadline or cancellation never undoes that: after a deadline on a
//    mutation, ask again with the same key (or Operations.Get) to learn whether it is PENDING, settled or UNRESOLVED. A wait
//    (Events.Await, Faults.WaitFault, Faults.WaitConnectionRule) that the client cancels or that passes its deadline releases the
//    waiter and changes nothing else; a rule stays armed. The `timeout_millis` of a wait is its own bound, not a client deadline:
//    positive and at most Limits.max_await_millis, else INVALID_ARGUMENT, and a timeout says nothing about absence.
//  * Ordering. Commands are linearised per conflict boundary (a rule id, a session's lifecycle, all cluster mutations of a
//    session); a command under a new key that finds another in flight on its boundary is refused BUSY (retryable) without a
//    record. No global order is promised. An event's `sequence` is observation order, not processing order and not causality.
//  * Streams. Events.Subscribe and Scenarios.StreamRunEvents end only in the ways their RPC comments list. A stream that ends
//    any other way ended without telling the reader how the session or run ended, and is never a result.
//  * Host loss. A host that is killed fails every pending call with a transport UNAVAILABLE that carries no typed result,
//    never a success, and a mutation in flight is of unknown effect. After a restart nothing of the earlier instance exists:
//    a request that names its `host_instance_id` is HOST_RESTARTED, an unnamed one for its session or run is NOT_FOUND, and a
//    creation key is a new request against a new world (C71, C72). A service the host does not serve answers UNIMPLEMENTED,
//    which is read as unsupported; GetCapabilities.supported_features says what is served.

// Code generated by protoc-gen-go-grpc. DO NOT EDIT.
// versions:
// - protoc-gen-go-grpc v1.5.1
// - protoc             v4.25.5
// source: kestrel/remote/v1/remote.proto

package remotev1

import (
	context "context"
	grpc "google.golang.org/grpc"
	codes "google.golang.org/grpc/codes"
	status "google.golang.org/grpc/status"
)

// This is a compile-time assertion to ensure that this generated file
// is compatible with the grpc package it is being compiled against.
// Requires gRPC-Go v1.64.0 or later.
const _ = grpc.SupportPackageIsVersion9

const (
	Host_GetCapabilities_FullMethodName = "/kestrel.remote.v1.Host/GetCapabilities"
)

// HostClient is the client API for Host service.
//
// For semantics around ctx use and closing/ending streaming RPCs, please refer to https://pkg.go.dev/google.golang.org/grpc/?tab=doc#ClientConn.NewStream.
type HostClient interface {
	// Unary and informational. Needs the principal's credential only; it creates nothing and has no idempotency key. It is also the
	// negotiation probe: a name in `required_features` that the host does not implement is refused UNSUPPORTED, with the missing
	// names in ErrorDetail.missing_capability_ids. Read `supported_features` before calling a service
	// that is optional (State, Faults, Cluster, Scenarios, Catalogue): a host started without one does not serve it.
	GetCapabilities(ctx context.Context, in *GetCapabilitiesRequest, opts ...grpc.CallOption) (*GetCapabilitiesResponse, error)
}

type hostClient struct {
	cc grpc.ClientConnInterface
}

func NewHostClient(cc grpc.ClientConnInterface) HostClient {
	return &hostClient{cc}
}

func (c *hostClient) GetCapabilities(ctx context.Context, in *GetCapabilitiesRequest, opts ...grpc.CallOption) (*GetCapabilitiesResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(GetCapabilitiesResponse)
	err := c.cc.Invoke(ctx, Host_GetCapabilities_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// HostServer is the server API for Host service.
// All implementations must embed UnimplementedHostServer
// for forward compatibility.
type HostServer interface {
	// Unary and informational. Needs the principal's credential only; it creates nothing and has no idempotency key. It is also the
	// negotiation probe: a name in `required_features` that the host does not implement is refused UNSUPPORTED, with the missing
	// names in ErrorDetail.missing_capability_ids. Read `supported_features` before calling a service
	// that is optional (State, Faults, Cluster, Scenarios, Catalogue): a host started without one does not serve it.
	GetCapabilities(context.Context, *GetCapabilitiesRequest) (*GetCapabilitiesResponse, error)
	mustEmbedUnimplementedHostServer()
}

// UnimplementedHostServer must be embedded to have
// forward compatible implementations.
//
// NOTE: this should be embedded by value instead of pointer to avoid a nil
// pointer dereference when methods are called.
type UnimplementedHostServer struct{}

func (UnimplementedHostServer) GetCapabilities(context.Context, *GetCapabilitiesRequest) (*GetCapabilitiesResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method GetCapabilities not implemented")
}
func (UnimplementedHostServer) mustEmbedUnimplementedHostServer() {}
func (UnimplementedHostServer) testEmbeddedByValue()              {}

// UnsafeHostServer may be embedded to opt out of forward compatibility for this service.
// Use of this interface is not recommended, as added methods to HostServer will
// result in compilation errors.
type UnsafeHostServer interface {
	mustEmbedUnimplementedHostServer()
}

func RegisterHostServer(s grpc.ServiceRegistrar, srv HostServer) {
	// If the following call pancis, it indicates UnimplementedHostServer was
	// embedded by pointer and is nil.  This will cause panics if an
	// unimplemented method is ever invoked, so we test this at initialization
	// time to prevent it from happening at runtime later due to I/O.
	if t, ok := srv.(interface{ testEmbeddedByValue() }); ok {
		t.testEmbeddedByValue()
	}
	s.RegisterService(&Host_ServiceDesc, srv)
}

func _Host_GetCapabilities_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(GetCapabilitiesRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(HostServer).GetCapabilities(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Host_GetCapabilities_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(HostServer).GetCapabilities(ctx, req.(*GetCapabilitiesRequest))
	}
	return interceptor(ctx, in, info, handler)
}

// Host_ServiceDesc is the grpc.ServiceDesc for Host service.
// It's only intended for direct use with grpc.RegisterService,
// and not to be introspected or modified (even as a copy)
var Host_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "kestrel.remote.v1.Host",
	HandlerType: (*HostServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "GetCapabilities",
			Handler:    _Host_GetCapabilities_Handler,
		},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "kestrel/remote/v1/remote.proto",
}

const (
	Operations_Get_FullMethodName = "/kestrel.remote.v1.Operations/Get"
)

// OperationsClient is the client API for Operations service.
//
// For semantics around ctx use and closing/ending streaming RPCs, please refer to https://pkg.go.dev/google.golang.org/grpc/?tab=doc#ClientConn.NewStream.
type OperationsClient interface {
	// Reconcile a lost acknowledgment by asking. Scoped and authorised: a caller without the right gets the same
	// refusal (NOT_FOUND) as for an unknown key, so the call is no existence oracle. A read: it creates no record, consumes no
	// quota and executes nothing, so it is safe to repeat at any time.
	// For a caller entitled to the scope, NOT_FOUND means no command was admitted under that key (records are never evicted); the
	// exception is the close of an already ended session under a fresh key, which is answered without keeping a record. A request
	// that names no scope is INVALID_ARGUMENT.
	Get(ctx context.Context, in *GetOperationRequest, opts ...grpc.CallOption) (*Operation, error)
}

type operationsClient struct {
	cc grpc.ClientConnInterface
}

func NewOperationsClient(cc grpc.ClientConnInterface) OperationsClient {
	return &operationsClient{cc}
}

func (c *operationsClient) Get(ctx context.Context, in *GetOperationRequest, opts ...grpc.CallOption) (*Operation, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(Operation)
	err := c.cc.Invoke(ctx, Operations_Get_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// OperationsServer is the server API for Operations service.
// All implementations must embed UnimplementedOperationsServer
// for forward compatibility.
type OperationsServer interface {
	// Reconcile a lost acknowledgment by asking. Scoped and authorised: a caller without the right gets the same
	// refusal (NOT_FOUND) as for an unknown key, so the call is no existence oracle. A read: it creates no record, consumes no
	// quota and executes nothing, so it is safe to repeat at any time.
	// For a caller entitled to the scope, NOT_FOUND means no command was admitted under that key (records are never evicted); the
	// exception is the close of an already ended session under a fresh key, which is answered without keeping a record. A request
	// that names no scope is INVALID_ARGUMENT.
	Get(context.Context, *GetOperationRequest) (*Operation, error)
	mustEmbedUnimplementedOperationsServer()
}

// UnimplementedOperationsServer must be embedded to have
// forward compatible implementations.
//
// NOTE: this should be embedded by value instead of pointer to avoid a nil
// pointer dereference when methods are called.
type UnimplementedOperationsServer struct{}

func (UnimplementedOperationsServer) Get(context.Context, *GetOperationRequest) (*Operation, error) {
	return nil, status.Errorf(codes.Unimplemented, "method Get not implemented")
}
func (UnimplementedOperationsServer) mustEmbedUnimplementedOperationsServer() {}
func (UnimplementedOperationsServer) testEmbeddedByValue()                    {}

// UnsafeOperationsServer may be embedded to opt out of forward compatibility for this service.
// Use of this interface is not recommended, as added methods to OperationsServer will
// result in compilation errors.
type UnsafeOperationsServer interface {
	mustEmbedUnimplementedOperationsServer()
}

func RegisterOperationsServer(s grpc.ServiceRegistrar, srv OperationsServer) {
	// If the following call pancis, it indicates UnimplementedOperationsServer was
	// embedded by pointer and is nil.  This will cause panics if an
	// unimplemented method is ever invoked, so we test this at initialization
	// time to prevent it from happening at runtime later due to I/O.
	if t, ok := srv.(interface{ testEmbeddedByValue() }); ok {
		t.testEmbeddedByValue()
	}
	s.RegisterService(&Operations_ServiceDesc, srv)
}

func _Operations_Get_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(GetOperationRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(OperationsServer).Get(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Operations_Get_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(OperationsServer).Get(ctx, req.(*GetOperationRequest))
	}
	return interceptor(ctx, in, info, handler)
}

// Operations_ServiceDesc is the grpc.ServiceDesc for Operations service.
// It's only intended for direct use with grpc.RegisterService,
// and not to be introspected or modified (even as a copy)
var Operations_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "kestrel.remote.v1.Operations",
	HandlerType: (*OperationsServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "Get",
			Handler:    _Operations_Get_Handler,
		},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "kestrel/remote/v1/remote.proto",
}

const (
	Sessions_CreateSession_FullMethodName = "/kestrel.remote.v1.Sessions/CreateSession"
	Sessions_CloseSession_FullMethodName  = "/kestrel.remote.v1.Sessions/CloseSession"
	Sessions_FinishSession_FullMethodName = "/kestrel.remote.v1.Sessions/FinishSession"
)

// SessionsClient is the client API for Sessions service.
//
// For semantics around ctx use and closing/ending streaming RPCs, please refer to https://pkg.go.dev/google.golang.org/grpc/?tab=doc#ClientConn.NewStream.
type SessionsClient interface {
	// Requires the principal's credential. The key is per principal and never evicted. The key is recorded before the backend is
	// asked to open anything, so a retry of the same key and an equal request while the first attempt is still opening returns the
	// PENDING record, and after a lost response it returns the established one: the session secret was chosen by the client, so
	// nothing is lost with the response (Operations.Get with `creation_scope` reads the same record). The operation SUCCEEDS with a
	// CreateSessionResult even when no session opened (unsupported, inapplicable, cancelled, infrastructure error): read the
	// result, and treat only `opened` as a session. Creation is capped per principal over the host's lifetime
	// (Limits.max_sessions_created_per_principal): a new key at the cap is RESOURCE_EXHAUSTED and not retryable.
	CreateSession(ctx context.Context, in *CreateSessionRequest, opts ...grpc.CallOption) (*Operation, error)
	// Valid in any state: a repeated close returns the established state. Lifecycle commands take part in request-identity
	// validation: reusing another command's key for a close is refused. A session has one lifecycle boundary shared with
	// FinishSession: a command under a new key that finds the other in flight is refused BUSY (retryable) without a record, and
	// the same key as the one in flight is the retry that reads it. A close of an open session is admitted even at the operation
	// cap. A close whose release fails leaves the session open and the operation UNRESOLVED (FAILED for a definite refusal): the
	// same key returns that record, and a close under a new key tries the release again. A close of an already ended session under
	// a key not seen before answers SUCCEEDED/CLOSED without keeping a record (Operations.Get of that key is NOT_FOUND).
	CloseSession(ctx context.Context, in *CloseSessionRequest, opts ...grpc.CallOption) (*Operation, error)
	// Closes the cluster and returns its trace as evidence (ADR-0014, the finisher). A lifecycle command like close, with the same
	// boundary and the same retry rules; the same key returns the same result, and after the session ended its terminal record is
	// also readable with the recovery credential (CreateSessionRequest.recovery_verifier). The trace is carried inline: one over
	// Limits.max_finish_events or max_finish_bytes is reported incomplete (TOO_LARGE_FOR_MESSAGE), never shortened, and the
	// operation still SUCCEEDED. Unlike close, a finish is refused at the operation cap (RESOURCE_EXHAUSTED), and after a
	// lifecycle command ended UNRESOLVED it is refused UNRESOLVED_CONFLICT until a lifecycle command succeeds; only a close under a
	// new key is admitted then.
	FinishSession(ctx context.Context, in *FinishSessionRequest, opts ...grpc.CallOption) (*Operation, error)
}

type sessionsClient struct {
	cc grpc.ClientConnInterface
}

func NewSessionsClient(cc grpc.ClientConnInterface) SessionsClient {
	return &sessionsClient{cc}
}

func (c *sessionsClient) CreateSession(ctx context.Context, in *CreateSessionRequest, opts ...grpc.CallOption) (*Operation, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(Operation)
	err := c.cc.Invoke(ctx, Sessions_CreateSession_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *sessionsClient) CloseSession(ctx context.Context, in *CloseSessionRequest, opts ...grpc.CallOption) (*Operation, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(Operation)
	err := c.cc.Invoke(ctx, Sessions_CloseSession_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *sessionsClient) FinishSession(ctx context.Context, in *FinishSessionRequest, opts ...grpc.CallOption) (*Operation, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(Operation)
	err := c.cc.Invoke(ctx, Sessions_FinishSession_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// SessionsServer is the server API for Sessions service.
// All implementations must embed UnimplementedSessionsServer
// for forward compatibility.
type SessionsServer interface {
	// Requires the principal's credential. The key is per principal and never evicted. The key is recorded before the backend is
	// asked to open anything, so a retry of the same key and an equal request while the first attempt is still opening returns the
	// PENDING record, and after a lost response it returns the established one: the session secret was chosen by the client, so
	// nothing is lost with the response (Operations.Get with `creation_scope` reads the same record). The operation SUCCEEDS with a
	// CreateSessionResult even when no session opened (unsupported, inapplicable, cancelled, infrastructure error): read the
	// result, and treat only `opened` as a session. Creation is capped per principal over the host's lifetime
	// (Limits.max_sessions_created_per_principal): a new key at the cap is RESOURCE_EXHAUSTED and not retryable.
	CreateSession(context.Context, *CreateSessionRequest) (*Operation, error)
	// Valid in any state: a repeated close returns the established state. Lifecycle commands take part in request-identity
	// validation: reusing another command's key for a close is refused. A session has one lifecycle boundary shared with
	// FinishSession: a command under a new key that finds the other in flight is refused BUSY (retryable) without a record, and
	// the same key as the one in flight is the retry that reads it. A close of an open session is admitted even at the operation
	// cap. A close whose release fails leaves the session open and the operation UNRESOLVED (FAILED for a definite refusal): the
	// same key returns that record, and a close under a new key tries the release again. A close of an already ended session under
	// a key not seen before answers SUCCEEDED/CLOSED without keeping a record (Operations.Get of that key is NOT_FOUND).
	CloseSession(context.Context, *CloseSessionRequest) (*Operation, error)
	// Closes the cluster and returns its trace as evidence (ADR-0014, the finisher). A lifecycle command like close, with the same
	// boundary and the same retry rules; the same key returns the same result, and after the session ended its terminal record is
	// also readable with the recovery credential (CreateSessionRequest.recovery_verifier). The trace is carried inline: one over
	// Limits.max_finish_events or max_finish_bytes is reported incomplete (TOO_LARGE_FOR_MESSAGE), never shortened, and the
	// operation still SUCCEEDED. Unlike close, a finish is refused at the operation cap (RESOURCE_EXHAUSTED), and after a
	// lifecycle command ended UNRESOLVED it is refused UNRESOLVED_CONFLICT until a lifecycle command succeeds; only a close under a
	// new key is admitted then.
	FinishSession(context.Context, *FinishSessionRequest) (*Operation, error)
	mustEmbedUnimplementedSessionsServer()
}

// UnimplementedSessionsServer must be embedded to have
// forward compatible implementations.
//
// NOTE: this should be embedded by value instead of pointer to avoid a nil
// pointer dereference when methods are called.
type UnimplementedSessionsServer struct{}

func (UnimplementedSessionsServer) CreateSession(context.Context, *CreateSessionRequest) (*Operation, error) {
	return nil, status.Errorf(codes.Unimplemented, "method CreateSession not implemented")
}
func (UnimplementedSessionsServer) CloseSession(context.Context, *CloseSessionRequest) (*Operation, error) {
	return nil, status.Errorf(codes.Unimplemented, "method CloseSession not implemented")
}
func (UnimplementedSessionsServer) FinishSession(context.Context, *FinishSessionRequest) (*Operation, error) {
	return nil, status.Errorf(codes.Unimplemented, "method FinishSession not implemented")
}
func (UnimplementedSessionsServer) mustEmbedUnimplementedSessionsServer() {}
func (UnimplementedSessionsServer) testEmbeddedByValue()                  {}

// UnsafeSessionsServer may be embedded to opt out of forward compatibility for this service.
// Use of this interface is not recommended, as added methods to SessionsServer will
// result in compilation errors.
type UnsafeSessionsServer interface {
	mustEmbedUnimplementedSessionsServer()
}

func RegisterSessionsServer(s grpc.ServiceRegistrar, srv SessionsServer) {
	// If the following call pancis, it indicates UnimplementedSessionsServer was
	// embedded by pointer and is nil.  This will cause panics if an
	// unimplemented method is ever invoked, so we test this at initialization
	// time to prevent it from happening at runtime later due to I/O.
	if t, ok := srv.(interface{ testEmbeddedByValue() }); ok {
		t.testEmbeddedByValue()
	}
	s.RegisterService(&Sessions_ServiceDesc, srv)
}

func _Sessions_CreateSession_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(CreateSessionRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(SessionsServer).CreateSession(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Sessions_CreateSession_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(SessionsServer).CreateSession(ctx, req.(*CreateSessionRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Sessions_CloseSession_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(CloseSessionRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(SessionsServer).CloseSession(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Sessions_CloseSession_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(SessionsServer).CloseSession(ctx, req.(*CloseSessionRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Sessions_FinishSession_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(FinishSessionRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(SessionsServer).FinishSession(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Sessions_FinishSession_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(SessionsServer).FinishSession(ctx, req.(*FinishSessionRequest))
	}
	return interceptor(ctx, in, info, handler)
}

// Sessions_ServiceDesc is the grpc.ServiceDesc for Sessions service.
// It's only intended for direct use with grpc.RegisterService,
// and not to be introspected or modified (even as a copy)
var Sessions_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "kestrel.remote.v1.Sessions",
	HandlerType: (*SessionsServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "CreateSession",
			Handler:    _Sessions_CreateSession_Handler,
		},
		{
			MethodName: "CloseSession",
			Handler:    _Sessions_CloseSession_Handler,
		},
		{
			MethodName: "FinishSession",
			Handler:    _Sessions_FinishSession_Handler,
		},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "kestrel/remote/v1/remote.proto",
}

const (
	Events_Subscribe_FullMethodName = "/kestrel.remote.v1.Events/Subscribe"
	Events_Await_FullMethodName     = "/kestrel.remote.v1.Events/Await"
)

// EventsClient is the client API for Events service.
//
// For semantics around ctx use and closing/ending streaming RPCs, please refer to https://pkg.go.dev/google.golang.org/grpc/?tab=doc#ClientConn.NewStream.
type EventsClient interface {
	// A server stream, resumable by cursor, flow controlled. A loss ends it and is never repaired by resubscribing.
	//
	// Refused with a gRPC status before any message: SESSION_ENDED once the session has ended, RESOURCE_EXHAUSTED when the session
	// already has Limits.max_subscriptions_per_session streams open, INVALID_ARGUMENT for a malformed cursor. Otherwise the
	// first message is always `subscribed`, and `event` messages follow in observation order with no sequence skipped: the host
	// ends the stream with `lost` rather than deliver around a gap. A slow reader is back pressure on the host, never unbounded
	// memory. The stream ends in exactly one of these ways, and a reader treats every other end as a failure with no result:
	//   - `completed`, then the call completes: the session closed and every retained event was delivered. Only a stream read
	//     from the start (`from_start`) that ends this way, gap free, supports a claim that something NEVER happened.
	//   - `lost`, then the call completes normally (not as an error): evidence was lost. Resubscribing does not repair it.
	//   - a gRPC error status carrying an ErrorDetail: the host could not go on.
	//   - a transport UNAVAILABLE with no detail: the host or the connection is gone; the session's fate is then unknown.
	//
	// `ended`, or any message this reader does not know, is a tier 2 item: end the subscription as unrecognised (rows C14, C94).
	// To resume, echo the cursor of the last event processed; the event after it is delivered once, never repeated. Cancelling
	// the call ends only the stream and frees its slot; the session is untouched.
	Subscribe(ctx context.Context, in *SubscribeRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[SubscribeResponse], error)
	// The one canonical await by position (ADR-0014 P1): from this position, until this match, within this bound.
	// A read: no key, no record, nothing consumed. Refused with a gRPC status when the bound is 0 or over Limits.max_await_millis
	// or the cursor is malformed (INVALID_ARGUMENT), when `match.type` is a value the host does not know (UNSUPPORTED), and once
	// the session has ended (SESSION_ENDED). A cancelled call or one past its deadline releases the wait.
	Await(ctx context.Context, in *AwaitRequest, opts ...grpc.CallOption) (*AwaitResponse, error)
}

type eventsClient struct {
	cc grpc.ClientConnInterface
}

func NewEventsClient(cc grpc.ClientConnInterface) EventsClient {
	return &eventsClient{cc}
}

func (c *eventsClient) Subscribe(ctx context.Context, in *SubscribeRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[SubscribeResponse], error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	stream, err := c.cc.NewStream(ctx, &Events_ServiceDesc.Streams[0], Events_Subscribe_FullMethodName, cOpts...)
	if err != nil {
		return nil, err
	}
	x := &grpc.GenericClientStream[SubscribeRequest, SubscribeResponse]{ClientStream: stream}
	if err := x.ClientStream.SendMsg(in); err != nil {
		return nil, err
	}
	if err := x.ClientStream.CloseSend(); err != nil {
		return nil, err
	}
	return x, nil
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Events_SubscribeClient = grpc.ServerStreamingClient[SubscribeResponse]

func (c *eventsClient) Await(ctx context.Context, in *AwaitRequest, opts ...grpc.CallOption) (*AwaitResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(AwaitResponse)
	err := c.cc.Invoke(ctx, Events_Await_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// EventsServer is the server API for Events service.
// All implementations must embed UnimplementedEventsServer
// for forward compatibility.
type EventsServer interface {
	// A server stream, resumable by cursor, flow controlled. A loss ends it and is never repaired by resubscribing.
	//
	// Refused with a gRPC status before any message: SESSION_ENDED once the session has ended, RESOURCE_EXHAUSTED when the session
	// already has Limits.max_subscriptions_per_session streams open, INVALID_ARGUMENT for a malformed cursor. Otherwise the
	// first message is always `subscribed`, and `event` messages follow in observation order with no sequence skipped: the host
	// ends the stream with `lost` rather than deliver around a gap. A slow reader is back pressure on the host, never unbounded
	// memory. The stream ends in exactly one of these ways, and a reader treats every other end as a failure with no result:
	//   - `completed`, then the call completes: the session closed and every retained event was delivered. Only a stream read
	//     from the start (`from_start`) that ends this way, gap free, supports a claim that something NEVER happened.
	//   - `lost`, then the call completes normally (not as an error): evidence was lost. Resubscribing does not repair it.
	//   - a gRPC error status carrying an ErrorDetail: the host could not go on.
	//   - a transport UNAVAILABLE with no detail: the host or the connection is gone; the session's fate is then unknown.
	//
	// `ended`, or any message this reader does not know, is a tier 2 item: end the subscription as unrecognised (rows C14, C94).
	// To resume, echo the cursor of the last event processed; the event after it is delivered once, never repeated. Cancelling
	// the call ends only the stream and frees its slot; the session is untouched.
	Subscribe(*SubscribeRequest, grpc.ServerStreamingServer[SubscribeResponse]) error
	// The one canonical await by position (ADR-0014 P1): from this position, until this match, within this bound.
	// A read: no key, no record, nothing consumed. Refused with a gRPC status when the bound is 0 or over Limits.max_await_millis
	// or the cursor is malformed (INVALID_ARGUMENT), when `match.type` is a value the host does not know (UNSUPPORTED), and once
	// the session has ended (SESSION_ENDED). A cancelled call or one past its deadline releases the wait.
	Await(context.Context, *AwaitRequest) (*AwaitResponse, error)
	mustEmbedUnimplementedEventsServer()
}

// UnimplementedEventsServer must be embedded to have
// forward compatible implementations.
//
// NOTE: this should be embedded by value instead of pointer to avoid a nil
// pointer dereference when methods are called.
type UnimplementedEventsServer struct{}

func (UnimplementedEventsServer) Subscribe(*SubscribeRequest, grpc.ServerStreamingServer[SubscribeResponse]) error {
	return status.Errorf(codes.Unimplemented, "method Subscribe not implemented")
}
func (UnimplementedEventsServer) Await(context.Context, *AwaitRequest) (*AwaitResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method Await not implemented")
}
func (UnimplementedEventsServer) mustEmbedUnimplementedEventsServer() {}
func (UnimplementedEventsServer) testEmbeddedByValue()                {}

// UnsafeEventsServer may be embedded to opt out of forward compatibility for this service.
// Use of this interface is not recommended, as added methods to EventsServer will
// result in compilation errors.
type UnsafeEventsServer interface {
	mustEmbedUnimplementedEventsServer()
}

func RegisterEventsServer(s grpc.ServiceRegistrar, srv EventsServer) {
	// If the following call pancis, it indicates UnimplementedEventsServer was
	// embedded by pointer and is nil.  This will cause panics if an
	// unimplemented method is ever invoked, so we test this at initialization
	// time to prevent it from happening at runtime later due to I/O.
	if t, ok := srv.(interface{ testEmbeddedByValue() }); ok {
		t.testEmbeddedByValue()
	}
	s.RegisterService(&Events_ServiceDesc, srv)
}

func _Events_Subscribe_Handler(srv interface{}, stream grpc.ServerStream) error {
	m := new(SubscribeRequest)
	if err := stream.RecvMsg(m); err != nil {
		return err
	}
	return srv.(EventsServer).Subscribe(m, &grpc.GenericServerStream[SubscribeRequest, SubscribeResponse]{ServerStream: stream})
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Events_SubscribeServer = grpc.ServerStreamingServer[SubscribeResponse]

func _Events_Await_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(AwaitRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(EventsServer).Await(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Events_Await_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(EventsServer).Await(ctx, req.(*AwaitRequest))
	}
	return interceptor(ctx, in, info, handler)
}

// Events_ServiceDesc is the grpc.ServiceDesc for Events service.
// It's only intended for direct use with grpc.RegisterService,
// and not to be introspected or modified (even as a copy)
var Events_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "kestrel.remote.v1.Events",
	HandlerType: (*EventsServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "Await",
			Handler:    _Events_Await_Handler,
		},
	},
	Streams: []grpc.StreamDesc{
		{
			StreamName:    "Subscribe",
			Handler:       _Events_Subscribe_Handler,
			ServerStreams: true,
		},
	},
	Metadata: "kestrel/remote/v1/remote.proto",
}

const (
	State_ReadState_FullMethodName = "/kestrel.remote.v1.State/ReadState"
)

// StateClient is the client API for State service.
//
// For semantics around ctx use and closing/ending streaming RPCs, please refer to https://pkg.go.dev/google.golang.org/grpc/?tab=doc#ClientConn.NewStream.
type StateClient interface {
	// A unary read of one witness on an open session. Needs the session's credential.
	ReadState(ctx context.Context, in *ReadStateRequest, opts ...grpc.CallOption) (*StateWitness, error)
}

type stateClient struct {
	cc grpc.ClientConnInterface
}

func NewStateClient(cc grpc.ClientConnInterface) StateClient {
	return &stateClient{cc}
}

func (c *stateClient) ReadState(ctx context.Context, in *ReadStateRequest, opts ...grpc.CallOption) (*StateWitness, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(StateWitness)
	err := c.cc.Invoke(ctx, State_ReadState_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// StateServer is the server API for State service.
// All implementations must embed UnimplementedStateServer
// for forward compatibility.
type StateServer interface {
	// A unary read of one witness on an open session. Needs the session's credential.
	ReadState(context.Context, *ReadStateRequest) (*StateWitness, error)
	mustEmbedUnimplementedStateServer()
}

// UnimplementedStateServer must be embedded to have
// forward compatible implementations.
//
// NOTE: this should be embedded by value instead of pointer to avoid a nil
// pointer dereference when methods are called.
type UnimplementedStateServer struct{}

func (UnimplementedStateServer) ReadState(context.Context, *ReadStateRequest) (*StateWitness, error) {
	return nil, status.Errorf(codes.Unimplemented, "method ReadState not implemented")
}
func (UnimplementedStateServer) mustEmbedUnimplementedStateServer() {}
func (UnimplementedStateServer) testEmbeddedByValue()               {}

// UnsafeStateServer may be embedded to opt out of forward compatibility for this service.
// Use of this interface is not recommended, as added methods to StateServer will
// result in compilation errors.
type UnsafeStateServer interface {
	mustEmbedUnimplementedStateServer()
}

func RegisterStateServer(s grpc.ServiceRegistrar, srv StateServer) {
	// If the following call pancis, it indicates UnimplementedStateServer was
	// embedded by pointer and is nil.  This will cause panics if an
	// unimplemented method is ever invoked, so we test this at initialization
	// time to prevent it from happening at runtime later due to I/O.
	if t, ok := srv.(interface{ testEmbeddedByValue() }); ok {
		t.testEmbeddedByValue()
	}
	s.RegisterService(&State_ServiceDesc, srv)
}

func _State_ReadState_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ReadStateRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(StateServer).ReadState(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: State_ReadState_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(StateServer).ReadState(ctx, req.(*ReadStateRequest))
	}
	return interceptor(ctx, in, info, handler)
}

// State_ServiceDesc is the grpc.ServiceDesc for State service.
// It's only intended for direct use with grpc.RegisterService,
// and not to be introspected or modified (even as a copy)
var State_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "kestrel.remote.v1.State",
	HandlerType: (*StateServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "ReadState",
			Handler:    _State_ReadState_Handler,
		},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "kestrel/remote/v1/remote.proto",
}

const (
	Faults_ArmFault_FullMethodName             = "/kestrel.remote.v1.Faults/ArmFault"
	Faults_DisarmFault_FullMethodName          = "/kestrel.remote.v1.Faults/DisarmFault"
	Faults_DisarmAllFaults_FullMethodName      = "/kestrel.remote.v1.Faults/DisarmAllFaults"
	Faults_WaitFault_FullMethodName            = "/kestrel.remote.v1.Faults/WaitFault"
	Faults_GetFault_FullMethodName             = "/kestrel.remote.v1.Faults/GetFault"
	Faults_ListFaults_FullMethodName           = "/kestrel.remote.v1.Faults/ListFaults"
	Faults_ReleaseHold_FullMethodName          = "/kestrel.remote.v1.Faults/ReleaseHold"
	Faults_ArmConnectionRule_FullMethodName    = "/kestrel.remote.v1.Faults/ArmConnectionRule"
	Faults_DisarmConnectionRule_FullMethodName = "/kestrel.remote.v1.Faults/DisarmConnectionRule"
	Faults_GetConnectionRule_FullMethodName    = "/kestrel.remote.v1.Faults/GetConnectionRule"
	Faults_ListConnectionRules_FullMethodName  = "/kestrel.remote.v1.Faults/ListConnectionRules"
	Faults_WaitConnectionRule_FullMethodName   = "/kestrel.remote.v1.Faults/WaitConnectionRule"
)

// FaultsClient is the client API for Faults service.
//
// For semantics around ctx use and closing/ending streaming RPCs, please refer to https://pkg.go.dev/google.golang.org/grpc/?tab=doc#ClientConn.NewStream.
type FaultsClient interface {
	// Arms one rule. A mutation: key, record, conflict boundary on the rule id.
	ArmFault(ctx context.Context, in *ArmFaultRequest, opts ...grpc.CallOption) (*Operation, error)
	// Removes one rule the host armed. A mutation. Idempotent once it has succeeded.
	DisarmFault(ctx context.Context, in *DisarmFaultRequest, opts ...grpc.CallOption) (*Operation, error)
	// Removes every rule of the family `scope` names that was armed through this service, continuing past failures. A mutation;
	// its result is the report. Without a scope it covers request rules only: a connection rule (ArmConnectionRule) is in a ledger
	// of its own and is NOT disarmed by an unscoped call (owner decision of 2026-11-22: the separate ledger is retained
	// provisionally), so a clean report speaks for the family it covered and never for another. Naming FAULT_SCOPE_CONNECTION_RULES
	// or FAULT_SCOPE_ALL needs `fault.disarm-scope.v1`.
	DisarmAllFaults(ctx context.Context, in *DisarmAllFaultsRequest, opts ...grpc.CallOption) (*Operation, error)
	// A bounded wait on one rule, replayed from the cursor arming returned, so an event that preceded the call is found. A read.
	WaitFault(ctx context.Context, in *WaitFaultRequest, opts ...grpc.CallOption) (*WaitFaultResponse, error)
	// What the handle has seen: its state and counts. A read. Counts are delivered so far, never a proof of absence.
	GetFault(ctx context.Context, in *GetFaultRequest, opts ...grpc.CallOption) (*FaultStatus, error)
	// The rules armed through this service and not known to be disarmed. A read.
	ListFaults(ctx context.Context, in *ListFaultsRequest, opts ...grpc.CallOption) (*ListFaultsResponse, error)
	// C2b. Releases what a hold rule holds now (ADR-0015 section 3a). A mutation: key, retained result, the rule's
	// conflict boundary. Repeatable: a hold already released, or discarded by a lost connection or the end of the session,
	// reports what happened to it. A rule that holds nothing yet is NOT_FOUND (waiting for a hold is WaitFault RESOLVED's
	// sibling, FIRED, which is a read); a rule that was disarmed, and one that is not a hold rule, are refused.
	ReleaseHold(ctx context.Context, in *ReleaseHoldRequest, opts ...grpc.CallOption) (*Operation, error)
	// ---- Connection rules (ADR-0017, "Decisions for review (connection rules)"; feature fault.connection.v1) ----
	// A connection rule acts on the next N accepted connections, not on a request: it has no API key, no phase, no RuleMatched
	// and no FaultApplied. Its rule id shares the namespace and the conflict boundary of request rules. DisarmAllFaults and
	// ListFaults do NOT cover connection rules (the ledger of this family is its own); a session close ends every one.
	// A mutation: key, retained record, the rule id as conflict boundary, UNRESOLVED when the effect is unknown.
	ArmConnectionRule(ctx context.Context, in *ArmConnectionRuleRequest, opts ...grpc.CallOption) (*Operation, error)
	// A mutation. Connections a rule already acted on are unaffected by a disarm.
	DisarmConnectionRule(ctx context.Context, in *DisarmConnectionRuleRequest, opts ...grpc.CallOption) (*Operation, error)
	// A read: what the host's ledger knows (armed or disarmed), never a count of connections acted on.
	GetConnectionRule(ctx context.Context, in *GetConnectionRuleRequest, opts ...grpc.CallOption) (*ConnectionRuleStatus, error)
	// A read: the connection rules armed through this family and not known to be disarmed.
	ListConnectionRules(ctx context.Context, in *ListConnectionRulesRequest, opts ...grpc.CallOption) (*ListConnectionRulesResponse, error)
	// A bounded read of the trace, replayed from the arming cursor. Only a refuse rule leaves evidence of acting
	// (ConnectionClosed(REFUSED) caused by the arming); a stall or a blackhole records nothing when it acts, so a wait on one is
	// refused INVALID_ARGUMENT rather than answered with silence that would read as absence.
	WaitConnectionRule(ctx context.Context, in *WaitConnectionRuleRequest, opts ...grpc.CallOption) (*WaitConnectionRuleResponse, error)
}

type faultsClient struct {
	cc grpc.ClientConnInterface
}

func NewFaultsClient(cc grpc.ClientConnInterface) FaultsClient {
	return &faultsClient{cc}
}

func (c *faultsClient) ArmFault(ctx context.Context, in *ArmFaultRequest, opts ...grpc.CallOption) (*Operation, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(Operation)
	err := c.cc.Invoke(ctx, Faults_ArmFault_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *faultsClient) DisarmFault(ctx context.Context, in *DisarmFaultRequest, opts ...grpc.CallOption) (*Operation, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(Operation)
	err := c.cc.Invoke(ctx, Faults_DisarmFault_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *faultsClient) DisarmAllFaults(ctx context.Context, in *DisarmAllFaultsRequest, opts ...grpc.CallOption) (*Operation, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(Operation)
	err := c.cc.Invoke(ctx, Faults_DisarmAllFaults_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *faultsClient) WaitFault(ctx context.Context, in *WaitFaultRequest, opts ...grpc.CallOption) (*WaitFaultResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(WaitFaultResponse)
	err := c.cc.Invoke(ctx, Faults_WaitFault_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *faultsClient) GetFault(ctx context.Context, in *GetFaultRequest, opts ...grpc.CallOption) (*FaultStatus, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(FaultStatus)
	err := c.cc.Invoke(ctx, Faults_GetFault_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *faultsClient) ListFaults(ctx context.Context, in *ListFaultsRequest, opts ...grpc.CallOption) (*ListFaultsResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ListFaultsResponse)
	err := c.cc.Invoke(ctx, Faults_ListFaults_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *faultsClient) ReleaseHold(ctx context.Context, in *ReleaseHoldRequest, opts ...grpc.CallOption) (*Operation, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(Operation)
	err := c.cc.Invoke(ctx, Faults_ReleaseHold_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *faultsClient) ArmConnectionRule(ctx context.Context, in *ArmConnectionRuleRequest, opts ...grpc.CallOption) (*Operation, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(Operation)
	err := c.cc.Invoke(ctx, Faults_ArmConnectionRule_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *faultsClient) DisarmConnectionRule(ctx context.Context, in *DisarmConnectionRuleRequest, opts ...grpc.CallOption) (*Operation, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(Operation)
	err := c.cc.Invoke(ctx, Faults_DisarmConnectionRule_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *faultsClient) GetConnectionRule(ctx context.Context, in *GetConnectionRuleRequest, opts ...grpc.CallOption) (*ConnectionRuleStatus, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ConnectionRuleStatus)
	err := c.cc.Invoke(ctx, Faults_GetConnectionRule_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *faultsClient) ListConnectionRules(ctx context.Context, in *ListConnectionRulesRequest, opts ...grpc.CallOption) (*ListConnectionRulesResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ListConnectionRulesResponse)
	err := c.cc.Invoke(ctx, Faults_ListConnectionRules_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *faultsClient) WaitConnectionRule(ctx context.Context, in *WaitConnectionRuleRequest, opts ...grpc.CallOption) (*WaitConnectionRuleResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(WaitConnectionRuleResponse)
	err := c.cc.Invoke(ctx, Faults_WaitConnectionRule_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// FaultsServer is the server API for Faults service.
// All implementations must embed UnimplementedFaultsServer
// for forward compatibility.
type FaultsServer interface {
	// Arms one rule. A mutation: key, record, conflict boundary on the rule id.
	ArmFault(context.Context, *ArmFaultRequest) (*Operation, error)
	// Removes one rule the host armed. A mutation. Idempotent once it has succeeded.
	DisarmFault(context.Context, *DisarmFaultRequest) (*Operation, error)
	// Removes every rule of the family `scope` names that was armed through this service, continuing past failures. A mutation;
	// its result is the report. Without a scope it covers request rules only: a connection rule (ArmConnectionRule) is in a ledger
	// of its own and is NOT disarmed by an unscoped call (owner decision of 2026-11-22: the separate ledger is retained
	// provisionally), so a clean report speaks for the family it covered and never for another. Naming FAULT_SCOPE_CONNECTION_RULES
	// or FAULT_SCOPE_ALL needs `fault.disarm-scope.v1`.
	DisarmAllFaults(context.Context, *DisarmAllFaultsRequest) (*Operation, error)
	// A bounded wait on one rule, replayed from the cursor arming returned, so an event that preceded the call is found. A read.
	WaitFault(context.Context, *WaitFaultRequest) (*WaitFaultResponse, error)
	// What the handle has seen: its state and counts. A read. Counts are delivered so far, never a proof of absence.
	GetFault(context.Context, *GetFaultRequest) (*FaultStatus, error)
	// The rules armed through this service and not known to be disarmed. A read.
	ListFaults(context.Context, *ListFaultsRequest) (*ListFaultsResponse, error)
	// C2b. Releases what a hold rule holds now (ADR-0015 section 3a). A mutation: key, retained result, the rule's
	// conflict boundary. Repeatable: a hold already released, or discarded by a lost connection or the end of the session,
	// reports what happened to it. A rule that holds nothing yet is NOT_FOUND (waiting for a hold is WaitFault RESOLVED's
	// sibling, FIRED, which is a read); a rule that was disarmed, and one that is not a hold rule, are refused.
	ReleaseHold(context.Context, *ReleaseHoldRequest) (*Operation, error)
	// ---- Connection rules (ADR-0017, "Decisions for review (connection rules)"; feature fault.connection.v1) ----
	// A connection rule acts on the next N accepted connections, not on a request: it has no API key, no phase, no RuleMatched
	// and no FaultApplied. Its rule id shares the namespace and the conflict boundary of request rules. DisarmAllFaults and
	// ListFaults do NOT cover connection rules (the ledger of this family is its own); a session close ends every one.
	// A mutation: key, retained record, the rule id as conflict boundary, UNRESOLVED when the effect is unknown.
	ArmConnectionRule(context.Context, *ArmConnectionRuleRequest) (*Operation, error)
	// A mutation. Connections a rule already acted on are unaffected by a disarm.
	DisarmConnectionRule(context.Context, *DisarmConnectionRuleRequest) (*Operation, error)
	// A read: what the host's ledger knows (armed or disarmed), never a count of connections acted on.
	GetConnectionRule(context.Context, *GetConnectionRuleRequest) (*ConnectionRuleStatus, error)
	// A read: the connection rules armed through this family and not known to be disarmed.
	ListConnectionRules(context.Context, *ListConnectionRulesRequest) (*ListConnectionRulesResponse, error)
	// A bounded read of the trace, replayed from the arming cursor. Only a refuse rule leaves evidence of acting
	// (ConnectionClosed(REFUSED) caused by the arming); a stall or a blackhole records nothing when it acts, so a wait on one is
	// refused INVALID_ARGUMENT rather than answered with silence that would read as absence.
	WaitConnectionRule(context.Context, *WaitConnectionRuleRequest) (*WaitConnectionRuleResponse, error)
	mustEmbedUnimplementedFaultsServer()
}

// UnimplementedFaultsServer must be embedded to have
// forward compatible implementations.
//
// NOTE: this should be embedded by value instead of pointer to avoid a nil
// pointer dereference when methods are called.
type UnimplementedFaultsServer struct{}

func (UnimplementedFaultsServer) ArmFault(context.Context, *ArmFaultRequest) (*Operation, error) {
	return nil, status.Errorf(codes.Unimplemented, "method ArmFault not implemented")
}
func (UnimplementedFaultsServer) DisarmFault(context.Context, *DisarmFaultRequest) (*Operation, error) {
	return nil, status.Errorf(codes.Unimplemented, "method DisarmFault not implemented")
}
func (UnimplementedFaultsServer) DisarmAllFaults(context.Context, *DisarmAllFaultsRequest) (*Operation, error) {
	return nil, status.Errorf(codes.Unimplemented, "method DisarmAllFaults not implemented")
}
func (UnimplementedFaultsServer) WaitFault(context.Context, *WaitFaultRequest) (*WaitFaultResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method WaitFault not implemented")
}
func (UnimplementedFaultsServer) GetFault(context.Context, *GetFaultRequest) (*FaultStatus, error) {
	return nil, status.Errorf(codes.Unimplemented, "method GetFault not implemented")
}
func (UnimplementedFaultsServer) ListFaults(context.Context, *ListFaultsRequest) (*ListFaultsResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method ListFaults not implemented")
}
func (UnimplementedFaultsServer) ReleaseHold(context.Context, *ReleaseHoldRequest) (*Operation, error) {
	return nil, status.Errorf(codes.Unimplemented, "method ReleaseHold not implemented")
}
func (UnimplementedFaultsServer) ArmConnectionRule(context.Context, *ArmConnectionRuleRequest) (*Operation, error) {
	return nil, status.Errorf(codes.Unimplemented, "method ArmConnectionRule not implemented")
}
func (UnimplementedFaultsServer) DisarmConnectionRule(context.Context, *DisarmConnectionRuleRequest) (*Operation, error) {
	return nil, status.Errorf(codes.Unimplemented, "method DisarmConnectionRule not implemented")
}
func (UnimplementedFaultsServer) GetConnectionRule(context.Context, *GetConnectionRuleRequest) (*ConnectionRuleStatus, error) {
	return nil, status.Errorf(codes.Unimplemented, "method GetConnectionRule not implemented")
}
func (UnimplementedFaultsServer) ListConnectionRules(context.Context, *ListConnectionRulesRequest) (*ListConnectionRulesResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method ListConnectionRules not implemented")
}
func (UnimplementedFaultsServer) WaitConnectionRule(context.Context, *WaitConnectionRuleRequest) (*WaitConnectionRuleResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method WaitConnectionRule not implemented")
}
func (UnimplementedFaultsServer) mustEmbedUnimplementedFaultsServer() {}
func (UnimplementedFaultsServer) testEmbeddedByValue()                {}

// UnsafeFaultsServer may be embedded to opt out of forward compatibility for this service.
// Use of this interface is not recommended, as added methods to FaultsServer will
// result in compilation errors.
type UnsafeFaultsServer interface {
	mustEmbedUnimplementedFaultsServer()
}

func RegisterFaultsServer(s grpc.ServiceRegistrar, srv FaultsServer) {
	// If the following call pancis, it indicates UnimplementedFaultsServer was
	// embedded by pointer and is nil.  This will cause panics if an
	// unimplemented method is ever invoked, so we test this at initialization
	// time to prevent it from happening at runtime later due to I/O.
	if t, ok := srv.(interface{ testEmbeddedByValue() }); ok {
		t.testEmbeddedByValue()
	}
	s.RegisterService(&Faults_ServiceDesc, srv)
}

func _Faults_ArmFault_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ArmFaultRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(FaultsServer).ArmFault(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Faults_ArmFault_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(FaultsServer).ArmFault(ctx, req.(*ArmFaultRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Faults_DisarmFault_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(DisarmFaultRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(FaultsServer).DisarmFault(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Faults_DisarmFault_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(FaultsServer).DisarmFault(ctx, req.(*DisarmFaultRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Faults_DisarmAllFaults_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(DisarmAllFaultsRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(FaultsServer).DisarmAllFaults(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Faults_DisarmAllFaults_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(FaultsServer).DisarmAllFaults(ctx, req.(*DisarmAllFaultsRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Faults_WaitFault_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(WaitFaultRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(FaultsServer).WaitFault(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Faults_WaitFault_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(FaultsServer).WaitFault(ctx, req.(*WaitFaultRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Faults_GetFault_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(GetFaultRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(FaultsServer).GetFault(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Faults_GetFault_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(FaultsServer).GetFault(ctx, req.(*GetFaultRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Faults_ListFaults_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ListFaultsRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(FaultsServer).ListFaults(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Faults_ListFaults_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(FaultsServer).ListFaults(ctx, req.(*ListFaultsRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Faults_ReleaseHold_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ReleaseHoldRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(FaultsServer).ReleaseHold(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Faults_ReleaseHold_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(FaultsServer).ReleaseHold(ctx, req.(*ReleaseHoldRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Faults_ArmConnectionRule_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ArmConnectionRuleRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(FaultsServer).ArmConnectionRule(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Faults_ArmConnectionRule_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(FaultsServer).ArmConnectionRule(ctx, req.(*ArmConnectionRuleRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Faults_DisarmConnectionRule_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(DisarmConnectionRuleRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(FaultsServer).DisarmConnectionRule(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Faults_DisarmConnectionRule_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(FaultsServer).DisarmConnectionRule(ctx, req.(*DisarmConnectionRuleRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Faults_GetConnectionRule_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(GetConnectionRuleRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(FaultsServer).GetConnectionRule(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Faults_GetConnectionRule_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(FaultsServer).GetConnectionRule(ctx, req.(*GetConnectionRuleRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Faults_ListConnectionRules_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ListConnectionRulesRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(FaultsServer).ListConnectionRules(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Faults_ListConnectionRules_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(FaultsServer).ListConnectionRules(ctx, req.(*ListConnectionRulesRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Faults_WaitConnectionRule_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(WaitConnectionRuleRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(FaultsServer).WaitConnectionRule(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Faults_WaitConnectionRule_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(FaultsServer).WaitConnectionRule(ctx, req.(*WaitConnectionRuleRequest))
	}
	return interceptor(ctx, in, info, handler)
}

// Faults_ServiceDesc is the grpc.ServiceDesc for Faults service.
// It's only intended for direct use with grpc.RegisterService,
// and not to be introspected or modified (even as a copy)
var Faults_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "kestrel.remote.v1.Faults",
	HandlerType: (*FaultsServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "ArmFault",
			Handler:    _Faults_ArmFault_Handler,
		},
		{
			MethodName: "DisarmFault",
			Handler:    _Faults_DisarmFault_Handler,
		},
		{
			MethodName: "DisarmAllFaults",
			Handler:    _Faults_DisarmAllFaults_Handler,
		},
		{
			MethodName: "WaitFault",
			Handler:    _Faults_WaitFault_Handler,
		},
		{
			MethodName: "GetFault",
			Handler:    _Faults_GetFault_Handler,
		},
		{
			MethodName: "ListFaults",
			Handler:    _Faults_ListFaults_Handler,
		},
		{
			MethodName: "ReleaseHold",
			Handler:    _Faults_ReleaseHold_Handler,
		},
		{
			MethodName: "ArmConnectionRule",
			Handler:    _Faults_ArmConnectionRule_Handler,
		},
		{
			MethodName: "DisarmConnectionRule",
			Handler:    _Faults_DisarmConnectionRule_Handler,
		},
		{
			MethodName: "GetConnectionRule",
			Handler:    _Faults_GetConnectionRule_Handler,
		},
		{
			MethodName: "ListConnectionRules",
			Handler:    _Faults_ListConnectionRules_Handler,
		},
		{
			MethodName: "WaitConnectionRule",
			Handler:    _Faults_WaitConnectionRule_Handler,
		},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "kestrel/remote/v1/remote.proto",
}

const (
	Cluster_ExecuteMutation_FullMethodName           = "/kestrel.remote.v1.Cluster/ExecuteMutation"
	Cluster_ExecuteMutationWithResult_FullMethodName = "/kestrel.remote.v1.Cluster/ExecuteMutationWithResult"
)

// ClusterClient is the client API for Cluster service.
//
// For semantics around ctx use and closing/ending streaming RPCs, please refer to https://pkg.go.dev/google.golang.org/grpc/?tab=doc#ClientConn.NewStream.
//
// Accepted (cluster mutations; feature `cluster.mutation.v1` and one `cluster.mutation.<kind>.v1` per kind). The remote projection
// of the Java ClusterMutationPort. A mutation takes effect on the cluster outside the request path of any rule, so it is never
// observed or counted by one; what it did is read through a witness and the trace.
type ClusterClient interface {
	// Executes one mutation. A mutation of the session: key, retained result, and ONE conflict boundary shared by every
	// cluster mutation of the session (they are serialised by the backend, in an order it does not promise). UNRESOLVED when the
	// effect is unknown, and then the boundary is held until the session ends (as the Java handle refuses a conflicting
	// mutation). A mutation the session cannot honour is refused UNSUPPORTED naming the missing capability ids, before any record.
	ExecuteMutation(ctx context.Context, in *ExecuteMutationRequest, opts ...grpc.CallOption) (*Operation, error)
	// PROPOSED, feature cluster.mutation.results.v1. Same conflict/operation ledger; refuse before effect if no result capability.
	ExecuteMutationWithResult(ctx context.Context, in *ExecuteMutationRequest, opts ...grpc.CallOption) (*Operation, error)
}

type clusterClient struct {
	cc grpc.ClientConnInterface
}

func NewClusterClient(cc grpc.ClientConnInterface) ClusterClient {
	return &clusterClient{cc}
}

func (c *clusterClient) ExecuteMutation(ctx context.Context, in *ExecuteMutationRequest, opts ...grpc.CallOption) (*Operation, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(Operation)
	err := c.cc.Invoke(ctx, Cluster_ExecuteMutation_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *clusterClient) ExecuteMutationWithResult(ctx context.Context, in *ExecuteMutationRequest, opts ...grpc.CallOption) (*Operation, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(Operation)
	err := c.cc.Invoke(ctx, Cluster_ExecuteMutationWithResult_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ClusterServer is the server API for Cluster service.
// All implementations must embed UnimplementedClusterServer
// for forward compatibility.
//
// Accepted (cluster mutations; feature `cluster.mutation.v1` and one `cluster.mutation.<kind>.v1` per kind). The remote projection
// of the Java ClusterMutationPort. A mutation takes effect on the cluster outside the request path of any rule, so it is never
// observed or counted by one; what it did is read through a witness and the trace.
type ClusterServer interface {
	// Executes one mutation. A mutation of the session: key, retained result, and ONE conflict boundary shared by every
	// cluster mutation of the session (they are serialised by the backend, in an order it does not promise). UNRESOLVED when the
	// effect is unknown, and then the boundary is held until the session ends (as the Java handle refuses a conflicting
	// mutation). A mutation the session cannot honour is refused UNSUPPORTED naming the missing capability ids, before any record.
	ExecuteMutation(context.Context, *ExecuteMutationRequest) (*Operation, error)
	// PROPOSED, feature cluster.mutation.results.v1. Same conflict/operation ledger; refuse before effect if no result capability.
	ExecuteMutationWithResult(context.Context, *ExecuteMutationRequest) (*Operation, error)
	mustEmbedUnimplementedClusterServer()
}

// UnimplementedClusterServer must be embedded to have
// forward compatible implementations.
//
// NOTE: this should be embedded by value instead of pointer to avoid a nil
// pointer dereference when methods are called.
type UnimplementedClusterServer struct{}

func (UnimplementedClusterServer) ExecuteMutation(context.Context, *ExecuteMutationRequest) (*Operation, error) {
	return nil, status.Errorf(codes.Unimplemented, "method ExecuteMutation not implemented")
}
func (UnimplementedClusterServer) ExecuteMutationWithResult(context.Context, *ExecuteMutationRequest) (*Operation, error) {
	return nil, status.Errorf(codes.Unimplemented, "method ExecuteMutationWithResult not implemented")
}
func (UnimplementedClusterServer) mustEmbedUnimplementedClusterServer() {}
func (UnimplementedClusterServer) testEmbeddedByValue()                 {}

// UnsafeClusterServer may be embedded to opt out of forward compatibility for this service.
// Use of this interface is not recommended, as added methods to ClusterServer will
// result in compilation errors.
type UnsafeClusterServer interface {
	mustEmbedUnimplementedClusterServer()
}

func RegisterClusterServer(s grpc.ServiceRegistrar, srv ClusterServer) {
	// If the following call pancis, it indicates UnimplementedClusterServer was
	// embedded by pointer and is nil.  This will cause panics if an
	// unimplemented method is ever invoked, so we test this at initialization
	// time to prevent it from happening at runtime later due to I/O.
	if t, ok := srv.(interface{ testEmbeddedByValue() }); ok {
		t.testEmbeddedByValue()
	}
	s.RegisterService(&Cluster_ServiceDesc, srv)
}

func _Cluster_ExecuteMutation_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ExecuteMutationRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ClusterServer).ExecuteMutation(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Cluster_ExecuteMutation_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ClusterServer).ExecuteMutation(ctx, req.(*ExecuteMutationRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Cluster_ExecuteMutationWithResult_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ExecuteMutationRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ClusterServer).ExecuteMutationWithResult(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Cluster_ExecuteMutationWithResult_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ClusterServer).ExecuteMutationWithResult(ctx, req.(*ExecuteMutationRequest))
	}
	return interceptor(ctx, in, info, handler)
}

// Cluster_ServiceDesc is the grpc.ServiceDesc for Cluster service.
// It's only intended for direct use with grpc.RegisterService,
// and not to be introspected or modified (even as a copy)
var Cluster_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "kestrel.remote.v1.Cluster",
	HandlerType: (*ClusterServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "ExecuteMutation",
			Handler:    _Cluster_ExecuteMutation_Handler,
		},
		{
			MethodName: "ExecuteMutationWithResult",
			Handler:    _Cluster_ExecuteMutationWithResult_Handler,
		},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "kestrel/remote/v1/remote.proto",
}

const (
	Catalogue_ListScenarios_FullMethodName              = "/kestrel.remote.v1.Catalogue/ListScenarios"
	Catalogue_ListScenarioDescriptors_FullMethodName    = "/kestrel.remote.v1.Catalogue/ListScenarioDescriptors"
	Catalogue_DescribeScenarioDescriptor_FullMethodName = "/kestrel.remote.v1.Catalogue/DescribeScenarioDescriptor"
	Catalogue_DescribeScenario_FullMethodName           = "/kestrel.remote.v1.Catalogue/DescribeScenario"
	Catalogue_InstantiateScenario_FullMethodName        = "/kestrel.remote.v1.Catalogue/InstantiateScenario"
)

// CatalogueClient is the client API for Catalogue service.
//
// For semantics around ctx use and closing/ending streaming RPCs, please refer to https://pkg.go.dev/google.golang.org/grpc/?tab=doc#ClientConn.NewStream.
//
// Read-only, host-owned portable recipes. No resource is allocated by these calls.
// Feature scenario.catalogue.v1. Exact revisions only; definitions use the ordinary run API.
// The built-in scenario catalogue (docs/design/remote-catalogue.md; feature scenario.catalogue.v1, advertised only when the
// Scenarios service is served). Every call is an authenticated read by the principal: it takes no idempotency key, keeps no
// record, provisions nothing and is safe to repeat. An entry is an exact, immutable (id, revision); the set is bounded and static,
// with no runtime registration, and a revision is a label, never an order or a range (`latest` and an empty revision are not
// revisions). Unknown id or revision is NOT_FOUND. Normal host-instance, feature and credential refusals apply.
type CatalogueClient interface {
	// The entries this request declares features for: an entry whose `required_feature_ids` are not all listed in this request's
	// `required_features` is left out, not refused, so a client that lists none sees only the entries that need none. Listing
	// the host's `supported_features` (GetCapabilities) shows every entry the host serves.
	ListScenarios(ctx context.Context, in *ListScenariosRequest, opts ...grpc.CallOption) (*ListScenariosResponse, error)
	// PROPOSED, feature scenario.catalogue.descriptors.v1. Metadata for exact revisions, not bound defaults or support claims.
	// A complete, deterministic snapshot of every registered revision, sorted by id then revision, with no filtering by
	// capability, hold or feature. A snapshot over 2 MiB is RESOURCE_EXHAUSTED, never truncated.
	ListScenarioDescriptors(ctx context.Context, in *ListScenarioDescriptorsRequest, opts ...grpc.CallOption) (*ListScenarioDescriptorsResponse, error)
	// PROPOSED, feature scenario.catalogue.descriptors.v1. One exact reference; a blank id or revision is NOT_FOUND.
	DescribeScenarioDescriptor(ctx context.Context, in *DescribeScenarioRequest, opts ...grpc.CallOption) (*CatalogueDescriptor, error)
	// The entry with its parameters bound to their defaults. The same declaration of required features as ValidateScenario:
	// the request must list every one of the entry's `required_feature_ids`, or it is refused UNSUPPORTED naming the missing ones.
	DescribeScenario(ctx context.Context, in *DescribeScenarioRequest, opts ...grpc.CallOption) (*CatalogueScenario, error)
	// Validate recipe arguments and return a concrete definition and matching workload, without provisioning.
	// An argument that is missing and has no default, one that is not a declared parameter and one that breaks its constraint are
	// INVALID_ARGUMENT. The same declaration of required features as DescribeScenario applies. Nothing is created: the result is a
	// value to keep or to pass unchanged to Scenarios.CreateRun with an execution target.
	InstantiateScenario(ctx context.Context, in *InstantiateScenarioRequest, opts ...grpc.CallOption) (*CatalogueScenario, error)
}

type catalogueClient struct {
	cc grpc.ClientConnInterface
}

func NewCatalogueClient(cc grpc.ClientConnInterface) CatalogueClient {
	return &catalogueClient{cc}
}

func (c *catalogueClient) ListScenarios(ctx context.Context, in *ListScenariosRequest, opts ...grpc.CallOption) (*ListScenariosResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ListScenariosResponse)
	err := c.cc.Invoke(ctx, Catalogue_ListScenarios_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *catalogueClient) ListScenarioDescriptors(ctx context.Context, in *ListScenarioDescriptorsRequest, opts ...grpc.CallOption) (*ListScenarioDescriptorsResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ListScenarioDescriptorsResponse)
	err := c.cc.Invoke(ctx, Catalogue_ListScenarioDescriptors_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *catalogueClient) DescribeScenarioDescriptor(ctx context.Context, in *DescribeScenarioRequest, opts ...grpc.CallOption) (*CatalogueDescriptor, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(CatalogueDescriptor)
	err := c.cc.Invoke(ctx, Catalogue_DescribeScenarioDescriptor_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *catalogueClient) DescribeScenario(ctx context.Context, in *DescribeScenarioRequest, opts ...grpc.CallOption) (*CatalogueScenario, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(CatalogueScenario)
	err := c.cc.Invoke(ctx, Catalogue_DescribeScenario_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *catalogueClient) InstantiateScenario(ctx context.Context, in *InstantiateScenarioRequest, opts ...grpc.CallOption) (*CatalogueScenario, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(CatalogueScenario)
	err := c.cc.Invoke(ctx, Catalogue_InstantiateScenario_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// CatalogueServer is the server API for Catalogue service.
// All implementations must embed UnimplementedCatalogueServer
// for forward compatibility.
//
// Read-only, host-owned portable recipes. No resource is allocated by these calls.
// Feature scenario.catalogue.v1. Exact revisions only; definitions use the ordinary run API.
// The built-in scenario catalogue (docs/design/remote-catalogue.md; feature scenario.catalogue.v1, advertised only when the
// Scenarios service is served). Every call is an authenticated read by the principal: it takes no idempotency key, keeps no
// record, provisions nothing and is safe to repeat. An entry is an exact, immutable (id, revision); the set is bounded and static,
// with no runtime registration, and a revision is a label, never an order or a range (`latest` and an empty revision are not
// revisions). Unknown id or revision is NOT_FOUND. Normal host-instance, feature and credential refusals apply.
type CatalogueServer interface {
	// The entries this request declares features for: an entry whose `required_feature_ids` are not all listed in this request's
	// `required_features` is left out, not refused, so a client that lists none sees only the entries that need none. Listing
	// the host's `supported_features` (GetCapabilities) shows every entry the host serves.
	ListScenarios(context.Context, *ListScenariosRequest) (*ListScenariosResponse, error)
	// PROPOSED, feature scenario.catalogue.descriptors.v1. Metadata for exact revisions, not bound defaults or support claims.
	// A complete, deterministic snapshot of every registered revision, sorted by id then revision, with no filtering by
	// capability, hold or feature. A snapshot over 2 MiB is RESOURCE_EXHAUSTED, never truncated.
	ListScenarioDescriptors(context.Context, *ListScenarioDescriptorsRequest) (*ListScenarioDescriptorsResponse, error)
	// PROPOSED, feature scenario.catalogue.descriptors.v1. One exact reference; a blank id or revision is NOT_FOUND.
	DescribeScenarioDescriptor(context.Context, *DescribeScenarioRequest) (*CatalogueDescriptor, error)
	// The entry with its parameters bound to their defaults. The same declaration of required features as ValidateScenario:
	// the request must list every one of the entry's `required_feature_ids`, or it is refused UNSUPPORTED naming the missing ones.
	DescribeScenario(context.Context, *DescribeScenarioRequest) (*CatalogueScenario, error)
	// Validate recipe arguments and return a concrete definition and matching workload, without provisioning.
	// An argument that is missing and has no default, one that is not a declared parameter and one that breaks its constraint are
	// INVALID_ARGUMENT. The same declaration of required features as DescribeScenario applies. Nothing is created: the result is a
	// value to keep or to pass unchanged to Scenarios.CreateRun with an execution target.
	InstantiateScenario(context.Context, *InstantiateScenarioRequest) (*CatalogueScenario, error)
	mustEmbedUnimplementedCatalogueServer()
}

// UnimplementedCatalogueServer must be embedded to have
// forward compatible implementations.
//
// NOTE: this should be embedded by value instead of pointer to avoid a nil
// pointer dereference when methods are called.
type UnimplementedCatalogueServer struct{}

func (UnimplementedCatalogueServer) ListScenarios(context.Context, *ListScenariosRequest) (*ListScenariosResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method ListScenarios not implemented")
}
func (UnimplementedCatalogueServer) ListScenarioDescriptors(context.Context, *ListScenarioDescriptorsRequest) (*ListScenarioDescriptorsResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method ListScenarioDescriptors not implemented")
}
func (UnimplementedCatalogueServer) DescribeScenarioDescriptor(context.Context, *DescribeScenarioRequest) (*CatalogueDescriptor, error) {
	return nil, status.Errorf(codes.Unimplemented, "method DescribeScenarioDescriptor not implemented")
}
func (UnimplementedCatalogueServer) DescribeScenario(context.Context, *DescribeScenarioRequest) (*CatalogueScenario, error) {
	return nil, status.Errorf(codes.Unimplemented, "method DescribeScenario not implemented")
}
func (UnimplementedCatalogueServer) InstantiateScenario(context.Context, *InstantiateScenarioRequest) (*CatalogueScenario, error) {
	return nil, status.Errorf(codes.Unimplemented, "method InstantiateScenario not implemented")
}
func (UnimplementedCatalogueServer) mustEmbedUnimplementedCatalogueServer() {}
func (UnimplementedCatalogueServer) testEmbeddedByValue()                   {}

// UnsafeCatalogueServer may be embedded to opt out of forward compatibility for this service.
// Use of this interface is not recommended, as added methods to CatalogueServer will
// result in compilation errors.
type UnsafeCatalogueServer interface {
	mustEmbedUnimplementedCatalogueServer()
}

func RegisterCatalogueServer(s grpc.ServiceRegistrar, srv CatalogueServer) {
	// If the following call pancis, it indicates UnimplementedCatalogueServer was
	// embedded by pointer and is nil.  This will cause panics if an
	// unimplemented method is ever invoked, so we test this at initialization
	// time to prevent it from happening at runtime later due to I/O.
	if t, ok := srv.(interface{ testEmbeddedByValue() }); ok {
		t.testEmbeddedByValue()
	}
	s.RegisterService(&Catalogue_ServiceDesc, srv)
}

func _Catalogue_ListScenarios_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ListScenariosRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(CatalogueServer).ListScenarios(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Catalogue_ListScenarios_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(CatalogueServer).ListScenarios(ctx, req.(*ListScenariosRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Catalogue_ListScenarioDescriptors_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ListScenarioDescriptorsRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(CatalogueServer).ListScenarioDescriptors(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Catalogue_ListScenarioDescriptors_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(CatalogueServer).ListScenarioDescriptors(ctx, req.(*ListScenarioDescriptorsRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Catalogue_DescribeScenarioDescriptor_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(DescribeScenarioRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(CatalogueServer).DescribeScenarioDescriptor(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Catalogue_DescribeScenarioDescriptor_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(CatalogueServer).DescribeScenarioDescriptor(ctx, req.(*DescribeScenarioRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Catalogue_DescribeScenario_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(DescribeScenarioRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(CatalogueServer).DescribeScenario(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Catalogue_DescribeScenario_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(CatalogueServer).DescribeScenario(ctx, req.(*DescribeScenarioRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Catalogue_InstantiateScenario_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(InstantiateScenarioRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(CatalogueServer).InstantiateScenario(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Catalogue_InstantiateScenario_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(CatalogueServer).InstantiateScenario(ctx, req.(*InstantiateScenarioRequest))
	}
	return interceptor(ctx, in, info, handler)
}

// Catalogue_ServiceDesc is the grpc.ServiceDesc for Catalogue service.
// It's only intended for direct use with grpc.RegisterService,
// and not to be introspected or modified (even as a copy)
var Catalogue_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "kestrel.remote.v1.Catalogue",
	HandlerType: (*CatalogueServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "ListScenarios",
			Handler:    _Catalogue_ListScenarios_Handler,
		},
		{
			MethodName: "ListScenarioDescriptors",
			Handler:    _Catalogue_ListScenarioDescriptors_Handler,
		},
		{
			MethodName: "DescribeScenarioDescriptor",
			Handler:    _Catalogue_DescribeScenarioDescriptor_Handler,
		},
		{
			MethodName: "DescribeScenario",
			Handler:    _Catalogue_DescribeScenario_Handler,
		},
		{
			MethodName: "InstantiateScenario",
			Handler:    _Catalogue_InstantiateScenario_Handler,
		},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "kestrel/remote/v1/remote.proto",
}

const (
	Scenarios_ValidateScenario_FullMethodName     = "/kestrel.remote.v1.Scenarios/ValidateScenario"
	Scenarios_ComposeScenario_FullMethodName      = "/kestrel.remote.v1.Scenarios/ComposeScenario"
	Scenarios_ListManagedExecutors_FullMethodName = "/kestrel.remote.v1.Scenarios/ListManagedExecutors"
	Scenarios_PreflightRun_FullMethodName         = "/kestrel.remote.v1.Scenarios/PreflightRun"
	Scenarios_CreateManagedRun_FullMethodName     = "/kestrel.remote.v1.Scenarios/CreateManagedRun"
	Scenarios_CreateBoundRun_FullMethodName       = "/kestrel.remote.v1.Scenarios/CreateBoundRun"
	Scenarios_OpenBindingSession_FullMethodName   = "/kestrel.remote.v1.Scenarios/OpenBindingSession"
	Scenarios_CreateRun_FullMethodName            = "/kestrel.remote.v1.Scenarios/CreateRun"
	Scenarios_GetRun_FullMethodName               = "/kestrel.remote.v1.Scenarios/GetRun"
	Scenarios_SignalRun_FullMethodName            = "/kestrel.remote.v1.Scenarios/SignalRun"
	Scenarios_CancelRun_FullMethodName            = "/kestrel.remote.v1.Scenarios/CancelRun"
	Scenarios_StreamRunEvents_FullMethodName      = "/kestrel.remote.v1.Scenarios/StreamRunEvents"
	Scenarios_ExportRunReport_FullMethodName      = "/kestrel.remote.v1.Scenarios/ExportRunReport"
	Scenarios_ReadRunEvidence_FullMethodName      = "/kestrel.remote.v1.Scenarios/ReadRunEvidence"
)

// ScenariosClient is the client API for Scenarios service.
//
// For semantics around ctx use and closing/ending streaming RPCs, please refer to https://pkg.go.dev/google.golang.org/grpc/?tab=doc#ClientConn.NewStream.
//
// The remote scenario-run surface: a portable, closed, versioned scenario definition, and a run as a resource of its own
// (ADR-0017, "Decisions for review (D9 scenario runs)"). Feature `scenario.v1`. A run is owned by the principal, whose
// credential authorises every call of this service; runs are retained in memory up to a cap and never durable.
type ScenariosClient interface {
	// A read with no effect: decodes and checks the DEFINITION exactly as CreateRun would (it takes no backend and no target and
	// provisions nothing), starts nothing and records nothing. Whether a backend can run it is what CreateRun answers.
	// An invalid definition is INVALID_ARGUMENT, a schema version this host does not know is UNSUPPORTED. A definition larger than
	// Limits.max_definition_bytes is RESOURCE_EXHAUSTED, refused whole. The request must list in `required_features` every
	// extension the definition needs, which the response names in `required_feature_ids`; one that is not listed is refused
	// UNSUPPORTED naming it, so list them from a first answer or from the catalogue entry. The same check applies to CreateRun.
	ValidateScenario(ctx context.Context, in *ValidateScenarioRequest, opts ...grpc.CallOption) (*ValidateScenarioResponse, error)
	// Feature scenario.additive-composition.v1. Pure composition and validation of a new authored definition: an additive extension
	// (neutral insertions under declared slots) or, with scenario.derivation.v1, a derived definition with recorded lineage.
	ComposeScenario(ctx context.Context, in *ComposeScenarioRequest, opts ...grpc.CallOption) (*ComposeScenarioResponse, error)
	// PROPOSED, feature scenario.managed-execution.v1. Registration is local to the host; these are consumer operations only.
	ListManagedExecutors(ctx context.Context, in *ListManagedExecutorsRequest, opts ...grpc.CallOption) (*ListManagedExecutorsResponse, error)
	// Read-only structured preflight (feature scenario.preflight.v1; #525, S4), replacing ValidateManagedRun: what can be said about a run
	// BEFORE it is created, per part (DEFINITION, BINDING, EXECUTOR, TARGET), each ESTABLISHED, REFUSED or UNDETERMINABLE. It starts nothing,
	// records nothing and opens no cluster. It is never a token, never proof that the run will pass and never qualification:
	// ESTABLISHED means only that no refusal is known at the depth checked, and CreateRun / CreateManagedRun repeat every check and trust
	// nothing a preflight said. The binding is one of the lanes (`none`, `managed_executor`, `external`); because this call has no effect,
	// it is safe for it to carry a lane `oneof` (an old host answers UNIMPLEMENTED, never a different lane's answer).
	//
	// The depth is chosen by the request: with a `target` the host asks the ACTUAL backend registry and the backend's own static
	// answer (DEPTH_TARGET: is the backend registered, does it accept the options, can it present the Kafka release the definition
	// needs, does it support every capability, fault and state read the definition requires; this may start the backend's sidecar
	// but never opens a cluster), without one only the definition, binding and executor are judged (DEPTH_STRUCTURAL, no I/O). The
	// same question is asked by the Java Kestrel.ScenarioAccess.preflight, which this call and it answer identically.
	// A definition that cannot be decoded is INVALID_ARGUMENT as ValidateScenario answers it, an unknown executor is NOT_FOUND, an
	// unlisted extension is UNSUPPORTED; a well-formed request the host would end as Invalid, Unsupported or Inapplicable is a normal
	// response with status REFUSED.
	PreflightRun(ctx context.Context, in *PreflightRunRequest, opts ...grpc.CallOption) (*PreflightRunResponse, error)
	// Separate RPC deliberately: an old host must not ignore a new managed binding and start a different execution mode.
	CreateManagedRun(ctx context.Context, in *CreateManagedRunRequest, opts ...grpc.CallOption) (*Operation, error)
	// The third creation RPC, one per lane (#525, S7b; feature scenario.binding-session.v1): the run is executed by the CONSUMER's own implementation,
	// which KESTREL invokes operation by operation over OpenBindingSession, so the host engine owns the sequence, the synchronization, the faults and the
	// verdict and the consumer owns only the operations it registered in `binding`. A separate RPC for the reason CreateManagedRun is: an old host must
	// never read a new lane as another, so it answers UNIMPLEMENTED. The run-creation key space is the one CreateRun and CreateManagedRun share (a key used
	// on another lane is KEY_REUSED_WITH_DIFFERENT_REQUEST). The run is admitted AWAITING_BINDING and provisions nothing until the session attaches; a binding
	// that does not attach within the host's attach bound ends INFRASTRUCTURE_ERROR. A definition with no typed actor plan (legacy phase recipes, untyped
	// external) or a plan the declaration cannot perform is a terminal UNSUPPORTED run at PREFLIGHT with nothing provisioned; a declaration that contradicts
	// the definition (intervention choices that are not the definition's checkpoints) is INVALID_ARGUMENT before any record.
	CreateBoundRun(ctx context.Context, in *CreateBoundRunRequest, opts ...grpc.CallOption) (*Operation, error)
	// The one stream by which the host invokes the operations a bound run's consumer registered (feature scenario.binding-session.v1). The consumer opens it, sends
	// Attach first, and then serves what the host sends; see BindingClientMessage for the whole protocol. It carries no verdict: the outcome is Run.outcome.
	OpenBindingSession(ctx context.Context, opts ...grpc.CallOption) (grpc.BidiStreamingClient[BindingClientMessage, BindingHostMessage], error)
	// A mutation: principal-scoped key, retained record, result create_run. Validates fully before anything exists.
	//
	// The operation SUCCEEDS as soon as the run exists and stays SUCCEEDED whatever the run later ends as: a run that ends FAILED,
	// UNSUPPORTED or CANCELLED is the run's own outcome, read with GetRun, never a failed creation (row C131). In particular a
	// backend that cannot honour the definition is found when the run starts, so it is a terminal UNSUPPORTED run, not a refusal.
	// Refused before any run or record exists: a blank key, a definition that cannot mean one thing, a missing or invalid `target`
	// (INVALID_ARGUMENT), a schema version the host does not know or an extension the definition needs and `required_features`
	// does not list (UNSUPPORTED), a definition over Limits.max_definition_bytes (RESOURCE_EXHAUSTED).
	// Retry with the identical key and an equal request: the recorded operation and the same run_id come back and at most one run
	// starts. The request identity is the definition, the execution target and `evidence_policy` together, compared semantically
	// (map order and the default endpoint and security settings make no difference), not by bytes; a different definition, target
	// or policy under the key is KEY_REUSED_WITH_DIFFERENT_REQUEST and starts nothing. After a lost response, retry the same key or
	// read Operations.Get with `run_creation_scope`. Runs are never evicted: Limits.max_runs_per_principal is a lifetime cap, so a
	// new key at it is RESOURCE_EXHAUSTED (not retryable) while recorded keys are still answered; Limits.max_concurrent_runs bounds
	// the runs that are not yet TERMINAL, and a new key over it is RESOURCE_EXHAUSTED and retryable once one ends (nothing is queued).
	CreateRun(ctx context.Context, in *CreateRunRequest, opts ...grpc.CallOption) (*Operation, error)
	// A read: the run as it stands. It has no effect and is safe to repeat; the fields of a TERMINAL run never change afterwards. A
	// run id the principal does not own and one that does not exist are both NOT_FOUND. A run is never evicted while the host runs,
	// so NOT_FOUND for an id this host issued does not mean the run expired; after a host restart no run of the earlier instance
	// exists.
	GetRun(ctx context.Context, in *GetRunRequest, opts ...grpc.CallOption) (*Run, error)
	// A claim of the external workload about its own traffic (feature scenario.signals.v1; #525, S4), replacing SignalWorkload: never evidence
	// of backend state. The signal is a discriminated `oneof`: EXACTLY ONE variant is set, and a request with none is INVALID_ARGUMENT,
	// never "the workload has finished" (the old flat request read an empty one that way, and an old host would have done so for a new
	// client). It is a new RPC name for that reason: an old host answers UNIMPLEMENTED and can never misread it.
	// A signal has no idempotency key; it is idempotent by state, and the response says whether this call changed the run (ADMITTED)
	// or the run already stood as the signal says (REPLAYED), so a client that lost a response replays it and learns which. The
	// variants and their legal combinations are on SignalRunRequest. A signal for a managed run or a run with no external workload is
	// INVALID_ARGUMENT, a TERMINAL run is returned unchanged, and signals are refused once cancellation has been admitted.
	SignalRun(ctx context.Context, in *SignalRunRequest, opts ...grpc.CallOption) (*SignalRunResponse, error)
	// Cancels a run that is not terminal; idempotent by state. A run that is already terminal is returned unchanged with its
	// recorded outcome (cancelling never rewrites a result).
	// The call waits up to 15 seconds for the run to end and returns the Run as it stands: if it is not yet TERMINAL, the cancellation
	// has been admitted and continues, so read the run again with GetRun; a client deadline shorter than that only bounds the
	// client's wait. A run cancelled before it started ends CANCELLED at once. Once cancellation is admitted, a run whose PASSED or
	// FAILED verdict has not yet been published ends CANCELLED, with the assertions it had decided as diagnostic_assertions and not
	// as a verdict; an INFRASTRUCTURE_ERROR or other non-verdict outcome is unchanged.
	CancelRun(ctx context.Context, in *CancelRunRequest, opts ...grpc.CallOption) (*Run, error)
	// The run's own events (D9-09, D9-10; feature `scenario.events.v1`), from a cursor, live until the run is
	// TERMINAL. Each event has a sequence (1, 2, 3, ... gap free per run); the last event of a stream that ends normally is the
	// terminal one. A reader that reconnects with `after_sequence` gets exactly the events after it, replayed from a bounded
	// retained window; an `after_sequence` older than the window is OBSERVATION_LOST (never a silent skip), one beyond the last
	// event is INVALID_ARGUMENT. A stream that ends any other way ended without telling the reader how the run did: never a result.
	//
	// Stream termination. The only normal end is the `terminal` event, which is the last, followed by the call completing: it carries
	// the immutable outcome, and nothing follows it. The host ends the stream, not the client. A stream opened from the
	// first event or from any cursor replays the retained events, then follows the run live. A cursor at the terminal event streams
	// nothing and completes, and a terminal run can be streamed again for as long as the host runs. Every other end is a failure
	// with no result: a gRPC status carrying an ErrorDetail (NOT_FOUND for an unknown run and RESOURCE_EXHAUSTED, retryable, when
	// the run already has Limits.max_streams_per_run streams open, both before any event; OBSERVATION_LOST if a slow reader falls
	// behind the retained window while streaming), a transport failure (the host is gone), or the client's own cancellation. After
	// such an end resume with the last sequence processed as `after_sequence`, or read the outcome with GetRun, which is
	// authoritative. A slow reader is flow controlled, never buffered without bound. Cancelling the stream does not affect the run
	// (CancelRun does).
	// This stream is the one primitive for waiting on a run (feature `scenario.run-sync.v1` for the bodies `endpoints_published`,
	// `completion_accepted` and `intervention_recorded`): a consumer reads from the first event until the body it waits for or the terminal
	// one, which also ends a wait that can no longer succeed, and never polls GetRun. There is no separate wait RPC.
	StreamRunEvents(ctx context.Context, in *StreamRunEventsRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[RunEvent], error)
	// A read of a TERMINAL run's REPORT as one deterministic document (D7-18, #205; feature `scenario.report.v1`; before
	// #205 `ExportRunEvidence`, feature `scenario.export.v1`, schema `kestrel.evidence.v1`). A report is a SUMMARY of how the run
	// went: the terminal outcome, the verdict assertions and, separately, the diagnostic ones, what became of each step, the variant
	// that was selected, the definition provenance (what was run) and the execution provenance (where; public, never a secret), and
	// whether the evidence the run judged was complete, where it came from and a count and kind of its witnesses. It is NOT the
	// evidence: no event bodies and no witness values, so a witness summary says a witness was taken and what it guaranteed, never
	// what it held, and a consumer must never treat it as an authoritative value. The report is a bounded summary and not raw
	// evidence: a remote run owns its session internally, exposes no session, and releases it when it ends, so FinishSession and
	// State.ReadState do not reach a run's evidence. Durable storage is not implemented; opt-in typed terminal evidence is read separately. The same run
	// reports the same bytes every time (built once when the run ends, bounded by construction). A run that is not terminal is BUSY
	// (retryable) and reports nothing; an unknown run is NOT_FOUND.
	ExportRunReport(ctx context.Context, in *ExportRunReportRequest, opts ...grpc.CallOption) (*RunReportExport, error)
	// Read-only, terminal, principal-owned, opt-in evidence. No session access.
	// Feature `scenario.evidence.v1` (docs/design/terminal-run-evidence.md). Only a run created with
	// evidence_policy RETAIN_TERMINAL has typed evidence; for any other run the call succeeds with status NOT_REQUESTED and no items.
	// A run that is not TERMINAL is BUSY (retryable), an unknown run is NOT_FOUND, and the call never reexecutes anything or rereads
	// a closed session. The snapshot is frozen when the run ends: replaying a cursor returns the same items. Read the pages in
	// order, starting with an empty `snapshot_id` and `after_item` 0, then echoing each page's `snapshot_id` and `next_after_item`,
	// until a page has `end` set. A cursor from another snapshot, an index out of range, or a nonzero index with no snapshot id is
	// INVALID_ARGUMENT. Check the status, the page identity and the terminal outcome of every page; evidence is never partial, an
	// item or total that does not fit is LIMIT_EXCEEDED. If the terminal metadata alone exceeds a page the read is
	// RESOURCE_EXHAUSTED, and GetRun and ExportRunReport remain available. Evidence may hold application record bytes.
	ReadRunEvidence(ctx context.Context, in *ReadRunEvidenceRequest, opts ...grpc.CallOption) (*RunEvidencePage, error)
}

type scenariosClient struct {
	cc grpc.ClientConnInterface
}

func NewScenariosClient(cc grpc.ClientConnInterface) ScenariosClient {
	return &scenariosClient{cc}
}

func (c *scenariosClient) ValidateScenario(ctx context.Context, in *ValidateScenarioRequest, opts ...grpc.CallOption) (*ValidateScenarioResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ValidateScenarioResponse)
	err := c.cc.Invoke(ctx, Scenarios_ValidateScenario_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *scenariosClient) ComposeScenario(ctx context.Context, in *ComposeScenarioRequest, opts ...grpc.CallOption) (*ComposeScenarioResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ComposeScenarioResponse)
	err := c.cc.Invoke(ctx, Scenarios_ComposeScenario_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *scenariosClient) ListManagedExecutors(ctx context.Context, in *ListManagedExecutorsRequest, opts ...grpc.CallOption) (*ListManagedExecutorsResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(ListManagedExecutorsResponse)
	err := c.cc.Invoke(ctx, Scenarios_ListManagedExecutors_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *scenariosClient) PreflightRun(ctx context.Context, in *PreflightRunRequest, opts ...grpc.CallOption) (*PreflightRunResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(PreflightRunResponse)
	err := c.cc.Invoke(ctx, Scenarios_PreflightRun_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *scenariosClient) CreateManagedRun(ctx context.Context, in *CreateManagedRunRequest, opts ...grpc.CallOption) (*Operation, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(Operation)
	err := c.cc.Invoke(ctx, Scenarios_CreateManagedRun_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *scenariosClient) CreateBoundRun(ctx context.Context, in *CreateBoundRunRequest, opts ...grpc.CallOption) (*Operation, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(Operation)
	err := c.cc.Invoke(ctx, Scenarios_CreateBoundRun_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *scenariosClient) OpenBindingSession(ctx context.Context, opts ...grpc.CallOption) (grpc.BidiStreamingClient[BindingClientMessage, BindingHostMessage], error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	stream, err := c.cc.NewStream(ctx, &Scenarios_ServiceDesc.Streams[0], Scenarios_OpenBindingSession_FullMethodName, cOpts...)
	if err != nil {
		return nil, err
	}
	x := &grpc.GenericClientStream[BindingClientMessage, BindingHostMessage]{ClientStream: stream}
	return x, nil
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Scenarios_OpenBindingSessionClient = grpc.BidiStreamingClient[BindingClientMessage, BindingHostMessage]

func (c *scenariosClient) CreateRun(ctx context.Context, in *CreateRunRequest, opts ...grpc.CallOption) (*Operation, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(Operation)
	err := c.cc.Invoke(ctx, Scenarios_CreateRun_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *scenariosClient) GetRun(ctx context.Context, in *GetRunRequest, opts ...grpc.CallOption) (*Run, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(Run)
	err := c.cc.Invoke(ctx, Scenarios_GetRun_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *scenariosClient) SignalRun(ctx context.Context, in *SignalRunRequest, opts ...grpc.CallOption) (*SignalRunResponse, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(SignalRunResponse)
	err := c.cc.Invoke(ctx, Scenarios_SignalRun_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *scenariosClient) CancelRun(ctx context.Context, in *CancelRunRequest, opts ...grpc.CallOption) (*Run, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(Run)
	err := c.cc.Invoke(ctx, Scenarios_CancelRun_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *scenariosClient) StreamRunEvents(ctx context.Context, in *StreamRunEventsRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[RunEvent], error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	stream, err := c.cc.NewStream(ctx, &Scenarios_ServiceDesc.Streams[1], Scenarios_StreamRunEvents_FullMethodName, cOpts...)
	if err != nil {
		return nil, err
	}
	x := &grpc.GenericClientStream[StreamRunEventsRequest, RunEvent]{ClientStream: stream}
	if err := x.ClientStream.SendMsg(in); err != nil {
		return nil, err
	}
	if err := x.ClientStream.CloseSend(); err != nil {
		return nil, err
	}
	return x, nil
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Scenarios_StreamRunEventsClient = grpc.ServerStreamingClient[RunEvent]

func (c *scenariosClient) ExportRunReport(ctx context.Context, in *ExportRunReportRequest, opts ...grpc.CallOption) (*RunReportExport, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(RunReportExport)
	err := c.cc.Invoke(ctx, Scenarios_ExportRunReport_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *scenariosClient) ReadRunEvidence(ctx context.Context, in *ReadRunEvidenceRequest, opts ...grpc.CallOption) (*RunEvidencePage, error) {
	cOpts := append([]grpc.CallOption{grpc.StaticMethod()}, opts...)
	out := new(RunEvidencePage)
	err := c.cc.Invoke(ctx, Scenarios_ReadRunEvidence_FullMethodName, in, out, cOpts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ScenariosServer is the server API for Scenarios service.
// All implementations must embed UnimplementedScenariosServer
// for forward compatibility.
//
// The remote scenario-run surface: a portable, closed, versioned scenario definition, and a run as a resource of its own
// (ADR-0017, "Decisions for review (D9 scenario runs)"). Feature `scenario.v1`. A run is owned by the principal, whose
// credential authorises every call of this service; runs are retained in memory up to a cap and never durable.
type ScenariosServer interface {
	// A read with no effect: decodes and checks the DEFINITION exactly as CreateRun would (it takes no backend and no target and
	// provisions nothing), starts nothing and records nothing. Whether a backend can run it is what CreateRun answers.
	// An invalid definition is INVALID_ARGUMENT, a schema version this host does not know is UNSUPPORTED. A definition larger than
	// Limits.max_definition_bytes is RESOURCE_EXHAUSTED, refused whole. The request must list in `required_features` every
	// extension the definition needs, which the response names in `required_feature_ids`; one that is not listed is refused
	// UNSUPPORTED naming it, so list them from a first answer or from the catalogue entry. The same check applies to CreateRun.
	ValidateScenario(context.Context, *ValidateScenarioRequest) (*ValidateScenarioResponse, error)
	// Feature scenario.additive-composition.v1. Pure composition and validation of a new authored definition: an additive extension
	// (neutral insertions under declared slots) or, with scenario.derivation.v1, a derived definition with recorded lineage.
	ComposeScenario(context.Context, *ComposeScenarioRequest) (*ComposeScenarioResponse, error)
	// PROPOSED, feature scenario.managed-execution.v1. Registration is local to the host; these are consumer operations only.
	ListManagedExecutors(context.Context, *ListManagedExecutorsRequest) (*ListManagedExecutorsResponse, error)
	// Read-only structured preflight (feature scenario.preflight.v1; #525, S4), replacing ValidateManagedRun: what can be said about a run
	// BEFORE it is created, per part (DEFINITION, BINDING, EXECUTOR, TARGET), each ESTABLISHED, REFUSED or UNDETERMINABLE. It starts nothing,
	// records nothing and opens no cluster. It is never a token, never proof that the run will pass and never qualification:
	// ESTABLISHED means only that no refusal is known at the depth checked, and CreateRun / CreateManagedRun repeat every check and trust
	// nothing a preflight said. The binding is one of the lanes (`none`, `managed_executor`, `external`); because this call has no effect,
	// it is safe for it to carry a lane `oneof` (an old host answers UNIMPLEMENTED, never a different lane's answer).
	//
	// The depth is chosen by the request: with a `target` the host asks the ACTUAL backend registry and the backend's own static
	// answer (DEPTH_TARGET: is the backend registered, does it accept the options, can it present the Kafka release the definition
	// needs, does it support every capability, fault and state read the definition requires; this may start the backend's sidecar
	// but never opens a cluster), without one only the definition, binding and executor are judged (DEPTH_STRUCTURAL, no I/O). The
	// same question is asked by the Java Kestrel.ScenarioAccess.preflight, which this call and it answer identically.
	// A definition that cannot be decoded is INVALID_ARGUMENT as ValidateScenario answers it, an unknown executor is NOT_FOUND, an
	// unlisted extension is UNSUPPORTED; a well-formed request the host would end as Invalid, Unsupported or Inapplicable is a normal
	// response with status REFUSED.
	PreflightRun(context.Context, *PreflightRunRequest) (*PreflightRunResponse, error)
	// Separate RPC deliberately: an old host must not ignore a new managed binding and start a different execution mode.
	CreateManagedRun(context.Context, *CreateManagedRunRequest) (*Operation, error)
	// The third creation RPC, one per lane (#525, S7b; feature scenario.binding-session.v1): the run is executed by the CONSUMER's own implementation,
	// which KESTREL invokes operation by operation over OpenBindingSession, so the host engine owns the sequence, the synchronization, the faults and the
	// verdict and the consumer owns only the operations it registered in `binding`. A separate RPC for the reason CreateManagedRun is: an old host must
	// never read a new lane as another, so it answers UNIMPLEMENTED. The run-creation key space is the one CreateRun and CreateManagedRun share (a key used
	// on another lane is KEY_REUSED_WITH_DIFFERENT_REQUEST). The run is admitted AWAITING_BINDING and provisions nothing until the session attaches; a binding
	// that does not attach within the host's attach bound ends INFRASTRUCTURE_ERROR. A definition with no typed actor plan (legacy phase recipes, untyped
	// external) or a plan the declaration cannot perform is a terminal UNSUPPORTED run at PREFLIGHT with nothing provisioned; a declaration that contradicts
	// the definition (intervention choices that are not the definition's checkpoints) is INVALID_ARGUMENT before any record.
	CreateBoundRun(context.Context, *CreateBoundRunRequest) (*Operation, error)
	// The one stream by which the host invokes the operations a bound run's consumer registered (feature scenario.binding-session.v1). The consumer opens it, sends
	// Attach first, and then serves what the host sends; see BindingClientMessage for the whole protocol. It carries no verdict: the outcome is Run.outcome.
	OpenBindingSession(grpc.BidiStreamingServer[BindingClientMessage, BindingHostMessage]) error
	// A mutation: principal-scoped key, retained record, result create_run. Validates fully before anything exists.
	//
	// The operation SUCCEEDS as soon as the run exists and stays SUCCEEDED whatever the run later ends as: a run that ends FAILED,
	// UNSUPPORTED or CANCELLED is the run's own outcome, read with GetRun, never a failed creation (row C131). In particular a
	// backend that cannot honour the definition is found when the run starts, so it is a terminal UNSUPPORTED run, not a refusal.
	// Refused before any run or record exists: a blank key, a definition that cannot mean one thing, a missing or invalid `target`
	// (INVALID_ARGUMENT), a schema version the host does not know or an extension the definition needs and `required_features`
	// does not list (UNSUPPORTED), a definition over Limits.max_definition_bytes (RESOURCE_EXHAUSTED).
	// Retry with the identical key and an equal request: the recorded operation and the same run_id come back and at most one run
	// starts. The request identity is the definition, the execution target and `evidence_policy` together, compared semantically
	// (map order and the default endpoint and security settings make no difference), not by bytes; a different definition, target
	// or policy under the key is KEY_REUSED_WITH_DIFFERENT_REQUEST and starts nothing. After a lost response, retry the same key or
	// read Operations.Get with `run_creation_scope`. Runs are never evicted: Limits.max_runs_per_principal is a lifetime cap, so a
	// new key at it is RESOURCE_EXHAUSTED (not retryable) while recorded keys are still answered; Limits.max_concurrent_runs bounds
	// the runs that are not yet TERMINAL, and a new key over it is RESOURCE_EXHAUSTED and retryable once one ends (nothing is queued).
	CreateRun(context.Context, *CreateRunRequest) (*Operation, error)
	// A read: the run as it stands. It has no effect and is safe to repeat; the fields of a TERMINAL run never change afterwards. A
	// run id the principal does not own and one that does not exist are both NOT_FOUND. A run is never evicted while the host runs,
	// so NOT_FOUND for an id this host issued does not mean the run expired; after a host restart no run of the earlier instance
	// exists.
	GetRun(context.Context, *GetRunRequest) (*Run, error)
	// A claim of the external workload about its own traffic (feature scenario.signals.v1; #525, S4), replacing SignalWorkload: never evidence
	// of backend state. The signal is a discriminated `oneof`: EXACTLY ONE variant is set, and a request with none is INVALID_ARGUMENT,
	// never "the workload has finished" (the old flat request read an empty one that way, and an old host would have done so for a new
	// client). It is a new RPC name for that reason: an old host answers UNIMPLEMENTED and can never misread it.
	// A signal has no idempotency key; it is idempotent by state, and the response says whether this call changed the run (ADMITTED)
	// or the run already stood as the signal says (REPLAYED), so a client that lost a response replays it and learns which. The
	// variants and their legal combinations are on SignalRunRequest. A signal for a managed run or a run with no external workload is
	// INVALID_ARGUMENT, a TERMINAL run is returned unchanged, and signals are refused once cancellation has been admitted.
	SignalRun(context.Context, *SignalRunRequest) (*SignalRunResponse, error)
	// Cancels a run that is not terminal; idempotent by state. A run that is already terminal is returned unchanged with its
	// recorded outcome (cancelling never rewrites a result).
	// The call waits up to 15 seconds for the run to end and returns the Run as it stands: if it is not yet TERMINAL, the cancellation
	// has been admitted and continues, so read the run again with GetRun; a client deadline shorter than that only bounds the
	// client's wait. A run cancelled before it started ends CANCELLED at once. Once cancellation is admitted, a run whose PASSED or
	// FAILED verdict has not yet been published ends CANCELLED, with the assertions it had decided as diagnostic_assertions and not
	// as a verdict; an INFRASTRUCTURE_ERROR or other non-verdict outcome is unchanged.
	CancelRun(context.Context, *CancelRunRequest) (*Run, error)
	// The run's own events (D9-09, D9-10; feature `scenario.events.v1`), from a cursor, live until the run is
	// TERMINAL. Each event has a sequence (1, 2, 3, ... gap free per run); the last event of a stream that ends normally is the
	// terminal one. A reader that reconnects with `after_sequence` gets exactly the events after it, replayed from a bounded
	// retained window; an `after_sequence` older than the window is OBSERVATION_LOST (never a silent skip), one beyond the last
	// event is INVALID_ARGUMENT. A stream that ends any other way ended without telling the reader how the run did: never a result.
	//
	// Stream termination. The only normal end is the `terminal` event, which is the last, followed by the call completing: it carries
	// the immutable outcome, and nothing follows it. The host ends the stream, not the client. A stream opened from the
	// first event or from any cursor replays the retained events, then follows the run live. A cursor at the terminal event streams
	// nothing and completes, and a terminal run can be streamed again for as long as the host runs. Every other end is a failure
	// with no result: a gRPC status carrying an ErrorDetail (NOT_FOUND for an unknown run and RESOURCE_EXHAUSTED, retryable, when
	// the run already has Limits.max_streams_per_run streams open, both before any event; OBSERVATION_LOST if a slow reader falls
	// behind the retained window while streaming), a transport failure (the host is gone), or the client's own cancellation. After
	// such an end resume with the last sequence processed as `after_sequence`, or read the outcome with GetRun, which is
	// authoritative. A slow reader is flow controlled, never buffered without bound. Cancelling the stream does not affect the run
	// (CancelRun does).
	// This stream is the one primitive for waiting on a run (feature `scenario.run-sync.v1` for the bodies `endpoints_published`,
	// `completion_accepted` and `intervention_recorded`): a consumer reads from the first event until the body it waits for or the terminal
	// one, which also ends a wait that can no longer succeed, and never polls GetRun. There is no separate wait RPC.
	StreamRunEvents(*StreamRunEventsRequest, grpc.ServerStreamingServer[RunEvent]) error
	// A read of a TERMINAL run's REPORT as one deterministic document (D7-18, #205; feature `scenario.report.v1`; before
	// #205 `ExportRunEvidence`, feature `scenario.export.v1`, schema `kestrel.evidence.v1`). A report is a SUMMARY of how the run
	// went: the terminal outcome, the verdict assertions and, separately, the diagnostic ones, what became of each step, the variant
	// that was selected, the definition provenance (what was run) and the execution provenance (where; public, never a secret), and
	// whether the evidence the run judged was complete, where it came from and a count and kind of its witnesses. It is NOT the
	// evidence: no event bodies and no witness values, so a witness summary says a witness was taken and what it guaranteed, never
	// what it held, and a consumer must never treat it as an authoritative value. The report is a bounded summary and not raw
	// evidence: a remote run owns its session internally, exposes no session, and releases it when it ends, so FinishSession and
	// State.ReadState do not reach a run's evidence. Durable storage is not implemented; opt-in typed terminal evidence is read separately. The same run
	// reports the same bytes every time (built once when the run ends, bounded by construction). A run that is not terminal is BUSY
	// (retryable) and reports nothing; an unknown run is NOT_FOUND.
	ExportRunReport(context.Context, *ExportRunReportRequest) (*RunReportExport, error)
	// Read-only, terminal, principal-owned, opt-in evidence. No session access.
	// Feature `scenario.evidence.v1` (docs/design/terminal-run-evidence.md). Only a run created with
	// evidence_policy RETAIN_TERMINAL has typed evidence; for any other run the call succeeds with status NOT_REQUESTED and no items.
	// A run that is not TERMINAL is BUSY (retryable), an unknown run is NOT_FOUND, and the call never reexecutes anything or rereads
	// a closed session. The snapshot is frozen when the run ends: replaying a cursor returns the same items. Read the pages in
	// order, starting with an empty `snapshot_id` and `after_item` 0, then echoing each page's `snapshot_id` and `next_after_item`,
	// until a page has `end` set. A cursor from another snapshot, an index out of range, or a nonzero index with no snapshot id is
	// INVALID_ARGUMENT. Check the status, the page identity and the terminal outcome of every page; evidence is never partial, an
	// item or total that does not fit is LIMIT_EXCEEDED. If the terminal metadata alone exceeds a page the read is
	// RESOURCE_EXHAUSTED, and GetRun and ExportRunReport remain available. Evidence may hold application record bytes.
	ReadRunEvidence(context.Context, *ReadRunEvidenceRequest) (*RunEvidencePage, error)
	mustEmbedUnimplementedScenariosServer()
}

// UnimplementedScenariosServer must be embedded to have
// forward compatible implementations.
//
// NOTE: this should be embedded by value instead of pointer to avoid a nil
// pointer dereference when methods are called.
type UnimplementedScenariosServer struct{}

func (UnimplementedScenariosServer) ValidateScenario(context.Context, *ValidateScenarioRequest) (*ValidateScenarioResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method ValidateScenario not implemented")
}
func (UnimplementedScenariosServer) ComposeScenario(context.Context, *ComposeScenarioRequest) (*ComposeScenarioResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method ComposeScenario not implemented")
}
func (UnimplementedScenariosServer) ListManagedExecutors(context.Context, *ListManagedExecutorsRequest) (*ListManagedExecutorsResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method ListManagedExecutors not implemented")
}
func (UnimplementedScenariosServer) PreflightRun(context.Context, *PreflightRunRequest) (*PreflightRunResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method PreflightRun not implemented")
}
func (UnimplementedScenariosServer) CreateManagedRun(context.Context, *CreateManagedRunRequest) (*Operation, error) {
	return nil, status.Errorf(codes.Unimplemented, "method CreateManagedRun not implemented")
}
func (UnimplementedScenariosServer) CreateBoundRun(context.Context, *CreateBoundRunRequest) (*Operation, error) {
	return nil, status.Errorf(codes.Unimplemented, "method CreateBoundRun not implemented")
}
func (UnimplementedScenariosServer) OpenBindingSession(grpc.BidiStreamingServer[BindingClientMessage, BindingHostMessage]) error {
	return status.Errorf(codes.Unimplemented, "method OpenBindingSession not implemented")
}
func (UnimplementedScenariosServer) CreateRun(context.Context, *CreateRunRequest) (*Operation, error) {
	return nil, status.Errorf(codes.Unimplemented, "method CreateRun not implemented")
}
func (UnimplementedScenariosServer) GetRun(context.Context, *GetRunRequest) (*Run, error) {
	return nil, status.Errorf(codes.Unimplemented, "method GetRun not implemented")
}
func (UnimplementedScenariosServer) SignalRun(context.Context, *SignalRunRequest) (*SignalRunResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method SignalRun not implemented")
}
func (UnimplementedScenariosServer) CancelRun(context.Context, *CancelRunRequest) (*Run, error) {
	return nil, status.Errorf(codes.Unimplemented, "method CancelRun not implemented")
}
func (UnimplementedScenariosServer) StreamRunEvents(*StreamRunEventsRequest, grpc.ServerStreamingServer[RunEvent]) error {
	return status.Errorf(codes.Unimplemented, "method StreamRunEvents not implemented")
}
func (UnimplementedScenariosServer) ExportRunReport(context.Context, *ExportRunReportRequest) (*RunReportExport, error) {
	return nil, status.Errorf(codes.Unimplemented, "method ExportRunReport not implemented")
}
func (UnimplementedScenariosServer) ReadRunEvidence(context.Context, *ReadRunEvidenceRequest) (*RunEvidencePage, error) {
	return nil, status.Errorf(codes.Unimplemented, "method ReadRunEvidence not implemented")
}
func (UnimplementedScenariosServer) mustEmbedUnimplementedScenariosServer() {}
func (UnimplementedScenariosServer) testEmbeddedByValue()                   {}

// UnsafeScenariosServer may be embedded to opt out of forward compatibility for this service.
// Use of this interface is not recommended, as added methods to ScenariosServer will
// result in compilation errors.
type UnsafeScenariosServer interface {
	mustEmbedUnimplementedScenariosServer()
}

func RegisterScenariosServer(s grpc.ServiceRegistrar, srv ScenariosServer) {
	// If the following call pancis, it indicates UnimplementedScenariosServer was
	// embedded by pointer and is nil.  This will cause panics if an
	// unimplemented method is ever invoked, so we test this at initialization
	// time to prevent it from happening at runtime later due to I/O.
	if t, ok := srv.(interface{ testEmbeddedByValue() }); ok {
		t.testEmbeddedByValue()
	}
	s.RegisterService(&Scenarios_ServiceDesc, srv)
}

func _Scenarios_ValidateScenario_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ValidateScenarioRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ScenariosServer).ValidateScenario(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Scenarios_ValidateScenario_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ScenariosServer).ValidateScenario(ctx, req.(*ValidateScenarioRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Scenarios_ComposeScenario_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ComposeScenarioRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ScenariosServer).ComposeScenario(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Scenarios_ComposeScenario_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ScenariosServer).ComposeScenario(ctx, req.(*ComposeScenarioRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Scenarios_ListManagedExecutors_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ListManagedExecutorsRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ScenariosServer).ListManagedExecutors(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Scenarios_ListManagedExecutors_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ScenariosServer).ListManagedExecutors(ctx, req.(*ListManagedExecutorsRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Scenarios_PreflightRun_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(PreflightRunRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ScenariosServer).PreflightRun(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Scenarios_PreflightRun_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ScenariosServer).PreflightRun(ctx, req.(*PreflightRunRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Scenarios_CreateManagedRun_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(CreateManagedRunRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ScenariosServer).CreateManagedRun(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Scenarios_CreateManagedRun_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ScenariosServer).CreateManagedRun(ctx, req.(*CreateManagedRunRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Scenarios_CreateBoundRun_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(CreateBoundRunRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ScenariosServer).CreateBoundRun(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Scenarios_CreateBoundRun_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ScenariosServer).CreateBoundRun(ctx, req.(*CreateBoundRunRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Scenarios_OpenBindingSession_Handler(srv interface{}, stream grpc.ServerStream) error {
	return srv.(ScenariosServer).OpenBindingSession(&grpc.GenericServerStream[BindingClientMessage, BindingHostMessage]{ServerStream: stream})
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Scenarios_OpenBindingSessionServer = grpc.BidiStreamingServer[BindingClientMessage, BindingHostMessage]

func _Scenarios_CreateRun_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(CreateRunRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ScenariosServer).CreateRun(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Scenarios_CreateRun_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ScenariosServer).CreateRun(ctx, req.(*CreateRunRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Scenarios_GetRun_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(GetRunRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ScenariosServer).GetRun(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Scenarios_GetRun_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ScenariosServer).GetRun(ctx, req.(*GetRunRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Scenarios_SignalRun_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(SignalRunRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ScenariosServer).SignalRun(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Scenarios_SignalRun_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ScenariosServer).SignalRun(ctx, req.(*SignalRunRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Scenarios_CancelRun_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(CancelRunRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ScenariosServer).CancelRun(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Scenarios_CancelRun_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ScenariosServer).CancelRun(ctx, req.(*CancelRunRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Scenarios_StreamRunEvents_Handler(srv interface{}, stream grpc.ServerStream) error {
	m := new(StreamRunEventsRequest)
	if err := stream.RecvMsg(m); err != nil {
		return err
	}
	return srv.(ScenariosServer).StreamRunEvents(m, &grpc.GenericServerStream[StreamRunEventsRequest, RunEvent]{ServerStream: stream})
}

// This type alias is provided for backwards compatibility with existing code that references the prior non-generic stream type by name.
type Scenarios_StreamRunEventsServer = grpc.ServerStreamingServer[RunEvent]

func _Scenarios_ExportRunReport_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ExportRunReportRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ScenariosServer).ExportRunReport(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Scenarios_ExportRunReport_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ScenariosServer).ExportRunReport(ctx, req.(*ExportRunReportRequest))
	}
	return interceptor(ctx, in, info, handler)
}

func _Scenarios_ReadRunEvidence_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ReadRunEvidenceRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ScenariosServer).ReadRunEvidence(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: Scenarios_ReadRunEvidence_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ScenariosServer).ReadRunEvidence(ctx, req.(*ReadRunEvidenceRequest))
	}
	return interceptor(ctx, in, info, handler)
}

// Scenarios_ServiceDesc is the grpc.ServiceDesc for Scenarios service.
// It's only intended for direct use with grpc.RegisterService,
// and not to be introspected or modified (even as a copy)
var Scenarios_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "kestrel.remote.v1.Scenarios",
	HandlerType: (*ScenariosServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "ValidateScenario",
			Handler:    _Scenarios_ValidateScenario_Handler,
		},
		{
			MethodName: "ComposeScenario",
			Handler:    _Scenarios_ComposeScenario_Handler,
		},
		{
			MethodName: "ListManagedExecutors",
			Handler:    _Scenarios_ListManagedExecutors_Handler,
		},
		{
			MethodName: "PreflightRun",
			Handler:    _Scenarios_PreflightRun_Handler,
		},
		{
			MethodName: "CreateManagedRun",
			Handler:    _Scenarios_CreateManagedRun_Handler,
		},
		{
			MethodName: "CreateBoundRun",
			Handler:    _Scenarios_CreateBoundRun_Handler,
		},
		{
			MethodName: "CreateRun",
			Handler:    _Scenarios_CreateRun_Handler,
		},
		{
			MethodName: "GetRun",
			Handler:    _Scenarios_GetRun_Handler,
		},
		{
			MethodName: "SignalRun",
			Handler:    _Scenarios_SignalRun_Handler,
		},
		{
			MethodName: "CancelRun",
			Handler:    _Scenarios_CancelRun_Handler,
		},
		{
			MethodName: "ExportRunReport",
			Handler:    _Scenarios_ExportRunReport_Handler,
		},
		{
			MethodName: "ReadRunEvidence",
			Handler:    _Scenarios_ReadRunEvidence_Handler,
		},
	},
	Streams: []grpc.StreamDesc{
		{
			StreamName:    "OpenBindingSession",
			Handler:       _Scenarios_OpenBindingSession_Handler,
			ServerStreams: true,
			ClientStreams: true,
		},
		{
			StreamName:    "StreamRunEvents",
			Handler:       _Scenarios_StreamRunEvents_Handler,
			ServerStreams: true,
		},
	},
	Metadata: "kestrel/remote/v1/remote.proto",
}
