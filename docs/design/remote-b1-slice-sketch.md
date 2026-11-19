# KESTREL remote API: a message sketch for the B1 slice

**Status:** Proposed draft (#54), **implemented as the B1 walking skeleton**: the schema is `kestrel-protocol/src/main/proto/kestrel/remote/v1/remote.proto` and deviates from this sketch only where it says so in ADR-0017, "Decisions for review (B1)" (the added `Await` and `FinishSession`, `host_instance_id` on every request, typed errors in `google.rpc.Status` details, two extra limits, cursors as the position of the next event, `bootstrap_servers`). This sketch is kept as the design record; the `.proto` is the schema. **Corrected after the G2 review of 2026-11-19**. The review accepted the foundation it must conform to (ADR-0016 and ADR-0017 sections 1 to 7, the tiered unknown rule, the additive error kinds) and found two omissions, both fixed below: the sketch left out the **session credential verifier** that ADR-0017 section 5 requires of session creation, and it stated required features only on `GetCapabilities`, so a request with a field an older host does not know could silently bypass the check. The G2 decision does **not** accept this sketch as the B1 schema; that review remains separate. An **annotated sketch** in proto-like notation, for design review only. It is **not** a `.proto` file, fixes no field number and is not a schema: numbers, names and packaging are decided when the schema is written. It covers only the minimal B1 slice: create and close a session, the observation event stream with a cursor, `Operation.Get` with an idempotency key, `GetCapabilities`, and the error detail with the kinds of the taxonomy. Attachments, permissions, holds, witnesses, topology resources and execution are **not** sketched (see [java-remote-mapping.md](java-remote-mapping.md) section 7).

**Reads with:** [ADR-0017](../adr/0017-remote-control-api.md) (the decisions this sketch must conform to), [remote-control-foundation.md](remote-control-foundation.md) (design record, acceptance contracts AC-01 to AC-26), [java-remote-mapping.md](java-remote-mapping.md) (the outcome and failure kinds and the tiered unknown rule used below), [ADR-0010](../adr/0010-control-protocol.md) (the backend wire this API does **not** reuse), [ADR-0016](../adr/0016-resource-model.md).

Conventions: the package is a new major-versioned namespace (`kestrel.remote.v1`), separate from `kestrel.control.v1`. Every enum has `UNSPECIFIED = 0`, which is never a valid value and never a pass. `// TIER n` marks the unknown-item tier of the mapping document, section 3. No backend wire message, sidecar detail or JUnit type appears.

```proto
syntax = "proto3";
package kestrel.remote.v1;

// ---- Host-level -----------------------------------------------------------

service Host {
  // Unary, informational. Authentication is the standard `authorization` metadata
  // (opaque bearer secret, ADR-0017 section 5); the call needs only that.
  rpc GetCapabilities(GetCapabilitiesRequest) returns (GetCapabilitiesResponse);
}

message GetCapabilitiesRequest {
  // Features the client REQUIRES. The host refuses (UNSUPPORTED, before any change)
  // any it does not implement; proto3 would otherwise drop unknown request fields
  // silently. (mapping doc, tier 3: decided at G2)
  repeated string required_features = 1;
}

message GetCapabilitiesResponse {
  string host_instance_id = 1;          // changes on every host start; a request naming an old one is HOST_RESTARTED
  uint32 protocol_minor = 2;            // the major is the package
  Limits limits = 3;                    // advertised, so clients adapt; values are provisional, never normative
  repeated string backends = 4;         // registered backend names, as BackendRegistry knows them
  repeated string supported_features = 5;
}

message Limits {
  uint32 max_operation_records_per_session = 1;  // refuse-not-evict cap; a new key at the cap is RESOURCE_EXHAUSTED
  uint32 max_sessions_created_per_principal = 2; // lifetime cap, stated as per host lifetime
  uint32 max_message_bytes = 3;
  uint32 max_events_per_batch = 4;
  uint32 max_subscriptions_per_session = 5;
}

// ---- Operations (every mutation) -------------------------------------------

// A mutation is (session, idempotency_key, request). The same key and an equal
// request returns the recorded operation and never executes twice; the same key with
// a different request is refused KEY_REUSED_WITH_DIFFERENT_REQUEST. Request equality is
// semantic (a canonical, versioned fingerprint the host computes), never serialised bytes.
message Operation {
  string idempotency_key = 1;
  OperationState state = 2;
  oneof result {                         // set only when state is SUCCEEDED
    CreateSessionResult create_session = 10;
    CloseSessionResult close_session = 11;
  }
  ErrorDetail error = 3;                 // set when state is FAILED, or UNRESOLVED (the cause)
}

enum OperationState {
  OPERATION_STATE_UNSPECIFIED = 0;       // never a success
  PENDING = 1;                           // admitted, effect not yet known
  SUCCEEDED = 2;                         // terminal
  FAILED = 3;                            // terminal: the effect is known not to have happened
  UNRESOLVED = 4;                        // the backend could not say whether it happened; never success
  // TIER 2: a client that meets a state number it does not know is UNRECOGNISED
  // (non-pass, and for a mutation its effect is treated as unknown).
}

service Operations {
  // Reconcile a lost acknowledgment by asking. Scoped and authorised: a caller without
  // the right gets the same refusal as for an unknown key (no existence oracle).
  rpc Get(GetOperationRequest) returns (Operation);
}

message GetOperationRequest {
  oneof scope {
    string session_id = 1;               // with idempotency_key: an operation inside a session
    string creation_scope = 2;           // the principal's own creation key (host-scoped)
  }
  string idempotency_key = 3;
  repeated string required_features = 4; // as above
}

// ---- Sessions ---------------------------------------------------------------

service Sessions {
  // Requires a provisioned principal's credential; the key is per principal and never evicted.
  rpc CreateSession(CreateSessionRequest) returns (Operation);
  // Valid in any state; a repeated close returns the established state. Lifecycle commands
  // take part in request-identity validation: reusing an ordinary mutation's key is refused.
  rpc CloseSession(CloseSessionRequest) returns (Operation);
}

// A verifier is what the host stores; the secret itself is chosen by the client and never sent
// except as the `authorization` bearer value of later calls (ADR-0017 section 5). The verifier
// alone is never sufficient to authenticate.
message CredentialVerifier {
  string algorithm = 1;                  // names the hash; an unknown algorithm is refused UNSUPPORTED, never defaulted
  bytes digest = 2;
}

message CreateSessionRequest {
  repeated string required_features = 7; // refused UNSUPPORTED before any change if the host lacks one (tier 3)
  // Both verifiers are chosen by the client, so a lost creation response loses nothing.
  CredentialVerifier session_credential_verifier = 8;   // REQUIRED: the credential that confers rights within this session
  CredentialVerifier recovery_verifier = 9;             // optional: a read-only credential for the terminal record after
                                                         // closure; absent means no post-closure recovery is registered
  string idempotency_key = 1;
  string backend = 2;                    // registered name
  map<string, string> backend_options = 3;
  ClusterSpec specification = 4;         // a value mapping of ClusterSpecification (fields elided)
  repeated string declared_capability_ids = 5;
  KafkaCompatibility compatibility = 6;  // values of ADR-0007 (fields elided)
}

// A negative answer is the answer (ADR-0010): the operation SUCCEEDED and the result
// says what the opening was. This is ClusterOpening, not an error.
message CreateSessionResult {
  oneof opening {
    Opened opened = 1;
    Unsupported unsupported = 2;         // missing ids and stage PREFLIGHT | RUNTIME
    Inapplicable inapplicable = 3;
    Cancelled cancelled = 4;
    InfrastructureError infrastructure_error = 5;
    // TIER 2: an unset or unknown member is never `opened`.
  }
}

message Opened {
  string session_id = 1;                 // opaque, host-assigned (open question A); never confers authority
  BootstrapEndpoints bootstrap_endpoints = 2;
  repeated string capability_ids = 3;
}

message CloseSessionRequest {
  string session_id = 1;
  string idempotency_key = 2;
  repeated string required_features = 3; // as above
}

message CloseSessionResult {
  // A close of a session that is already closed returns the established state.
  SessionEnd end = 1;
}

enum SessionEnd {
  SESSION_END_UNSPECIFIED = 0;
  CLOSED = 1;                            // released on request
  // TIER 2: other terminal states (owner expiry, owner death, host restart) are added later;
  // an old client treats an unknown one as ended-for-an-unknown-reason, not as open.
}

// ---- Observation ------------------------------------------------------------

service Events {
  // Server stream. Resumable by cursor. Loss ends it and is never repaired by resubscribing.
  rpc Subscribe(SubscribeRequest) returns (stream SubscribeResponse);
}

message SubscribeRequest {
  string session_id = 1;
  bytes resume_cursor = 2;               // opaque; echo the last cursor processed. Absent: from the live position.
  bool from_start = 3;                   // strict replay from sequence 1 (a trace for a negative claim needs it)
  repeated string required_features = 4; // as above
}

message SubscribeResponse {
  oneof message {
    Subscribed subscribed = 1;           // first message; the position is fixed from here (ADR-0006)
    ObservedEvent event = 2;
    Completed completed = 3;             // TIER 2: the stream ended normally after the session's drain
    Lost lost = 4;                       // TIER 2: loss, with both cursors; ends the stream
    Ended ended = 5;                     // TIER 2: revoked, expired or the session ended for another reason
  }
}

message Subscribed { bytes next_cursor = 1; }

message ObservedEvent {
  bytes cursor = 1;                      // opaque, orders events within the session; advances for EVERY event,
                                         // including ones a reader does not recognise (so ignoring is not a gap)
  uint64 sequence = 2;                   // ADR-0006 observation order only: not processing order, not causality
  string type = 3;                       // e.g. "request-observed"
  oneof body {                           // TIER 1: an unknown body is ignorable, counted and cursor-advancing
    RequestObservedBody request_observed = 10;
    RuleArmedBody rule_armed = 11;
    // ... one member per ADR-0006 event type; no backend wire message is reused
  }
  // Identity fields (event id, rule id, request id, caused-by) are distinct and optional:
  // absent means NOT REPORTED, never defaulted (ADR-0006).
}

message Lost {
  bytes requested_cursor = 1;
  bytes oldest_retained_cursor = 2;
}

message Completed {}
message Ended { SessionEnd reason = 1; }

// ---- Errors ------------------------------------------------------------------

// Carried as the standard status details of a failed call, and inside Operation.error.
message ErrorDetail {
  ErrorKind kind = 1;
  string resource = 2;                   // what the failure is about, when it can be named
  bool retryable = 3;                    // generic retry, e.g. BUSY
  bool safe_to_retry_with_same_key = 4;  // for a mutation: identical key AND request only
  string hint = 5;                       // human text; never a contract (message shape is not compared)
  repeated string missing_capability_ids = 6;   // UNSUPPORTED
  bytes requested_cursor = 7;            // OBSERVATION_LOST
  bytes oldest_retained_cursor = 8;      // OBSERVATION_LOST
  UnresolvedCause unresolved_cause = 9;  // UNRESOLVED
}

// The remote kinds of the taxonomy (mapping doc, 2.1). Additive: new values are new enum members.
enum ErrorKind {
  ERROR_KIND_UNSPECIFIED = 0;            // never a success; read as a failure of unknown cause
  UNSUPPORTED = 1;                       // capability-missing, refused before any change
  INVALID_ARGUMENT = 2;
  NOT_FOUND = 3;                         // indistinguishable from FORBIDDEN to an unauthorised caller
  ALREADY_EXISTS = 4;
  KEY_REUSED_WITH_DIFFERENT_REQUEST = 5;
  BUSY = 6;                              // a refusal creates no record; retry with the same key
  UNRESOLVED_CONFLICT = 7;               // blocked by an UNRESOLVED operation
  RESOURCE_EXHAUSTED = 8;
  FORBIDDEN = 9;
  UNAUTHENTICATED = 10;
  SESSION_ENDED = 11;                    // the `closed` kind
  HOST_RESTARTED = 12;
  TIMEOUT = 13;
  CANCELLED = 14;
  OBSERVATION_LOST = 15;
  INFRASTRUCTURE = 16;                   // transport-failure and other backend failures
  // revoked, expired: added with attachments (out of this slice)
  // `unrecognised` is CLIENT-SIDE only: a host never sends it.
}

enum UnresolvedCause {
  UNRESOLVED_CAUSE_UNSPECIFIED = 0;
  CAUSE_TIMEOUT = 1;
  CAUSE_TRANSPORT = 2;
  CAUSE_BACKEND_REPORTED = 3;
  CAUSE_UNRECOGNISED_ERROR_KIND = 4;
}
```

## Notes and open design questions for review

- **A. Session id assignment.** The sketch makes the id **host-assigned** and recoverable through `Operations.Get` on the creation key, so a lost creation response loses nothing. ADR-0010 has the *client* choose the backend-wire session id, and ADR-0016's identity text says "consumer side". Either satisfies "a session belongs to the client from the moment it asks"; this draft guesses host-assigned because the creation key is already the idempotency handle. A reviewer decides.
- **B. Opening refusals versus errors.** `Unsupported`, `Inapplicable`, `Cancelled` and `InfrastructureError` at open are **results of a succeeded operation**, mirroring `ClusterOpening`; an error is used only when the command could not be performed. The same cause on a mutation (`CapabilityMissing`) is the error `UNSUPPORTED`, mirroring Java's exception.
- **C. Events.** Event bodies are a typed oneof plus `type`; event bodies mirror ADR-0006 and **never** reuse the backend wire messages. The cursor is opaque. Which tier each message belongs to is declared with the message; a tier-2 addition is a minor change that old clients fail closed on.
- **D. What is deliberately not here.** `Attach`, permissions, revocation and the use of the recovery credential to read a terminal record after closure (4a.3; only the verifier is registered at creation, above), holds, witnesses, mutations other than create and close, executions and scenarios, the TLS and provisioning formats, and the numeric limits. The B1 slice runs in child mode with the launcher as the single implicit principal.
- **E. Conformance.** Each message above has at least one acceptance contract in the foundation record (AC-01 to AC-26) and a row in the equivalence table of the mapping document; the Go and Python suites use only generated bindings, never a KESTREL helper.
- **F. Corrections of the G2 review (2026-11-19).** (1) `CreateSessionRequest` now carries the session credential verifier (required) and the recovery verifier (optional), as ADR-0017 section 5 says it must; field numbers are placeholders. (2) `required_features` is now on every request of the slice, not only `GetCapabilities`, because protobuf drops unknown request fields silently and the tiered rule (java-remote-mapping.md section 3, tier 3) makes the host refuse a request that requires something it lacks. Whether it is a per-request field, as drawn, or a header is a schema decision, and the rule is the decision. (3) The principal's own credential still travels in the `authorization` metadata and is not a message field; in child mode the launcher supplies its verifier on the host's standard input (ADR-0017 section 5), so the sketch adds no principal-provisioning message.
