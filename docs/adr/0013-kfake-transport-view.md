# ADR-0013: The transport view of the kfake backend

**Status:** Accepted (#45). It builds on ADR-0003 (phases, atomic local execution), ADR-0006 (`ResponseWritten`, `ConnectionClosed`) and ADR-0011 (the backend), and it promotes the `ListenFn` workaround of the feasibility spike (#3, #7) into production behind its own contracts. [ADR-0015](0015-fault-model.md) (accepted, #119) extends it additively; the attribution mechanism was replaced by the third amendment of [ADR-0018](0018-kfake-extension-strategy.md) (2026-11-25, patch 3), and this ADR describes the replacement as the decision.

**Implementation:** Implemented, and experimental by decision: the contracts and `LostAcknowledgmentRecoveryTest` pass against the real sidecar, but the wrapper relies on undocumented kfake behaviour and stays experimental until a second Kafka client passes the same contracts. Connection identity on three events is advertised (#120). This ADR decides the foundation: the listener wrapper, frame attribution, connection identity, the recorded events and the loss of the acknowledgment of an applied request. Which faults are built on it, and for which APIs and codes, is decided by [ADR-0015](0015-fault-model.md) and advertised by `capability.Advertised()` (`kestrel-backends/kfake/adapter/capability`); it is not restated here. Holds, response retention and the other transport effects of ADR-0015 are layered on this wrapper (see ADR-0011, "Holds (C2, #125, #58)"). TLS (S7a, D6-07) is terminated by the transport on the accepted socket, below the frame view, so frames stay plaintext to the wrapper (`TlsContract` and `adapter/cluster/tls_visibility_test.go`); kfake's own TLS option is never used.

## Context

kfake gives a request loop and a view of requests, not of connections. It cannot apply a request and then lose its acknowledgment, cannot say that a response was written, and cannot say that a connection closed or why. KESTREL's original goal, client recovery under realistic failures, needs exactly these: the defining Kafka failure is a Produce that **was applied** and whose acknowledgment never arrives, after which the client retries.

## Decision

### A listener wrapper, installed when the cluster is created

`adapter/cluster` wraps kfake's listener (`kfake.ListenFn`, a creation option) so every connection of a session passes through KESTREL. The wrapper lives with the only code allowed to import franz-go; nothing imports `spike/transportfault` (#12): it was re-implemented, not promoted.

It relies on facts about kfake that are not documented contract, which is why each is covered by a test, and why the wrapper stays experimental until a second Kafka client passes the same contracts (only the Apache Java client and franz-go are exercised so far):

- in kfake's default mode a connection handles **one request at a time**. Production sets `SleepOutOfOrder`, with which a held request lets the next one through, so the wrapper does **not** rely on this: attribution is by the request's connection and position (patch 3) and the frame's correlation id;
- the connection and position that `Cluster.CurrentRequest()` reports are a **KESTREL patch to the vendored kfake** (ADR-0018 patch 3), not an upstream contract, and the wrapper depends on them being right;
- a response is **one `Write`** whose first 8 bytes are the frame size and the correlation id;
- a request is **applied before its response is written**.

### Attributing a frame to a request

An event must name the request id the engine assigned. kfake's control function is handed a parsed request, and kfake's own accessor `Cluster.CurrentRequest()` (KESTREL patch 3, `third_party/kfake/PATCHES.md`, ADR-0018) gives, inside that function, the connection the request was read from (the value the cluster's listener returned, so the wrapper's own connection comes back), its position among that connection's requests (`Seq`), the correlation id and client id of its header, and the receiving node.

The wrapper parses the same frames, remembers each connection's frames in order with their positions, and, in the request loop and before the engine assigns the id (`Transport.stage`, `stageExact`), **attributes** the request to the frame of that connection at that position. The id is bound right after, before any observer records the request. An acks=0 Produce, which is never answered, is dropped from its connection's queue instead of blocking it. A response is matched to its frame by its correlation id.

Nothing is inferred from a request body. Byte-identical requests of separate connections are two frames at two positions and are attributed exactly (`TestSimultaneousIdenticalRequestsOfSeparateConnectionsAreAllAttributedExactly`, for ApiVersions and Fetch), so no request is tolerated as ambiguous and none is marked `responseAttributionUnknown` by this transport.

**An attribution that cannot be made is a defect that fails the observation, never a guess.** That covers a cluster that gives no identity, a frame that does not agree with the request kfake handles (another API, version or correlation id), a request no connection holds, and a response on an observed connection that cannot be attributed to a request. A defect fails the recorder: every subscription fails with the recorder failure and the run is an `InfrastructureError`, never a completed trace. Connections accepted before observation is attached stay outside the trace and raise nothing.

**Closed connections.** kfake can read a request off a connection that closes before the loop handles it (a removed broker, a client that left). The frames of such a connection are kept as *orphans*, found by the same connection and position, so the request is attributed to its own closed connection and not failed. The set is bounded (`orphanLimit`); exceeding it is a defect, never a silent eviction.

**History.** Until 2026-11-25 the wrapper attributed by the digest of the request body (API, version and encoded bytes), because kfake exposed no identity (#7). That made byte-identical requests of two connections ambiguous: it failed closed, tolerated `ApiVersions` (#71) and `Metadata` (#94) as unattributed, and was the cause of an intermittent `HeartbeatFaultContract` failure. That mechanism no longer exists in production code. Its negative control (the old attribution makes the test above fail) was run when it was replaced and is not retained as code. The `responseAttributionUnknown` marker stays in the model, the wire and `RequestView.neverAnswered()` (ADR-0006) as the honest way for any backend to report an attribution it could not make.

**Connection identity (#120, ADR-0006 section 6).** The wrapper mints an opaque id (`conn-N`) for every accepted connection before any frame is read, from a counter that only grows, so no id is reused in a session. A request is bound to the connection kfake read it from (immutable); `RequestObserved`, `ResponseWritten` and `ConnectionClosed` carry it, and each connection reports one close with its id and reason whatever the cause (peer, fault, `BROKER_REMOVED`, shutdown). A connection accepted before observation was attached reports nothing. The id is KESTREL-minted; the attribution of a request to it is kfake's.

### What is recorded

- `ResponseWritten`: after the **complete** frame was written and the write returned without error. It is recorded after the write, so it can trail the client's receipt of the response; a consumer of a live trace waits for the event and never infers its absence. Closing the session is the boundary after which absence means something: the transport waits for every response that reached the socket to be recorded before the recorder ends, so a completed trace holds every response a client could have read, and `neverAnswered()` is never true of a request that was answered (#81). The wait is bounded (5 seconds), so a stuck write cannot hang a close; if the bound expires with recordings outstanding the trace may be missing a delivered response, so the transport reports a defect and the observation **fails** with `ErrRecorderFailed` instead of completing. It is caused by the request's `RequestObserved`, or by the `FaultApplied` when the backend built the response (an error answered by a fault), and it reports the error code only in that second case, where the backend knows it.
- `ConnectionClosed`: once per connection, with the reason: **fault** (names the request and the `FaultApplied` that closed it), **shutdown** (the session closes its connections itself, before its stream ends, so the events are recorded and not raced by the end of the stream), **broker removed** (`BROKER_REMOVED`: the sidecar ends a removed broker's connections, ADR-0011 "Broker lifecycle"), or **peer** (anything else; it includes kfake closing a connection it could not parse, which the wrapper cannot tell apart from the client leaving).
- Connections accepted before observation is attached (the backend's own API-version probe while a session starts) are never reported: the stream holds what the system under test did.

### After-apply acknowledgment loss

The first cell built on the wrapper, `fault.after-apply-before-response.disconnect.api-0` (ADR-0015 and the capability declarations extend it to other cells, such as resets and EndTxn), works as follows. The rule is matched in the loop like any rule and the request is **let through and applied**. When kfake writes its response, the wrapper discards it, records `FaultApplied` at that moment (caused by the `RuleMatched`), closes the connection, and records `ConnectionClosed` caused by that fault. The per-request order is `RequestObserved`, `RuleMatched`, `FaultApplied`, `ConnectionClosed`, with **no** `ResponseWritten` for that request.

`FaultApplied` is recorded when the acknowledgment is lost, not when the rule matches, because that is when the fault happens. Where there is nothing to lose, nothing is recorded as applied: an **acks=0 Produce has no response**, so an after-apply fault on it matches and never fires. The stream does not claim a loss that did not happen.

### Proof

`AfterApplyFaultContract` (registered for every `fault.<phase>.disconnect.<api>` after apply, and extending `FaultExecutionContract`) needs a witness that reads the log, `ObservationTraffic.recordsInLog`: the record **is in the log** though the client was not acknowledged; the fault is recorded at its phase; the close names the fault; no response is recorded for that request; and the next request is acknowledged and applied. `ResponseWrittenEventContract` and `ConnectionClosedEventContract` prove the events. `LostAcknowledgmentRecoveryTest` runs the scenario itself: an unmodified idempotent, retrying producer recovers and the log holds the record once, while the observations show the loss and the retry. The Go tests read the log the same way, and mutation shows the contract bites: running an after-apply rule before apply fails it at "the request was applied".

## Not done

- **Other fault cells.** Before-send faults, after-apply error answers and the loss of acknowledgments of APIs beyond Produce were first refused here. They are now decided by ADR-0015 and advertised only where a contract proves them (`capability.Advertised()`); every cell not advertised is still refused with the missing ids.
- **Hardening.** The wrapper buffers request bytes and keeps frame metadata per connection without a stated bound on frame size or outstanding frames; both need a documented, tested limit before it is production-hardened.
- **A scenario-engine run of the acknowledgment loss.** `LostAcknowledgmentRecoveryTest` drives the ports directly; running it through `ScenarioExecutionService` is the natural next test.
- **Other clients.** Both a Java and a Go client are used in tests, but the wrapper is not "proven" until the same contracts run with more Kafka clients.
- **Upstreaming.** The request identity is carried by a KESTREL patch to the vendored kfake (ADR-0018 patch 3), not by upstream kfake. A documented after-apply disconnect and an upstream request-identity accessor remain proposals (ADR-0018).

## Consequences

- The backend advertises `observation.event.response-written`, `observation.event.connection-closed` and the one after-apply fault, each with a registered, passing contract.
- Closing a session may itself record events (connections closed by shutdown), so `closingTheSessionDrainsWhatIsStillRetainedThenCompletes` compares a subscriber with the witness at the end of the stream, not with what was recorded before closing.
- The contracts that look for the event of one request no longer take the first one: a real client makes requests of its own (versions, metadata) that are answered and closed too.
