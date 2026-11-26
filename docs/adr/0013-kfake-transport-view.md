# ADR-0013: The transport view of the kfake backend

**Status:** Accepted (#45). It builds on ADR-0003 (phases, atomic local execution), ADR-0006 (`ResponseWritten`, `ConnectionClosed`) and ADR-0011 (the backend), and it promotes the `ListenFn` workaround of the feasibility spike (#3, #7) into production behind its own contracts.

**Implementation:** Implemented, and experimental by decision: the contracts and `LostAcknowledgmentRecoveryTest` pass against the real sidecar, but the wrapper relies on undocumented kfake behaviour and stays experimental until a second Kafka client passes the same contracts. Connection identity on three events is advertised (#120). Only the loss of the acknowledgment of an applied Produce is advertised; before-send faults and after-apply error answers are refused. TLS (S7a, D6-07) is terminated by the transport on the accepted socket, below the frame view, so frames stay plaintext to the wrapper and attribution is unchanged (`TlsContract`; see `docs/spikes/kfake-tls-frame-visibility.md`); kfake's own TLS option is never used.

> **Attribution strategy replaced (2026-11-25, ADR-0018 third amendment).** The paragraphs below on byte-identical frames, the fail-closed ambiguity and its tolerance for ApiVersions and Metadata (#71, #94) describe how the transport used to attribute a request: by a digest of its body. kfake now gives the control function the connection and the position of the request it handles (patch 3), the transport attributes by that identity, and byte-identical requests of separate connections are attributed exactly. The transport still observes writes and closes. What stays true: an attribution that cannot be made is a defect that fails the observation, never a guess.

> **Refined by [ADR-0015](0015-fault-model.md) (accepted, #119).** The fault model extends this ADR additively; nothing accepted here changes.

> **Extended by C2 (#125, #58).** The transport gains a per-connection loss signal, a hold target that refuses a request without a binding to one observed connection, frame retirement for a discarded hold, response retention in the writer, and a claim that survives a request pipelined behind a held one: the frame a request belongs to is the oldest one **no earlier request has claimed**, where it was the oldest. The paragraph that says one request is in flight per connection holds for kfake in its default mode; with `SleepOutOfOrder` (set by production) a held request lets the next one through, which is why. See "Holds (C2, #125, #58)" in ADR-0011.

## Context

kfake gives a request loop and a view of requests, not of connections. It cannot apply a request and then lose its acknowledgment, cannot say that a response was written, and cannot say that a connection closed or why. KESTREL's original goal, client recovery under realistic failures, needs exactly these: the defining Kafka failure is a Produce that **was applied** and whose acknowledgment never arrives, after which the client retries.

## Decision

### A listener wrapper, installed when the cluster is created

`adapter/cluster` wraps kfake's listener (`kfake.ListenFn`, a creation option) so every connection of a session passes through KESTREL. The wrapper lives with the only code allowed to import franz-go; nothing imports `spike/transportfault` (#12): it was re-implemented, not promoted.

It relies on facts about kfake that are not documented contract, which is why each is covered by a test, and why the wrapper stays experimental until a second Kafka client passes the same contracts (only the Apache Java client and franz-go are exercised so far):

- a connection handles **one request at a time** (the next is submitted only after the previous response was written), so at most one request per connection is in flight;
- a response is **one `Write`** whose first 8 bytes are the frame size and the correlation id;
- a request is **applied before its response is written**.

### Attributing a frame to a request

An event must name the request id the engine assigned, but kfake hands a control the parsed request and no connection. The wrapper therefore parses the same frames the same way, remembers each connection's frames in arrival order, and, in the request loop and before the engine assigns the id, **claims** the connection whose oldest unanswered frame is the request being handled (same API, version and encoded body). The id is bound right after, before any observer records the request. An acks=0 Produce, which is never answered, is dropped from its connection's queue instead of blocking it.

The limit, and what happens at it: two connections whose oldest frames are byte-identical cannot be told apart. The wrapper **fails closed**. It claims neither, so no fault is applied through the transport for that request and none is recorded as applied, and it reports a defect, which fails the recorder (every subscription fails with the recorder failure, and the run is an `InfrastructureError`, never a completed trace). Choosing one could pin the request, its response or an after-apply fault on another client connection, and every conclusion drawn from the events would be unsound. The same holds for a request no connection holds and for a response on an observed connection that cannot be attributed to a request (its `ResponseWritten` would otherwise vanish silently). Connections accepted before observation is attached stay outside the trace and raise nothing. The cost is that two clients sending byte-identical requests at the same moment fail the session; a reliable connection identity (#7) would remove the claim step and the limitation.

**Amendment (#71): ambiguity that cannot matter is tolerated, and recorded as unknown.** A client with several connections (a KIP-848 consumer, for one) sends a byte-identical `ApiVersions` on each when it connects, and two of them can be the oldest frames at once. That failed about 3 sessions in 100. For `ApiVersions` alone the wrapper now goes on: it is answered by the broker itself, no fault is ever armed against it (the transport can withhold and close only for Produce), and which of two identical ApiVersions is called which changes nothing an observer can say about either. This is **not** ignoring the ambiguity:

- nothing is claimed, so no frame, size or response is tied to either request; both frames are marked and their responses are written as they are and **never recorded against a request**; none is invented;
- the request is recorded with `responseAttributionUnknown` (control protocol and `RequestObserved`), so the stream says its response and close could not be tied to it;
- `RequestView.neverAnswered()` is **undecided** for such a request, on a completed trace too: the absence of a `ResponseWritten` is not evidence that there was no response;
- a transport action (withhold, close, answer with an error) requested for such a request **fails closed**, as before;
- the transport tracks such a request only through the frames it could have been, and the entry ends when all of them are answered or their connections closed (after which no transport action can take effect on it anyway); it is never forgotten while one is live, so the tracking is bounded by what is live and never by a cache that could permit the unsafe action;
- a frame marked for an earlier request that becomes the only holder of a later identical one (the other connection's frame was answered meanwhile) is claimed and attributed, and its mark is cleared.

**Amendment (#94): Metadata is tolerated like ApiVersions, and closed connections' frames are candidates.** A producer and a consumer that refresh the metadata of the same topics together send byte-identical `Metadata` requests, which failed one session in about eight under load once a live workload ran through a broker removal. `Metadata` is answered by the broker itself and no fault is armed against it either, so it has the same tolerance, with every consequence above (nothing claimed, `responseAttributionUnknown`, `neverAnswered()` undecided, a transport action fails closed). Every other API still fails closed. Separately, the frames of connections that closed with a request kfake had already read (a removed broker, a client that left) are kept as orphans and are candidates **together with** the live connections' frames, never only when no live connection matches: byte-identical requests on a closed and a live connection are ambiguous, and fail closed (or are tolerated by the rule above), instead of being pinned on the live one. kfake can drop a request it read from a connection that closed at that instant, so an orphan can be one nothing will ever handle; it then makes a later byte-identical request on a live connection ambiguous, which fails the session closed rather than misattributing it. That cost is accepted; it needs the removal race, and an identical request after it.

Every other API, Produce included, keeps the strict failure above until its ambiguity is deliberately supported. Connection identity from kfake (#7) remains the way to remove the limitation altogether; this tolerance is an intermediate step and not the end state.

**Connection identity (#120, ADR-0006 section 6).** The wrapper mints an opaque id (`conn-N`) for every accepted connection before any frame is read, from a counter that only grows, so no id is reused in a session. A request is **bound** to a connection exactly when one candidate held its frame (the claimed frame's connection, immutable); `RequestObserved`, `ResponseWritten` and `ConnectionClosed` carry it, and each connection reports one close with its id and reason whatever the cause (peer, fault, `BROKER_REMOVED`, shutdown). A connection accepted before observation was attached reports nothing. This is a KESTREL-minted id: it does **not** remove fingerprint attribution, so the `ApiVersions` and `Metadata` tolerance stays exactly as above, and those requests have no binding (they are marked `responseAttributionUnknown`). Removing the claim step needs a kfake request-lifecycle id (#121, #7).

### What is recorded

- `ResponseWritten`: after the **complete** frame was written and the write returned without error. It is recorded after the write, so it can trail the client's receipt of the response; a consumer of a live trace waits for the event and never infers its absence. Closing the session is the boundary after which absence means something: the transport waits for every response that reached the socket to be recorded before the recorder ends, so a completed trace holds every response a client could have read, and `neverAnswered()` is never true of a request that was answered (#81). The wait is bounded (5 seconds), so a stuck write cannot hang a close; if the bound expires with recordings outstanding the trace may be missing a delivered response, so the transport reports a defect and the observation **fails** with `ErrRecorderFailed` instead of completing. It is caused by the request's `RequestObserved`, or by the `FaultApplied` when the backend built the response (an error answered by a fault), and it reports the error code only in that second case, where the backend knows it.
- `ConnectionClosed`: once per connection, with the reason: **fault** (names the request and the `FaultApplied` that closed it), **shutdown** (the session closes its connections itself, before its stream ends, so the events are recorded and not raced by the end of the stream), **broker removed** (`BROKER_REMOVED`: the sidecar ends a removed broker's connections, ADR-0011 "Broker lifecycle"), or **peer** (anything else; it includes kfake closing a connection it could not parse, which the wrapper cannot tell apart from the client leaving).
- Connections accepted before observation is attached (the backend's own API-version probe while a session starts) are never reported: the stream holds what the system under test did.

### After-apply acknowledgment loss

`fault.after-apply-before-response.disconnect.api-0` is advertised. The rule is matched in the loop like any rule and the request is **let through and applied**. When kfake writes its response, the wrapper discards it, records `FaultApplied` at that moment (caused by the `RuleMatched`), closes the connection, and records `ConnectionClosed` caused by that fault. The per-request order is `RequestObserved`, `RuleMatched`, `FaultApplied`, `ConnectionClosed`, with **no** `ResponseWritten` for that request.

`FaultApplied` is recorded when the acknowledgment is lost, not when the rule matches, because that is when the fault happens. Where there is nothing to lose, nothing is recorded as applied: an **acks=0 Produce has no response**, so an after-apply fault on it matches and never fires. The stream does not claim a loss that did not happen.

### Proof

`AfterApplyFaultContract` (registered for every `fault.<phase>.disconnect.<api>` after apply, and extending `FaultExecutionContract`) needs a witness that reads the log, `ObservationTraffic.recordsInLog`: the record **is in the log** though the client was not acknowledged; the fault is recorded at its phase; the close names the fault; no response is recorded for that request; and the next request is acknowledged and applied. `ResponseWrittenEventContract` and `ConnectionClosedEventContract` prove the events. `LostAcknowledgmentRecoveryTest` runs the scenario itself: an unmodified idempotent, retrying producer recovers and the log holds the record once, while the observations show the loss and the retry. The Go tests read the log the same way, and mutation shows the contract bites: running an after-apply rule before apply fails it at "the request was applied".

## Not done

- **Before-send faults and after-apply error answers** (`fault.before-send.*`, `fault.after-apply-before-response.error.*`): not advertised and refused with the missing ids. They need their own contracts.
- **Rule-triggered mutations and APIs beyond Produce**, as before.
- **Hardening.** The wrapper buffers request bytes and keeps frame metadata per connection without a stated bound on frame size or outstanding frames; both need a documented, tested limit before it is production-hardened.
- **A scenario-engine run of the acknowledgment loss.** `LostAcknowledgmentRecoveryTest` drives the ports directly; running it through `ScenarioExecutionService` is the natural next test.
- **Other clients.** Both a Java and a Go client are used in tests, but the wrapper is not "proven" until the same contracts run with more clients (#7).
- **An upstream kfake extension** (a documented after-apply disconnect, connection identity, a request-lifecycle callback). With connection identity the attribution above would not need a claim step. See ADR-0018 (proposed).

## Consequences

- The backend advertises `observation.event.response-written`, `observation.event.connection-closed` and the one after-apply fault, each with a registered, passing contract.
- Closing a session may itself record events (connections closed by shutdown), so `closingTheSessionDrainsWhatIsStillRetainedThenCompletes` compares a subscriber with the witness at the end of the stream, not with what was recorded before closing.
- The contracts that look for the event of one request no longer take the first one: a real client makes requests of its own (versions, metadata) that are answered and closed too.
