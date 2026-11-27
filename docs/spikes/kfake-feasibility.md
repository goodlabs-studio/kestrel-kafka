# kfake feasibility spike

**Issue:** [#3](https://github.com/goodlabs-studio/kestrel-kafka/issues/3)
**Question:** Can kfake satisfy KESTREL's deterministic fault-execution needs through its **public API**?
**Status:** a point-in-time feasibility record (kfake at the pseudo-version below), kept because the Go spike is a CI canary for kfake behavior. The verdicts say what is achievable through kfake's public API; they are not the current backend description. The decisions that followed are [ADR-0011](../adr/0011-kfake-backend.md), [ADR-0013](../adr/0013-kfake-transport-view.md) (the transport workaround, now production code) and [ADR-0018](../adr/0018-kfake-extension-strategy.md) (the extension strategy and the patches).
**Short answer:** Mostly yes. Request matching, before-apply faults, after-apply *errors*, leader changes, request holding and session isolation all work through public API. The one need it cannot meet is an **after-apply disconnect or lost acknowledgment**. That works through a workaround on kfake's public `ListenFn` hook, and it is the one place we should ask kfake for an extension.

## What was tested

| | |
| --- | --- |
| kfake | `github.com/twmb/franz-go/pkg/kfake` pseudo-version `v0.0.0-20261109062748-d6ea02a174bc` (franz-go v1.22.3). Pre-1.0, no release tags; the API can change. |
| Go | 1.26.4. **kfake requires Go 1.26**, so `go.mod` and CI were raised from 1.22. |
| Clients | franz-go (Go) and Apache `kafka-clients` 3.9.0 (Java, unmodified) |
| Platform | Windows 11, JDK 17. The Linux CI job has not run these tests yet. |

Evidence is executable. The tests are exploratory, not the backend:

- Go: `kestrel-backends/kfake/spike/` (`go test ./...`). Passed 5 consecutive runs and once under `-race`.
- Java client: `kestrel-spikes/kfake-java-client/`, opt-in with `./gradlew -Pkestrel.spikes :kestrel-spikes:kfake-java-client:test`. It launches `cmd/spike-broker`, a throwaway kfake process, and drives it with the Java client.
- Workaround: `kestrel-backends/kfake/spike/transportfault/`.

## Verdicts

Legend: **Supported** = public API, documented behavior. **Workaround** = achievable, but through undocumented behavior or code we own. **Extension** = needs a kfake change to be done properly.

| # | Question | Verdict |
| --- | --- | --- |
| 1 | Match the Nth request without interfering | **Supported**, with a caveat on counting |
| 2 | Before-apply faults | **Supported** |
| 3a | After-apply *error* | **Supported**, narrow |
| 3b | After-apply *disconnect* / lost acknowledgment | **Workaround**; **Extension** recommended |
| 4 | Deterministic leader change, including with requests outstanding | **Supported** |
| 5 | Unmodified Java client over TCP | **Supported** (scope below) |
| 6 | Cancellation, cleanup, isolation | **Supported**, with one documented hazard |

### 1. Request interception: supported

- `Fault{Observe: true}` counts the requests its selectors match and lets them proceed normally. `FaultHandle.Wait(ctx, n)` blocks until the n-th match, a native "wait for the Nth request" barrier. `Hits()` reads the count.
- All three of KESTREL's `OccurrenceScope`s are expressible: cluster (no selectors), broker (`Nodes`), topic-partition (`Topic` + `Partitions`). Verified by `TestObserveFaultCountsMatchingRequestsWithoutInterfering` and `TestObserveFaultCountsPerBroker`; observing left the log unchanged.
- `ControlKey` can read the whole request body and return "not handled" so the cluster processes it normally (`TestControlKeyObservesBodyAndPassesThrough`).
- There is no "skip the first N-1" selector, so the Nth occurrence needs a counter in `Fault.When` or a control. That counter lives in our backend, which fits "rules execute locally".

**Caveats that affect the design:**

1. **`Fault.When` is called once per entity, not once per request.** One Produce request carrying batches for two partitions called `When` twice (`TestWhenCountsEntitiesNotRequests`). A counter in `When` at cluster or broker scope would count partitions, not requests. Narrowing a fault to a single topic-partition makes the two coincide, which is what the Nth-occurrence tests rely on. **Counting requests at cluster or broker scope needs a different mechanism** (a `ControlKey` counter, or the transport layer); that is unresolved. `OccurrenceScope` as defined in the domain is fine; the open question is how the backend counts.
2. **Produce identifies topics by ID, not name,** in the versions both clients negotiated. `ProduceRequest.Topics[].Topic` is empty. `Fault` resolves IDs internally; hand-written controls and the transport wrapper must resolve them. Resolve when a rule is armed, not on the request path.
3. An `Observe` fault counts a request only after any control has released it, so a request held in a control is not yet counted.
4. Not verified: whether an observed hit means the request was applied yet. The tests do not assert this, so do not treat `Wait` as "request completed".

### 2. Before-apply faults: supported

`Fault{Err: ...}` with any `kerr.Error` answers instead of processing. The log is untouched (`TestFaultOnNthProduceIsBeforeApply`: high watermark unchanged). Retriable errors are retried by the client and the record lands once (`TestRetriableBeforeApplyFaultIsRetriedByTheClient`); non-retriable errors reach the caller and the producer stays usable (`TestNonRetriableFaultSurfacesAndProducerStaysUsable`).

- A `Fault` with `Count: 1` is removed after it fires; later requests do not reach its `When`.
- A control that answers can build any response, and one that returns an error closes the connection before the request is applied (`TestControlKeyAnswersInsteadOfProcessing`, `TestControlErrorDisconnectsBeforeApply`). That covers `DisconnectConnection` at `BEFORE_APPLY`.
- A control that answers also bypasses `Fault`s. A `REQUEST_TIMED_OUT` returned from a control is **not** an after-apply timeout; nothing was written.
- Client behavior matters when asserting outcomes: an idempotent franz-go producer retries `REQUEST_TIMED_OUT` whatever `RecordRetries` says, because the batch might have been applied. A non-idempotent client is needed to see that error reach the caller.

### 3a. After-apply error: supported, narrow

kfake applies the request and then answers with the error for a fixed allow-list: `REQUEST_TIMED_OUT` and `NOT_ENOUGH_REPLICAS_AFTER_APPEND` on Produce, and `REQUEST_TIMED_OUT` on a set of other APIs (kfake's `afterApply` table in `faults.go`). Any other error code is answered *before* apply.

Verified for Produce:

- The record is stored although the client saw a failure (`TestFaultRequestTimedOutAppliesTheRecord`).
- An idempotent producer retries and the broker de-duplicates: no duplicate, nothing lost (`TestIdempotentProducerSurvivesAfterApplyTimeout`).
- A non-idempotent producer duplicates the record (`TestNonIdempotentProducerDuplicatesAfterAfterApplyTimeout`). This is the failure the scenario exists to expose.

**Consequence for the domain model:** `FaultRule(ReturnError(code), AFTER_APPLY_BEFORE_RESPONSE)` is only honorable for a few (API, code) pairs. A single coarse capability would overclaim, so capabilities must be qualified by API, error and phase. The domain already allows this (`CapabilityId` is an open string). No domain change is needed.

### 3b. After-apply disconnect: workaround, extension recommended

Neither `Fault` nor `ControlKey` can apply a request and then lose or withhold the acknowledgment. A control answers *instead of* processing; a `Fault` does not disconnect.

**Workaround (verified):** kfake's public `ListenFn` option accepts a custom listener. `transportfault` wraps its connections: it parses request frames as the broker reads them, marks the Nth match, and when the broker writes that request's response it closes the connection or discards the bytes. Because the response is written after the request is applied, this is a true "applied, unacknowledged" failure.

- Works for both close and silent drop (`TestDisconnectAfterApplyThroughTransportWrapper`, `TestDroppedResponseAfterApplyIsRecoveredByIdempotentRetry`) and with the Java client (`idempotentJavaProducerSurvivesALostAcknowledgmentAfterApply`, `nonIdempotentJavaProducerDuplicatesAfterALostAcknowledgment`).
- It also covers the `BEFORE_SEND` phase for close and drop, and works for any API, not only Produce.

**Why it is only a workaround:** it depends on two properties of kfake that are not documented contract: each response is a single `conn.Write` whose first 8 bytes are the frame size and correlation id, and a request is applied before its response is written. It must also parse Kafka framing and resolve topic IDs. It cannot rewrite a response to something else without re-encoding it.

**Recommended extension (upstream):** a documented fault action for "after apply: disconnect or drop the response", for example a `Fault` field alongside `Err`. Prefer a narrowly scoped upstream contribution to maintaining a fork. Until then, keep the wrapper inside the kfake backend and pin kfake's version, with `TestDisconnectAfterApplyThroughTransportWrapper` acting as a canary.

### 4. Leader changes: supported

- `MoveTopicPartition` changes the leader and advances the partition epoch; clients recover through metadata refresh (`TestMoveLeaderBetweenRequests`; Java: `javaProducerRecoversWhenTheLeaderMoves`). `ShufflePartitionLeaders` re-elects all partitions.
- **Atomic with a fault:** calling `MoveTopicPartition` from inside a control works, because kfake keeps servicing admin calls while a control runs, and no other request is processed in between. So "answer the request *and* move the leader" is one step (`TestMutateAndAnswerInsideOneControl`). Mutating from a goroutine outside a control has no ordering relative to requests in flight.
- **While a request is outstanding:** hold the request with `SleepControl`, move the leader, release it. It reaches the old leader, is rejected, and the client re-sends (`TestMoveLeaderWhileARequestIsOutstanding`: 6 Produce requests for 5 records).
- Not exercised: `RehashCoordinators` (coordinator moves), `SetFollowers`, fetch-side leader behavior.

### 5. Java client: supported

An unmodified Apache `kafka-clients` 3.9.0 connected over TCP and, against a 3-broker cluster, completed produce, consume, a classic consumer group join with offset commit, an idempotent producer under a lost acknowledgment, and a leader move. All six tests passed on their first run.

**Not covered:** transactions, SASL/TLS, the KIP-848 consumer protocol, Kafka Streams and Flink, other client versions, and Fetch-side faults. Compatibility must be demonstrated per feature, as the README says; this is evidence for the basics only.

### 6. Cancellation, cleanup, isolation: supported, one hazard

- **Hold and release:** a request held with `SleepControl` is not applied while held (high watermark unchanged) and is processed normally after release (`TestHeldRequestIsReleasedAndThenProcessed`).
- **Close with a held request:** `Cluster.Close()` returned immediately and dropped the connection; it did not hang (`TestCloseWithAHeldRequestDoesNotHang`). The client then fails or retries on its own terms.
- **Hazard (documented by kfake, now demonstrated):** requests on one connection are answered in order. With two requests pipelined on one connection, the second was **not** handled while the first was held (`TestHoldingARequestBlocksLaterRequestsOnTheSameConnection`). A hold that waits for a later request on the same connection can never finish. `SleepOutOfOrder()` lets the later request be handled while still answering in order (`TestSleepOutOfOrderLetsLaterRequestsRunWhileOneIsHeld`). The backend must either use it or refuse rules that would deadlock.
- **Isolation:** two clusters in one process had separate ports, independent faults and data, and closing one did not disturb the other (`TestConcurrentClustersAreIsolated`). One sidecar can therefore host many sessions.
- **Cost:** starting a 3-broker cluster took under a millisecond and the first acknowledged produce 12 ms (`TestSessionStartupCost`). A separate sidecar process took roughly 50 ms from launch to exit (one outlier at 185 ms). JVM startup is not included and was not measured.
- **Not verified:** goroutine or memory leaks across many sessions, `FaultHandle.Remove` and disarm semantics, behavior under load.

## Mapping to KESTREL's contracts

No domain contract needed changing. Where kfake falls short, the gap shows up as a capability the backend should not advertise.

| KESTREL concept | kfake mechanism | Status |
| --- | --- | --- |
| `RuleArmed` (armed acknowledgment) | `Cluster.Fault` / `ControlKey` install synchronously and return | Supported (all spike tests arm before traffic) |
| Occurrence, `TOPIC_PARTITION` scope | Fault narrowed to one partition + counter in `When` | Supported |
| Occurrence, `BROKER` / `CLUSTER` scope | `Fault.Nodes`; counting requests rather than entities | Was open (`When` counts entities); resolved in #5 with a backend-local request engine, see ADR-0005 |
| `BEFORE_APPLY` + `ReturnError` | `Fault{Err}` | Supported |
| `BEFORE_APPLY` + `DisconnectConnection` | `ControlKey` returning an error | Supported |
| `AFTER_APPLY_BEFORE_RESPONSE` + `ReturnError` | `Fault` with `REQUEST_TIMED_OUT` / `NOT_ENOUGH_REPLICAS_AFTER_APPEND` | Supported for allow-listed (API, code) pairs only |
| `AFTER_APPLY_BEFORE_RESPONSE` + `DisconnectConnection` | Transport wrapper on `ListenFn` | **Workaround** |
| `BEFORE_SEND` | Transport wrapper (close, drop) | **Workaround**; rewriting a response is unexplored |
| `ApplyMutation(MoveLeader)` | `MoveTopicPartition` | Supported; atomic with a fault when done inside a control |
| Held request | `SleepControl` (+ `SleepOutOfOrder`) | Supported, with the ordering hazard |
| `STATE_INSPECTION` | `PartitionInfo` (high watermark, epoch, leader, bytes), `TopicInfo`, `GroupInfo` | **Partial**: no public record-content inspection; read records by consuming |
| `OBSERVATION` (event stream) | none native; `Fault` hit counts, controls (request only), transport wrapper (wire-level requests and responses) | **Partial**: no event stream; `RequestObserved`, `ResponseDelivered` and `ConnectionClosed` would have to be built from the transport layer, `FaultApplied` from the fault or control that fired. Sequence numbers and replay are ours to provide. |

Suggested capability ids, to be registered only when a contract exists for each: qualify by phase, API and action. (The scheme adopted in #10 and recorded in ADR-0004 is `fault.<phase>.error.<api>.<error>`, `fault.<phase>.disconnect.<api>` and `fault.<phase>.mutation.<api>.<kind>`, using numeric Kafka ids, plus `cluster.mutation.<kind>` for standalone mutations; holding a request has no id yet.)

## Recommendation

1. **Build the kfake backend as a Go sidecar that hosts many clusters, one per session.** Isolation, startup cost and the Java client all checked out, and the sidecar start (~50 ms) is cheap enough to share across tests.
2. **Compile each `FaultRule` onto the cheapest mechanism that honors it:** `Fault` for before-apply errors and allow-listed after-apply errors; `ControlKey` for disconnect-before-apply, mutate-and-answer and holds; the transport wrapper for after-apply disconnect and drop. **Install the listener wrapper when the cluster is created**, because `ListenFn` is a creation option, not something you can add later.
3. **Build observation on the transport layer** and assign sequence numbers, `requestId`s and `causedBy` ourselves. kfake provides no event stream, so `OBSERVATION` is real work, not a thin adapter.
4. **Do not advertise `produce.after-apply.disconnect` until its contract test exists** and passes against the wrapper on more than one client. It rests on undocumented behavior.
5. **Raise an upstream kfake issue** for a documented after-apply disconnect/drop action and, secondarily, for connection identity and a request-lifecycle callback. Do not fork yet.
6. **Pin kfake's version** and keep the spike tests as a canary: it is pre-1.0 with pseudo-versions and requires Go 1.26.
7. **Resolve the request-versus-entity counting question** before implementing broker- and cluster-scope occurrence. *Resolved in #5 ([ADR-0005](../adr/0005-request-identity-and-occurrence-counting.md)): counting happens in an observing control registered per API key, not in `When`.*

## Implications for the control protocol (not yet designed)

What the spike shows the protocol must carry, for when protobuf is authored: start and stop a cluster (a session), arm a rule and receive an acknowledgment, disarm, apply a mutation, a replayable event stream with per-session sequence numbers, a granular capability declaration, and state queries for leader, epoch and watermarks. Records are read over the normal Kafka protocol, not the control plane. Nothing here requires changing the domain, but the capability vocabulary above and the counting question should be settled first.

## Follow-up issues

- [#5](https://github.com/goodlabs-studio/kestrel-kafka/issues/5): resolve request-versus-entity occurrence counting (high; resolved, see ADR-0005)
- [#6](https://github.com/goodlabs-studio/kestrel-kafka/issues/6): design the observation model and event replay (high)
- [#7](https://github.com/goodlabs-studio/kestrel-kafka/issues/7): after-apply acknowledgment loss: upstream extension, wrapper stays experimental (medium)

## Not covered

Transactions, SASL/TLS, KIP-848 and share groups, Fetch-side faults, coordinator moves, Kafka Streams and Flink, other Kafka client versions, performance under load, leak behavior over many sessions, and Linux. These are the next things to prove before a backend advertises support for them.

## Addendum: request holds and connection-loss detection (#125, #121)

**Question:** can a request be held at `BEFORE_APPLY` on kfake, and then released or discarded as ADR-0015 section 3a requires, through documented kfake controls plus the `ListenFn` wrapper (ADR-0018 route 8)?
**Short answer:** yes for the hold, the discard and the release, **under stated conditions**. Detection of a lost connection is reliable for a client that closes or resets and for a removed broker (if the transport closes its connections), and is **not** possible for a half-open peer. Without `SleepOutOfOrder` it is also blind when a second request is pipelined behind the held one; production sets `SleepOutOfOrder`, and with it that blindness did not occur.

**Evidence:** `kestrel-backends/kfake/spike/hold_test.go`, with `holdnet_test.go` (a minimal listener wrapper in the style of the production one: frames are collected as kfake reads them, stay until their response is written, a connection reports when it was lost, and a response write can be gated) and `rawproduce_test.go` (a raw Kafka client, so the tests choose when to send, close or reset). The wrapper is independent of `adapter/cluster`; it is not the production transport, and nothing in production imports it. Run with `go test -race ./spike/` in `kestrel-backends/kfake`: passed 3 consecutive runs under `-race` on Windows 11, Go 1.26.4, kfake `d6ea02a174bc`. **Linux was not run** (the half-open, reset and orphan tests depend on TCP behavior that differs by platform in detail). Production configures `kfake.SleepOutOfOrder()`; `TestHoldInProductionMode` re-runs the mode-independent tests with it, and two further tests cover what the mode changes.

**The hold used.** A `ControlKey` that calls `SleepControl` waiting on a single-resolution object (`release` and `discard` each try one compare-and-set; the loser learns the winner). A goroutine discards it when its connection is lost. The woken control returns `(nil, error, true)` for a discard, so kfake never handles the request, and `(nil, nil, false)` for a release, so kfake processes it. The control finds its connection by the claim of the production wrapper: the connection whose oldest unanswered frame is this request (exactly one must match, never a guess).

| # | Question | Verdict | Tests |
| --- | --- | --- | --- |
| 1a | Other connections served while one request is held | **Holds** | `TestHoldLeavesRequestsOnOtherConnectionsServed` |
| 1b | Same connection | **Holds as expected** (blocked in the default mode; **not blocked with `SleepOutOfOrder`**, which production sets) | `TestHoldBlocksTheSameConnectionAndKeepsOrder`, `TestOutOfOrderSameConnectionHandlesLaterRequestsWhileHeld` |
| 1c | `Cluster.Close` does not hang | **Holds** | `TestCloseWithAHeldRequestAndOtherLiveConnectionsDoesNotHang` |
| 2 | Detect loss of the connection of a held request | **Partly** | see below |
| 3 | Discard never processes; release after discard processes nothing | **Holds** | `TestDiscardedHoldIsNeverProcessedAndReleaseAfterDiscardIsInert`, `TestReleaseThatWinsIsProcessedOnceEvenIfTheConnectionLaterGoes`, `TestReleaseVersusConnectionLossRaceLeavesTheLogConsistent` |
| 4 | Release processes once, response attributed, frame stays until written | **Holds** (on the spike wrapper) | `TestReleasedHoldIsProcessedOnceAndItsResponseIsAttributed` |
| 5 | Held response write (route 5b) | **Holds**: stalls only its own connection | `TestHeldResponseWriteStallsOnlyItsOwnConnection`, `TestCloseWithAHeldWriteReturns` |
| 6 | Request read by kfake from a connection closing at that instant | **Holds with a hold; kfake applies it without one** | `TestRequestReadBeforeTheConnectionClosesIsStillApplied`, `...IsDiscardedByTheHold` |

### 1. Non-blocking

- A request held on one connection did not slow three requests (two Produce, one Metadata) on another connection (13 to 22 ms in total, with and without `SleepOutOfOrder`). A Produce to the *same partition* from the other connection is served too, so a hold **reorders across connections**: the held record landed after the later one. A scenario that holds must say what it holds; this is not a defect of the hold.
- Same connection, default mode: a second Produce pipelined behind the held one is not handled (no response in 800 ms, nothing processed, high watermark unchanged), and after release both are answered in order. With `SleepOutOfOrder` (production) the second request **is applied** while the first is held, its response waits for the first on the wire (order 1, 2), and the log order is the reverse of the request order (`second`, `first`). So the same-connection limit of ADR-0015 section 10 is real in the default mode and **not a deadlock risk in production**, but a held request on a pipelining client does not freeze the later ones: the capability characteristic must say which.
- `Cluster.Close` returned at once with a held request and live traffic on other connections, and the held client was released (it failed, as it must).

### 2. Connection-loss detection

kfake keeps reading a connection while a request on it is held (it reads the next frame ahead and only then waits for the previous response), so a close shows up as a `Read` error in the wrapper without kfake "reading" the request.

| Cause | Detectable | How, how fast | Test |
| --- | --- | --- | --- |
| Client closes (FIN) | **Yes** | `Read` returns EOF; under 1 ms | `..._ClientClose` |
| Abrupt reset (RST, `SetLinger(0)`) | **Yes** | `Read` returns the reset (on Windows `wsarecv: forcibly closed`); under 2 ms | `..._Reset` |
| Broker removal | **Yes, only because the transport closes the connections.** kfake's `RemoveNode` closes the listener and nothing else: the connection and the hold survived the removal and a released request was still answered by the removed broker (the answer was a leadership error, since `RemoveNode` reshuffles the leaders). The production wrapper's `CloseConnectionsOn` does close them; the spike mirrors it. | `..._BrokerRemoval`, `TestBrokerRemovalAloneDoesNotEndTheConnectionOfAHeldRequest` |
| Half-open peer (no FIN, no RST: a dead host, a dropped route) | **No** | a proxy blackholed the traffic and dropped the client silently; nothing was seen for 3 s and the hold stayed pending. It ends only by release, a bound, session close, or the backend side being closed. Matches ADR-0015 3a rule 5. | `TestHalfOpenConnectionOfAHeldRequestIsNotDetected` |
| A second request pipelined behind the held one, **default mode** | **No** | kfake has read both frames, stops reading, and the close is not seen for 1.5 s | `TestPipelinedRequestBehindAHoldBlindsDetection` |
| Same, **with `SleepOutOfOrder`** | **Yes** | kfake keeps reading | `TestOutOfOrderPipelinedRequestDoesNotBlindDetection` |

Condition for everything above: the wrapper owns the listener from cluster creation (`ListenFn` is a creation option) and a control can find its connection (the claim). A request that cannot be claimed uniquely (byte-identical requests on several connections, the tolerated `ApiVersions` and `Metadata` ambiguity of ADR-0013) has no connection to watch; the spike control then has `conn == nil`, and a backend must **refuse** a hold for it (fail closed), not hold it undetected.

### 3. Discard never processes

- A held Produce whose client reset: the hold discarded itself, the control answered with an error, the cluster processed **no** request past the hold (a counter placed after the control stayed 0), the high watermark stayed 0 and an independent client later saw only the record produced afterwards. A release after the discard returned the established `discarded` result, won nothing, and after 400 ms nothing had been applied.
- A release that won first is processed exactly once even if the connection goes afterwards (watermark 1, one record, counter 1); a loss after release does not undo it (3a rule 4).
- The race (60 rounds, release and reset started together, with jitter): 13 released and 47 discarded in the last run (the split varies between runs); in every round the log agreed with the resolution: a record exactly when the release won, none after a discard.
- Returning an error from a **woken** control (after `SleepControl`) works the same way as from a control that answers at once: kfake does not apply the request.

### 4. Release processes once, attributed

Two connections sent requests with the same correlation id. The held one was released after the other had been answered: exactly one response was written to the held request's connection and none to any other (attribution is by connection and correlation id), the log holds the record once, and kfake processed the request once. With the response write gated, the request was **already applied** (watermark 1) while its frame was **still pending** in the wrapper and the client had received nothing; the frame left the queue only when the response was written. That is the frame lifecycle of ADR-0015 3a. **Limit:** this was shown on the spike wrapper, which mirrors the production design; it was not run through the production `adapter/cluster` transport and its request-id engine, so `ResponseWritten` naming the request is an unverified step for #125 to prove in the sidecar.

### 5. Held write (route 5b)

A response write held after its request was applied stalled only its own connection: three requests on another connection and an admin call (`ShufflePartitionLeaders`, which runs on kfake's request loop) took about 11 ms during the hold, and the held connection's own next request was not handled until the write was released. `Cluster.Close` returned at once with a held write, both when the wrapper's write gives up on `Close` and when it ignores `Close` (kfake does not wait for its writers; an uncooperative write only leaks its goroutine until released). The cause: kfake writes each connection from its own goroutine and its response channel holds two entries. Condition: one request in flight per connection, or `SleepOutOfOrder` with at most one held write per connection.

### 6. The read-then-close race (ADR-0013, #94)

kfake does not drop such a request: in 25 of 25 rounds a Produce sent and followed at once by a FIN was **applied** though the client was gone, and kfake only then saw the end of the stream. A hold stops it: in 40 rounds (FIN and RST) no request was ever applied; in the last run 24 were already lost when the control looked, 7 were lost while held (both discarded) and 9 resets reached kfake before it read the request at all (RST discards unread data, so there was nothing to hold). Not established: the other half of ADR-0013's note, a request kfake read from a connection that a *broker removal* closes, with a hold, on the production transport.

### What this means for ADR-0015 3a and ADR-0018 route 8

- **The two tests ADR-0018 requires are satisfiable on kfake:** a hold does not block unrelated requests (1), and the loss of a data-plane connection is detected while a request is held (2), **for a client that closes or resets and for a removed broker**. Both are canaries now; neither is a backend contract yet, and the capability is **not advertised** by this change.
- **Could be advertised once its contract exists:** `HoldRequest` on `BEFORE_APPLY` for Produce (the API with a log witness), with release on signal and discard on connection loss, resolved by one compare-and-set, with the following **characteristics** stated: connection loss is detected only for a closed or reset connection (never for a half-open peer: such a hold ends by release, bound or session close); a hold reorders across connections; with `SleepOutOfOrder` a pipelining client's later requests on the same connection are applied while it is held.
- **Must be refused, fail closed:** a hold for a request the transport cannot attribute to exactly one connection (no connection to watch); a hold on a cluster whose `SleepOutOfOrder` setting is not the tested one (the default mode is blind to pipelined requests, which would silently weaken the guarantee); any claim that a half-open peer was detected; `Discarded` caused by anything not observed as a definitive close.
- **Needed in the sidecar before a contract can be written:** connection identity at stage time (#120) so that the control and the wrapper share it, the release handle (#68), and production wiring that closes a removed broker's connections (already true: `CloseConnectionsOn`). A timed release or a bound is the only way a half-open hold ends, and its assertions are bounds only (3a).
- **Route 5b (`WithholdResponse`, hold on signal):** non-blocking behavior is shown; the missing part is the contract-backed retain, release and ordering, still #58. A held write must give up on `Close` (cooperative) so that session release is prompt.

### Not established

Linux behavior (the spike was run on Windows only); `ResponseWritten` attribution through the production transport and request-id engine; holds on APIs other than Produce (a Fetch hold interacts with kfake's own long-poll waiting; OffsetCommit needs #56); more than one hold in flight at once; behavior under load; a platform-level liveness probe (TCP keepalive or a peek on the socket) that might detect a half-open peer; TLS or SASL connections.

## Addendum: the holds, now on the production transport (C2, #125, #58)

The hold addendum above was shown on the spike wrapper. C2 re-proves each verdict that decides advertising on the production transport (`adapter/cluster/transport.go`, the engine, the recorder) with real Kafka clients and the control protocol, and records what differed:

- **Both tests ADR-0018 requires pass in production code:** a held request does not block unrelated requests (`TestAHeldRequestDoesNotBlockUnrelatedRequests`; `HoldContract.aRequestIsServedWhileAnotherIsHeld` with an unmodified Kafka producer and consumer), and the loss of the data-plane connection is detected while a request is held, with the connection closed or reset and with a request pipelined behind the held one (`SleepOutOfOrder`).
- **A difference the spike did not show:** the production transport attributed a request to the connection's oldest frame, so a request pipelined behind a held one failed the recorder closed (the spike wrapper had no engine). The claim is now the oldest frame no earlier request claimed (`TestARequestBehindAHeldOneOnItsConnectionIsAttributedToItsOwnFrame`).
- **The race the spike left open** (a request kfake read from a connection that closed at that instant) is covered with the production recorder: held as lost, discarded, never applied, and not a defect. Repeating the test under the race detector found one real race in the first implementation (a bound request's frame vanished between the connection's close forgetting it and the lost set learning it); it is fixed and pinned by `TestARequestBoundBeforeItsConnectionClosedIsStillFoundByAHoldAsLost`.
- **Response retention** stalls only its own connection and survives the close (the session discards first, which wakes the blocked write); a released response is attributed to its request (`ResponseWritten` names it, on the same connection).
- **Still not shown:** Linux (Windows 11 only), TLS or SASL, a Fetch hold, many holds at once, load, and a half-open peer (not detectable).
