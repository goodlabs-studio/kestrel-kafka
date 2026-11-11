# kfake feasibility spike

**Issue:** [#3](https://github.com/goodlabs-studio/kestrel-kafka/issues/3)
**Question:** Can kfake satisfy KESTREL's deterministic fault-execution needs through its **public API**?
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
