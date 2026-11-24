# Protocol-test capability traceability

Which KESTREL capability unblocks which ORKA protocol tests, and how far each has been verified. The ORKA side is
`orka-lite-protocol-tests/docs/kestrel-needs.md` (the 14 asks) and `docs/kestrel-integration-matrix.md` (every blocked
test, with the ask numbers it needs). This file is the KESTREL side and says only what has been verified here.

## The four states

A capability moves through four states, tracked separately and never inferred from each other:

| State | Meaning |
| --- | --- |
| `blocked` | no faithful, verified implementation exists yet. The reason is stated. |
| `implemented` | the code exists (Java, remote API, backend). Nothing says it is correct yet. |
| `contract-verified` | a KESTREL contract (`kestrel-tests/backend-contract`, a Go test, or a `contracts.tsv` row in both suites) proves the behaviour against the real sidecar with an unmodified client. The capability may now be advertised. |
| `ORKA-verified` | the original ORKA test, with its stimuli and assertions unchanged, passes against a pinned KESTREL. A passing KESTREL contract is never evidence for this state. |

Only the ORKA repository can move a capability to `ORKA-verified`; every row below is therefore `not yet` there until
the pinned-consumption run (#122) reports it.

## Facts established while reading KESTREL HEAD against the needs document

- `return_error` is not limited to Produce codes 7 and -1: the sidecar already advertises typed before-apply errors for
  Produce, OffsetCommit, FindCoordinator, OffsetFetch, ListOffsets, Heartbeat, JoinGroup, SyncGroup, InitProducerId, the
  four transaction APIs and Fetch (`kestrel-backends/kfake/adapter/capability/capability.go`).
- The sidecar does not advertise `state.guarantee.atomic-at-frontier`; it advertises `state.guarantee.at-least-frontier`
  only. The "reconcile atomic-at-frontier" housekeeping item of the needs document concerns no advertisement made by
  this repository.

## Capabilities

| Ask | Capability | Implemented | Contract-verified | ORKA-verified | Notes |
| --- | --- | --- | --- | --- | --- |
| 2 | After-apply typed errors: Produce 7 and 20, OffsetCommit 7 (`fault.after-apply-before-response.error.api-N.code-M`) | yes | Go: `adapter/control/after_apply_error_test.go`, `adapter/cluster/substitute_test.go`; Java: `AfterApplyFaultContract`, `OffsetCommitFaultContract` against the sidecar (pending the run recorded below) | not yet | Enables `TestIdempotentProducerRetryAfterAmbiguousFailureDoesNotDuplicate`, NOT_ENOUGH_REPLICAS_AFTER_APPEND, OffsetCommit `RequestTimedOut`. Other APIs and codes are blocked: no contract drives them yet. |
| 1 | Typed before-apply errors beyond the earlier set: Produce 5, 19, 20, 29, 45, 46, 47, 120; Fetch 74, 100, 103; ListOffsets 74, 78 | yes | Java: `FaultExecutionContract`, `FetchFaultContract`, `ListOffsetsFaultContract` against the sidecar with unmodified Kafka clients | not yet | Produce 46 is proven separately because a Kafka client acknowledges it as a duplicate: the client acknowledges, the response the backend wrote carries 46 and names the fault, a native Produce (`NativeProduceProbe`, hand-encoded, no client) reads 46, and the log shows the faulted request was not applied. The ORKA `DuplicateSequence` invariants are ORKA's to run. |
| 1 | Per-resource partial errors, before apply (`fault.before-apply.partial-error.api-N.code-M`): Produce 10, OffsetCommit 12 | yes (Java, control and remote protocol, sidecar) | Java: `PartialErrorContract` against the sidecar (raw two-partition requests read as encoded, state witnesses); Go: `adapter/control/partial_error_test.go`, `adapter/cluster/partial_test.go`; remote rows C145 and C146 in both suites | not yet | **No bites test yet** for `PartialErrorContract` (the in-memory double does not model it), so the contract is not shown to catch a flaw. Other codes, Fetch, Heartbeat/coordinator and transaction APIs, and a group selector on the remote rule are not built. |
| 1 | Top-level Fetch session errors (`fault.before-apply.error.api-1.code-70`, `.code-71`, answered as the response's own error code, Fetch v7+; a Fetch below v7 cannot say it and is not answered) | yes (sidecar) | Java: `FetchFaultContract` against the sidecar with an unmodified consumer, which drops its session and still reads every record | not yet | **Not built**: CreateTopics/CreatePartitions/DeleteTopics NOT_CONTROLLER and quota; PushTelemetry. Not on the remote catalogue as a separate row: the code is an ordinary `ReturnError` cell. |
| 3 | Reversible node availability (`cluster.mutation.set-broker-availability`), crash (`.crashed`), connection statistics (`state.read.connection-stats`), the close reasons `BROKER_UNAVAILABLE` and `BROKER_CRASHED` | yes (Java, control and remote protocol, sidecar) | Java: `BrokerAvailabilityContract` (+ bites) against the sidecar; Go: `adapter/control/availability_test.go`, `connection_stats_test.go` (race detector); remote rows C139 to C144 in both suites | not yet | Restart with identity and filesystem recovery are not modelled and not claimed. ORKA `SetNodeAvailable`, `CrashNode` and `ConnStats` tests are unblocked in capability; none has run. |
| 4 | Holds on more APIs; explicit capture and replay | no | no | not yet | blocked: not started |
| 5 | Counted triggers with a completion barrier: `fault.before-apply.mutation.api-0.move-leader` (Produce, leader move) | yes (Java, control protocol, sidecar); **not on the remote API** | Java: `MutationTriggerContract` against the sidecar; Go: `adapter/control/mutation_trigger_test.go` (race detector) | not yet | Not built: Fetch, Heartbeat, TxnOffsetCommit and AddPartitionsToTxn as the triggering API; coordinator and transaction-coordinator moves (kfake has only a global rehash); the after-apply phase; the remote projection of a mutation rule (`FaultAction` has no mutation member). Those ORKA tests stay blocked. |
| 6 | Advertised API version ceilings per broker and cluster-wide (`cluster.mutation.set-api-version-ceiling`) and the ApiVersions handshake fault (`fault.before-apply.error.api-18.code-35`) | yes (Java, control and remote protocol, sidecar) | Java: `ApiCeilingContract` against the sidecar (hand-written ApiVersions and Metadata v5 on raw connections); Go: `adapter/control/api_ceiling_test.go` (race detector); remote rows C147 and C148 in both suites | not yet | A ceiling lowers only what is advertised: it never raises, closes nothing and enforces nothing. A handshake fault takes precedence and leaves the ceiling in place. Not built: handshake codes other than 35, the future-version ApiVersions stimulus as a separate cell, the bites test does not cover the handshake test (the double has no rule engine for it). `ApiCeilingContractBitesTest` catches seven flaws for the ceiling itself. The fault fails closed when two connections send byte-identical ApiVersions at once (existing ambiguity rule). |
| 7 | Typed response patches at before-send (`fault.before-send.patch.api-N.<op>`): Metadata `drop-broker`, `rewrite-broker`, `set-leader`, `set-partition-error`; Produce `set-throttle` | yes (Java, control and remote protocol, sidecar) | Java: `ResponsePatchContract` against the sidecar (hand-written Metadata and Produce read as encoded, the cluster shown unchanged by the next answer); Go: `adapter/control/response_patch_test.go` (race detector); remote row C150 in both suites | not yet | **Not built**: FindCoordinator per-key errors and LEADER_NOT_AVAILABLE-for-N-answers need the patch on those APIs plus the lifetimes (the lifetimes exist, the FindCoordinator patch does not); broker reordering; Fetch high-watermark and last-stable-offset patches; offline-replica fields; throttle on Fetch (the operation exists, no cell is advertised); complete captured-response replay (ask 4). Bites test: `ResponsePatchContractBitesTest` (five deliberate flaws caught). |
| 8 | Topic recreate (a new incarnation: empty log, no inherited commits: `TopicIncarnationContract`, existing); per-topic config, with `max.message.bytes` **enforced** (`cluster.topic.config.max-message-bytes`, derived from the topic spec); compaction | partly: recreate and config exist; enforcement is new | Java: `TopicLimitContract` against the sidecar (the broker itself refuses a batch over the limit with MESSAGE_TOO_LARGE and applies none of it); Go: `adapter/control/topic_config_test.go` | not yet | kfake stores topic configs and enforced none, so the wrapper enforces `max.message.bytes` for an acknowledged Produce on the batch as it arrives (compressed, as Kafka does), for topics created with the config; a limit altered later by a client is not tracked; an acks=0 Produce has no response and is not enforced. **Compaction is blocked**: kfake has no compaction and none was written. |
| 9 | Transaction-state witness; broker transaction timeout | no | no | not yet | blocked: not started |
| 10 | Controller control; follower and preferred-replica hints | no | no | not yet | blocked: not started |
| 11 | Frame corruption of one answer (`fault.before-send.patch.api-N.wrong-correlation-id`, `.garbage-body`, `.truncate`; Metadata and Produce) | yes (Java, control and remote protocol, sidecar) | Java: `FrameCorruptionContract` against the sidecar (the frame read as bytes); Go: `adapter/control/frame_corruption_test.go`; remote row C152 in both suites | not yet | **Not built**, still blocked: listener accept-then-silence with fire evidence, fragment and throttle faults, TLS handshake counters, runtime certificate swap, runtime SCRAM password change. **No bites test** for `FrameCorruptionContract` yet. |
| 12 | Live advertised-host change (`cluster.mutation.set-advertised-host`): the host reported for one live broker in Metadata, FindCoordinator and DescribeCluster changes, the port, the listener and every open connection do not, and restoring brings the original back | yes (Java, control and remote protocol, sidecar) | Java: `AdvertisedHostContract` against the sidecar (Metadata read by hand on the wire); Go: `adapter/control/advertised_host_test.go` (race detector); remote row C151 in both suites | not yet | Representation only (the answers); a client that refreshes metadata dials the new host, which the test must make resolve to the listener. FindCoordinator and DescribeCluster are rewritten by the same code but only Metadata is read by a contract. **No bites test** for `AdvertisedHostContract` yet. |
| 13 | Session options (`transaction.version`, `auto.create.topics.enable`, `group.max.size`) | yes, by existing mechanisms: `ClusterSpec.broker_settings` (raw, passed to kfake), `topic_auto_creation` and `kafka_release` | Go: `adapter/control/broker_settings_test.go` proves `group.max.size=1` is honoured (the second member is refused with GROUP_MAX_SIZE_REACHED); `TopicsContract` proves auto-creation | not yet | `transaction.version` is a kfake feature level, not a broker setting: a classic (version 0) protocol is what a release below 4.0 (the sample 3.7) gives, and the newer protocol is not exercised here. |
| 14 | Direct dial to a backend listener and a native ApiVersions read | yes, by existing mechanisms: the opened session returns the bootstrap addresses, which are the listeners | Java: `ApiCeilingContract` and `NativeProduceProbe` dial them and read hand-written ApiVersions, Metadata, Produce and OffsetCommit; Go: `api_ceiling_test.go` rows C147 and C148 do so through the remote API | not yet | `ClusterSpec.endpoints` (bind host, advertised host, base port) is proven by `EndpointsContract`. |

Per-test attribution is the ORKA matrix's (each blocked test names the asks it needs). A test is unblocked only when
every ask it names is `contract-verified`, and is done only when it is `ORKA-verified`.

## Open verification item: an intermittent trace-delivery timeout

During the first full `./gradlew build` after the after-apply work, `KfakeBackendContractTest.ofTwoOverlappingRulesTheEarliestArmedDecidesAndTheOtherIsOnlyMatched` failed once with `the trace is delivered up to the last event of the traffic (19)`: the probe did not reach sequence 19 within 10 s. It is **not explained**.

- It passed on a clean rerun of the class, in 25 of 25 isolated repetitions, and in 25 of 25 repetitions while the Go race-detector suites ran next to it.
- The symptom differs from #203 (`IllegalArgumentException: null frame before EOS`), so it is not shown to be #203 and is not shown to be unrelated to it.
- The sidecar retains 16 events in these contracts, and the failing probe needed 17 events from its arming cursor; a subscriber that falls behind that window is told the beginning is gone (`ObservationLost`), which `awaitSequence` reports as `false` with no other message. That is a **hypothesis**, not a finding.
- What changed: the failure message of every trace-delivery assertion now carries the subscription's error and the number of events delivered, so the next occurrence names its cause. No timeout was raised and no assertion weakened.
- Until the cause is known the initiative is not declared fully verified.

## Open verification item: a load-sensitive stall contract (#257)

In the full-class run after the trigger work, `KfakeBackendContractTest.aBlackholeStopsBothDirectionsAtTheirBoundaries` failed once with `a blackhole: the reply is not complete`; it passed 15 of 15 in isolation. This is the failure #257 describes (the contract judges a stall by when the test thread looked, not by when bytes arrived). It is not caused by the changes of this branch as far as isolated repetition shows, and it is **not fixed**: it is the open issue, and no assertion was weakened or skipped here.

## Cross-cutting capability: rule lifetimes

| Capability | Implemented | Contract-verified | ORKA-verified | Notes |
| --- | --- | --- | --- | --- |
| Counted (`fault.lifetime.counted`, the next N matching requests) and persistent (`fault.lifetime.persistent`, every one until disarmed) rules, on every action that fires per request | yes (Java, control and remote protocol, sidecar) | Java: `RuleLifetimeContract` against the sidecar; Go: `adapter/control/rule_lifetime_test.go`; remote row C149 in both suites | not yet | Serves ORKA ask 1's "counted (N times) arming" and the "LEADER_NOT_AVAILABLE for N answers" Metadata stimulus once patching exists. A hold or a mutation trigger fires once and is refused if it repeats. Bites test: `RuleLifetimeContractBitesTest` (four deliberate flaws caught). |

