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
| 1 | Typed before-apply errors beyond the earlier set: Produce 5, 19, 20, 29, 45, 47, 120; Fetch 74, 100, 103; ListOffsets 74, 78 | yes | Java: `FaultExecutionContract`, `FetchFaultContract`, `ListOffsetsFaultContract` against the sidecar with unmodified Kafka clients | not yet | Produce 46 DUPLICATE_SEQUENCE_NUMBER is **not** advertised: a Kafka client reads it as the acknowledgment of a duplicate, so no client reports it and this contract cannot prove it (needs a different proof, residual for ORKA `DuplicateSequence`). |
| 1 | Per-resource partial errors; top-level Fetch session errors (70, 71); CreateTopics/CreatePartitions/DeleteTopics NOT_CONTROLLER and quota; PushTelemetry | no | no | not yet | blocked: partial errors need a request-path split (the affected resources must not be mutated), see ADR-0015 amendment; the others are not started |
| 3 | Reversible node availability (`cluster.mutation.set-broker-availability`), crash (`.crashed`), connection statistics (`state.read.connection-stats`), the close reasons `BROKER_UNAVAILABLE` and `BROKER_CRASHED` | yes (Java, control and remote protocol, sidecar) | Java: `BrokerAvailabilityContract` (+ bites) against the sidecar; Go: `adapter/control/availability_test.go`, `connection_stats_test.go` (race detector); remote rows C139 to C144 in both suites | not yet | Restart with identity and filesystem recovery are not modelled and not claimed. ORKA `SetNodeAvailable`, `CrashNode` and `ConnStats` tests are unblocked in capability; none has run. |
| 4 | Holds on more APIs; explicit capture and replay | no | no | not yet | blocked: not started |
| 5 | Counted topology triggers with a completion barrier | no | no | not yet | blocked: not started |
| 6 | Per-node and cluster API ceilings; ApiVersions handshake faults | no | no | not yet | blocked: not started (#66) |
| 7 | Metadata and FindCoordinator rewriting; field patches | no | no | not yet | blocked: not started (#59) |
| 8 | Topic recreate with a new id; compaction; topic config | no | no | not yet | blocked: not started |
| 9 | Transaction-state witness; broker transaction timeout | no | no | not yet | blocked: not started |
| 10 | Controller control; follower and preferred-replica hints | no | no | not yet | blocked: not started |
| 11 | Wire and listener faults; TLS counters and certificate swap; SCRAM change | no | no | not yet | blocked: not started |
| 12 | Live advertised-host change | no | no | not yet | blocked: not started |
| 13 | Session options (`transaction.version`, `auto.create.topics.enable`, `group.max.size`) | no | no | not yet | blocked: not started |
| 14 | Direct dial to a backend listener | no | no | not yet | blocked: to confirm against `ClusterSpec.endpoints` |

Per-test attribution is the ORKA matrix's (each blocked test names the asks it needs). A test is unblocked only when
every ask it names is `contract-verified`, and is done only when it is `ORKA-verified`.
