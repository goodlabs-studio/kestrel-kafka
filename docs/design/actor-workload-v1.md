# Portable actor workload v1 (candidate)

**Status:** historical design record of a candidate increment. The accepted contracts are [ADR-0012](../adr/0012-scenario-runner.md), [ADR-0017](../adr/0017-remote-control-api.md) and [ADR-0022](../adr/0022-consumer-api-authoring.md), and the [ADR index](../adr/README.md) states their implementation status. For current behavior see the [managed actors guide](../guide/using/managed-actors.md) and the [remote API reference](../reference/remote-api.md), not this page.

Implementation increment of the consumer API and portable workload proposals.
Not the final Java API, general composition model, or complete portable workload API.

Every action has a stable id (the id form) or is identified by its one-based position (the legacy-ordinal form the catalogue revisions keep), and every reference to an earlier action, every receipt and the completion list use the plan's own form; see [the portable model revision](java-remote-mapping.md#the-portable-model-revision-issue-525-s5).

A concrete remote `ScenarioDefinition.workload.actor_plan` (the `WorkloadContract` union) describes one topic, named
native client actors and a finite ordered control lane. Producers can have several
outstanding operations; group members poll concurrently until explicitly closed.
The actor identity is not a broker connection. Every actor must open once and
close once; every asynchronous batch must be joined; partition bindings must be
introduced before use. The operation vocabulary is closed and bounded. This
version supports classic group clients, non-idempotent manual-partition producers,
metadata, assignment and callback observations, asynchronous Produce, readback,
and checkpoints. A native binding evaluates the declared client obligations and
only signals completion after they pass. The host independently evaluates the
backend evidence; actor diagnostics are not a substitute for its verdict.

Actor plans are part of the definition digest, including action order and client
expectations. Clients explicitly negotiate `scenario.actor-workload.v1`; old
catalogue consumers continue receiving the original linear workload definitions.
New step and oracle features are `scenario.await-hold.v1`,
`scenario.assert.group-churn.v1`, and (S19b: the partition window is a count scoped to a partition) `scenario.assert.partition-count.v1`.
The host validates the concrete definition, actor lifetimes, partition bounds,
checkpoint correspondence and unknown nested actor fields before allocating a run.
Actor v1 currently refuses variants/fragments and structured engine branches.

A checkpoint stops the control lane, not live consumer polls or queued Produce.
Live boundaries may capture witnesses; they cannot be treated as quiescent points
for arming or mutating the backend. `AwaitHold` waits for the backend's actual
fault application without releasing it. `ReleaseHold` retains the existing hold
lifecycle and semantics. This permits explicit synchronization with a held head
request instead of sleeping to guess whether the hold was established. A bounded
negative callback interval is an experimental obligation, not a readiness wait.

## Proving cases

* `consumer.cooperative-member-churn@1`: two classic cooperative members, exact
  partial revocation, disjoint assignment, consumption before/during/after churn.
* `consumer.explicit-member-leave@1`: explicit leave, surviving member and stable
  assignment, observed leave/join/sync, no rediscovery, successful consumption.
* `produce.held-head-pipeline@2`: a held applied head, no early callback, ordered
  completion, high-watermark and exact-log witnesses, bounded Produce count.

The group oracle uses ordered group/topology witnesses and complete typed request
attribution; the count scoped to a partition refuses incomplete attribution. These
windows rely on the declared workload boundaries (AT_LEAST_FRONTIER does not
mean an atomic snapshot). No claim is made that all external traffic is paused.

Next capabilities: exact-wire and transaction actors, more general concurrent
operation handles and actor reports in retained remote evidence, explicitly
negotiated external interventions, Java consumer API facade and typed authoring.
Until then, the existing imperative tests remain authoritative for those cases.

The candidate is not runtime-qualified by source inspection. Native direct and
proxy runs and the host/binding tests are required before adoption.

## Transaction actor extension (candidate)

`scenario.transaction-actors.v1` adds an independent native transactional
producer role, explicit begin and end (commit/abort, not a Boolean default), a
bounded initial end and optional bounded retriable-error recovery, bounded
synchronous Produce, fresh committed/uncommitted readbacks, and bounded negative
committed reads. The same actor may run successive transactions; nesting,
transactional Produce outside an open transaction, and closing with an open
transaction are invalid. No asynchronous transaction-end or transaction-offset
operation is claimed by this increment. The new fields and oracles are part of
the definition fingerprint; old actor definitions retain their encoding.

TransactionRequestOracle selects observed requests by API and actual wire
transactional ID, optionally EndTxn intent and a starting witness frontier.
Every application of a named fault must match a selected request and exact
fault count. Missing transaction identity/intent is undecidable, not absence.
The oracle is independent of any client report. ExactLogOracle establishes
physical records and committed visibility, including the empty committed log
before a subsequent transaction. Client readback and EndTransaction outcomes
are still enforced by the workload binding, not a host-retained actor report.

Acceptance drivers: acknowledged abort finality, lost EndTxn(commit) response,
lost EndTxn(abort) response followed by same-producer recovery, and three
CONCURRENT_TRANSACTIONS errors with at most ten AddPartitionsToTxn attempts.
Qualification must exercise direct and proxied native clients; no consumer-product-specific
scenario logic is introduced in the framework. All are classic transaction
protocol (Kafka 3.7 target). Exact-wire, concurrent transactional end, EOS
consume-process-produce, product interventions and Java facade remain open.

### Controller advertisement and receiving-controller routing (source candidate)

`scenario.controller-exchange.v1` adds a bounded `ControllerExchange`: an exact all-topics Metadata v12 observation (retained connection per actor, expected controller present once in the returned broker directory), or a native CreateTopics operation. The same native actor keeps its client and refreshes Metadata when requested. Each attempted creation has a distinct declared prefix and monotonic attempt suffix; no retry replays an uncertain topic creation. A native successful response must correspond to one successful actual CreateTopics write to the expected receiving broker. The action-indexed receipt reports broker, actual successful topic and attempt count, not independent proof of execution. `ControllerCreateOracle` requires a complete correlated backend response naming that topic and success, receiving broker, and (when different) the actual causally related controller delegation event naming the native controller. First-attempt success also requires exactly one backend CreateTopics request in its window. Missing or ambiguous responses fail closed. Advertisement is a before-send patch on Metadata/DescribeCluster; do not conflate it with a native controller mutation. Existing broker settings are included in catalogue definitions and fingerprints, so real startup settings (e.g. `group.max.size=1`) can be stimuli rather than fabricated fault outcomes. This implementation is pending behavioral qualification.
