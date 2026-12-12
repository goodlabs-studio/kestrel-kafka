# Consumer API and portable scenario ownership — design proposal

**Status:** Historical design proposal for the consumer API redesign. [ADR-0022](../adr/0022-consumer-api-authoring.md) governs the accepted architectural boundary; sketches and unaccepted extensions here are not normative public signatures or a current implementation inventory. The original proposal baseline was the December 1 snapshots and workload-v3 patches (candidate `0.1.0-integration.06b1e5edf930`).

## Objective and non-goals

Make KESTREL's Kafka scenarios the product: a portable definition owns its Kafka stimulus, workload obligations and generic correctness oracles; a consumer chooses the SUT and adds its own product obligations. Use a real downstream consumer as an acceptance harness, not a dependency of KESTREL. Preserve all old coverage and fault/evidence semantics. Do not build a second scenario engine, a mandatory Kafka client abstraction, a new orchestration language, or a consumer-product-specific adapter in KESTREL. No speculative protocol operation without an inventory-backed need. Java ergonomics and language-neutral semantics are designed together. Backend SPI and sidecar wire remain distinct.

## Existing contracts to retain

ADR-0003/4/5/6/7/9/12/14/15/16/17/18/21 govern portability, capabilities, occurrence, observation, compatibility, fidelity, scheduling, ownership and fault lifetimes. ADR-0008 permits documented pre-1.0 breaks, not silent compatibility failures. Retain definition versus target separation, immutable exact catalogue revisions, typed parameter/fragment expansion, selected variants with premises, parallel/conditional/repetition steps, deadline, principal/host ownership, idempotency and operation reconciliation, bounded event replay, typed terminal evidence, and report/evidence distinction. A backend write/attempt is not a SUT receipt. Retain no-silent-pass and real-Kafka fidelity restrictions. Reuse existing `Scenario`, runner, `EventTrace`, oracles, resources, and canonical validators. Do not replace them merely for fluent syntax.

Gap at the original proposal baseline: `CatalogueWorkload` in `remote.proto` is a linear list, with one global topic/group, producer flags and a closed operation enum; `ScenarioDefinition.external_workload` is Boolean. `SignalWorkloadRequest` multiplexes barrier, checkpoint and completion. `Run` exposes string checkpoint lists. `StreamRunEvents` is already gap-free within its retained window and supplies terminal events. Workload v3 added useful operations but cannot express multiple independently progressing actors, reusable external intervention contracts or their typed reports. Catalogue metadata is currently separate from `ScenarioDefinition`. Solve these before adding more recipe-specific branches to consumers.

## Architectural boundary

| Object | Meaning / authority |
|---|---|
| Definition | Immutable Kafka experiment: logical cluster, typed parameters, workload contract, steps, evidence and assertions, compatibility requirements. No backend or SUT addresses. |
| Catalogue reference | ID + exact revision + bound arguments; resolves to definition. Never implicit latest. |
| ExecutionTarget | Backend, provisioning/security/endpoints, options, fidelity; not part of definition identity. |
| WorkloadBinding | Consumer implementation capable of executing declared operations or supplying an external app. SUT endpoint mapping belongs to consumer. |
| Extension | Consumer-authored typed fragment/intervention linked to declared seam; explicit independent provenance. KESTREL does not learn product types. |
| Run | Principal/host-owned resource, one immutable bound plan, lifecycle, budget and retained outcome. |
| Evidence | Run-scoped observations and witnesses with completeness, identity, ordering and consistency. Workload reports are claims, never substitute for independent evidence. |

Kafka generic verdict and consumer-specific verdict are distinct. A consumer passes only when both pass, its required extensions executed and product evidence is valid. A portable definition must remain meaningful on direct Kafka; a composed product extension need not. Extension cannot delete base requirements, change fault phase or weaken assertion/witness; materially changed base behavior requires a new definition revision or separately specified variant. Record base digest, bound workload/extension digest and actual target, adapter/client profile and selected variant; never label a modified experiment as the original exact definition. Secret values never appear in digests exposed to consumers, logs or reports; use existing keyed identity rules for credentials.

## Public Java surface (proposed signatures, not compilable code)

One `Kestrel implements AutoCloseable` in consumer namespace. `api.cluster`, `api.scenario`, `api.fault`, `api.workload`, `api.evidence`, `api.assertion`, `api.capability`, `api.catalogue`; separate `junit5` and `spi`. Reuse canonical immutable types where appropriate; internal ports are not consumer entry points. Publish explicit API allowlist and test ordinary imports in a separate consumer project. No duplicate DTO layer just for package purity.

```java
try (Kestrel k = Kestrel.builder().defaultTarget(target).build()) {
    CatalogueEntry entry = k.catalogue().get(id, revision);
    PortableDefinition def = entry.bind(args);
    Validation validation = k.scenarios().validate(def); // no IO/provisioning
    try (RunHandle<PortableReport> run = k.scenarios().start(def, target, binding)) {
        RunResult<PortableReport> result = run.await(deadline);
        assertPassed(result);
    }
}
```

Entry points: `clusters().open(spec, target)` throws a typed opening error; `tryOpen` returns explicit opening outcome; `scenarios().validate`, `validateBinding`, `start`, `run` (start + wait), `catalogue().descriptors/describe/instantiate`, `backends().describe`. All convenience calls use same lifecycle. `start` returns run handle with status, event cursor/stream, await condition, cancel, outcome/evidence; close cancels active owned run and joins bounded cleanup, does not rewrite terminal verdict. `await` timeout does not cancel by itself. Environment close closes only owned resources; shared registry ownership explicit. Imperative cluster handle exposes endpoints, topology/mutations, state/witness, observations, faults, finish and close. `finish` is evidence freeze, not a magical witness capture. No imperative control of a run-owned cluster by the consuming test.

Authoring: immutable `Scenario.named(...).cluster(...).workload(...).steps(...).assertions(...).deadline(...).build()`, typed `RuleRef`, `HoldRef`, `ObservationRef`, `WitnessRef<T>`, `ActorRef`, `CheckpointRef`, `InterventionRef`; factories for inject, prepare, await, capture, mutate, sequence, parallel, conditional, repeat, fragment, start/await workload and checkpoint. Builder cannot bypass canonical validator. Portable names serialize with same scope; duplicate name, stale ref, wrong witness type and invalid branch/barrier ordering are refused. General selector factories preserve API/version, topic, partition, broker, group/transaction, connection and occurrence scope. Fault phase explicit, no default conflating before-apply and after-apply; cardinality separate from occurrence scope.

Faults: canonical tracked `cluster.faults().arm(spec)` returns `ArmedRule` or `ArmedHoldRule`/`ArmedConnectionRule` (typed mechanism). `status`, `awaitMatched`, `awaitApplied`, `disarm`, `list`, `disarmAll(scope)`; `awaitHeld` returns concrete hold ID with `release`/`abort` where supported; disarm never releases existing holds. A hold handle has separate lifetime and explicit resolution result. Unknown mutation outcome reconciled, not retried with a new identity. Raw SPI injection not public ordinary path; inventory and disarm-all scope distinguish request and connection rules, residuals explicit. Preserve cancellation and ownership rules from ADR-0014/15. Java `AutoCloseable` rules disarm, do not silently release held traffic.

Workloads: `Workload<R>` with `run(WorkloadContext)` and `NativeDefinition<R>` binding typed at scenario execution; `NativeAssertion<R>` consumes typed report, no cast in ordinary user code. Arbitrary Java functions/reports are native only; portable operations/reports use closed schema and standard oracles. Both adapt to one runner, with no automatic remote serialization of Java callbacks. `LiveTrace` permits positive observations and bounded waits; `CompletedTrace` allows negative and exact-count queries only with completeness and attribution. Query factories for selected requests, response errors, fault applications, ordered events and witness state. Preserve three-valued decisions (`NOT_REPORTED` cannot become false). Assertions derive capabilities from typed mechanism/witness requirements; explicit extra requirements permitted. JUnit default fails non-pass; optional explicit inapplicable policy must remain visible in results (ADR-0016 discrepancy needs review). `assertPassed` means only PASSED.

## Remote surface and mapping

Retain Host, Operations, Sessions, Events, State, Faults, Cluster, Catalogue, Scenarios services. No new SDK needed for correctness; generated bindings sufficient. Keep existing unary/stream lifecycle where adequate. Proposed wire names below are conceptual, field numbers and final version/feature names require schema review and compatibility fixtures. Do not reinterpret or reuse reserved tags. Old workloads remain supported through an explicit lossless adapter or documented pre-1.0 incompatibility, not silently recast. Old immutable revisions remain bound to their original semantic obligations and digests; format translation separately identified.

| Java operation | Remote counterpart |
|---|---|
| catalogue describe/instantiate | Catalogue DescribeScenarioDescriptor/InstantiateScenario |
| validate | ValidateScenario; no target allocation |
| validateBinding | local consumer verifies supported operations/actor capabilities; host validates declaration and rejects mismatches at CreateRun |
| start | CreateRun, resolve Operation using idempotency and host instance |
| status, events | GetRun, StreamRunEvents |
| await condition | use GetRun + existing stream if sufficient; proposed bounded AwaitRun only if repeatable client-side races/boilerplate remain |
| actor/intervention signal | proposed typed signal oneof on versioned signal contract |
| cancel | CancelRun; terminal immutable |
| evidence | ExportRunReport summary + paged ReadRunEvidence; verify provenance |
| cluster/fault operations | existing Sessions/Cluster/Faults/State/Events; explicit scoped cleanup and concrete hold identities |

`WorkloadContract` should be canonical in bound portable definition, not only catalogue metadata (ordinary authored and catalogue scenarios follow one path). Proposed `CreateRun` accepts binding capability/profile manifest with definition and target, checks required workload features before provisioning. Declaration is consumer claim, not evidence of actual behavior. Host derives required features from known canonical fields, consumer also asserts required schema features from a versioned manifest; host refuses unknown required features. Do not accept unknown enum/oneof as success. Run continuation relies on immutable negotiated context; retain host/principal validation on every call and explicit feature requirements for newer call semantics. Validate canonical known and required features against actual packaged host. Distinguish server capability, backend capability, client driver support and Kafka negotiated versions.

Proposed `SignalRun` has oneof `ActorReady`, `ActorCheckpointArrived`, `ActorCompleted(report)`, `ActorFailed(reason)`, `InterventionCompleted(report)`, `InterventionFailed(reason)` plus existing external barrier where necessary. Envelope: host instance, run ID, instance ID, signal sequence or idempotency token and feature set. Server records accepted transition before acknowledging; duplicate exact payload idempotent, changed replay refused; stale occurrence refused or replay exact immutable receipt. Never execute external side effects on server replay; consumer uses stable intervention identity, tracks action result or fails unknown outcome; no claim of exactly-once external side effects. Existing SignalWorkload v1 adapter allowed only for single-actor/no-extension definitions with exact old semantics. Run events add typed actor/checkpoint/intervention transitions, retain terminal and replay-loss contract. Bounded wait, if needed, returns observed revision and satisfied/terminal/timed-out (not verdict); no resources acquired on waits, cancellation ends wait not run. Use GetRun authoritative state and event stream with replay cursor; do not infer success from EOS or lost events.

Distribution: retain pinned verified host and coordinated artifact identity. Provide one-command verified install, runnable host packaging and versioned Go bindings module as deliverables; no mandatory SDK. Java artifact coordinates and platform selection follow ADR-0008 review; do not add a second distribution pipeline. Test installed distribution in clean consumer with Java and generated Go stubs. Never publish candidate pin or release without owner authority.

## Functional acceptance drivers

Implementation is one coordinated behavioral program; order by reusable capability, not API endpoint count. Downstream acceptance cases are concrete witnesses, not exclusive requirements. See companion portable-workload-contract.md. Reuse W1–W20 in api-workflows.md; validate all workflows at design review, including negative, remote unknown-operation, cancellation, backend portability and native vs portable typing. Candidate proof is not release proof. Do not increase KESTREL real-Kafka fidelity claims without differential evidence.

| Driver | Downstream acceptance example | New contract / behavior |
|---|---|---|
| P1 | existing eight migrated wrappers | no regression, exact identity, no recipe ID switch, Java and remote packaged consumer |
| P2 | a cooperative rebalance preserves partial assignment as a member is added and removed; a leaving member triggers a rebalance the remaining member completes | actor membership lifecycle, callback assignment history, deterministic group checkpoints, independent group witness |
| P3 | a coordinator move during an offset commit applies the retry exactly once; a coordinator move during a rebalance errors | active membership, request-triggered mutation, actual error, offset frontier, no synthetic substitution |
| P4 | in-flight batches of one producer keep order when the first response is held; repeated leader flips keep ordering and exactly-once | multiple outstanding operations, hold/release, ordered acks and exact per-partition logs |
| P5 | a lost AddPartitionsToTxn response after apply is idempotent; a lost EndTxn abort response after apply closes the transaction; a transactional consume-process-produce loop | multi-phase classic transaction, true applied/lost response, terminal state, markers, read_committed and atomic offsets |
| P6 | implicit AddOffsets commits offsets atomically; implicit partition enrolment commits and aborts | negotiated transaction v2 premises, exact API versions, no classic enrollment calls, same atomic oracle |
| P7 | a fetch session survives a leader move; an offset out of range after a truncating election follows the client's reset policy | session/epoch sequence, physical offsets, retained range, explicit reset policy |
| P8 | a group coordinator move is repaired while the consumer's service discovery is unreachable; a static member resumes across a proxy restart | deterministic external intervention and independent product verdict; base scenario still direct-runnable |
| P9 | every supported API version; an out-of-order sequence on the wire is relayed and the route survives | typed exact-version wire operations, split generic outcomes from the consumer's support matrix; no arbitrary opaque request DSL |
| P10 | a real rolling restart keeps the producer exactly-once and the consumer group continuous | retain product real-cluster qualification until managed real backend proves matching multi-broker stimulus/fidelity |

For every driver: BDD Given/When/Then, direct baseline and proxy overlay, positive and deliberate oracle-negative test (wrong route/actor, no fault, duplicate/missing record, stale epoch, omitted intervention, incomplete evidence); invalid/unsupported fails before effect, no silent skip, cancellation cleanup, bounded deadlines. Exact version and API traffic premises must be measured, not inferred from chosen client options. Product negative controls cannot be deleted just because generic catalogue passes. Keep the consumer's existing test IDs, tags, test matrix, all prior obligations. No blanket replacement on name similarity. Use the consumer's test inventory to identify every eligible scenario and measure migration by definition ownership separately from backend replacement.

## Review and delivery gates

1. Approve the semantic proposal and ADR amendments before public signature/schema implementation. Resolve lifecycle discrepancies (fault disarm scope; JUnit inapplicable; typed mechanism/origin) and compatibility plan. Finish method/field mapping against actual candidate checkout; examples here are target sketches, not compiled API.
2. Implement vertical capabilities with acceptance first in KESTREL, paired downstream drivers. Run existing contract suite plus new Java/Go contract rows. Complete workload actor/composition API across both surfaces before wide recipe conversion; do not introduce per-recipe branches in consumer adapter. Product interventions only in the consumer. No per-test human approvals after agreed contracts, except genuine architectural/product conflict, compatibility surprise or unsatisfied acceptance.
3. Migrate inventory in batches within same coordinated implementation program. Source/body and helper equivalence audit for each row, direct/proxy execution, preserve coverage, retain real backend tests and the late-answer product seam. Make ownership inventory machine-checked and update final ledger on actual release adoption.
4. Fresh `./gradlew build -Pkestrel.verify.fresh`, `:kestrel-dist:verifyDistribution`, generated binding checks, packaged direct Go/Java acceptance and reproducibility; the consumer's own unit, format, vet, catalogue-check and required suites. Candidate status and official release status separate. Track F-CONN-1 as unresolved; instrument handshake origin, connection identity, request/response boundaries and terminal failure, no retry-to-green policy. No publish/merge/tag by agent.

Open decisions: exact wire migration/version numbering; public package/module placement and binary compatibility; typed raw-operation coverage versus generic extension; actor/report bounds; whether existing stream suffices for bounded await; real backend feature schedule; owner product dispositions in the consumer. These are design review items, not permission to weaken accepted semantics.
