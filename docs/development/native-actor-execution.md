# Managed native actor execution

Status: implemented and packaged in the current development pin. The generated `ManagedQualificationTest` and pinned `PackagedManagedQualificationTest` run every admitted registered revision against kfake. The adapter shares the consumer binding contract and does not replace consumer-owned implementations or advanced external control.

## Behavior before mechanics

* Given a valid portable actor plan and a supporting executor, when started, the canonical scenario runner calls native actions in declaration order, under the stable ids the plan gave the actions, and owns every checkpoint rendezvous. Adapters do not receive checkpoints as actions. Typed observations are admitted by `ActorReportContract`, independent witnesses and oracles still decide the verdict, and the returned run retains judged evidence according to `RunPolicy`.
* Given an unsupported action/profile, an external intervention/barrier or a malformed definition, when started, refuse before provisioning a backend. Never substitute cached metadata for a declared exact Metadata exchange, or a local wait timeout for a Kafka response.
* Given a malformed or missing report, failed cleanup or cancellation, when execution terminates, no successful managed completion is fabricated. Owned clients close even after failure; no later action runs on the cancelled workload thread.
* Given queued native sends, when a negative interval or completion is requested, record actual callbacks and arrival order. An early completion fails the quiet interval. Never infer acknowledgments from sends. Independent backend evidence still judges fault and append behavior.

`ExternalRunCases` exercises the lifecycle contract with a backend double. `NativeActorSupportCases` and operation source-verification tests protect the actual source admission and implementation. `KafkaActorExecutorTest` exercises real clients against the production sidecar. The generated managed inventories qualify the registered revisions; these tests do not demonstrate real-Kafka backend fidelity.

## Consumer workflow

```java
var definition = Catalogue.list().stream()
    .filter(entry -> entry.id().equals("fetch.compaction-offset-gaps"))
    .findFirst().orElseThrow().definition();
var request = ExecutionRequest.of(definition).on(ExecutionTarget.of("kfake"))
    .policy(RunPolicy.defaults().withEvidence(RunPolicy.EvidenceRetention.RETAIN_JUDGED_EVIDENCE))
    .managed(KafkaActorExecutorProvider.REFERENCE);
try (var kestrel = Kestrel.builder().actorExecutor(new KafkaActorExecutorProvider()).build();
     var run = kestrel.scenarios().start(request)) {
    var result = run.await(Duration.ofMinutes(5));
    // Inspect result.scenario().outcome(); only Passed is success.
    // Client observations and independently judged evidence are distinct.
}
```

The module `:kestrel-adapters:kafka-actors` is packaged as the optional artifact `kestrel-kafka-actors` (#344). Native client classes remain outside the domain, application, core and public adapter signatures. The driving adapter depends only on public consumer/domain contracts and the Kafka Java client. Consumers bind their own `OperationBinding` for their own client or application (it is handed inputs only and reports what it observed; see [the consumer workflows](../guide/using/consumer-workflows.md)), or use `startExternal` to own the control lane explicitly.

## Actual source vocabulary

Do not maintain an independent list of supported operations here. The runtime authority for managed admission is `NativeActorSupport.blockers` in the optional Kafka adapter, together with the canonical definition, capability and receipt contracts. `ActorWorkload` defines the operation vocabulary; the [generated catalogue](../generated/inventory/catalogue.md) describes the actual plans. `SourceVerificationTest` checks the derived admitted operation kinds against the contract-test declarations; the successful tests recorded by `SourceVerificationRecorder` establish source-verification evidence. See [managed qualification](../guide/using/managed-actors.md#what-is-qualified-and-how-it-is-established) for the three distinct evidence claims and how to inspect the generated inventory reports.

The adapter executes native producer, consumer, transaction and administrative operations with the actual client where admitted, and exact-wire operations where the plan explicitly requires them. It must not substitute native-client behavior for an exact exchange, or vice versa. It preserves action identity and actual resource addressing, and reports observed results separately from the assertions that judge them. No adapter-private probe is required of a consumer application; producer identity observation, for example, is managed-only within the approved consumer qualification scope. A client or backend limitation is a named refusal, never an alternative execution path. Controller endpoint negotiation exists but no current backend supplies such an endpoint.

Important execution contracts:

- Deferred initialization owns its original budget. Queued work is held until initialization and begin complete; failure of initialization is distinct from failure dispatching a record after begin. A failed dispatch must account for unsent records. The canonical acknowledgement receipt separates attempted sends from records that never were attempted and correlates actual callbacks with submission identity, not cross-partition arrival order. Quiet intervals still judge actual callback arrival evidence.
- Native transaction resolution and settlement respect their declared bounds. A local deadline expiration is not an observed Kafka refusal. An honest operation failure is typed evidence when the operation contract permits it, not manufactured success. Native client retry policies must be supported or refused.
- Read receipts carry actual records, scope, isolation and required timing evidence. The canonical assertions judge readback and required log agreement; a client report never replaces an independent witness.
- Group membership and offset operations are driven by actual observed state and protocol results, not sleeps or expected answers. Preserve native client ownership and cleanup; exact-wire identities, versions and routes remain explicit where the operation requires them.
- Refusals distinguish client API limits, requirements only the consumer can supply, unimplemented behavior and conservative kfake qualification blockers. A `[kfake qualification]` blocker for an unexplained failed run is not proof of a permanent backend limitation. Extend admission only when the operation is faithfully implemented and qualified.

The implementation and migration rationale for specific operation families is recorded in [operation and evidence algebra](../design/operation-evidence-algebra.md) and the [consumer API consolidation](../design/consumer-api-consolidation.md). These historical records do not supersede accepted ADRs or the current executable contracts.

## Verification

Run `:kestrel-adapters:kafka-actors:test`, `:kestrel-bootstrap:test`, `:kestrel-tests:architecture:test`, and the relevant `:kestrel-tests:kfake-backend:test` integration cases during development. Use the full fresh build and `:kestrel-dist:verifyDistribution` for final verification, plus `compareQualification` with source and pinned reports as described in [pinned consumption](pinned-consumption.md#managed-qualification-report-and-regression-gate). Every admitted revision must pass; no refusal counts as qualification. The [Gate 3 report](../design/gate3-consumer-api-acceptance.md) records the integrated development-pin evidence, not release publication. No real-Kafka, product or release gate is waived.
