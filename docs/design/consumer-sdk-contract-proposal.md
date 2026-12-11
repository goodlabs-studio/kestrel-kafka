# Consumer SDK — contract-first implementation boundary

**Status: Accepted by the owner for the SDK tranche (PRs #351 to #354); implemented and verified as described under Implementation status at the end.** The sections below distinguish four things: the accepted architectural contracts (Design decisions), implemented and verified behaviour (Implementation status), representational contracts that no backend supports yet (`BROKER` origin, further mutation-result kinds), and remaining work (#338, #57, #340). Issues #337, #338, #340, #341, #143 and #344–347. This is the design of the product, not an initial-release scope decision. The Java additions and explicitly proposed remote schema additions in the same change are a skeleton, not implemented capabilities. Existing accepted ADRs and executable behavior remain authoritative until amended. Do not merge, publish or advertise the skeleton as a usable SDK.

## Design decisions

1. Extend `Kestrel.catalogue()`, `Kestrel.scenarios()`, `ScenarioBuilder`, `RunHandle`, `ExternalRun` and the existing imperative cluster handle. Do not create a second SDK facade, scenario language, run service, result hierarchy, or execution engine. `PortableScenario`, `Step`, `Assertion`, `ActorWorkload`, compatibility selection, capability requirements and the canonical runner remain the semantic vocabulary. Preserve `start`, `startActors`, native callbacks, direct clusters and the external control lane.
2. **Hybrid managed execution, in the owning JVM.** Register exact executor identities locally in Java or in the host. The first provider is the optional Java Kafka adapter, extended with reusable exact-wire operations in that adapter (separate internal native-client and wire-operation components as needed). The same provider runs in an embedded SDK or host. No mandatory subprocess, second remote executor protocol, or full interpreter in another language. Consumer-owned clients in any language continue using the existing external lane. A future provider or subprocess is a new adapter, not a new engine. Keep Kafka client dependencies out of the domain, application and base SDK; the host must not require the optional adapter merely to start. Assembly/distribution of the optional adapter must support explicit opt-in in both composition roots, without deciding publication or release scope.
3. One provider owns a complete typed actor plan for one run, even if it delegates some operations to an internal exact-wire component. No independent providers sharing actor state, or automatic action-by-action fallback between clients. A native operation means the specified client's behavior (including retries, async callbacks, group membership and transactions); an exact-wire operation means the stated request fields and protocol behavior. Do not replace one with the other just to make an experiment execute. Existing actor vocabulary is the finite operation contract; extend it coherently with typed observations and tests when justified, not with arbitrary executable commands or recipe-specific dispatch. The executor does actual I/O; the engine owns order, checkpoints, receipt admission, independent witnesses and verdicts. Classify all existing typed plans by native-client, exact-wire, consumer-owned, execution-independent or mixed obligations (multiple classifications allowed); include actual client profiles, unsupported actions, and evidence needed. Do not mandate a native implementation for every language or count structural admission as execution support.
4. Separate unbound catalogue metadata, concrete definitions, structural inspection, binding preflight and actual execution. Discovering a definition or provider proves none of the latter. An exact revision is immutable in semantic meaning; a changed experiment receives a new revision, never an implicit latest selection. Keep the existing `Catalogue.Entry` and `Fragment.Parameter` model; string/integer constraints and text substitution are the current parameter vocabulary, not a promise of arbitrary typed expression evaluation.
5. Compose by adding steps at named checkpoint pauses and appending assertions, not by replacing base steps or reinterpreting actor ordinals. Authored experiments use the same model and validation. Consumer callbacks remain local to native/external bindings and are not serialized into the portable definition. Managed execution with an external intervention or barrier is explicitly unsupported; use the external lane. Arbitrary new synchronization mechanisms are not implied by this proposal.
6. Do not conflate execution success, workload completion claims, protocol observations and independently witnessed state. No unknown result, unsupported binding, missing causal evidence or incomplete required trace may be treated as Passed. Use the existing run/result types and outcome classifications; no new verdict implementation.

## Consumer and service contracts

| Capability | Java | Remote v1 | Canonical owner |
| --- | --- | --- | --- |
| Discover unbound definitions | `CatalogueAccess.listDescriptors`, `describe(Reference)` | `Catalogue.ListScenarioDescriptors`, `DescribeScenarioDescriptor` | `Catalogue.descriptors/describe` |
| Bind parameters | `CatalogueAccess.instantiate(Reference, Map)` | existing `InstantiateScenario` | `Catalogue.instantiate` |
| Inspect portable structure | `ScenarioAccess.validate`, `inspect` | existing `ValidateScenario` | `ScenarioValidation` and existing derived requirements |
| Additive composition | `ScenarioAccess.compose`, `ScenarioExtension` | `ComposeScenario` | `ScenarioValidation.compose` |
| Author | `ScenarioBuilder` incl. `include`, `buildExternalPortable`, existing `buildPortable(actors)` | existing `ScenarioDefinition`, parameters/fragments and validation | `Fragment.expand`, domain model and validation |
| Discover managed providers | `Builder.actorExecutor`, `managedExecutors` | local `KestrelHost.start` overload; `ListManagedExecutors` | `ManagedExecutorRegistry` |
| Preflight and start managed | `validateManaged`, `startManaged` | `ValidateManagedRun`, `CreateManagedRun` | `ManagedActorExecution`, existing runner |
| External workload | existing `validateBinding`, `startExternal`, `ExternalRun` | existing `CreateRun`, `SignalWorkload` | existing external control and receipt admission |
| Observe/control run | existing handle state, steps, await, cancel, close | existing GetRun, StreamRunEvents, CancelRun | existing run lifecycle and progress |
| Identity and evidence | `RunHandle.provenance`, `ExternalRun.provenance`, existing result/evidence retention | existing provenance, export and evidence read; additive managed provider identity | admitted definition, selected backend, actual execution and canonical capture |
| Direct mutation result | `ClusterHandle.mutations().executeWithResult` | `Cluster.ExecuteMutationWithResult` | existing cluster mutation guard and backend result contract |
| Typed fault evidence | `ScenarioEvent.FaultApplied.mechanism/errorOrigin` | additive optional fields on `ObservedEvent.FaultApplied` | actual backend instrumentation and trace contracts |

### Catalogue and authoring

`Reference` is an exact `(id, revision)` pair; do not interpret revision as an ordered number or version range. Descriptor snapshots are deterministic (sort by id, then revision), contain every locally registered revision, include required parameters without defaults, and do not instantiate a definition to obtain its metadata. If a bounded remote snapshot cannot be returned, return the established typed limit refusal, not silent truncation. Existing List/Describe behaviors are retained. Descriptors report declared workload form only (`NONE`, `EXTERNAL`, `LEGACY_PHASES`, `ACTOR_PLAN`); currently the built-in catalogue requires workload. No client/target filtering in the new metadata listing. A known recipe may have no supported binding. Unknown exact reference is a not-found lookup; missing/unknown/invalid arguments are invalid input. Bind through the existing parameter checks, retaining all canonical bound arguments (including defaults). Use one registration source for descriptors, lookup and instantiation; do not introduce a handwritten second catalogue index.

`inspect` first validates the entire portable definition; malformed definitions throw `IllegalArgumentException` in Java and map to existing invalid-input status remotely. Return the informational union and per-variant sets including shared requirements, in declaration order; no variant selection or provisioning. The existing remote `ValidateScenario` additionally returns definition digest and required feature IDs; these are representation concerns, not an alternative semantics. `include` expands the fragment immediately in declaration order, using existing typed checks. Builder methods do not independently evaluate experiments. `buildExternalPortable` constructs the existing untyped external definition shape. Java-native assertions and callbacks that cannot be encoded remain explicitly local, never silently dropped by a remote codec.

### Additive composition

`ScenarioExtension.name` is the new nonblank experiment name. Each named checkpoint occurs once in the extension and identifies exactly one top-level `AwaitWorkloadCheckpoint`/`ResumeWorkload` pair in the concrete base, or exactly one in each declared variant. Refuse ambiguous, absent, nested/looped or unmatched anchors in this initial additive contract. Insert steps immediately before the existing resume, preserving all base order and action identities (since #525 S6 an inserted step or action must also be neutral under a slot the base declares). Extension steps must not themselves create/consume workload checkpoints or change actor operations; other steps use the normal validation rules. No new external barrier or signal obligations in this transform. `declareIntervention` adds that existing actor checkpoint to the plan's intervention set, never removes a declaration, and requires a typed plan. The external binding supplies the explicit intervention choice and receipt under `ActorBinding`; that receipt is a claim, not proof that the intended effect occurred. Appended assertions are conjunctive with the base obligations under the existing verdict semantics. Validate all variants and the full output, including conflicts, names, witnesses, checkpoint modes and derived requirements; refuse an extension that would not satisfy these rules. Never edit the original definition in place. No silent rewrites of existing assertions or workload actions. A new extension may intentionally change the outcome: it cannot waive the base expectations.

Remote Compose decodes/binds the base through the existing decoder, accepts concrete extension steps/assertions (no independent variable scope), calls the shared transformation, and encodes the full concrete authored output. The output has a new name, no inherited catalogue revision, and no inherited recipe identity. `base_definition_digest` identifies the admitted input; the returned inspection identifies the concrete output. Keep `definition/v1` digest semantics and existing hashes. A lossless encoder is required for the actual supported vocabulary; refuse a definition whose semantics cannot be encoded, never approximate it or claim an arbitrary hash is the accepted digest. Java composition produces the same domain definition, not a transport-dependent AST.

### Managed execution and binding

`ActorExecutorProvider.descriptor()` is pure and immutable; `(id,revision)` is unique in a locally configured registry. Duplicate identities refuse registration. `create()` returns a fresh resource-free executor whose `clientProfile()` matches the descriptor. Registry resolution must be exact, with no automatic selection, fallback, remote class/path/command loading, or global discovery. Old Java builder/host start defaults still have no implicit provider. Configuration/assembly selects providers at startup; provider declarations never advertise backend capability or proof of actual traffic.

`validateManaged` is pure: resolve the provider, check its profile, run shared structural, actor vocabulary, target and adapter support checks (including the existing `validateActors` restrictions). Empty Java result / remote `ready` means only preflight admission. Invalid definitions/targets are invalid input; unknown provider is not found; a well-formed unsupported plan reports `Unsupported(PREFLIGHT)` with explanation. No client or backend session is opened. All of the plan, not a sample action, must be supported. The `external_workload` bit in the existing portable typed-plan model denotes a workload obligation; a managed request consumes that obligation without creating an external controller. Do not clear it or rewrite the plan.

Extract the existing `Kestrel.validateActors` and private `actorDriver` to `ManagedActorExecution`; migrate the old API to delegate without semantic change. One shared driver calls `ActorExecutor.open` only after endpoints are available, executes one-based original action ordinals and owns checkpoints; one session owns all native/exact-wire resources. Validate the actual `ActorReportContract.Completion` before exposing it, and publish it only after successful bounded cleanup. The existing `WorkloadObservations` projection and full typed completion must originate from the same admitted claim. The host must export the typed completion via the existing terminal evidence path; no host-specific validation or verdict. Failed/partial/cancelled operations do not synthesize successful completion. Preserve interruption, close ordering, causal attribution and existing deadlines. Cancellation, timeout and cleanup continue to use existing runner/handle contracts. Managed runs refuse external actor signals and interventions; never wait for a consumer completion signal. The external and direct-cluster lanes remain unchanged.

The optional adapter is responsible for actual native/exact-wire I/O. Add operation support only with typed receipt admission and real behavioral checks. Retain the existing 4-plan implementation baseline, without calling it qualified. Legacy phase recipes are not managed actor plans: keep existing external execution and introduce a new immutable typed revision only when all old obligations intended for that revision can be expressed and verified. Do not silently reinterpret a phase recipe or change an existing revision. A lost-response example must independently prove actual fault application, applicable retry identity, durable state and absence of forbidden effects; for a one-record experiment require exactly that record, not an acknowledgement count. Do not substitute a different experiment for a catalogue revision with different obligations.

### Identity, host operations and error semantics

Run provenance identifies the admitted concrete definition and actual execution choice, not a claim that the caller's revision label is a trusted catalogue origin. The new Java `startManaged(Entry,...)` and `startExternal(Entry,...)` retain the exact supplied catalogue id/revision and canonical bound parameters; do not discard them by forwarding just the definition. Check the entry's shape and metadata against the catalogue before claiming it was instantiated by it. Authored definitions may have no revision; digest is optional in Java until the accepted canonical algorithm can be satisfied. Never generate a competing digest or copy a digest from a different definition. Remote keeps its existing required digest and provenance semantics. Backend implementation version is absent if unknown. Provider descriptor is recorded only on managed runs, fixed at admission, with profile as declaration. Provenance remains available after terminal cleanup, and never contains target options, credentials or secret provider configuration. Do not place secrets in catalogue parameters or identity metadata.

Keep the existing run, operation and principal ownership ledgers, including idempotency, reconciliation, host-instance checks, feature admission, resource bounds and cancellation. `CreateManagedRun` is a separate RPC so an old host cannot ignore a field and start the external lane. Use the same operation-key conflict boundary as `CreateRun`, include the execution mode and exact provider reference in new request fingerprints along with existing definition/target/evidence identity, and preserve old fingerprints. A replay returns the original operation; same key with a different mode/provider conflicts. Invalid input, unknown provider and feature refusal use existing typed statuses before creating a record; an admitted request whose plan is unsupported returns the existing terminal unsupported-run classification without provisioning. Use the same behavior when starting an unsupported managed plan in Java. Do not add unbounded registries, parallel run IDs or retry semantics. The newly proposed RPCs are not exposed as supported features until their handlers, bindings and contracts are implemented.

Remote additions require feature IDs `scenario.catalogue.descriptors.v1`, `scenario.additive-composition.v1`, `scenario.managed-execution.v1`, `cluster.mutation.results.v1` respectively. Use the existing host feature negotiation rules and required-feature checks; these names are distinct from backend capabilities. Unknown/unset enum and oneof values never imply success. Add definitions to the existing feature registry only in the implementation slice with its verification. Old RPCs and tag numbers remain intact. `ListManagedExecutors` is a bounded deterministic snapshot sorted by reference; use established refusal on size limit, not omission.

### API audit decisions

* ADR-0006 mechanism/origin: new optional typed fields on `FaultApplied`, capability IDs `observation.field.fault-applied.mechanism` and `observation.field.fault-applied.error-origin`. Absent means not reported. When mechanism is advertised it is actually established for each applicable event; origin is reported only for a known response injection and must not be inferred from the action name or error code. A genuine broker-induced error must not be mislabeled synthetic. Existing constructors continue to report absence. Update internal sidecar wire, decoders, event evidence export, trace checks and field-capability honesty tests before advertising. This is a reviewed pre-1.0 record shape change, not a binary compatibility promise.
* #143: `ClusterMutationPort.executeWithResult` reuses the existing direct mutation contract and per-kind result capability `cluster.mutation.result.<kind>`. No backend may call legacy `execute` and fabricate the result. For add-broker the returned `BrokerAdded` must carry the allocated identity from the acknowledged operation, including broker zero; for other supported kinds return `Applied(kind)` only after established effect. A subsequent topology read is not an allocated-id result. Unresolved effect retains the existing conflict guard; no automatic repeat. `ExecuteMutationWithResult` uses the existing operation kind/ledger and a populated effect oneof; absent/mismatched kind is not success. Old method stays unchanged. Implement the handle's existing guard wrapper as well as backend ports, not only the raw implementation. A result is not an independent witness.
* ADR-0008 Inapplicable: propose both no-policy domain and JUnit defaults fail the build, with explicit skip opt-in retained and the actual scenario outcome unchanged. **Decided and implemented in the SDK tranche:** `SuitePolicy.failsBuild(outcome)` with no policy fails `Inapplicable`, matching the JUnit default; `InapplicablePolicy.INAPPLICABLE_IS_SKIP` is the explicit opt-in, and the `Inapplicable` outcome itself is never rewritten (the remote result carries the `inapplicable` kind and no policy). ADR-0008 is amended. Never equate skip/abort with Passed.

## Desired consumer code

These examples are signature-driven design tests, not claims of executable support today. Use actual fixtures in the implementation tests. All examples refer to the existing public facade, not a new DSL. `provider` is the locally installed managed provider.

### Reuse — #344

```java
var ref = new Catalogue.Reference("produce.before-apply-disconnect-idempotent", "2");
var options = new RunOptions(ExecutionTarget.of("kfake"),
    RunOptions.EvidenceRetention.RETAIN_JUDGED_EVIDENCE);
try (var kestrel = Kestrel.builder().actorExecutor(provider).build()) {
    var descriptor = kestrel.catalogue().describe(ref);
    var entry = kestrel.catalogue().instantiate(descriptor.reference(), Map.of());
    var executor = provider.descriptor().reference();
    var refusal = kestrel.scenarios().validateManaged(entry.definition(), options, executor);
    if (refusal.isPresent()) throw new IllegalStateException(refusal.orElseThrow().toString());
    try (var run = kestrel.scenarios().startManaged(entry, options, executor)) {
        var result = run.await(Duration.ofSeconds(30));
        Kestrel.assertPassed(result.scenario());
        // Inspect run.provenance(), result.report(), result.judgedEvidence().
    }
}
```

### Test an implementation — #345

Bind the desired exact lost-response recipe and use the actual SUT with `startExternal(entry, options, binding)`. `binding` is `ExternalWorkloadBinding.untyped(profile)` for a legacy plan or `actors(profile, choices)` for a typed plan. The test harness waits on `ExternalRun.awaitEndpoints` (`awaitChange` stays as the low-level primitive), uses the published bootstrap endpoints, executes the declared workload with its own Kafka client, arrives at named checkpoints only after the required operations with `arriveAndAwaitResume`, and submits the actual `ExternalRun.Completion` (legacy or typed as required). It calls `await`, not a consumer-owned generic verdict. This retains the explicit external-control contract and tests the actual implementation, not a reference client substituted for it. Include a defective client run whose missing/wrong retry or durable-state behavior is detected. A separately authored one-record lost-response experiment may use the same workflow.

### Compose — #346

```java
// base, existingCheckpoint, extraStep and extraAssertion come from the experiment under test.
// Only an assertion about evidence the experiment already collects needs no slot; a step or action needs a slot the base
// declares (consolidation design 5.5, #525 S6), and a change that cannot be shown neutral is a Derivation.
var extension = new ScenarioExtension("extended-experiment", List.of(), List.of(), List.of(extraAssertion));
var composed = kestrel.scenarios().compose(base, extension);
var requirements = kestrel.scenarios().inspect(composed);
// Execute with a supported binding; both base and appended obligations must hold.
```

For consumer interventions, derive a definition (`Kestrel.scenarios().derive(Derivation.from(base)...atCheckpoint(checkpoint, true, ...))`: a declared intervention is a product action KESTREL cannot show leaves the experiment unchanged, so it is never an additive extension), use an explicit external actor binding and the existing arrival receipt; assert the effect independently. Test a failed added assertion, preserved failing base assertion and invalid anchor.

### Author — #347

```java
// All values below are typed existing domain values, not strings interpreted by a second engine.
var experiment = ScenarioBuilder.named("custom-experiment")
    .cluster(clusterSpecification)
    .steps(initialStep)
    .include(fragment, Map.of("topic", "test-topic"))
    .steps(finalStep)
    .assertions(independentAssertion)
    .deadline(Duration.ofSeconds(30))
    .buildExternalPortable();
var requirements = kestrel.scenarios().inspect(experiment);
// Validate the external binding, then use startExternal and drive the actual SUT.
```

For no workload use existing `buildPortable()`, for typed managed/external workloads use existing `buildPortable(actorPlan)`, and for Java-only native callbacks use existing `buildNative`. The authoring workflow must also support fault phases, capability requirements, variants and independent witnesses via existing types; exercise these rather than build another builder for them.

Remote examples use the same experiments: negotiate features, list descriptors, instantiate an exact revision (take its returned concrete `ScenarioDefinition`), optionally compose, validate, then list managed providers and `CreateManagedRun` with exact reference, or use existing `CreateRun` with explicit external binding. Observe operation/run state, signal only the external lane, read the existing terminal report/evidence, and use existing cancel semantics. A caller does not reimplement the runner or an executor for managed reuse. Test the authored and composed definitions through the same decoder and canonical engine, including a non-JVM client of the managed host.

## Behavior specifications (BDD)

| Given | When | Then |
| --- | --- | --- |
| Recipe has required parameter without default | Discover then instantiate with no argument | Descriptor exists; instantiation refuses, with no provisioning |
| Two immutable revisions, one unknown reference | Bind exact revision or request missing one | Correct definition and bound defaults retained; unknown never resolves to latest |
| Variant-specific requirements | Inspect all variants | Union and exact per-variant sets, no backend or variant selected |
| Registered provider declares actual profile | Validate incompatible action/profile or external intervention | Unsupported before backend/client creation; profile/identity mismatch rejected |
| Supported managed experiment and actual client | Run via Java and remote host | Same canonical semantics, actual ordered receipts, required independent evidence and verdict; no external signals |
| Adapter fails or close fails after actions | Finish/cancel | No successful completion claim, no false pass, existing bounded cleanup and diagnostic semantics |
| Same remote operation key | Replay then change provider or lane | Same operation for replay; conflict for change; no duplicate backend |
| Consumer-owned producer loses an applied response | Exercise correct and defective recovery | Correct run proves all obligations; defective or missing evidence cannot pass |
| Base has named pause and assertions | Append intervention/step/assertion | Base unchanged, output validates, actor ordinals stable, added and base failures remain failures |
| Missing/duplicate anchor or illegal inserted checkpoint | Compose | Refused atomically; no partial definition or provisioning |
| Typed fragment with missing/extra/out-of-range arguments | Author via Java and equivalent remote definition | Same structural rejection; valid expansions preserve semantics |
| Old backend or unreported fault fields | Decode event / request field capability | Absent stays absent, unsupported field not inferred; origin without injection refused |
| Result-bearing add-broker allocates id 0 | Execute and read operation | Actual zero preserved; result matches mutation kind; independent witness remains separate |
| Mutation lacks result support or effect is unresolved | Request result or conflicting retry | No mutation on preflight refusal; unresolved guard preserved, no guessed result |
| Unsupported or inapplicable scenario | Evaluate with default/explicit policies | Existing accepted behavior until amendment; afterwards default fails both boundaries, explicit skip never changes outcome |
| Older host or unknown feature/enum | Invoke new operation or read unsupported response | Explicit refusal or unknown, never fallback to another execution mode or fabricated success |

## Implementation handoff — complete work units, not new design exercises

After owner accepts the proposal, record the accepted amendments in ADR-0022 (provider ownership, additive composition), ADR-0017 (new RPCs/features and mappings), ADR-0016/0014 (result mutation semantics), and ADR-0008 (only if default alignment accepted). ADR-0006 already specifies typed fields. Reconcile `docs/design/java-remote-mapping.md` and the API guide; do not reinterpret unrelated accepted contracts. The signatures are the working target. Escalate only a material semantic conflict or loss of required behavior. Ordinary class placement, implementation mechanics and tests are autonomous.

1. **Catalogue/inspection/authoring** (#341, #340, #347): consolidate metadata source, implement facade and shared inspection, add descriptor handlers and builder convenience. Reuse existing decoder, fragment validation and feature derivation. Add negative and exact-revision tests, and Java/remote mapping tests. Include a complete authored experiment.
2. **Managed execution foundation** (#337, #338, #344): register providers, extract shared admission and driver from `Kestrel`; adapt existing Java calls first and prove no regression. Extend optional adapter to cover representative native and exact-wire plans with actual receipts; inventory remaining plans by real obligations, record unsupported precisely. Do not implement one giant switch on recipe identity. Establish an opt-in host/SDK assembly path; no publishing work. Add actual scenario behavioral tests, not only fake executor preflight.
3. **Managed host** (#338, #344): add the three managed RPC handlers on existing services, wire provider registry and shared driver into existing `HostRuns` lifecycle, retain typed completion/provenance and existing evidence export. Prove operation replay, cross-mode conflict, cancellation, no external completion, and actual independent state evidence from a non-JVM consumer. Complete managed reuse vertical workflow.
4. **External testing and additive composition** (#345, #346, #340): preserve metadata in Java external runs, provide shared transformation and lossless remote encoding, test correct and defective consumer-owned recovery and appended assertions/explicit interventions. Cover the complete four workflows as maintained executable examples; not a release gate assignment.
5. **Audit and fidelity** (#340, #143 and relevant capability issues): typed fault fields end-to-end, result-bearing direct mutations with honest backend capability, policy-default reconciliation if accepted, and remaining API audit findings without parallel contracts. Add backend-specific field/result conformance tests and mapping assertions. Do not infer real-broker support from simulator tests.

These units may span issues/modules; independent work can proceed concurrently. Implement enough real behavior in each slice to prove the consumer capability. Do not move every stub into production and advertise them before finishing the slice. Maintain an inventory of intentionally unavailable methods/features and verified coverage; unsupported advertised behavior is a defect.

### Skeleton verification and first integration step

The patch is intentionally contract-only: new method bodies refuse (or delegate to a refusing method), optional observation metadata is absent for existing producers, and existing execution paths are not replaced. No new host feature or backend capability is advertised. The protobuf source is the proposed wire contract; generated Java is a build output and **checked-in Go bindings must be regenerated** before full repository verification. First run:

```sh
./gradlew :kestrel-tests:remote-go:generateRemoteBindings
./gradlew build -Pkestrel.verify.fresh
./gradlew :kestrel-dist:verifyDistribution
```

Use the repository-pinned toolchain and commit the generated Go sources alongside the schema when integrating. Until handlers exist new RPCs remain unimplemented. Run the relevant JVM contract tests, remote Go conformance, backend field/result contracts, distribution verification and applicable real Kafka checks as each slice is implemented. Follow repository verification levels and report exact commands, outcomes and unverified behavior. Do not claim qualification of this skeleton or infer it from compilation. If an owner-approved contract cannot be implemented faithfully, escalate rather than weakening the test or adding silent fallback.

## Implementation status (what is delivered, verified and intentionally unavailable)

The skeleton's contracts are implemented and accepted, with the ADR amendments recorded. Two review corrections are part of the delivered behaviour: a malformed acknowledged mutation result (for example a negative broker id) is classified as an unresolved effect and held by the unresolved-effect guard, and the remote host refuses, before provisioning, a managed plan whose completion receipts it cannot export.

| Contract | State | Verified by |
| --- | --- | --- |
| Catalogue descriptors, exact references, shared inspection, `include`, `buildExternalPortable` | Implemented (Java; remote `scenario.catalogue.descriptors.v1`) | `CatalogueDescriptorTest`, `CatalogueAndAuthoringTest`, `HostContractTest` |
| Managed providers, registry, shared admission and driver, run provenance | Implemented | `ManagedProviderTest`, `ExternalRunTest`, `ManagedReuseWorkflowTest` |
| Managed host (`scenario.managed-execution.v1`, `HostMain --managed-executor`) | Implemented | `ManagedHostWorkflowTest`, Go `managed_test.go` |
| Optional Kafka adapter | 5 of 162 plans: four native (producer, direct consumer) and one exact-wire (`coordinator.ordered-directory-batches`); the rest refused with a reason | `NativeActorSupportCases`, `KafkaActorExecutorTest`; classification in the generated catalogue (`ActorObligations`) |
| Additive composition (`scenario.additive-composition.v1`) | Implemented; the remote encoding carries variants, premises, compatibility requirements and a declared client, and carries stated capability requirements too (`stated_capability_ids`, `scenario.stated-requirements.v1`), so no valid Java definition is refused | `CompositionContractTest`, `ComposeScenarioTest`, Go `consumer_workflow_test.go` |
| Four workflows | Executable examples | `ConsumerWorkflowsTest`, Go `consumer_workflow_test.go`, [workflows](../guide/using/consumer-workflows.md) |
| Result-bearing mutations (`cluster.mutation.results.v1`, `cluster.mutation.result.<kind>`) | add-broker, remove-broker, create-topic, delete-topic, move-leader on kfake | Go `mutation_result_test.go`, `MutationResultContract`, `MutationResultTest`, `HostContractTest` |
| `FaultApplied.mechanism` and `errorOrigin` | kfake reports mechanism always and origin only for rule-fabricated errors; real Kafka reports neither | Go `fault_mechanism_test.go`, `FaultMechanismContract`, wire tests |

### Decisions of this tranche

| Decision | Result |
| --- | --- |
| `Inapplicable` default | Fails by default in Java (`SuitePolicy`), JUnit and for any remote consumer applying the domain policy; skipping is an explicit `InapplicablePolicy.INAPPLICABLE_IS_SKIP`. The outcome is never rewritten. Verified by `SuitePolicyTest`, `OutcomeMappingTest` and `RemoteScenariosTest`. |
| Stated capability requirements | New additive field `ScenarioDefinition.stated_capability_ids = 18` behind `scenario.stated-requirements.v1`. A set (order and repetition are not identity, and a definition that states none keeps its digest). Combined with the derived requirements in inspection, validation, admission and preflight, so an unadvertised id ends the run `UNSUPPORTED` before provisioning, and a caller that does not negotiate the feature is refused rather than having the field dropped. Verified by `HostContractTest`, `ComposeScenarioTest` and Go `stated_requirements_test.go`. |
| `BROKER` origin and further result kinds | Retained as representational contracts (the `ErrorOrigin` and `MutationResult` types and wire fields stay). Nothing is advertised for them: no backend reports `BROKER` origin, and results exist only for the five kfake kinds. Tracked in #57 (mutation kinds and real-backend results) and #340 (observation fields on real backends). |
| Kafka adapter coverage | Representative coverage is accepted for this tranche. See the two-column inventory below. Remaining workload implementation is tracked in #338. |

### Adapter coverage, stated separately

| Measure | Value | Evidence |
| --- | --- | --- |
| Plans the provider reports it can execute | 5 of 162 actor plans (4 native, 1 exact-wire) | `KafkaActorExecutorProvider` preflight; classification in `ActorObligations` |
| Executed end to end against kfake and judged `Passed` on independent engine evidence | 5 of 5 executable plans: `produce.held-head-pipeline`, `produce.before-apply-disconnect-idempotent`, `produce.before-apply-disconnect-plain`, `fetch.compaction-offset-gaps`, `coordinator.ordered-directory-batches` | `KafkaActorExecutorTest` |
| Reused through the managed registry and the remote host with a consumer-visible provenance record | 1: `produce.before-apply-disconnect-idempotent` | `ManagedReuseWorkflowTest`, `ManagedHostWorkflowTest`, Go `managed_test.go` |
| Qualified against real Kafka | 0 | not claimed |
| Plans refused with a reason | the remaining 157 | `Unsupported` at `PREFLIGHT` |

"Qualified" here means judged `Passed` on kfake, a simulator; it is not a claim about real Kafka, and a pass on one plan says nothing about the other 157.

Intentionally unavailable: results for mutation kinds other than the five; origin `BROKER` (no backend reports a broker-induced error as an injection yet); managed execution of the other 157 plans; a published distribution of the optional adapter; real-Kafka support for any of the above.
