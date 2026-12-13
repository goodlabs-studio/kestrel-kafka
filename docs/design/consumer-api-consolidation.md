# Consumer API consolidation: whole-surface design (#525)

**Status:** **Approved at Gate 2 with the constraints of section 0.4** (one approval, jointly with the [operation and evidence algebra](operation-evidence-algebra.md), #526; no new approval cycle, settled decisions are not reopened). This is a design record, not an accepted specification until the ADR amendment lands: [ADR-0022](../adr/0022-consumer-api-authoring.md) stays the governing boundary until the amendment in section 16.3 is accepted. Nothing here is implemented. **Gate 2 amendment:** the owner decisions recorded in section 0.4 correct this document (O5 is rejected and replaced by the host-driven remote binding of 8.5 to 8.9; the insertion rule of 5.5, the identity rules of 5.2 to 5.5 and the schedule of section 15 are rewritten). Sketches use real current type names and mark every new name as **new**. It answers the nine artifacts of [API_DESIGN.md](../policy/API_DESIGN.md) (map in section 16.1).

**Method.** Every statement about current behaviour was read from the code at commit `8c83b0ea` (`kestrel-bootstrap` `api/*`, `kestrel-application` ports, `kestrel-domain` scenario and assertion packages, `kestrel-protocol` `remote.proto`, `kestrel-host`, `adapters/junit5`, `kestrel-dist/package-classification.txt`). Counts were generated from the sealed hierarchies, not estimated. Ergonomics baselines (section 14.2) are measured from the named test files on that commit; "after" figures are targets, not measurements.

## 0. One-screen summary

### 0.1 Decisions this document asks you to accept

| # | Decision | Section |
|---|---|---|
| D1 | `Kestrel` stays the entry point. Execution becomes one value, **`ExecutionRequest`** = Definition x Target x Binding x Policy, with canonical **`Preflight`** and two typed starts: `start(Hosted)` returns a `RunHandle`, `startExternal(External)` returns an `ExternalRun`. The 23 start/validate/run overloads of `ScenarioAccess` (26 public methods in all) collapse into that model; no builder wrapping of the old overloads. | 3 |
| D2 | Bindings are a sealed family: **None, Managed(executor ref), Operations(consumer-supplied `ActorExecutor` or `PhaseExecutor`, in process or, remotely, attached through `OpenBindingSession`), Native(`Workload`)** for hosted runs, and **External** (consumer drives the control lane) as the advanced escape hatch. Managed and Operations share one SPI and one engine driver; a remote operations binding is the same `OperationBinding` seen through a host-side adapter. | 3, 8 |
| D3 | Preflight returns a structured report (definition, binding, executor, target; each ESTABLISHED / REFUSED / UNDETERMINABLE) and maps onto the existing outcomes: invalid -> `Invalid`, unsupported -> `Unsupported(PREFLIGHT)`. It is never a token and never proof of execution. | 3.3 |
| D4 | Remote keeps **one creation RPC per lane** (`CreateRun` external, `CreateManagedRun` host-installed executor, and, amended at Gate 2, `CreateBoundRun` for a consumer-attached remote binding) so an old host can never ignore a mode field. `ValidateManagedRun` is replaced by one read-only **`PreflightRun`**. `SignalWorkload` is replaced by **`SignalRun`** with a discriminated `oneof` (a new RPC name for the same reason). `ListScenarios` and `DescribeScenario` are removed (superseded by descriptors + instantiate). 39 RPCs become 39: four are removed or replaced one for one (`ListScenarios`, `DescribeScenario` removed; `SignalWorkload` and `ValidateManagedRun` replaced) and two are added (`CreateBoundRun`, `OpenBindingSession`). | 2.2, 11 |
| D5 | Three API levels (consumer / authoring / SPI) added to `package-classification.txt` as a level column plus a `@Spi` marker for mixed legacy packages; an ArchUnit rule forbids consumer-level signatures exposing SPI types. Only two new packages (`api.authoring`, `api.spi`). | 4 |
| D6 | Stable **symbolic action ids** (`ActionId`, referenced by `ActionRef`) replace action ordinals in the portable model. Legacy catalogue revisions keep their exact digests through a derived `#<n>` id form; new and consumer-authored definitions use names. | 5 |
| D7 | `cluster.faults()` is the **tracked** lifecycle; the raw `FaultInjectionPort` moves behind an explicit SPI accessor. Selector and fault factories name the phase explicitly. | 6 |
| D8 | Run synchronization is built on existing streams: a typed `RunEvent` cursor, `awaitEndpoints`, `arriveAndAwaitResume`, bounded `await(RunCondition, bound)`. **No new wait RPC**; one new run event (`endpoints_published`) and an optional `await_resume_millis` on checkpoint arrival close the only races. | 7 |
| D9 | `@Kestrel` (JUnit) is renamed **`@KestrelTest`**; the extension injects the real `Kestrel` facade; `Scenarios` becomes a thin outcome-mapping helper. `WorkloadDriver` (a port) leaves the consumer surface. | 9 |
| D10 | Provenance becomes complete: definition digest and backend implementation version are populated in Java (both are always empty today); the canonical codec and digest move to a shared module. | 10 |
| D11 (Gate 2) | **Host-driven remote operation binding** (`OpenBindingSession`): for remote consumers KESTREL owns sequence, synchronization, faults and verdicts; the consumer registers the operations it supports, receives invocations and returns actual observations as typed receipts. The external lane stays as the advanced escape hatch. Amends the earlier deferral (O5 as proposed). | 8.5-8.9, 11.5 |

### 0.2 Owner decisions (short list; each has a recommendation)

| # | Question | Recommendation |
|---|---|---|
| O1 | Replace `SignalWorkload` with `SignalRun` and accept a breaking, reviewed protocol change (no shim)? | **Yes.** The old shape treats an empty request as "workload finished"; any client that omits `required_features` against an old host would silently complete a run. A new RPC name is refused by old hosts. |
| O2 | Cut over to symbolic action ids in one tranche, keeping `#<n>` ids only to preserve digests of retired and current immutable catalogue revisions? | **Yes.** Ordinals make inserting an action impossible without silently re-pointing references (46 ordinal fields today: 14 in actions, 32 in oracles). |
| O3 | Move the canonical definition codec and `definition/v1` digest out of `kestrel-host` into a shared module that `kestrel-core` depends on (protobuf-java becomes a core runtime dependency; it is already on every consumer classpath through the kfake backend)? | **Yes**, so Java and remote report the same digest. The alternative (digest only on the remote path) leaves Java provenance permanently incomplete. |
| O4 | Distribute (as artifacts of the pinned archive first, public release later and separately authorised): a runnable host distribution, the optional Kafka actor executor, and a generated Go bindings module? | **Yes to all three.** Without the executor and runnable host, "managed reuse" and "remote" workflows cannot be accepted on pinned artifacts (today the packaged consumer test says "the packaged distribution has no managed workload executor"). |
| O5 | **REJECTED at Gate 2 as written** (deferring the host-to-consumer stream and leaving non-JVM consumers on the external lane). Replaced by the minimal host-driven remote binding of 8.5 to 8.9. | Decided; see 0.4. |

### 0.3 What contradicted the issue text or the ADRs (details in section 16.4)

`ClusterHandle.faults()` is the **raw** untracked port, not the tracked lifecycle the ADR text and the proposal assume; `RunProvenance.definitionDigest` and `implementationVersion` are hard-coded empty in Java and `ExecutionProvenance.implementation_version` is never set by the host; the catalogue has two parallel vocabularies in Java and two redundant RPCs remotely; the accepted SDK decision "preserve `start`, `startActors`" conflicts with D1 (capabilities are preserved, entry shapes are not); several RPC comments still say PROPOSED for implemented, accepted RPCs.

### 0.4 Owner decisions at Gate 2

Recorded verdicts on the questions of 0.2 and of the [algebra document](operation-evidence-algebra.md) (its P1 to P4 are repeated in its own section 0.3). Approved decisions are settled and are not reopened by this amendment; each correction below is already applied in the cited section.

| # | Decision | Verdict | Correction applied |
|---|---|---|---|
| O1 | `SignalRun` replaces `SignalWorkload` (breaking, no shim) | **Approved** | none; section 11.1 |
| O2 | Symbolic action ids in one tranche; `#<n>` only to preserve digests | **Approved with correction** | 5.2, 5.4 and 5.5 were inconsistent about legacy identities, mixed plans and remote rejection. They are rewritten as one rule set (5.2 to 5.5), the canonical encoding of a composed legacy definition with inserted symbolic actions is specified, legacy digest representation is separated from legacy wire compatibility, and a **fixed golden baseline** of existing definition digests, captured from the current encoder before S5, is required (15, S5). |
| O3 | Shared canonical codec; protobuf runtime allowed, domain and application stay protobuf-free | **Approved** | none; section 10.3 and S2 |
| O4 | Runnable host, optional `kestrel-kafka-actors` executor, generated Go bindings through the pin; no publication | **Approved with correction** | the artifact name is `kestrel-kafka-actors` everywhere (13.3 said `kestrel-actors-kafka`; verified with `git grep`); the generated managed-qualification inventory is a scheduled, mandatory slice (S15, 13.4). |
| O5 | Remote operation bindings: external lane only, host-to-consumer stream deferred | **Rejected as written** | Replaced by a minimal host-driven binding contract (`OpenBindingSession`, `CreateBoundRun`): 8.5 to 8.9, 11.5, divergence rows in 12, W2 in 14, slices S7 and S7b in 15. This explicitly **amends the earlier decision deferring host-driven bindings** (8.6 as first proposed, and the accepted SDK design's "hybrid managed execution in the owning JVM"). The external lane is retained as an advanced escape hatch. |
| P1 | Ordinal-only completion of effect-bearing actions is a defect closed by receipt families | **Approved with correction** | no longer only "scheduled": the outstanding receipts, multi-topic addressing, generic invariants, exact-wire version validation, oracle consolidation and request/actual/expectation migration are explicit slices with done-criteria (15, S13 to S21); the algebra work is not complete merely because the inventory and rules were approved. |
| P2 | Admission rules R1 to R9 | **Approved with correction** | the safe-insertion statement is rewritten: `READ_ONLY` or `NONE` does not imply experiment-neutral (5.5; algebra 3.7 and R10). |
| P3 | Deferrals with triggers | **Approved** | none (algebra section 6) |
| P4 | `compose`/`generalize` merges conditional on equivalence fixtures | **Approved** | scheduled as S19 with the fixture as its entry criterion (15). |

**Gate 2 status: APPROVED by the owner**, with the constraints C1 to C7 below. They are folded into the cited sections; they refine the approved decisions and reopen none of them.

| # | Constraint | Folded into |
|---|---|---|
| C1 | The remote binding specifies a complete session state machine (disconnects while opening, invoking, intervening and cleaning up); invocation **delivery acknowledgement** is explicit in the schema and distinct from the receipt; an ambiguous effect is never blindly repeated (redelivery only when delivery was provably not acted on, otherwise `UNKNOWN_OUTCOME`); `CreateBoundRunRequest` represents the actual intervention choices; lifecycle races (cancel vs receipt, reattach vs completion, deadline vs late receipt) have explicit resolution rules and tests | 8.8, 8.8.1, 11.5, S7b |
| C2 | Legacy phase execution: decided as **migration to the canonical actor model** in named slice S7c with done-criteria. The design first kept `PhaseExecutor` as a Java-only bridge for retained immutable revisions; the owner then approved removing the legacy phase-recipe API before the first public release (2026-12-11), so S7c retires the phase revisions and the bridge together (8.4) | 8.4, 12, 15 (S7c) |
| C3 | `Invoke.request` carries **operation inputs only**, never expected results; how this holds before and after S21 is stated | 8.6, 8.8, 11.5, 15 (S7b, S21) |
| C4 | The legacy digest projection preserves the **original serialized field representation**; the golden baseline covers the **entire** definition, including changes introduced by the `WorkloadContract` union | 5.4, 15 (S2, S5) |
| C5 | Insertion slots are an explicit author-declared contract backed by executable fixtures, **not a proof of noninterference** for arbitrary consumer implementations; the same rule applies to inserted **steps** | 5.5, algebra 3.7 and R10 |
| C6 | A final integration gate **S22** depends on all required slices S1 to S21 (including S7c and S13 to S21), reruns pinned-artifact qualification and W1 to W13 on pinned artifacts and the ergonomics measurement; the final acceptance of S11 and S15 is the rerun against the completed API and algebra | 15 |
| C7 | The 30-line Go reference binding target is an ergonomic target only and never permits omitting correct reconnect, cancellation or cleanup behaviour | 8.9, 14.2 |

---

## 1. Scope, non-goals, and fixed premises

In scope: the public Java surface and the versioned remote surface as one design over one Java-owned engine. Out of scope (design implications only): the Go SDK and the YAML adapter (P2), a CLI, backend SPI redesign beyond what a boundary rule requires, the sidecar wire, new Kafka operations (those are the algebra document's).

Fixed premises (not reopened): canonical Java engine and `Kestrel` as the primary entry; managed, consumer-supplied and external modes over the same engine; imperative cluster control retained; remote stays versioned gRPC with host-owned orchestration and no client-side engine; strongly typed validated representations, no `Map<String,Object>` commands; reviewed pre-1.0 breaks with no shims by default; composition never weakens base obligations; `Invalid` for missing required observations, `Failed` for mismatch, `Unsupported` for preflight refusal, `Inapplicable` fails by default (decided in the [SDK proposal](consumer-sdk-contract-proposal.md), verified in `SuitePolicy`/`OutcomeMapping`, not reopened); the readback contract of commit `6915f3b3` (`ReadbackReport`, `ReadbackOracle`, `WorkloadReport.readbacks`) is preserved unchanged.

---

## 2. Surface inventory and disposition

Dispositions: **retain**, **consolidate** (several things become one), **replace**, **reclassify** (stays, level or package changes), **remove**, **defer**.

### 2.1 Public Java entry points

| Item (today) | Role today | Disposition | Notes |
|---|---|---|---|
| `Kestrel` (final, `Builder`: `defaultTarget`, `sharedRegistry`, `actorExecutor`) | Facade, owns runs and clusters, closes both | **retain** | Builder gains `policy(RunPolicy)`; `actorExecutor` retained (registers a provider by reference). `backends()` (a `Set<String>`) becomes `backends()` returning `List<BackendInfo>` (name, implementation version). |
| `Kestrel.ScenarioAccess` (`inspect`, `compose`, `managedExecutors`, `validate` x2, `validateBinding` x2, `validateManaged`, `validateActors`, `start` x7, `startExternal` x2, `startManaged` x2, `startActors`, `runActors`, `run` x4) | 26 public methods, one per (definition kind x binding x options shape) | **consolidate** | `preflight(ExecutionRequest)`, `start(Hosted)`, `startExternal(External)`, `run(Hosted, Duration)`, `inspect`, `compose`, `executors()`. All other methods removed (section 3.5 lists each with its replacement). |
| `Kestrel.CatalogueAccess` (`list`, `get`, `bind` and `listDescriptors`, `describe`, `instantiate`) | Two parallel vocabularies; `list()` instantiates every entry | **consolidate** | Keep `descriptors()` (renamed from `listDescriptors`), `describe(ref)`, `instantiate(ref, Arguments)`; remove `list/get/bind`. `Arguments` is **new** (typed parameter values validated against declared `Fragment.Parameter` types; wire stays `map<string,string>`). |
| `Kestrel.ClusterAccess` (`open`/`tryOpen`, with and without target), `Kestrel.OpeningException` | Imperative cluster entry | **retain** | It becomes the only documented way to open a cluster. |
| `Kestrel.assertPassed(ScenarioResult)` | Throws `AssertionError` unless `Passed` | **retain** | Add overload for `RunHandle.Result<?>`. |
| `KestrelBootstrap` (`executeScenarioOn` x3, `openCluster`) | Static composition root, used by host and JUnit; also by `PackagedClusterTest` | **reclassify -> SPI** | Consumer docs and tests stop using it (`PackagedClusterTest` uses `KestrelBootstrap.openCluster`; it moves to `Kestrel.clusters()`). |
| `BackendRegistry` (`discover`, `of`, `names`, `create`, `close`, `isClosed`, ownership helpers) | Owns sidecar processes | **reclassify (split)** | `discover/of/names/close/isClosed` stay consumer-level (registry sharing is a real consumer need, ADR-0014); `create/track/own` become SPI. |
| `ExternalRun` (`State`, `Completion` = `Bare`/`Legacy`/`Actors`, `awaitChange`, `arrive` x2, `signalBarrier`, `complete`, `steps`, `outcome`, `await`, `cancel`, `close`) | Control lane handle | **retain + extend** | Adds `awaitEndpoints`, `arriveAndAwaitResume`, `awaitCondition`, `events()`, `checkpoints()`, `readbackObligations()` (section 7). `awaitChange` stays as the low-level primitive. |
| `ExternalWorkloadBinding` (`untyped`, `actors`) | Client profile + intervention choices | **retain** | Becomes the payload of `ExecutionRequest.External`. |
| `RunHandle<R>` (`State`, `Result`, `steps`, `outcome`, `await`, `cancel`, `close`, `provenance`) | Hosted run handle | **retain + extend** | Implements new `Run<R>` interface; adds `events()`, `await(RunCondition, Duration)`. |
| `RunOptions` (`target`, `evidenceRetention`) | Per-call options | **replace** | Split into `ExecutionTarget` (retained) and `RunPolicy` (**new**: evidence retention, cleanup bound). |
| `ExecutionTarget` | Backend + options + endpoints + security | **retain** | Unchanged; secrets stay out of `toString` and provenance. |
| `RunProvenance` | Definition and execution identity | **retain + complete** | Digest, implementation version, binding digest, lineage populated (section 10). |
| `ScenarioBuilder` | Fluent `Scenario` assembly, `build*` for four shapes | **retain + reclassify** | Moves to `api.authoring`; `buildPortable(...)` accepts the new `WorkloadContract` (algebra doc, section 8). |
| `PortableScenario` (`scenario`, `externalWorkload`, `actorWorkload`) | Definition + workload contract | **retain, revise** | The boolean + optional pair becomes the `WorkloadContract` union (algebra doc). Validators unchanged. |
| `NativeDefinition<R>`, `Workload<R>`, `NativeAssertion<R>` | Java-only native path | **retain** | `Workload.Context` exposes `WorkloadDriver.Checkpoints` (a port type) today; replaced by a consumer-level `Checkpoints` type. |
| `WorkloadDriver` (+ `Cooperative`, `Checkpoints`) in `application.port.out` | Engine port; leaks through `junit5.Scenarios.run(Scenario, WorkloadDriver)` and the packaged example lambda | **reclassify -> SPI** | Removed from every consumer signature. |
| `ActorExecutor`, `ActorExecutor.Session`, `ActorExecutorProvider` (+ `Reference`, `Descriptor`), `ManagedExecutorRegistry`, `ManagedActorExecution` | Managed-executor SPI; `ManagedActorExecution` is used by `kestrel-host` | **reclassify -> SPI (`api.spi`), extend** | Becomes the one binding contract for Managed and Operations (section 8). `ManagedActorExecution` stays the single driver. |
| `ClusterHandle` (`faults()` raw, `faultLifecycle()` default-throws, `mutations()`, `observations()`, `state()`, `events()`, `finish()`, `close()`), `ClusterOpening`, `ClusterEvents`, `FinishedTrace` | Imperative control | **retain, correct** | `faults()` returns the tracked lifecycle; raw port behind `spi()` (section 6). |
| `FaultInjectionPort` | Raw arming; untracked | **reclassify -> SPI** | Backend authors implement it; consumers use `FaultLifecycle`. |
| `FaultLifecycle` (`arm`, `armed`, `disarmAll`, `DisarmReport`), `FaultHandle`, `FaultState`, `FaultWait` | Tracked arming | **retain, promote** | Becomes `cluster.faults()`; adds connection-rule and hold-release handles (section 6). |
| `ClusterMutationPort`, `ClusterObservationPort`, `StateInspectionPort` (returned directly by the handle) | Sub-APIs of the handle | **reclassify -> consumer** | They are consumer-called. `ClusterSession` and `ClusterBackend` stay SPI. |
| `ExecuteScenario`, `OpenCluster`, `StepProgress` (`application.port.in`) | Composition ports | **reclassify -> SPI** (`@Spi`) | Used by bootstrap, host, JUnit only. |
| `ScenarioValidation`, `ExternalWorkloadControl`, `StepScenarioRunner` (`application.service`) | Canonical validators, lane, runner | **retain, internal** | Already `internal` in the classification. The facade is the only consumer path. |
| `Catalogue` (static registry; `Reference`, `Descriptor`, `Entry`, `Phase`, `Operation`, `Readback`, ...) | Shared catalogue | **retain; static access reclassify** | Value types stay consumer-level; static `descriptors/instantiate` are called through the facade. |
| `Scenario`, `Step`, `Assertion`, oracles, `ScenarioExtension`, `Fragment`, `ScenarioRequirements`, `ActorBinding`, `ActorWorkload`, `ActorReportContract` | Authoring vocabulary | **retain** (changes in sections 5 and the algebra document) | `ActorReportContract.Completion` re-keyed to action ids. |
| JUnit `@Kestrel`, `KestrelExtension`, `Scenarios`, `ScenarioRuns`, `ClusterRuns`, `OutcomeMapping`, `ScenarioFailedError`, `ScenarioNotVerifiedError`, `ScenarioInfrastructureException`, `ScenarioCancelledException` | JUnit integration | **retain; `@Kestrel` renamed; `Scenarios` reshaped** | Section 9. |
| `SuitePolicy`, `InapplicablePolicy` | Build-status policy | **retain** | Unchanged; the outcome is never rewritten. |
| `ScenarioExtension.Checkpoint` | Additive composition anchor | **retain + extend** | Adds action insertions (section 5.5). |

### 2.2 Remote surface: 9 services, 39 RPCs today

Cross-cutting rules that stay unchanged and are not repeated per row: every request carries `required_features` (a feature the host lacks is refused `UNSUPPORTED` before any change) and `host_instance_id` (a restarted host is refused `HOST_RESTARTED`); every mutation is `(scope, idempotency_key, request)` with a semantic fingerprint; a same-key-different-request is `KEY_REUSED_WITH_DIFFERENT_REQUEST`; `Operation` records are never evicted for the life of their scope and are read back with `Operations.Get`; sessions, runs and operation records do not survive a host restart.

| Service | RPC | Disposition | Message / feature / resource-identity notes |
|---|---|---|---|
| Host | `GetCapabilities` | retain | `supported_features` is the vocabulary of every `required_features`. Adds features `scenario.preflight.v1`, `scenario.signals.v1`, `scenario.run-sync.v1`, `scenario.action-ids.v1`, `scenario.workload-contract.v1`. `protocol_minor` bumps. |
| Operations | `Get` | retain | Scopes `session_id`, `creation_scope`, `run_creation_scope`. `CreateManagedRun` shares the run-creation namespace (verified in `HostRuns.create`: one `creations` map keyed by idempotency key; the fingerprint carries the lane). |
| Sessions | `CreateSession`, `CloseSession`, `FinishSession` | retain | Imperative lane. `session_id` consumer-assigned, backend-process scoped, never reused. |
| Events | `Subscribe`, `Await` | retain | Imperative event stream and bounded await; cursor by sequence. |
| State | `ReadState` | retain | Witness reads; `max_witness_bytes` refuse-not-shorten. |
| Faults | `ArmFault`, `DisarmFault`, `DisarmAllFaults`, `WaitFault`, `GetFault`, `ListFaults`, `ReleaseHold`, `ArmConnectionRule`, `DisarmConnectionRule`, `GetConnectionRule`, `ListConnectionRules`, `WaitConnectionRule` | retain | All twelve are the **tracked** lifecycle (host ledger), which is what Java `cluster.faults()` becomes (D7). Rule ids session-scoped, hold ids backend-assigned and opaque. |
| Cluster | `ExecuteMutation`, `ExecuteMutationWithResult` | retain | Feature `cluster.mutation.results.v1` for the second. Result kinds exist for five kfake kinds only. |
| Catalogue | `ListScenarioDescriptors`, `DescribeScenarioDescriptor`, `InstantiateScenario` | retain | Exact `(id, revision)`, never latest; feature `scenario.catalogue.descriptors.v1`. |
| Catalogue | `ListScenarios`, `DescribeScenario` | **remove** | Redundant with descriptors + instantiate; `ListScenarios` instantiates every entry with defaults (unbounded). Java twin (`list/get/bind`) is removed in the same slice. |
| Scenarios | `ValidateScenario` | retain | Definition-only, pure; returns capability ids, per-variant sets, `definition_digest`, `required_feature_ids`. |
| Scenarios | `ComposeScenario` | retain, extend | Feature `scenario.additive-composition.v1`; adds action insertions and `derive` (section 5.5). Comment still says PROPOSED although implemented and accepted. |
| Scenarios | `ListManagedExecutors` | retain | Bounded deterministic snapshot sorted by reference; feature `scenario.managed-execution.v1`. |
| Scenarios | `ValidateManagedRun` | **replace by `PreflightRun`** | New RPC (section 3.4). |
| Scenarios | `PreflightRun` | **new** | Read-only, `oneof binding { none, managed_executor, external }`. Safe to carry a mode oneof because it has no effect: an old host answers `UNIMPLEMENTED`. |
| Scenarios | `CreateRun` | retain | External lane and no-workload runs. Fields unchanged (`actor_binding = 7`). Key space: principal, own namespace. Fingerprint: definition + target + evidence policy (+ binding digest). |
| Scenarios | `CreateManagedRun` | retain | Separate RPC by design. Fingerprint adds `managed:<provider id>@<revision>` to the creation fingerprint, so a replay with another provider or lane conflicts. |
| Scenarios | `GetRun` | retain | Authoritative state. `run_id` server-assigned, opaque, principal-owned, never evicted while the host runs. |
| Scenarios | `SignalWorkload` | **replace by `SignalRun`** | New RPC with discriminated `oneof` (section 11.1). |
| Scenarios | `CancelRun` | retain | Idempotent by state; waits up to 15 s; never rewrites a terminal result. |
| Scenarios | `StreamRunEvents` | retain, extend | Gap-free per run, replay window, terminal event last. Adds bodies `endpoints_published`, `completion_accepted`, `intervention_recorded` (section 7.3). |
| Scenarios | `ExportRunReport` | retain | Deterministic summary document; not evidence. |
| Scenarios | `ReadRunEvidence` | retain | Paged, opt-in (`RETAIN_TERMINAL`), frozen at terminal. |

After the change: 9 services, **37** RPCs (-`ListScenarios`, -`DescribeScenario`, -`ValidateManagedRun`, -`SignalWorkload`, +`PreflightRun`, +`SignalRun`). The count is a consequence, not a target.

**Implemented (#525, S10), with the choices the design left open.** `ListScenarios` and `DescribeScenario` are removed from the `Catalogue` service together with `ListScenariosRequest`, `ListScenariosResponse` and the feature `scenario.catalogue.v1` that named them; the Java `Kestrel.catalogue().list()`, `get` and `bind` are removed with them, and `listDescriptors()` is renamed `descriptors()` as section 2.1 states. Two reviewer-visible interpretations. First, the feature `scenario.catalogue.v1` is retired with the calls: it gated nothing that remained (the descriptor and instantiate calls have their own features) and a feature that no rpc requires is a claim with no contract. Second, `DescribeScenarioRequest` is kept under its name because `DescribeScenarioDescriptor` takes it; renaming it would be a wire-visible message deletion for no semantic gain. The one behaviour that disappears is `ListScenarios` leaving out an entry whose features the request did not list: instantiation refuses `UNSUPPORTED` instead, so nothing is silently absent, and the host's now-unused hold filter (`HostCore.holds()`, `ScenarioFeatureRequirements.needsHolds`) is removed. Row C252 asserts the removed names answer `UNIMPLEMENTED`, the feature is not offered and every descriptor instantiates with its defaults, in both suites; the existing catalogue rows are re-expressed over descriptors plus instantiate.

---

## 3. The execution request model

### 3.1 Concepts

One execution is **Definition x Target x Binding x Policy**:

- **Definition**: what is tested. `PortableScenario` (portable, may come from the catalogue with a verified exact reference) or `NativeDefinition<R>` (Java-only, carries callbacks).
- **Target**: where it runs (`ExecutionTarget`); never part of the definition or its digest.
- **Binding**: who performs the declared client operations and how the lane is driven.
- **Policy**: how long evidence is kept and how long cleanup may take. Suite policies (`SuitePolicy`, `InapplicablePolicy`) stay outside: they decide a build status, never an outcome.

The request is a value. It is what **preflight** judges, what **start** executes, and what maps one-to-one onto the remote creation messages.

### 3.2 Java sketch (new names marked)

```java
package studio.goodlabs.kafka.kestrel.api;

/** Definition x Target x Binding x Policy. Immutable; holds no resources. */
public sealed interface ExecutionRequest {
    DefinitionSource definition();
    ExecutionTarget target();
    RunPolicy policy();

    /** Runs whose lifecycle KESTREL drives to the end (no consumer control loop). */
    record Hosted<R extends WorkloadObservations>(DefinitionSource definition, ExecutionTarget target,
            HostedBinding<R> binding, RunPolicy policy) implements ExecutionRequest {}

    /** Advanced mode: the consumer drives the control lane through an ExternalRun. */
    record External(DefinitionSource.Portable definition, ExecutionTarget target,
            ExternalWorkloadBinding binding, RunPolicy policy) implements ExecutionRequest {}

    // Typed drafts keep invalid combinations unrepresentable at compile time where possible.
    static Draft.Portable of(Catalogue.Entry entry)           { /* verifies the exact revision (Catalogue.verify) */ }
    static Draft.Portable of(PortableScenario definition)     { }
    static <R extends WorkloadObservations> Draft.Native<R> of(NativeDefinition<R> definition) { }
}

public sealed interface DefinitionSource {
    /** origin is present only for a verified catalogue entry: exact id, revision, bound arguments. */
    record Portable(PortableScenario definition, Optional<Catalogue.Entry> origin) implements DefinitionSource {}
    record Native<R extends WorkloadObservations>(NativeDefinition<R> definition) implements DefinitionSource {}
}

public sealed interface HostedBinding<R extends WorkloadObservations> {
    HostedBinding<WorkloadObservations> NONE = /* definition declares no workload */;
    record Managed(ActorExecutorProvider.Reference executor) implements HostedBinding<WorkloadObservations> {}
    record Operations(OperationBinding binding)               implements HostedBinding<WorkloadObservations> {}
    record NativeWorkload<R extends WorkloadObservations>(Workload<R> workload) implements HostedBinding<R> {}
}

/** New. Replaces RunOptions.evidenceRetention and the hard-coded 15 s CLOSE_BOUND. */
public record RunPolicy(EvidenceRetention evidence, Duration cleanupBound) {
    public static RunPolicy defaults() { return new RunPolicy(EvidenceRetention.SUMMARY_ONLY, Duration.ofSeconds(15)); }
}

public final class Draft {  // fluent, typed
    public static final class Portable {
        public Portable on(ExecutionTarget target)                        { }
        public Portable policy(RunPolicy policy)                          { }
        public ExecutionRequest.Hosted<WorkloadObservations> unbound()    { }  // definition declares no workload
        public ExecutionRequest.Hosted<WorkloadObservations> managed(ActorExecutorProvider.Reference ref) { }
        public ExecutionRequest.Hosted<WorkloadObservations> operations(OperationBinding binding)          { }
        public ExecutionRequest.External external(ExternalWorkloadBinding binding)                         { }
    }
    public static final class Native<R extends WorkloadObservations> {
        public Native<R> on(ExecutionTarget target) { }
        public ExecutionRequest.Hosted<R> workload(Workload<R> workload) { }
    }
}

public final class ScenarioAccess {
    public Preflight preflight(ExecutionRequest request);                        // pure; depth per request, section 3.3
    public <R extends WorkloadObservations> RunHandle<R> start(ExecutionRequest.Hosted<R> request);
    public ExternalRun startExternal(ExecutionRequest.External request);
    public <R extends WorkloadObservations> RunHandle.Result<R> run(ExecutionRequest.Hosted<R> request, Duration awaitBound)
            throws InterruptedException, TimeoutException;                       // start + await + close, as runActors does today
    public ScenarioRequirements inspect(PortableScenario definition);            // retained
    public PortableScenario compose(PortableScenario base, ScenarioExtension extension); // retained, extended
    public List<ActorExecutorProvider.Descriptor> executors();                   // was managedExecutors()
}
```

Example (reuse, managed; compare with the 12-line baseline in section 14.2):

```java
var request = ExecutionRequest.of(kestrel.catalogue().instantiate(ref, Arguments.of("topic", "orders")))
        .on(target).managed(KafkaActorExecutorProvider.REFERENCE);
Preflight p = kestrel.scenarios().preflight(request);            // optional; start repeats it
try (var run = kestrel.scenarios().start(request)) {
    Kestrel.assertPassed(run.await(Duration.ofMinutes(5)));
}
```

### 3.3 Valid and invalid combinations

Rows are the declared workload form of the definition (`Catalogue.WorkloadForm` names `NONE`, `EXTERNAL`, `ACTOR_PLAN`, and named `LEGACY_PHASES` until S7c removed it; a native definition is the fourth kind of row); columns are bindings.

| Definition form | None | Managed | Operations | Native | External |
|---|---|---|---|---|---|
| Portable, no workload (`NONE`) | valid | `Invalid` (no typed plan) | `Invalid` | n/a | `Invalid` (nothing to drive) |
| Portable, untyped external / legacy phases (`EXTERNAL`, `LEGACY_PHASES`) | `Invalid` (workload required) | `Invalid` (not a typed plan; phase recipes are not actor plans) | valid only with a `PhaseExecutor` (section 8.4) | n/a | valid |
| Portable, typed actor plan (`ACTOR_PLAN`) | `Invalid` | valid if executor supports the whole plan; interventions or barriers -> `Unsupported(PREFLIGHT)` | valid; interventions and barriers must be declared by the binding, else `Unsupported(PREFLIGHT)` | n/a | valid; Java receipt vocabulary must cover the plan, else `Unsupported(PREFLIGHT)` |
| Native (`NativeDefinition<R>`) | n/a | n/a | n/a | valid; every `NativeAssertion` must accept `R` | n/a |

Constructed through the typed drafts, the n/a cells do not compile; a request built by hand (or decoded remotely) that falls in an `Invalid` cell yields that outcome from preflight and from `start`.

### 3.4 Preflight: structured result

```java
public record Preflight(Status status, Check definition, Check binding, Check executor, Check target,
        ScenarioRequirements requirements, Set<String> requiredRemoteFeatures,
        Optional<DefinitionIdentity> identity) {

    public enum Status { ESTABLISHED, REFUSED, UNDETERMINABLE }
    public enum Part { DEFINITION, BINDING, EXECUTOR, TARGET }
    public enum Depth { STRUCTURAL, TARGET }       // STRUCTURAL does no I/O; TARGET asks the backend's static capability question (may launch a sidecar, never opens a cluster)

    public record Check(Part part, Status status, List<Diagnostic> diagnostics) {}
    public record Diagnostic(Severity severity, String code, String message,
            Optional<ActionRef> action, Set<CapabilityId> missing) {}

    /** The outcome a start would end with, if any: Invalid or Unsupported(PREFLIGHT). Empty for ESTABLISHED and UNDETERMINABLE. */
    public Optional<ScenarioOutcome> refusal() { }
}
```

Meaning, precisely:

- **ESTABLISHED**: no known refusal at the checked depth. It never means the run will pass, that an executor works, or that the backend honours the plan at runtime.
- **REFUSED**: a definite refusal. Definition invalid or binding mismatch -> `Invalid`. Unsupported plan, executor vocabulary, receipt vocabulary or missing capability -> `Unsupported(PREFLIGHT)` with the capability ids.
- **UNDETERMINABLE**: cannot be decided without provisioning or negotiation (a variant whose premise needs the negotiated broker version, an undeclared client profile). Not a refusal. `start` proceeds and the run may still end `Unsupported(RUNTIME)` or `Inapplicable`.

`start` always repeats the canonical checks; a prior `Preflight` is not a token and is never trusted or cached. A refusal at `start` is a terminal run (existing behaviour: invalid binding is a terminal `Invalid`, an unsupported managed plan a terminal `Unsupported` created without provisioning). Looking up an unknown executor reference is not a refusal of the plan: it throws `NoSuchElementException` before any run exists (existing behaviour), and preflight reports it as `BINDING` diagnostic `executor.unknown`.

### 3.5 Java to remote mapping

| Java | Remote | Information loss / difference |
|---|---|---|
| `Hosted(NONE)` | `CreateRun`, definition with no workload | none |
| `Hosted(Managed)` | `CreateManagedRun` (`executor`) | none |
| `Hosted(Operations)` | `CreateBoundRun` + `OpenBindingSession` (Gate 2, 8.5 to 8.9): the host invokes the consumer's registered operations; a provider installed in the host (`HostMain --managed-executor`, same SPI) is still selected by reference with `CreateManagedRun`. | Transport only: session loss, redelivery and fencing exist remotely; no code is serialized. |
| `Hosted(Native)` | none | Intentional: Java callbacks are never serialized. |
| `External` | `CreateRun` + `actor_binding` / definition `client` | none |
| `preflight(any)` | `PreflightRun` | Java adds `Depth.TARGET` choice; remote always uses target depth because the host owns the registry. |
| `DefinitionSource.Portable.origin` | `ScenarioDefinition.revision` + `DefinitionProvenance` | Remote definitions have no verified origin claim: a client-supplied revision is a label (accepted SDK design). |
| `RunPolicy.evidence` | `evidence_policy` | `cleanupBound` has no wire form (host constant). |
| `ScenarioAccess.run` | `CreateRun` + `StreamRunEvents`/`GetRun` | No synchronous remote RPC; intentional. |

Replacement table for the removed Java overloads: `start(Scenario[,target|options])` -> `of(PortableScenario).unbound()` (a `Scenario` with no workload is a `PortableScenario` from `ScenarioBuilder.buildPortable()`); `start(NativeDefinition, target|options, workload)` / `run(...)` -> `of(NativeDefinition).on(t).workload(w)`; `startManaged(...)`, `startActors`, `runActors`, `validateManaged`, `validateActors` -> `managed(...)` / `operations(...)` + `preflight`; `startExternal(PortableScenario|Entry, options, binding)` -> `external(binding)`; `validate(...)`, `validateBinding(...)` -> `preflight`.

### 3.6 The lane-safety property (preserved and made testable)

The accepted property: **an old host must never be able to ignore an execution-mode field and start a run in another lane**. It is preserved by construction:

1. There is no `execution_mode`, `executor` or `lane` field on `CreateRun`. The managed lane is a different RPC (`CreateManagedRun`) and so is the remote-binding lane (`CreateBoundRun`). An old host answers `UNIMPLEMENTED`; it cannot degrade the request.
2. `PreflightRun` and every other read-only RPC may carry a mode `oneof` because it has no effect.
3. Every mutating RPC whose shape changes in this design is renamed (`SignalRun`), not extended, for the same reason (section 11).
4. `required_features` stays on every request; a feature the host lacks is refused `UNSUPPORTED` before any change. New definition-derived requirements (`scenario.action-ids.v1`, `scenario.workload-contract.v1`) are computed by the host from the definition (`ScenarioFeatureRequirements`), so a client that forgets to list them is refused too.
5. Request fingerprints include the lane and provider; a replay with a different lane or provider is `KEY_REUSED_WITH_DIFFERENT_REQUEST`, never a second run.

Conformance rows (new, in `HostContractTest` and Go `lane_safety_test.go`): `CreateManagedRun` on a host without providers is refused `UNSUPPORTED` naming `scenario.managed-execution.v1` and creates no record; the same key replayed on the other lane conflicts; `SignalRun` against a managed run is `INVALID_ARGUMENT` and changes nothing; a request with no `signal` variant is `INVALID_ARGUMENT`; an old-shape `SignalWorkload` call against a new host is `UNIMPLEMENTED`.

---

## 4. API levels, package layout and `package-classification.txt`

### 4.1 Levels

| Level | Audience | Stability promise | Examples |
|---|---|---|---|
| **consumer** | Anyone running experiments | Highest; changes are release-noted breaking changes pre-1.0 | `Kestrel`, `ExecutionRequest`, `Preflight`, `RunHandle`, `ExternalRun`, `ClusterHandle`, `FaultLifecycle`, `Catalogue.*`, `ScenarioOutcome`/`ScenarioResult`/`Evidence`, `@KestrelTest` |
| **authoring** | Experiment authors | High; the portable model | `ScenarioBuilder`, `PlanBuilder` (new), `Faults`/`Selectors` (new), `Step`, `Assertion` and oracles, `ActorWorkload` + actions, `ScenarioExtension`, `Fragment`, `StateQuery`, `FaultRule` |
| **spi** | Backend and binding authors | Lower; extended with the sealed-set caveat of ADR-0008 | `ClusterBackend`, `ClusterSession`, `BackendProvider`, `FaultInjectionPort`, `WorkloadDriver`, `ActorExecutor`/`OperationBinding` contract, `ActorExecutorProvider`, `ManagedExecutorRegistry`, `ManagedActorExecution`, `KestrelBootstrap`, registry `create`/`track` |

### 4.2 Package layout

No package renames for purity (no duplicate-DTO or rename churn). Two additions and a rule:

- `studio.goodlabs.kafka.kestrel.api` stays consumer.
- **new** `studio.goodlabs.kafka.kestrel.api.authoring`: `ScenarioBuilder`, `PlanBuilder`, `Faults`, `Selectors`, `Arguments`.
- **new** `studio.goodlabs.kafka.kestrel.api.spi`: `ActorExecutor`, `ActorExecutorProvider`, `ManagedExecutorRegistry`, `ManagedActorExecution`, `OperationBinding`/`PhaseExecutor` (section 8), `KestrelBootstrap` (moved from `bootstrap`).
- Mixed legacy packages are classified by **level + type marker**: `application.port.in` is consumer except `ExecuteScenario`, `OpenCluster`, `StepProgress`, which carry **`@Spi`** (new marker annotation, class retention); `application.port.out` is spi except the three handle sub-APIs (`ClusterMutationPort`, `ClusterObservationPort`, `StateInspectionPort`) which carry **`@Consumer`**.

### 4.3 `package-classification.txt` changes

Today the file has two kinds, `public` and `internal`, and two readers (`PublicApiBoundary`, `verifyDistribution`). Proposed grammar: `<kind> <pattern>` where kind is `public-consumer`, `public-authoring`, `public-spi` or `internal`; every reader that treated `public` as one kind treats the three `public-*` as public. Proposed lines (replacing the nine `public` lines at the head of the file):

```
public-consumer  studio.goodlabs.kafka.kestrel.api
public-authoring studio.goodlabs.kafka.kestrel.api.authoring
public-spi       studio.goodlabs.kafka.kestrel.api.spi
public-consumer  studio.goodlabs.kafka.kestrel.application.port.in
public-spi       studio.goodlabs.kafka.kestrel.application.port.out
public-consumer  studio.goodlabs.kafka.kestrel.domain.outcome
public-consumer  studio.goodlabs.kafka.kestrel.domain.event
public-consumer  studio.goodlabs.kafka.kestrel.domain.cluster
public-consumer  studio.goodlabs.kafka.kestrel.domain.capability
public-consumer  studio.goodlabs.kafka.kestrel.domain.compatibility
public-authoring studio.goodlabs.kafka.kestrel.domain.scenario
public-authoring studio.goodlabs.kafka.kestrel.domain.assertion
public-authoring studio.goodlabs.kafka.kestrel.domain.fault
public-authoring studio.goodlabs.kafka.kestrel.domain.state
public-authoring studio.goodlabs.kafka.kestrel.domain.kafka
public-consumer  studio.goodlabs.kafka.kestrel.bootstrap          # BackendRegistry (consumer subset); KestrelBootstrap moves to api.spi
public-consumer  studio.goodlabs.kafka.kestrel.adapters.junit5
public-spi       studio.goodlabs.kafka.kestrel.adapters.compatibility
public-spi       studio.goodlabs.kafka.kestrel.adapters.grpc
public-spi       studio.goodlabs.kafka.kestrel.adapters.kafkaactors   # an SPI implementation, optional, not a consumer API
public-consumer  studio.goodlabs.kafka.kestrel.host                  # not published; unchanged
public-spi       studio.goodlabs.kafka.kestrel.backends.kafka
public-spi       studio.goodlabs.kafka.kestrel.backends.kafka.managed
internal         ..internal..
internal         ..wire..
internal         ..application.service..
```

**Boundary rule (new, in `PublicApiBoundary`)**: a type at level *consumer* may not expose a level-*spi* type in a public or protected signature, and a level-*authoring* type may not expose *spi*. Consumer -> authoring is allowed (a consumer reads `ScenarioOutcome` and passes a `PortableScenario`). The rule makes the current leaks visible and failing: `Workload.Context.checkpoints()` (`WorkloadDriver.Checkpoints`), `ClusterHandle.faults()` (`FaultInjectionPort`), `junit5.Scenarios.run(Scenario, WorkloadDriver)`.

**Sealed-set caveat (ADR-0008)**: adding a case to a sealed hierarchy a consumer switches over is a breaking change after 1.0. Level *consumer* sealed hierarchies (`ScenarioOutcome`, `RunEvent`, `ExecutionRequest`, `HostedBinding`, `Preflight.Status`, `ExternalRun.Completion`) are listed in the release checks; *authoring* sealed hierarchies (`Step`, `ActorWorkload.Action`, assertions) change additively pre-1.0 with release notes.

**Implemented (#525, S9), with the choices the design left open.** The classification grammar is `public-consumer`, `public-authoring`, `public-spi` and `internal` (the old `public` kind is gone, so a public package always states its level); the three readers (`PackageClassification` in the architecture tests, `verifyDistribution`, and the documentation build) read the same file, and the documentation build now fails when a package is documented on the surface of another level (the consumer page carries consumer and authoring packages, the SPI page spi ones). The two markers are `application.port.Spi` and `application.port.Consumer` (class retention, in a package of their own so that `application.port.in` and `.out` stay as the design lists them); a type's level is its marker, else its enclosing type's, else its package's. `ExecuteScenario`, `OpenCluster`, `StepProgress` and `ClusterSpi` carry `@Spi`; the three handle sub-APIs, `BackendError`, `ReplayPosition` and `WorkloadDriver.Checkpoints` carry `@Consumer` (a consumer holds and catches each of them, so they cannot be spi). The boundary rule is `PublicApiLevelsTest` (with fixtures that bite, per kind of exposure and per marker): no consumer or authoring type exposes an spi type in a public or protected signature, in the same sense of "exposes" as the internal-type rule. The rule found 29 exposures on the commit it was written against; the three the design named (`Workload.Context.checkpoints()`, `ClusterHandle.faults()`, the JUnit `Scenarios.run(Scenario, WorkloadDriver)`) are the first and the last, and the middle one was already closed by S8.

Two refinements the design did not state. First, **a method marked `@Spi` is a declared gateway**: the one place a consumer signature may name an spi type, visible where it is declared. It is used exactly where the design keeps an explicit escape hatch: `ClusterHandle.spi()` (the raw session, S8), `Kestrel.Builder.actorExecutor` and `managedExecutors` (installing an executor provider or an allowlist), `BackendRegistry.of` and `create` (a provider is an extension contract), `KestrelHost.start(options, providers)` and the `executors` attribute of `@KestrelTest`. Second, **where the design's package table and its own boundary rule disagree, the rule wins and the table is amended, not the rule**: `OperationBinding` stays in `api` (consumer), because a consumer implements it to bind their own implementation (`Draft.operations`, W2) and the vision lists binding an implementation as an ordinary workflow, so it cannot be spi; `ActorExecutorProvider` stays in `api` marked `@Spi` with its `Reference` and `Descriptor` marked `@Consumer` (a consumer names an executor by reference, an operator implements and installs the provider); `ManagedExecutorRegistry` and `ManagedActorExecution` stay in `api` marked `@Spi`, because they share package-private internals with the facade and moving them would widen the consumer surface (`Hosting`, `RunContext` and `ExecutionTarget.bind` would have to become public). `KestrelBootstrap` moved to `api.spi` (so `BackendRegistry.track` is public, an spi gateway), and consumer code, tests and documentation stopped using it (`PackagedBackendFailuresTest` opens its cluster through the facade). `adapters.kafkaactors` is classified spi (an implementation of the executor contract), so its Javadoc moved to the SPI page; the remote host is classified consumer as the design lists it, has its own page and is not published.


---

## 5. Identity

### 5.1 Inventory today (read from the code)

| Identity | Today | Problem |
|---|---|---|
| Rule | `RuleId(String)` typed | fine |
| Witness | free `String` name in `Step.Witness(name, ...)` and in every oracle (`ExactLogOracle.witness`, `StateInvariant.*.witness`, `NoLossOracle.logWitnesses`...) | wrong-kind witness only found by the runner; no compile-time kind |
| Checkpoint | `String` (`AwaitWorkloadCheckpoint.name`, `ActorWorkload.Checkpoint.name`, `ActorWorkload.interventionCheckpoints`, `ActorBinding.Intervention.checkpoint`) | stringly, but resolved by `Steps.workloadCheckpoints` |
| Actor | `String` id (`Actor.id`, every action's `actor`) | stringly, resolved at construction |
| Action | **1-based position** in `ActorWorkload.actions` | see below |
| Readback phase (legacy) | **0-based position** in `Catalogue.phases` (`ReadbackReport.Observation.phase`, `ReadbackOracle.Expected.phase`) | consumers hard-code positions (the packaged test passes `readBack(bootstrap, 2)` and `Observation(2...)`, `Observation(3...)`) |
| Completion | `ActorReportContract.Completion.completedActions` is `List<Integer>` and must equal `1..N` | ordinal envelope |
| Receipt | every one of 24 report types has an `ordinal` field keyed to the action | ordinal-keyed |

Counted from the code: **13 action types** hold a reference to an earlier action by ordinal (`PollProduced.produceOrdinal`, `BindGroupCoordinator.lookupOrdinal`, `InitAtCoordinator.lookupOrdinal`, `OffsetRequest.startOrdinal`, `AwaitMemberRequest.startOrdinal`, `AwaitRawProduce.startOrdinal`, `CheckRawConnection.startOrdinal`, `CaptureLeaderEpoch.priorOrdinal`, `EpochEndOffset.currentOrdinal` + `requestedOrdinal`, `SettleTransaction.priorOrdinal`, `RecoverTransaction.priorOrdinal`, `WirePartitionRead.metadataOrdinal`, `AwaitTransactionInit.startOrdinal`); **22 oracle types** hold action ordinals; **24 report types** key receipts by ordinal; `remote.proto` has 81 mentions of "ordinal". Catalogue code computes these by hand (`new ProtocolProbeOracle(...ordinal...)`). Inserting one action shifts every later ordinal and silently re-points or breaks every reference; `ScenarioExtension` avoids the problem only by never inserting actions ("preserving actor ordinals").

### 5.2 Decision: stable symbolic action ids

**Recommendation (O2):** every planned action carries a stable `ActionId`; references use `ActionRef`; the ordinal survives only as the derived execution index.

```java
package studio.goodlabs.kafka.kestrel.domain.scenario;          // authoring level, all new

public record ActionId(String value) {                          // [a-z][a-z0-9-]{0,63}, or the frozen legacy form "#<digits>"
    public static ActionId legacy(int ordinal) { return new ActionId("#" + ordinal); }
}
public record ActionRef(ActionId id) {}                         // what a referring action/oracle holds
public record PlannedAction(ActionId id, ActorWorkload.Action action) {}
// ActorWorkload.actions becomes List<PlannedAction>; ordinal(i) = i + 1 is derived, used only at the executor boundary.

public final class PlanBuilder {                                // api.authoring, new
    public ActionRef add(String id, ActorWorkload.Action action) { }   // returns the ref later actions/oracles use
    public ActionRef addLegacy(ActorWorkload.Action action)      { }   // assigns #<n>; used by catalogue revisions whose digest must not change
    public ActorWorkload build(String topic, List<ActorWorkload.Actor> actors) { }
}
```

Rules (one set, shared by 5.4 and 5.5): ids are unique within a plan. The **legacy grammar** `#<n>` is reserved: `#<n>` ids are created only by `PlanBuilder.addLegacy`, by decoding the legacy-ordinal wire form, and by **freezing** (5.5); an author can never write one with `PlanBuilder.add`. A plan mixing `#<n>` ids with named ids can be produced only by freezing a legacy base and inserting named actions (a *frozen composite*); `PlanBuilder` refuses to author such a mix directly. In a frozen composite a `#<n>` id is an **opaque literal**: it no longer says anything about position, which is exactly why it keeps resolving after an insertion. References resolve at construction: unknown id, forward reference where the semantics require a prior action, and wrong action kind (for example `AwaitRawProduce.start` pointing at a non-`StartRawProduce`) are `IllegalArgumentException` in Java and `INVALID_ARGUMENT` remotely, with the same message. Receipts, completion and oracles key by `ActionId`. `ActorReportContract.Completion.completedActions` becomes `List<ActionId>` and must equal the plan order (the order check moves from "equals 1..N" to "equals the plan's ids in order").

Why this and not alternatives: positional ordinals cannot survive insertion (fixture 5 of the algebra document is unauthorable); fragment-scoped ordinals still shift within a fragment; content hashes make ids unreadable and change on any parameter edit. Symbolic ids are the form the existing typed refs (`RuleId`, `RunId`) already use.

### 5.3 Typed references (the rest of the family)

| Ref | Wraps | Scope | Resolved by | Notes |
|---|---|---|---|---|
| `RuleId` (existing) | rule name | definition (+ session at run time) | fault steps, oracles | retained; also names observation rules |
| `ActionRef` (new) | `ActionId` | one actor plan | `ActorWorkload.validateAgainst`, `PortableScenario.validateActor` | section 5.2 |
| `ActorRef` (new) | actor id | one actor plan | same | replaces `String actor` in action records over time; wire stays string |
| `CheckpointRef` (new) | checkpoint name | definition (steps and plan share it) | `Steps.workloadCheckpoints` | `Intervention.checkpoint`, `ScenarioExtension.Checkpoint.name` take it |
| `WitnessRef<Q extends StateQuery>` (new) | witness name + query kind | definition | `Step.Witness` creates it; oracles require the right `Q` | `ExactLogOracle` takes `WitnessRef<StateQuery.LogRead>`; wrong-kind witness fails to compile in Java and is refused by the validator remotely |
| `ReadbackRef` (new) | named readback | definition | `Readback`/`ReadTopics` actions and `ReadbackOracle` | legacy phases expose their positional phase through `run.readbackObligations()` (section 7.4) instead of consumers counting |

`Step.Witness.of(name, query, guarantee, timing)` (new) returns a `Witness<Q>` holding both the step (`.step()`) and the typed ref (`.ref()`), so a witness name is written once. Static `of(...)` factories on the other refs validate the same syntax the wire does.

Wire: all are strings. Typedness is a property of the Java types and of the validator's reference-resolution table; no wire shape needs a second form except action references (5.4).

### 5.4 Remote and digest handling

Two things are kept apart, because only one of them is preserved:

- **Legacy digest representation** (preserved): the bytes hashed for a plan whose ids are exactly `#1..#N` in plan order and which contains no named id. Every immutable catalogue revision keeps its exact `definition_digest`.
- **Legacy wire compatibility** (not preserved): an unchanged pre-S5 client is not supported. The ordinal reference fields are replaced by `ActionRef` (old numbers reserved), so the schema changes for everyone, behind `scenario.action-ids.v1`, as a reviewed pre-1.0 break (13.1). The legacy *form* survives only as one of the two shapes of the new schema.

```proto
message ActionRef { oneof ref {
  string id = 1;        // id form (scenario.action-ids.v1)
  uint32 ordinal = 2;   // legacy-ordinal form
}}
message ActorAction {
  /* existing oneof kind = 1..108 unchanged */
  string id = 200;      // id form only
}
// Every existing uint32 *_ordinal / start_ordinal / prior_ordinal field becomes ActionRef (old numbers reserved).
```

A plan has exactly one **wire form**; there is one canonical encoding per definition, so every plan has one digest:

| Form | When it is the canonical encoding | Shape |
|---|---|---|
| **Legacy-ordinal** | the ids are exactly `#1..#N` in plan order and no id is named | no action has `id`; every reference is `ordinal` |
| **Id form** | every other plan, including every frozen composite | every action has `id`; every reference is `id`; `#<n>` ids appear as literal strings |

- **Mixed wire forms are `INVALID_ARGUMENT`**: some actions with `id` and others without, or an `id` reference to an action without one, or an `ordinal` reference in an id-form plan. This is a statement about the *form*, not about the id grammar: an id-form plan may contain literal `#<n>` ids.
- **Non-canonical encodings are `INVALID_ARGUMENT`** (a second digest for the same definition must be impossible): an id-form plan whose ids are exactly `#1..#N` in order with no named id, and a legacy-ordinal plan that also carries an `id`. An id-form plan containing a `#<n>` id must also contain at least one named id.
- **Decoding** a legacy-ordinal plan assigns `#<n>` ids by position, so the domain only ever sees `ActionRef`. Encoding emits the legacy-ordinal form exactly when the canonical table says so.
- **Composed legacy definition with inserted symbolic actions** (the frozen composite): encoded in id form. Every action carries `id`: base actions keep their literal `#<n>` (so `#3` may sit at plan position 4), inserted actions carry their names; every reference (base and inserted, in actions, receipts, oracles and the completion list) is an `id` reference. The decoder rebuilds the identical plan; the execution index is the position and is never part of the digest in this form.
- **Original field representation preserved (C4).** The legacy digest projection is not "the new `ActionRef` schema serialized without symbolic ids". It reproduces, field for field, the representation the current encoder hashes: the same field numbers and order, the same scalar encodings for ordinals and `*_ordinal` fields (a plain unsigned integer, not a one-of wrapper), the same presence and default-value handling and the same list encodings, so that the bytes hashed are identical to those of the base commit. `ActionRef.ordinal` is therefore projected back to the original ordinal fields before hashing; the `ActionRef` message never appears inside the legacy digest bytes. The same applies to every other change that slice S5 makes to the definition (the `WorkloadContract` union of the algebra document, section 8, the removal of the `externalWorkload`/`actorWorkload` pair, re-keyed receipts and the completion list): each is projected back to its original serialized representation for a legacy-form plan.
- **Digest**: `Fingerprint.definitionBody` hashes the legacy-ordinal form exactly as the encoder does today, and the id form under the same `definition/v1` domain with ids included. A legacy-ordinal plan cannot collide with an id-form plan because the field sets differ. A frozen composite never equals its base's digest (it has its own name, ids and actions), which also means it is never presented as the original revision.
- **Fixed regression baseline (required).** Before any S5 code is written, a **golden file** of definition digests is produced by the *current* encoder (the encoder that exists on the base commit) over the **entire** definition (every field the encoder hashes: metadata, requirements, steps, assertions, rules, the workload and every part that the `WorkloadContract` union or any other S5 change touches, not only the action list) for every registered catalogue revision, every immutable contract definition used by the host contract tests, and a set of fixed hand-built legacy definitions, and is checked in as its own commit whose message records the base commit. S5's digest test compares the changed encoder against that file. It must not compare two encoders that were both changed in the same slice, and the golden values are never regenerated in a slice that touches the encoder; a legitimately different experiment is a new revision with its own digest (R8). The test carries a deliberate negative control (a one-byte change in the encoder fails it).
- The host derives `scenario.action-ids.v1` for any id-form plan and for any receipt keyed by `id`; a host without the feature refuses it before any change. A legacy-ordinal plan also requires the feature (the schema fields changed) so an old host can never misread an `ActionRef`.
- Receipts: `ActorControlReceipt.action_ordinal` and the other receipt `ordinal` fields become `ActionRef` in the plan's own form; the completion `completed_actions` becomes `repeated ActionRef` in the plan's own form.

### 5.5 Composition and insertion

Three kinds are kept distinct because they make different promises about base obligations:

| Kind | What it may change | Promise | Mechanism |
|---|---|---|---|
| **Additive extension** | Adds steps at named top-level pauses, appends assertions, and inserts actions **only where experiment-neutrality is established conservatively** (below) | The original **obligations** (every base action, step order, assertion, requirement) **and the original execution contract** (what the experiment does to the cluster and to its clients, and when) are preserved; the extension cannot weaken the base; the base verdict is still judged | `ScenarioValidation.compose` (retained) + `ScenarioExtension.actions` (new) |
| **Fragment** | A reusable parameterised step sequence expanded at decode time | Expanded steps are plain steps; no hidden semantics | `Fragment` (retained). Action-level fragments are deferred (algebra doc, section 6) |
| **Derived definition** | Anything, including effectful or non-neutral actions and rule edits | **No inherited promise.** It is a new experiment with recorded lineage; base assertions are not inherited unless restated | `Derivation` (new): `Derivation.from(base).renamed(name)....build()`; provenance records `derivedFrom` base digest; never labelled as the original exact definition |

```java
public record ScenarioExtension(String name, List<Checkpoint> checkpoints, List<ActionInsertion> actions, List<Assertion> assertions) {
    /** Insert planned actions before or after an existing action. New ids must not collide. */
    public record ActionInsertion(ActionRef anchor, Position position, List<PlannedAction> actions) {}
    public enum Position { BEFORE, AFTER }
}
```

**Why `Effect` is not enough.** `Effect.READ_ONLY` and `Effect.NONE` say an action does not change the log, offsets, membership or topology (algebra 3.7). They do **not** say the action leaves the experiment unchanged. A read can consume a one-shot fault (`Occurrence` counts matching requests, so an extra Fetch or Metadata request can be "the second request"); it changes request counts and request ordering that `CountOracle`, `ObservedOrderOracle`, `RetryIdentityOracle` and the fault windows measure; it advances client state (metadata cache, fetch position, session ids, connection reuse); it affects bounded recovery and absence windows (the time a read takes and the requests it issues sit inside those windows); and it can interfere with connection attribution (a new or reused connection is attributed to an actor). `WaitInterval` is classified `NONE` yet changes timing, which is the very thing absence evidence measures.

**Insertion rule (replaces the effect-neutral rule).** An `ActionInsertion` is accepted only if **both** hold, and is otherwise refused atomically with `Invalid("action '<id>' cannot be established as experiment-neutral for this definition; use a derived definition")`:

1. *Structural*: the anchor exists exactly once; new ids are unique and named; inserted actions may reference base actions by id but base actions never reference inserted ones; no inserted action has an effect other than `NONE` or `READ_ONLY`, and an unclassified action is refused (fails closed). This is necessary, never sufficient.
2. *Neutrality, established conservatively from data, never by a semantic interference analyser*: every inserted action's declared **interference footprint** (new: the closed set of broker API keys it may send, topics and partitions it touches, whether it uses an existing actor's client, whether it opens a connection, whether it consumes time) is covered by an **insertion slot** that the *base definition declares* for that anchor. A slot is a fixed, reviewed statement by the base's author ("at this anchor, requests of these API keys against these topics from a new actor identity cannot match any fault selector, count, window or attribution rule of this definition"); it is data in the definition (it changes the digest, so it exists only in a new or authored revision) and is supported by a committed neutrality fixture with a positive case and a deliberate negative case (a covered footprint passes; an uncovered one is refused). **A slot is an explicit contract declared by the definition's author, supported by executable fixtures against the reference implementations; it is not a proof of noninterference for arbitrary consumer implementations** (a consumer's own client, product code or timing is outside what KESTREL can analyse), and no document, message or test may describe it as one (C5). A definition with no slot at an anchor accepts only actions whose footprint is empty (no broker request, no client, no connection, no time), which today is the `BindPartition` family and nothing else. `WaitInterval`, any read, any probe and anything that opens a client or connection are **never** inserted by extension without a slot, and a slot never covers `WaitInterval` inside a bounded window.

**The same rule applies to inserted steps (C5).** The extension's `checkpoints` add steps at named top-level pauses (faults, witnesses, mutations, waits, product interventions). A step is an effect on the experiment exactly as an action is: a witness query or a wait can change request counts, timing and a fault window. Every step kind therefore declares an effect classification and an interference footprint (a fault, mutation, intervention or any unclassified step is effectful and means a derived definition), and an inserted step is accepted only when its footprint is empty or covered by a slot the base declared at that checkpoint, with the same fixture, the same negative control and the same wording: a contract, not a proof. A step in the original definition is never reordered or removed by an extension.

Consequences: the retained `ExactLogOracle` and `RetryIdentityOracle` of a base keep their meaning; an extra `Readback` into an existing response-loss plan is an additive extension **only** if the base declared a slot for it, and otherwise a derived definition. No catalogue revision declares slots today; the first revision that does is an explicit authoring act with its fixture. Where it is unclear, the answer is "derived definition", never a heuristic.

**Freezing and the output.** A legacy-shaped base is **frozen** first: every `#<n>` becomes a literal opaque id (5.2), every reference keeps resolving, and the output is a frozen composite in id form (5.4). The output has a new name, its own digest and no inherited catalogue revision (retained rule); its lineage records the base digest.

Insertion is testable as: base `ExactLogOracle` and `RetryIdentityOracle` unchanged and still judged; a covered insertion at a declared slot accepted and an uncovered one refused with the derived-definition message; a footprint-intersecting insertion refused even though its `Effect` is `READ_ONLY` (the negative control for the rule above); `completedActions` order equals the output plan order; references into later actions still resolve; the frozen composite round-trips in id form with a stable digest.

**Implemented (#525, S6), with the choices the design left open.** `ScenarioComposition` is the one transformation (`extend` and `derive`); `ActionEffects` and `StepEffects` classify every action and step (a registry plus a test that fails for an unclassified action, because Java 17 has no exhaustive pattern switch); a slot (`InsertionSlot`) is data of `PortableScenario` with a lineage beside it, both in the definition and its digest. An extension cannot add actors, so an inserted action is an independent reader or uses an existing actor; `Open` is a connection effect and is never inserted. A declared product intervention is refused as an extension (KESTREL cannot show it leaves the experiment unchanged) and is available to a derivation. A data read or wire exchange the plan declares is judged by an assertion derived from the plan (#455), so an inserted read re-derives that assertion: the base's expectations stay in plan order and the new ones are added, and the obligation only grows. A derivation restates base assertions by name or all of them explicitly; the plan-derived assertion of its own plan is always present. A slot is refused when it covers requests a fault selector of the definition matches, or time in a plan that measures a bounded window: a comparison of declared data, not an interference analyser. No catalogue revision declares a slot (adding one would retire a revision, which the digest baseline forbids), so the demonstrations declare it in an authored derived revision of a catalogue entry.

---

## 6. Faults: tracked lifecycle as the ordinary path

### 6.1 Today

`ClusterHandle.faults()` returns the **raw** `FaultInjectionPort` (untracked; its own javadoc says so) and `faultLifecycle()` is a default method that throws `CapabilityMissing`. ADR-0008 tells scenario-runner users they never call `faults().arm` directly, and the remote `Faults` service is entirely tracked (host ledger). So the ordinary Java path today is the unsafe one.

### 6.2 Decision

```java
public interface ClusterHandle extends AutoCloseable {        // consumer level
    FaultLifecycle faults();                                  // tracked; was faultLifecycle(); no default that throws silently-capable
    ClusterMutationPort mutations();                          // retained, guarded by the handle
    ClusterObservationPort observations();
    StateInspectionPort state();
    ClusterEvents events();
    FinishedTrace finish();
    ClusterSpi spi();                                         // @Spi. rawFaults(), session(): the escape hatch, explicit
    // unchanged: id(), bootstrapEndpoints(), witnessEndpoints(), capabilities(), compatibility(), close()
}
public interface FaultLifecycle {                             // retained (arm, armed, disarmAll, DisarmReport) plus:
    FaultHandle arm(FaultRule rule);                          // request rules
    ConnectionRuleHandle arm(ConnectionRule rule);            // typed mechanism: new, mirrors ArmConnectionRule
    Optional<HoldHandle> awaitHeld(FaultHandle rule, Duration bound);   // concrete hold id with release()/abort()
    DisarmReport disarmAll(Scope scope);                      // REQUEST_RULES | CONNECTION_RULES | ALL; residuals explicit
}
```

Behaviour carried unchanged from `FaultLifecycle` and ADR-0014/0015: arm returns after backend acknowledgment; an arm that throws is an effect-unknown, reconciled by disarm-by-id (a `NotFound` is the proof of absence); a rule that cannot be disarmed stays in the ledger as residual and is never silently abandoned; disarm never releases an existing hold; hold has its own lifetime and explicit resolution result; `close()` of the handle releases the cluster and every rule, and does not silently release held traffic. The existing `armed()`/`disarmAll()` linearizability text is kept.

Removing the default that throws: a handle implemented outside the library that does not offer a lifecycle must not compile into a state where `faults()` is callable and fails. The three consumer sub-APIs are mandatory on the handle; a backend without fault arming is `Unsupported` at open (existing `ClusterOpening.Unsupported`), which is where it already belongs.

### 6.3 Selector and fault factories (authoring, new)

The raw construction (`RequestSelector.of(api, topic, partition, new Occurrence(n, OccurrenceScope.TOPIC_PARTITION))`) is a three-part value in nearly every example (#445.2). Phase is named by the factory, never defaulted:

```java
package studio.goodlabs.kafka.kestrel.api.authoring;

public final class Selectors {
    public static Request produce(String topic, int partition)  { }   // KnownKafkaIds.PRODUCE
    public static Request request(KafkaApiKey api)              { }
    public static final class Request {
        public Request nth(int n)                { }                  // occurrence 1-based
        public Request times(int count)          { }                  // lifetime: counted
        public Request persistently()            { }                  // Occurrence.PERSISTENT
        public Request perTopicPartition()       { }                  // OccurrenceScope.TOPIC_PARTITION
        public Request perBroker() / clusterWide() { }
        public Request group(String g) / broker(int id) / includePending() { }
        public RequestSelector build()           { }                  // same validation as RequestSelector
    }
}
public final class Faults {
    public static FaultRule loseResponseAfterApply(RuleId id, RequestSelector s) { /* AFTER_APPLY_BEFORE_RESPONSE + DisconnectConnection */ }
    public static FaultRule failBeforeApply(RuleId id, RequestSelector s, KafkaErrorCode code)       { /* BEFORE_APPLY + ReturnError */ }
    public static FaultRule withholdResponse(RuleId id, RequestSelector s)                           { /* BEFORE_SEND + WithholdResponse */ }
    public static FaultRule holdRequest(RuleId id, RequestSelector s)                                { /* HoldRequest */ }
    public static FaultRule patchResponse(RuleId id, RequestSelector s, ResponsePatch patch)         { }
}
```

Each factory produces the existing `FaultRule(RuleId, RequestSelector, RequestPhase, RuleAction)`; there is no new rule type. A selector a backend cannot evaluate is still refused at arm, never narrowed (`RequestSelector` contract).

**Implemented (#525, S8), with the choices the design left open.** `ClusterHandle.faults()` is the tracked `FaultLifecycle` and is abstract (no default that throws); `faultLifecycle()` and the raw `faults()` are gone, and `spi()` returns a `ClusterSpi` with `rawFaults()` and `session()`. `FaultLifecycle` gained `arm(ConnectionRule)` (a `ConnectionRuleHandle`: id, state `ARMED`/`DISARMED`, `replayCursor`, `waitRefused`, `disarm`), `awaitHeld(FaultHandle, Duration)` (an `Optional<HoldHandle>`), `armed(Scope)` and `disarmAll(Scope)`; the unscoped `armed()` and `disarmAll()` remain as `Scope.ALL`, so a clean report still means that nothing armed through the lifecycle is left. The two families share one rule-id namespace and one ledger (a stranded rule of either family is a residual of its scope). A `HoldHandle` is a hold observed in the trace, identified by the request it holds, with the hold id once the trace names it (a withheld response names it when withheld, a request hold when it resolves); its `release()` resolves by the rule, as the backend contract does, and returns this hold's own outcome. **There is no `abort()`**: the backend contract has a release and a discard by the loss of the connection or the session, and an operation the backend cannot do is not offered (a recorded gap against the sentence above, not a shim). A connection-rule wait exists only for a refuse rule, as on the wire. `Selectors` and `Faults` are in `api.authoring` and build the existing `RequestSelector` and `FaultRule`; the occurrence scope defaults to the topic-partition when the selector names one and to the cluster otherwise. The remote form is one additive field: `DisarmAllFaultsRequest.scope` (`FaultScope`, feature `fault.disarm-scope.v1`, row C251, implemented by `HostContractTest` and the Go conformance suite), where not set stays request rules only; every other call of the tracked lifecycle already existed on the `Faults` service, and the host now arms and disarms its connection rules through the Java lifecycle (it keeps only the per-session entry that reads back state and cursor). W10 is `ImperativeClusterWorkflowTest` and `workflow_imperative_test.go`.

---

## 7. Run-handle synchronization

### 7.1 State machines

`RunHandle.State`: `CREATED -> RUNNING -> TERMINAL` (a terminal handle keeps its `Result`). `ExternalRun.State` adds the control lane: endpoints (empty until the workload is active; empty again at terminal), selected checkpoints, `arrived`, `resumed`, signalled barriers, `completed`, `cancelled`, `terminal`. The engine, not the consumer, grants resume.

### 7.2 Java API (built on the existing lane and stream, no new threads)

```java
public interface Run<R extends WorkloadObservations> extends AutoCloseable {   // new common supertype of RunHandle and ExternalRun
    RunProvenance provenance();
    RunHandle.State lifecycle();   // implemented as `lifecycle()`: `ExternalRun.state()` already returns the control lane's State (endpoints, arrivals, completion), so the common lifecycle takes its own name and `RunHandle.state()` stays as it was (#525, S4)
    List<StepResult> steps();
    Optional<RunHandle.Result<R>> outcome();
    RunHandle.Result<R> await(Duration bound) throws InterruptedException, TimeoutException;       // retained
    AwaitResult awaitCondition(RunCondition condition, Duration bound) throws InterruptedException;  // new, bounded, not a verdict
    RunEvents events();                                                                             // new, cursor over typed events
    void cancel();   void close();
}
public sealed interface RunCondition {      // new
    record EndpointsPublished() ...; record CheckpointArrived(CheckpointRef c) ...; record CheckpointResumed(CheckpointRef c) ...;
    record StepFinished(String path) ...;  record Terminal() ...;
}
public record AwaitResult(Kind kind, long observedSequence, Optional<RunHandle.Result<?>> terminal) {
    public enum Kind { SATISFIED, TERMINAL_FIRST, CANCELLED, TIMED_OUT }   // never a verdict; TERMINAL_FIRST carries the result
}
public interface RunEvents {                // new
    List<RunEvent> after(long sequence);                                   // retained window; OBSERVATION_LOST if older (typed exception)
    Optional<RunEvent> next(long afterSequence, Duration bound) throws InterruptedException;
}
public sealed interface RunEvent {          // new, mirrors remote RunEvent 1:1
    long sequence();
    record StateChanged(...), EndpointsPublished(List<String> bootstrapServers), StepChanged(...), CheckpointArrived(CheckpointRef c),
           CheckpointResumed(CheckpointRef c), BarrierSignalled(String name), InterventionRecorded(CheckpointRef c),
           CompletionAccepted(), Terminal(RunHandle.Result<?> result) {}
}
// ExternalRun additions
public List<String> awaitEndpoints(Duration bound) throws InterruptedException, TimeoutException;          // fails fast if terminal first
public void arriveAndAwaitResume(CheckpointRef c, Optional<ActorBinding.Intervention> receipt, Duration bound)
        throws InterruptedException, TimeoutException;
public List<CheckpointRef> checkpoints();                                                                    // from the definition
public List<ReadbackObligation> readbackObligations();                                                       // section 7.4
```

Semantics, stated once:

- **Bounded awaiting.** Every wait takes a positive bound. A timeout is not cancellation and does not affect the run (existing `RunHandle.await` rule). A wait never acquires a resource.
- **Terminal and cancel detection.** If the run ends (or is cancelled) before the condition holds, the wait returns `TERMINAL_FIRST`/`CANCELLED` at once with the result; it never loops forever. This removes the duty the baseline test carries in `awaitState` ("if (state.terminal()) throw ...").
- **Races.** Await vs terminal: whichever the engine records first in the event sequence wins, deterministically, because both read the same event log. Await vs cancel: cancel never rewrites a recorded terminal result. Two concurrent `arriveAndAwaitResume` for different checkpoints: refused by the existing "only the next selected checkpoint is admitted" rule; for the same checkpoint: idempotent.
- **Lane serialization.** `arrive`, `signalBarrier`, `complete` stay serialised on one monitor (existing).
- **Determinism.** Waits are condition waits on recorded events with a real-time bound only as the upper limit; tests inject the bound, they never sleep (`docs/development/test-determinism.md`).

### 7.3 Remote mapping and the "new RPC?" decision

| Java | Remote today | Gap | Decision |
|---|---|---|---|
| `awaitEndpoints` | `GetRun.bootstrap_servers` while RUNNING; `StreamRunEvents` emits `RunStateChanged(RUNNING)` | **No event announces endpoint publication, and RUNNING precedes it** (read in `HostRuns.snapshot`: `bootstrap_servers` is filled from the lane's addresses only once published). A client must poll `GetRun`. The Go quickstart does exactly that (a 10 ms sleep loop). | add run event `endpoints_published { repeated string bootstrap_servers }` (tag 7) |
| `arriveAndAwaitResume` | `SignalWorkload.checkpoint` then poll `GetRun.resumed_workload_checkpoints` | A poll loop per checkpoint | add `await_resume_millis` to the arrival signal (section 11.1): the host answers after resume or the bound, state-based, never an error on timeout |
| `awaitCondition`, `events()` | `StreamRunEvents` (gap-free, cursor, replay window, terminal last) | none for the above two | no change |
| terminal/cancel detection | stream `terminal` event; `GetRun` authoritative | none | no change |
| `CompletionAccepted`, `InterventionRecorded` | visible only by polling `GetRun` (`workload_signalled`, `intervention_receipts`) | polling | add bodies 8 and 9 |

**Decision: no new wait RPC.** `StreamRunEvents` is already the right primitive (cursor, retention, terminal guarantee); a unary `AwaitRun` would re-implement it with a worse failure model. Revisit only if the Go acceptance suite shows more than one hand-written wait helper still needed after the two additions. The three additions are covered by one feature id, `scenario.run-sync.v1`, because a client that relies on them must not run against a host without them. Old readers count unknown event bodies and ignore them (tier 1 of the unknown-item rule), so adding bodies is not breaking for them.

### 7.4 Readback obligations from the definition

The baseline passes readback positions by hand. `ExternalRun.readbackObligations()` returns, from the bound definition, `List<ReadbackObligation(ReadbackRef ref, ReadIsolation isolation, List<ExpectedRecord> expected)>`. For legacy phases the ref is derived from the declared phase position exactly as `ReadbackOracle.Expected.phase` already defines it; for named readbacks it is the symbolic id. `ExternalRun.Legacy.readback(...)` accepts observations keyed by `ReadbackRef`. The oracle, its positional prefix rule, and the `Invalid`-on-missing contract are unchanged.

---

## 8. Consumer operation bindings: "test my implementation"

### 8.1 Problem and relation to the issues

A consumer wants KESTREL to run a recipe while the **consumer's implementation performs the client operations**, with KESTREL coordinating, injecting the fault, witnessing and judging. Today there are two partial answers: `startExternal` (the consumer writes the whole lane loop) and managed execution (KESTREL's own Kafka client; interventions refused). Issues **#345** (test an implementation), **#360** (`EXTERNAL_NATIVE` runtime plans need consumer-provided bindings; 4 plans) and **#361** (plans with external interventions or barriers; 10 plans) ask for one documented binding contract plus a reference binding. The managed executor is the same contract with a KESTREL-provided implementation. For a remote consumer the same contract is reached through a host-driven binding session (8.5 to 8.9): KESTREL still owns sequence, synchronization, faults and verdicts, and the consumer only performs the operations it registered.

### 8.2 The binding contract

One SPI, extending today's `ActorExecutor` (which already has `clientProfile`, a pure `unsupported` preflight, `open(plan, endpoints)`, `Session.execute`, `reports`, bounded `close`):

```java
package studio.goodlabs.kafka.kestrel.api.spi;

public interface OperationBinding extends ActorExecutor {   // ActorExecutor name retained; OperationBinding adds the lifecycle below
    Capabilities capabilities();                           // pure; declares what the binding can honour
    record Capabilities(boolean interventions, Set<String> barriers, Set<String> externalRuntimeProfiles) {
        public static final Capabilities OPERATIONS_ONLY = new Capabilities(false, Set.of(), Set.of());
    }
    @Override Session open(ActorWorkload plan, BootstrapEndpoints endpoints, BindingContext context) throws Exception;

    interface Session extends ActorExecutor.Session {
        /** Called once per declared action, in plan order, on the run-owned workload thread. */
        void execute(ActionRef action, int ordinal, ActorWorkload.Action a) throws Exception;
        /** Called once when the engine reaches an intervention checkpoint, before resume. */
        default InterventionReceipt intervene(InterventionContext c) throws Exception { throw new UnsupportedOperationException(); }
    }
}
public interface BindingContext {                          // what the engine gives a binding
    RunId run();   Clock clock();                          // stable identity for idempotent product-side effects
    void signalBarrier(String name);                       // only for barriers declared in capabilities()
}
public record InterventionContext(CheckpointRef checkpoint, ActorBinding.Intervention choice,
        RunId run, Duration bound) {}                      // bound = min(checkpoint bound, remaining run deadline)
public record InterventionReceipt(ActorBinding.Intervention choice) {}   // equals the bound choice; a claim, not proof

/** For legacy phase recipes (section 8.4). Removed in S7c; kept here as the design record of S7. */
public interface PhaseExecutor {
    ClientProfile clientProfile();
    void produce(Catalogue.Phase phase, BootstrapEndpoints endpoints) throws Exception;     // ops by Catalogue.Operation
    List<ReadbackReport.ObservedRecord> readback(Catalogue.Readback expected, BootstrapEndpoints endpoints) throws Exception;
}
```

Managed and Operations differ only in who constructs the `OperationBinding`: `Managed(ref)` looks it up in the facade/host registry (`ManagedExecutorRegistry`), `Operations(binding)` is passed inline (Java only). Both run through the one `ManagedActorExecution.driver`; there is no second runner.

### 8.3 How KESTREL invokes the declared operations and judges

1. **Admission before provisioning** (`preflight`): the engine checks the plan against `unsupported(...)` and `capabilities()`: every action the binding cannot perform, every `EXTERNAL_NATIVE` runtime profile not in `externalRuntimeProfiles`, every intervention checkpoint when `interventions` is false, every external barrier not in `barriers` -> `Unsupported(PREFLIGHT)` naming the action ids. A binding/definition mismatch (intervention choices differ from the declared checkpoints) -> `Invalid`.
2. **Execution**: after endpoints are published the engine calls `open`, then `execute(actionRef, ordinal, action)` for each non-checkpoint action in order. It owns the control lane: at a `Checkpoint` it stops, runs the intervening steps (faults, witnesses, mutations), then grants resume. The binding never sees a recipe id (retained rule: an executor must not choose actions by catalogue identity or turn expectations into observations).
3. **Interventions (the #361 lifecycle)**: `DECLARED` (plan `interventionCheckpoints`) -> `BOUND` (`ActorBinding` explicit choice per checkpoint: `DIRECT_CONTROL` means no product action, or `EXTERNAL` + a stable `actionId`) -> `VERIFIED` (preflight) -> `ARRIVED` (engine reaches the checkpoint; the lane stops) -> `INVOKED` (`Session.intervene` called **at most once**, with run identity so the product-side action can be idempotent) -> `RECEIPTED` (the returned receipt must equal the bound choice) -> `RESUMED` (engine runs the steps between and grants resume). A throw, a bound overrun, or interruption never advances the lane: the run ends `InfrastructureError` (binding failed; the cause class and checkpoint are in the detail), or `Cancelled` if the run was being cancelled. KESTREL never retries an intervention and does not claim exactly-once external effects.
4. **Judging**: after the last action the engine admits `reports()` with `ActorReportContract.validateJava` (shape, ids, receipts); a missing required observation ends the run `Invalid`; then it judges the assertions on independent evidence (witnesses and the complete trace). Receipts and intervention receipts are claims and never substitute evidence. The intervention's *product effect* is asserted by the consumer, either inside `intervene` (consumer-owned product verdict) and/or by KESTREL steps/assertions the consumer composed at that checkpoint (`ScenarioExtension.Checkpoint` with `declareIntervention = true`). Generic Kafka verdict and product verdict stay separate; the consumer composes both (`result.outcome() is Passed` and its own product checks).
5. **Cleanup**: the engine owns the order: close the session (binding releases its clients and runtimes within `RunPolicy.cleanupBound`), publish the completion only after successful cleanup, then close the cluster session before the trace drains (ADR-0012). A binding whose `close` fails ends the run `InfrastructureError`; no successful completion is synthesized.

### 8.4 Legacy phase recipes

Until S7c the catalogue held recipes that were not actor plans: an ordered list of phases (`Catalogue.Phase`, with an optional `Readback`) that only a consumer's own client could run, in Java through a `PhaseExecutor` bridge that handed it the inputs of the operations the bridge could express (`READY` and `PRODUCE`) and judged its readback. Eleven recipes, sixteen registered revisions (the lost acknowledgement, the commit and abort of a transaction, the ambiguous offset commit with and without a coordinator move, the leader move, the durable append, the Produce and Metadata round trip, coordinator discovery, metadata isolation, the triggered leader move, the partial offset commit and the applied timeout).

**Decision (C2): migrate, do not mirror.** Remote invocation carries a closed `ActorAction`; there is no remote `PhaseExecutor`, and none was added: a second invocation vocabulary (phase operations) beside `ActorAction` would be a second binding contract and a second recipe walker, which this design excludes. Each recipe became a **new immutable revision** expressed as a typed actor plan, so no capability is Java-only by accident (API vision, sections 2 and 4):

- The produce and the readback are `Produce` and `Readback` actions, judged by `ActorReadOracle` from the plan; the checkpoints are engine-owned; the faults, mutations, witnesses and assertions of the recipe are kept as they were. Where the typed vocabulary states more than a phase did, the successor judges the stricter claim: a Metadata answer (`WireMetadata`), the coordinator lookup (`LookupCoordinator` and its oracle), the group offset exchanges (`GroupExchange` on a classic group wire actor, with the coordinator witness of the discovery) and, for the partial offset commit, two new actions, `PartitionedOffsetCommit` and `PartitionedOffsetFetch`, whose receipts each partition's own error and offset are judged by `PartitionedOffsetOracle` (feature `scenario.partitioned-offsets.v1`).
- **The old revisions are retired**, not kept beside the successors: the registration is removed, so requesting one is an unknown revision (`NOT_FOUND` remotely) and never resolves to its successor; the caller who wants the successor names it. The golden digest baseline lost the sixteen lines of the retired revisions in its own commit, with the owner's recorded approval (the runbook rule), and gained a line for each successor.
- **`PhaseExecutor`, `PhaseExecution`, `HostedBinding.Phases`, `Draft.phases`, the phase `Readback`, `ReadbackOracle` and `ReadbackReport`, `ExternalRun.Legacy.readback`, the structured catalogue workload (`CatalogueWorkload` and its phases) and the remote readback assertion are removed with no shim.** A definition with no typed actor plan (an untyped external workload) has no remote binding and is `Unsupported(PREFLIGHT)` (`executor.no-typed-plan`), run on the external lane.
- **Equivalence is of obligations, not of structure, and it is not claimed where it does not hold.** While both were registered, `PhaseSuccessorTest` (in the commit that added the successors; the legacy definitions are gone with the retirement) compared each successor with the recipe it replaced: topology and deadline equal; every step of the old recipe (checkpoints, faults, mutations, witnesses) present and in order; every assertion present; the records written and the readbacks required equal, in order; every operation carried by an action of the stated kind; with negative controls that find a dropped readback, assertion, fault, record or checkpoint. For a revision that was superseded within its lineage the comparison was only containment (assertion kinds, faults and mutations). The per-family result is below and in the justification file; where a revision differs from its successor in topology, keys, isolation or witnesses, the successor is **not** equivalent and the difference is stated, not claimed away.
- **Qualification.** Each of the twelve successors runs on kfake through the managed Java executor and passes (`ManagedQualificationTest` runs every registered revision). **Consumer-bound qualification, the Java `OperationBinding` and the remote binding performing the successor, is outstanding for six of them**: the transaction, the two offset commits, discovery, metadata isolation and the partial commit use actions (`BeginTransaction`, `EndTransaction`, `GroupExchange`, `LookupCoordinator`, `WireMetadata`, `PartitionedOffsetCommit`, `PartitionedOffsetFetch`) that the inputs-only projection (`ActionInputs.projectable`) and the incremental receipt admission (`ActorReportContract.admitsIncrementally`) do not yet cover. They stay outstanding until the operation and evidence algebra (S13, S14, S21) brings them into the projection; extending the vocabulary here would be a second, partial algebra. **S13 brought one of the six in** (`metadata.late-topic-isolation` 2, via the exact Metadata request) and **S14 another** (`transaction.commit-abort-record-visibility`, revision 7, via the transaction receipts); the others remain, with the slice that closes each in the S13 and S14 implementation notes below. The other six (the lost acknowledgement, the leader move, the durable append, the round trip, the triggered leader move and the applied timeout) use only projectable actions; the lost acknowledgement and the leader move are bound through the Java binding and the Go reference binding with the same digest, verdicts and receipts (the equivalence fixtures of 8.9), with the defective publisher that never retries `Failed` on the retry identity in both.

**Per-family mapping of obligations (#525, S7c).** *Preserved*: the faults, mutations, witnesses and assertions of every recipe, the records it writes, its client readbacks and its checkpoints. *Strengthened*: the offset commits, coordinator discovery, metadata isolation and the partial commit judge exact wire answers (a Metadata v12 answer, a FindCoordinator v3 answer judged against topology witnesses, memberless OffsetCommit and OffsetFetch) where the legacy client checked its own responses, and the partial commit's per-partition answers are an assertion instead of an executor check. *Redundant variants intentionally retired, not equivalent*: `produce.after-apply-response-loss-retry` 5, 6 and 7, which differ from 9 in topology (one broker against two), keys (equal to the value against null), isolation (read committed against read uncommitted) and witnesses (no exact log, a final one only, against a retried and a final one); and `transaction.commit-abort-record-visibility` 3, which is revision 5 at its default arguments. *Behavioural distinctions no longer provided*: the single-broker and keyed, committed-isolation view of the lost acknowledgement; the round trip's hint to read back with the workload's own client; the triggered leader move's tolerant recovery send (a bounded retry with a Metadata refresh after a failed send is an ordinary acknowledged Produce now). *Consumer capability lost*: the `PhaseExecutor` bridge and the external lane's untyped binding for these recipes (they are typed plans); a consumer whose client cannot perform exact group requests cannot be bound to the offset, discovery and partial-commit recipes; and consumer-bound qualification of six successors is outstanding as above.

**S7c done when** (executable): the registry holds no recipe that is a list of phases, and every revision that was one is retired with a registered typed successor of the same recipe (`LegacyPhaseRetirementTest`); each successor is admitted and passes on kfake through the managed executor; the golden baseline carries a line for each successor and no line for a retired revision; W2b binds the successor through the Java and the remote binding with matching verdicts. **The consumer-bound half of the second criterion is met for the successors whose actions are all inputs-only (six at S7c, the metadata isolation at S13, the transaction at S14) and outstanding for the rest (above and the S13 and S14 notes); S7c is therefore the structural migration, and the consumer-bound qualification of the remainder closes with S21.**

**Implementation notes (S7, Java).** Where the code departs from the sketches of 8.2 and 8.4 (each is an interpretation, recorded so a reviewer can disagree):

- **One interface, no `extends`.** `ActorExecutor` is renamed `OperationBinding` and is the single contract (`ActorExecutorProvider` still creates one); the managed executor implements it with `Capabilities.OPERATIONS_ONLY` and answers per plan through `unsupported(...)`. No alias remains.
- **`Capabilities` is `(operations, interventions)`**, the kinds of action it performs and the product actions it can perform (a choice naming one it does not declare is `Unsupported(PREFLIGHT)`), not a boolean. The sketch's `barriers` and `externalRuntimeProfiles` are not there: no action of a plan signals a barrier, so a binding could signal one only by knowing the recipe, and a plan that awaits one is refused for every binding (`executor.barriers-unsupported`); the `EXTERNAL_NATIVE` actions (#360) embed expectations (`ExternalFinish`) and are refused as `executor.no-inputs-only-form` until S21, so #360 is not closed.
- **Inputs only** is `ActionInputs` in `kestrel-domain`, defined for `Open`, `Close`, `Metadata`, `Produce`, `QueueProduce`, `AwaitAcks`, `NoAcks` and `Readback` (whose expected records are removed: `Readback` accepts an empty expectation as a value and a plan still refuses one). A consumer's binding is never handed any other kind; the managed executor, installed by the operator, still is, until S21. `open` still receives the plan for the actors it creates; a remote binding will not.
- **The intervention is invoked before the engine's steps at the checkpoint**, on the workload thread while it is quiescent, and its receipt is recorded as `RunEvent.InterventionRecorded` before the arrival; a receipt that is missing or different is `Invalid` (`WorkloadDriver.Rejected`), a throw is `InfrastructureError`. `DIRECT_CONTROL` is `Unsupported` for a hosted binding (no control lane).
- **`PhaseExecutor` has a session and is inputs only (removed in S7c, 8.4).** It is `open(endpoints)` then `perform(PhaseInputs)` and `readback(ReadRequest)`, never `Catalogue.Phase` or `Catalogue.Readback` with their expectations; it performs `READY` and `PRODUCE` only, because the other operations embed an expectation.
- **A bound is the run's deadline** (ADR-0012 precedence: a hung binding ends `Failed(DEADLINE_EXCEEDED)`, or `InfrastructureError` if it ignores the interrupt); the intervention is given the time the run has left as its `bound`, advisory as in the remote design.

**Implementation notes (S7c).** Interpretations a reviewer can disagree with:

- **One successor per recipe lineage, not per retired revision.** The four revisions of the lost acknowledgement (5 to 8) and the two of the transaction (3 and 4) were successive strengthenings of one experiment, so the latest of each lineage is the one that is migrated (`produce.after-apply-response-loss-retry` 9 and `transaction.commit-abort-record-visibility` 5); the offset commit with and without a coordinator move are two experiments and have two successors (3 and 4). Twelve successors replace sixteen revisions. The comparison for a superseded revision is the contained-in check above, not equality.
- **The workload-client hint is not carried.** The round trip's legacy readback asked for the workload's own client (`use_workload_client`); a typed `Readback` states what is read (isolation, records at their offsets), not which client reads it, so the hint is dropped with the field. The obligation (the records and their isolation) is the same and is judged from the report.
- **The offset recipes run on a classic group wire actor.** The legacy operations were "a simple group commit outside membership" through the consumer's client; the typed form is the memberless `GroupExchange` commit (and the discovery of the coordinator against a witness), which is exact-wire and so stronger. A consumer that cannot perform exact group requests does not bind these recipes; the managed executor does.
- **Metadata and coordinator discovery are exact.** `WireMetadata` (v12) and `LookupCoordinator` (v3) replace the client's own Metadata and FindCoordinator calls, and the successors add the witnesses their oracles need (a topology witness before and after).
- **Client target ceilings and the producer flavour are not recipe fields any more.** `Entry` no longer carries the producer flavour and the client ceiling of the legacy workload; the typed plan declares the roles of its actors.
- **A new action family, one wire change.** The partial offset commit needed `PartitionedOffsetCommit` and `PartitionedOffsetFetch` (ADR-0017, the S7c paragraph), implemented by the managed Java executor; the Go reference binding does not perform them (a binding declares what it performs, and the host refuses the rest at preflight).

**Implementation notes (S13).** The client-operation receipts of the operation and evidence algebra ([algebra F1](operation-evidence-algebra.md#2-findings)), and the binding vocabulary they let a consumer be handed. Interpretations a reviewer can disagree with:

- **`Produce` and `SeedRecord` have a receipt family.** `ClientOperationReport` (`Produced`, one `Ack` per record of the action in order; `Seeded`, its one record) says, for each record, its topic, partition, key (null is not empty), value and either the offset it was acknowledged at or the error the client saw. The managed executor and a consumer's binding report the same thing: what the client saw for each record, an acknowledgement or the error (the managed `KafkaActorSession` used to require a successful send before it recorded its receipt, whereas a binding could report a failed send and continue; it now reports the failed send as a receipt too and continues with the next record, and only an interruption or an acknowledgement of another record remains a failure of the executor). `ClientOperationAdmission` derives the obligation from the plan and admits exactly one receipt per such action, from its actor, for exactly its records (a `Bound` partition is resolved by the control lane's binding receipt); an action with no receipt is a skipped operation, so the completion is refused (`Invalid`), whole (`validateJava`, the external lane) or one action at a time (`admit`, the binding session). `ActorReportContract.ordinalOnly` no longer contains `Produce` and `SeedRecord`.
- **Admission is distinct from judgment, and the receipt is judged by one reusable mechanism.** Admission asks whether a receipt is structurally valid and attributable (the right actor, action and records); judgment asks whether the observed outcome satisfies the experiment. A failed acknowledgement is an honest observation and is always admitted (an `Ack` with an error and no offset); it is never an admission failure and never conflated with the independent log evidence. The definition states what each send must have done in one `ClientOperationOracle` (assertion `required client operation outcomes`, wire `ClientOperationAssertion`, feature `scenario.client-operation-receipts.v1`): per `Produce` or `SeedRecord` action, `ACKNOWLEDGED` (every record acknowledged by the broker, with or without an offset) or `FAILED` (every record failed with an error the client saw, for an experiment whose point is a failed send). The engine judges it from the receipt: a violated expectation is `Failed` and names the record and the error the client saw, a receipt that was not reported is `Invalid` (missing evidence, never a pass), for every authored definition (the #455 rule). The contract (`ClientOperationAdmission.requireJudged`, enforced by `PortableScenario`) refuses a definition whose plan sends records but does not state exactly one such assertion naming exactly its sends, so the digest always names what judges the run; catalogue construction states the common case (every send acknowledged) with `ClientOperationAdmission.oracle(plan)`, and a composition that inserts a send keeps the outcomes the base states and adds the common case for the new send. A definition that expects or permits a failed send states it; no uniformity assertion is required beyond the one that names each send once. This replaces the first S13 decision (judged at admission only), which left a required acknowledgement to the independent evidence: with it a client that reported a failed send where the experiment required an acknowledgement could still pass if the log happened to agree. `WireMetadata` does not use this mechanism: its receipt is the answer to an exact request, whose expectation the engine keeps (`ProtocolExchangeAdmission`), so a second assertion would only restate it. **Digests.** Stating the obligation changes the definition of every revision that sends records (119 families of the catalogue and 9 of the S7c recipes), so each is registered one revision on (the lifecycle of the remote catalogue: the earlier revision, which did not state what each send must have done, is retired and not registered; a request for it is `NOT_FOUND`), the golden baseline replaces those lines by targeted edits (owner approval of 2026-12-12 for digest changes of S13 to S22, runbook amendment), and the qualification justifications record the retirement.
- **`Metadata` is audited and stays ordinal-only by design.** The native refresh's answer is not exposed by a native client and no catalogue assertion refers to a `Metadata` action (`ClientOperationReceiptTest.noCatalogueVerdictReadsTheAnswerOfANativeMetadataRefresh` walks every revision and fails if one does; the action then gains the receipt family and leaves `ActorReportContract.ordinalOnlyByDesign`). The exact `WireMetadata` request already has a receipt (`ProtocolExchangeReport.Metadata`) that the engine judges against the expectation it kept.
- **Wire (feature `scenario.client-operation-receipts.v1`, contract rows C253 and C254).** `ActorCompletionReport.operation_receipts` (`ActorClientOperationReceipt`: a `produce` or `seed` receipt of `ActorSentRecord`s; `offset` set exactly when acknowledged, `error` empty exactly then) and `ClientOperationAssertion` (`ScenarioAssertion.client_operation`, 106; `ClientOperationExpectation` per send action with a `ClientOperationOutcome`, `ACKNOWLEDGED` or `FAILED`, unspecified refused). Contract row C255 states the judgment (the unstated, misplaced and unspecified definitions are refused, an outcome that differs from the stated one is `FAILED`, a missing receipt `INVALID`), implemented by `HostContractTest` and the Go conformance. The host derives the feature for any definition with a `Produce` or `SeedRecord`, so a client that does not list it is refused `UNSUPPORTED` before any change, as for the other receipt families; the schema change is additive (`protoBreaking`).
- **The binding vocabulary grows by the S13 kinds, not by a second algebra.** `ActionInputs.projectable` gains `SeedRecord` (no expectation) and `WireMetadata`, whose projection keeps the topic, version, deadline, auto-creation and retry and clears `expected_topic_error` (left **unset** on the wire, not set to its neutral value), the expected partitions and the absent brokers; the engine keeps the original action and `ProtocolExchangeAdmission` judges the consumer's reported answer against it. `ActorReportContract.admitsIncrementally` and `admit` accept the `Produce`/`SeedRecord` receipts and the exact Metadata answer; `BoundSession` decodes a binding receipt's `operation_receipts` and its one `wire_metadata` observation (anything else in an actor observation is refused); `BindingDeclarations` offers `seed_record` and `wire_metadata`. A binding that reports nothing for a request is `Invalid`; an answer that differs from the expectation is not admitted and the run is `Invalid` (the established rule of the protocol-exchange family, unchanged).
- **Java and Go equivalence.** The Java `OperationBinding` (`MetadataProbeBinding`, on the Kafka admin client) and the Go reference binding (`wire_metadata`, `seed_record` and the Produce receipts in `OrderPublisher`) are bound to `metadata.late-topic-isolation` 2 with the same definition digest, verdict, assertions, lane and receipts (`metadata-isolation.shape`), and to the same experiment with a consumer that answers a repeated request from its own cache and reports nothing, which both end `Invalid` with the same story (`metadata-isolation-unreported.shape`); the existing shapes gained the `sent` lines of the Produce receipts and the assertion line of the send outcomes, and their digests moved to those of the revisions that state them (one revision on, see the digest decision above), with the verdicts unchanged. Two shapes carry the negative controls of judgment on both sides with the same digest (`lost-acknowledgement-retry-defective`: the defective publisher's lost acknowledgement violates the required acknowledgement, so `required client operation outcomes` is false beside the failing retry identity; `lost-acknowledgement-retry-defective-failure-expected`: the same publisher against a definition that expects that send to fail, where the send outcome is true and only the retry identity fails). The Java managed executor has the same controls on a real send the broker refuses (`ManagedSendOutcomeTest`: expected failure passes, required acknowledgement fails, acknowledgement where failure was expected fails), and the Java binding on a scripted one (`OperationBindingTest`).
- **Consumer-bound qualification of the six S7c successors after S13.** Qualified now: `metadata.late-topic-isolation` 2 (its actions are `Open`, `WireMetadata`, `Close`; the Java and the remote binding perform it, `LegacyPhaseRetirementTest` states the boundary). **Still outstanding (five), with the slice that closes each:** `transaction.commit-abort-record-visibility` 5 (`BeginTransaction`, `EndTransaction`: S14); `consumer.offset-commit-after-apply-timeout` 3 and 4 (`GroupExchange` embeds `expectedError` and has only an engine-judged exact-wire response: S21); `consumer.find-group-coordinator` 2 (`LookupCoordinator` embeds the per-key `expectedError`, and its coordinator-discovery receipt is admitted only with the whole completion: S21); `consumer.partial-offset-commit` 2 (`GroupExchange`, `PartitionedOffsetCommit` and `PartitionedOffsetFetch` embed per-partition expectations: S21). They are not given a partial projection here: that would be a second algebra beside the one S14 and S21 complete.
- **Not done here, stated.** `QueueProduce` keeps its control-lane receipt. `BeginTransaction`, `EndTransaction` and `AbandonTransaction` (done in S14, below) and the exact-wire expectations (S21) were untouched at S13, and `ActorReportContract.ordinalOnly` still listed them (`WaitInterval` left the list in S16: the engine performs it). The native refresh `Metadata` stays ordinal-only by design (above).

**Implementation notes (S14).** The transaction lifecycle receipts of the operation and evidence algebra ([algebra F1](operation-evidence-algebra.md#2-findings)), built on the S13 mechanism and not beside it (the #455 lesson). Interpretations a reviewer can disagree with:

- **One mechanism, widened.** `ClientOperationReport` gains `Began`, `Ended` and `Abandoned` (and `Identity`), `ClientOperationAdmission` admits them and `ClientOperationOracle` judges them; the wire is the same `ActorClientOperationReceipt` (oneof `begin`, `end`, `abandon`) and the same `ClientOperationAssertion` (106), so no assertion type, no `DefinitionDigests` case and no `AssertionWireCodec` branch is new (the existing `client-operation` digest case and codec already carry the widened oracle). The new feature `scenario.transaction-receipts.v1` is derived for any definition that moves a transaction and is advertised by the host; `scenario.client-operation-receipts.v1` is derived for sends and for any definition that states a client operation assertion. The oracle's two outcomes keep their wire names: `ACKNOWLEDGED` reads "the operation completed as the action says" for a transition and `FAILED` "the client saw an error"; renaming them for readability would have changed the wire of S13 for no semantic gain.
- **Admission is the one structural rule set.** One receipt per transaction action, from its actor; an `EndTransaction` reports the resolution the action asked for (a commit reported as an abort is not the action's receipt) and an `AbandonTransaction` the abort policy the action declared; an end that completed is admitted only on a transaction the client began (a receipt that says otherwise contradicts the plan order); a client holds one producer id and its epoch never goes back across the receipts it reported, in plan order; an error exactly when the transition did not complete, and then no identity. A transition that failed is an honest observation and is admitted, then judged. The identity is optional on the wire and in Java: a client that does not expose its producer id and epoch reports none, never zero. Admission does not model the transaction state machine beyond that (a failed end leaves the transaction unresolved and the plan may only close, abort or abandon it, which the plan's own validation already holds); it states what a receipt must be, not every sequence a client may produce.
- **Judgment.** The definition states, in the same single client operation assertion, what each transaction operation must have done. An abandonment is a disposal that is always performed: the abort it attempts is an attempt (the independent evidence decides what became of the transaction), so the receipt reports whether it was attempted and what the client saw, and the abort is observed and never judged; the abandonment itself is only ever `ACKNOWLEDGED`. `PortableScenario` (via `ClientOperationAdmission.requireJudged`) refuses a plan that moves a transaction unless exactly one assertion names exactly its sends and its transaction operations, so a plan with transaction actions and no judgment is refused for Java and remote alike. `ClientOperationAdmission.oracle(plan)` derives the common case (every operation completes) for catalogue construction and composition.
- **The managed executor reports what its client did.** `KafkaActorSession` reports `Began` from the real `initTransactions`/`beginTransaction` (the identity read from the client by `ProducerIdentityProbe`, the one place that reaches into the client, bound to the pinned 3.9 series; where it cannot read, no identity is reported), `Ended` from the real commit or abort, and `Abandoned` from the real disposal with the abort attempt's own error. A non-local Kafka error of a begin or an end is reported as a failed receipt and the run goes on, exactly as a consumer's binding does, instead of ending the run as an executor failure; an interruption or a local timeout of the client remains one. After a failed end the transaction is unresolved and the plan may close the actor. `ManagedTransactionReceiptTest` runs this against the real kfake sidecar: the identity in the receipt is compared with the producer id and epoch the broker's own trace saw on that transaction's Produce, and a real refused commit (a non-retriable `PRODUCER_FENCED` injected on the first `EndTxn`) is judged three ways (expected, required to complete, completed where a refusal was expected). Nothing is constructed from the plan's expected values.
- **Digests.** Stating the obligation changes the definition of every typed revision that moves a transaction (the catalogue families and the transaction recipe), so each is registered one revision on under the catalogue lifecycle, the earlier revision is retired (justified in `.github/qualification-justifications.txt`) and the golden baseline is edited line by line, replacing each retired line by the line of its successor (owner approval of 2026-12-12: digest changes for S13 to S22 as targeted documented edits; verified: every other digest is identical and nothing was regenerated). `LegacyDigestText` and the `legacy_ordinal` option are untouched.
- **Consumer-bound qualification of `transaction.commit-abort-record-visibility` 7.** Its actions are `Open`, `Checkpoint`, `BeginTransaction`, `Produce`, `EndTransaction`, `Readback` and `Close`; all are inputs-only now (`ActionInputs.projectable`, `LegacyPhaseRetirementTest` states the boundary), the host offers `begin_transaction`, `end_transaction` and `abandon_transaction` to a binding, and the receipts are admitted one action at a time. Java: a team's ledger on its own client (`LedgerWriterBinding`) passes the recipe through the public API with the same transitions reported by action as the managed executor (`TransactionBindingWorkflowTest`), a ledger that begins without saying so and one that commits what it was told to abort are `Invalid` (negative controls: the stub that does not perform, or does not report, the operation). Remote: the Go reference binding gains the same ledger on franz-go (`LedgerWriter`; its readback keeps the control records of the log only to know it has reached the end) and `workflow_transaction_test.go` passes the recipe over the remote API and refuses the lazy one. Contract rows C258 (receipts, admission, feature negotiation), C259 (judgment, definition refusal) and C260 (a bound consumer) run in the Java host suite and the Go conformance suite.
- **Gaps, stated.** The Java client exposes no producer id; the managed executor reads it by reflection from the pinned 3.9 series and reports none on another series, and the team's own Java ledger reports none (the Go ledger, on franz-go, reports its identity); the identity in a receipt is a claim that the independent trace judges, never evidence in itself. A failed `initTransactions` of a begin whose initialization was deferred beside queued work (`identityBesideQueuedWork`) still surfaces when the actor next needs the identity and ends the run as an executor failure rather than a failed `Began` receipt. `ResolveTransaction`, `SettleTransaction`, `RecoverTransaction`, `FailedCommit` and `TransactionExchange` keep their existing families (`TransactionResolutionReport`, `ProducerOutcomeReport`, the exact-wire responses: S21 for the embedded expectations). The consumer-bound qualification of the other successors (`GroupExchange`, `LookupCoordinator`, the partitioned offsets) remains S21's.

**Implementation notes (S16).** Elapsed time is the engine's, never a performer's claim ([algebra F7](operation-evidence-algebra.md#2-findings)). Interpretations a reviewer can disagree with:

- **Who measures what.** `ElapsedIntervals` (in `kestrel-domain`) names the four actions whose declared duration is the evidence: `WaitInterval`, `NoAcks`, `NoCommittedRecords` and `ReadValuesWindow`. The engine's actor driver (`ManagedActorExecution`) reads the run's own clock (`WorkloadDriver.Checkpoints.time()`, which `StepScenarioRunner` implements over its `TimeSource`, so a test controls it) and (1) **performs a bare `WaitInterval` itself**, on that clock: no binding is handed it, no capability is needed for it (`OperationBinding.unsupported` and the inputs-only admission skip it, as they skip a checkpoint), and the managed executor's own sleep is gone; (2) **measures every observation interval around the invocation** of the binding that performs it, and a binding that returns before the declared time has passed ends the run `Invalid` (`WorkloadDriver.Rejected`), whatever its receipt says about how long it took. The two receipts that carry a client's own elapsed time (`ControlLaneReport.Quiet.elapsedNanos`, `ActorReadReport.Read.elapsedMillis`) are still admitted for consistency as before, but they are the client's account and no longer the obligation.
- **The receipt.** `IntervalReport` (requested and measured milliseconds per interval action) is the engine's own record: it is added to the completion **after** the binding's receipts were admitted, so it is in the run's evidence and in `Completion.observations()`, and the completion a consumer supplies (the external lane) cannot carry one (`validateJava` refuses it as a foreign report type). It has no wire form: nothing a consumer sends or reads names it, so no schema field was added or changed (`protoBreaking` is unaffected), and `ManagedCompletions.encode` leaves it out of the export of a managed completion.
- **The external lane.** A consumer that ran the whole workload itself reports one completion, so the engine cannot measure each interval, but it can bound the whole below: the intervals of a plan run one after another, so the workload cannot complete before their sum has passed on the run's clock since it was activated (`ExternalWorkloadControl`, built with `ElapsedIntervals.totalMillis(plan)`). An earlier completion is **refused** (`INVALID_ARGUMENT`; the Java `ExternalRun.complete` throws), the run is unchanged and still waiting, and the same claim after the time has passed is admitted: the obligation is time, not the report. This is a refusal of the call, as for every other inadmissible completion, not a run outcome; an interval that a *binding* cuts short, which the engine drives, ends the run `Invalid`.
- **The #455 rule.** The obligation is judged by the engine for every run of every definition, however it was authored, because the check is in the driver and the lane and not in an assertion a definition must state; no definition can declare an interval that nothing judges, and no digest changes (the golden baseline is untouched: the engine judges the interval for every run, so no authored assertion is needed and no digest changes).
- **Tests control time.** The engine's wait ends exactly when the clock reaches it (`VirtualWaits.endingExactlyAt`), a lazy binding and an honest one are told apart by a manual clock, and the external lane's floor is crossed by advancing the run's clock one millisecond short and then past it (`ElapsedTimeEnforcementTest`, `ElapsedIntervalEnforcementTest`, `ExternalRunCases`). The facade's clock is injectable only for tests of the package (`Kestrel.Builder.time`, package-private); there is no public time option. A real host runs on real time, so its contract rows (C256, C257) use real time deliberately: the refusal is deterministic (a minute is declared and none passes), and the admission after the interval waits the interval out from the activation the test observed, which is the intrinsic behaviour under test; tests of other subjects whose plans happen to declare a short window wait it out the same way (`outwait`).
- **Java and Go.** Rows C256 (the external lane's floor) and C257 (a bare wait performed by the host and never handed to a binding; a quiet interval a binding returns from early is `Invalid` whatever its receipt claims) are implemented by `HostContractTest` and by the Go conformance suite. The equivalence fixtures gained a negative control, `held-head-pipeline-impatient`: the held-head experiment bound to a publisher that returns at once from its quiet interval and reports all of it ends `Invalid` with the same story in the Java binding and the Go reference binding (`OrderPublisher.Impatient`). The binding vocabulary gained nothing: a `WaitInterval` is not a binding operation, and `no_acks` was already one.
- **A host race found on the way (the C250 flake).** A run is terminal for every reader before the run tells its binding session, so an attach that followed a caller's sight of the ended run could be answered with a fence of the stale epoch instead of the ended run. `BoundSession.attach` now tells the session the run ended first when the run is already terminal (same ordered lane; `BoundSessionAttachAfterEndTest` fixes the order and fails without it).
- **Not done here, stated.** The poll window of a native consumer (`StartPollWindow` to `JoinPollWindow`) and `NativeTimedProduce`'s minimum duration still state their elapsed time in the client's own receipt: they are not an interval around one invocation (the window overlaps other actions) and the design names the four above. `NoCommittedRecords` and `ReadValuesWindow` are measured but not yet part of the inputs-only vocabulary (they embed expectations until S21), so only the managed executor performs them. The interval receipt is not exported over the remote API.

**Implementation notes (S17).** Multi-topic addressing of the operation and evidence algebra ([algebra F4 and fixture 2](operation-evidence-algebra.md#52-fixture-2-add-a-second-topic-and-an-independent-consumer)): the topic an action addresses is typed, symbolic and a field of the action, and the same mechanism serves Java and remote. Interpretations a reviewer can disagree with:

- **One typed reference, no per-experiment type.** `TopicRef` (`domain.identity`, beside `ActionRef` and `CheckpointRef`) is `primary()` or `named(String)`. It is a field of the action (the request), never of a receipt, and `ActorWorkload.topicOf` resolves it against the plan, so the primary topic has one definition and the engine, the managed executor and the admission contracts ask the plan, not their own idea of "the topic". Its wire form is the topic name with the empty string for the primary topic, which is exactly what `ProduceAttempt.topic` and `ReadValuesWindow.topic` already did, so the new fields follow the convention of the schema and the primary topic is never written: every definition that addresses only its primary topic keeps its bytes and its digest. **No digest changed in this slice**, so no line of the golden baseline, no revision, no qualification justification and no runbook history entry was touched; `DefinitionDigestGoldenTest` passes against the unedited baseline, which is the evidence. `LegacyDigestText` and `legacy_ordinal` are untouched.
- **Which actions, and why those.** The data-addressing actions that the whole stack can address today carry the optional topic: `Produce`, `WireProduce`, `WireAcksProduce`, `WireListOffset`, `WirePartitionRead` and `NoCommittedRecords` (a convenience constructor without it keeps every existing call site and means the primary topic). Already topic-addressed before S17, and therefore needing no change, are `SeedRecord`, `ProduceAttempt`, `ReadValuesWindow`, `WireBatchProduce` (per entity), `OpenSubscription`, `PollTopicRecords`, `ReadTopics` and `WireMetadata`. **Not given the field, deliberately, with the reason** (an action without the field addresses the primary topic, which fails by construction and never silently): `QueueProduce` and `AwaitAcks` (the control-lane acknowledgement carries no topic, so a named topic there would be unattributable evidence, and adding one is a new receipt family; the wire refuses a topic on `queue_produce`), `ProduceKeyed`, `CommitRecord`, `NativeListOffset`, `PollRecords`, `PartitionedOffsetCommit` and `PartitionedOffsetFetch` (they belong to a consumer or group actor that the engine opens on the primary topic, so a named topic there needs the actor to carry its topics, which is the consumer-role question of #359 and not an addressing field), and the group, transaction and epoch exchanges that S21 reshapes. Each of those is a follow-up that starts from the same `TopicRef`, not from a new type.
- **Validation, one rule set.** A named topic must be declared by the cluster (`validateTopics`; naming a topic never creates it), must not be the primary topic's own name (a definition says what it addresses one way, so the digest has one spelling per meaning), and is checked against its own partition count, never the primary's. A bound partition (`BindPartition`) names a partition of the primary topic, so a `Produce` to a named topic needs fixed partitions. The exact-wire actions need a retained route to the addressed topic's partition: `WireConnect.routeTopic` already chose which topic's leader a wire actor connects to, and the route is now compared with the topic the action addresses (a plan that connects to one topic and produces to another is refused), which replaces the old "alternate route" special case by the one comparison it was a part of. A fetch by topic id still needs the successful `WireMetadata` identity of the addressed topic.
- **Oracles evaluate per topic by their existing keys; nothing was duplicated.** The receipt of a send (`ClientOperationReport.Ack`) has always carried its topic, and `ClientOperationAdmission` now compares it with the topic of the action it answers: the same send reported on another topic is not admitted (`Invalid`, never a pass; the host refuses the report `INVALID_ARGUMENT`). `ClientOperationOracle` judges per action and needed no change. `ActorReadOracle` and `ReadbackMatching` already evaluate a readback per topic (`TopicPrefix`), `NoCommittedRecords` now reads the topic it addresses through the same `ActorReadAdmission`, and the witness oracles (`LogValuesOracle`, `ExactLogOracle`, `NoLossOracle`) are keyed by a witness of one topic-partition, so evidence of one topic never stands in for another's (`ManagedMultiTopicTest` proves it: a wrong expectation of the audit log fails that assertion alone). `PartitionedOffsetOracle` is per action and was not touched (see above).
- **Feature and wire (`scenario.topic-addressing.v1`, contract rows C261 and C262).** The optional `topic` field of `ActorProduce` (`produce` only), `ActorWireProduce`, `ActorWireAcksProduce`, `ActorWireListOffset`, `ActorWirePartitionRead` and `ActorNoCommittedRecords`; the host derives the feature for any definition that names another topic, advertises it, and refuses a client that does not list it `UNSUPPORTED` before any change. The schema change is additive (`protoLint` and `protoBreaking` pass; no field is removed or renumbered) and the committed Go bindings are regenerated. C261 (naming, validation, per-topic admission, feature negotiation) and C262 (a remote binding is handed the topic and is judged per topic) run in the Java host suite and the Go conformance suite.
- **The extensibility fixture is real, authored with public abstractions only.** `ManagedMultiTopicTest` runs "add a second topic and an independent consumer" on kfake through the managed executor: the cluster declares `audit`, one producer's second send addresses it with `TopicRef.named("audit")`, an independent reader per topic reads each topic's prefix, KESTREL's own witness reads each log, and the verdict is judged per topic. It adds no core type, no oracle, no receipt family and no wire field beyond `TopicRef`; the negative controls are a send addressed to the wrong topic (caught by the independent evidence of the topic it should have reached: `Failed`) and evidence of one topic that does not stand in for the other (`Failed` on that topic alone). `TopicAddressingBindingTest` (Java) and C262 and `workflow_multi_topic_test.go` (Go reference binding on franz-go, real host and kfake) run the same experiment for a consumer's own implementation, with the two negative controls the task names: a send attributed to another topic is `Invalid` (the Go control is a publisher that ignores the topic it is told and sends to the primary topic), and a send with no receipt of its own is `Invalid` even when the other topic's evidence is complete. The Java and Go example bindings (`OrderPublisherBinding`, `LedgerWriterBinding`) and the Go publisher and ledger honour the topic of a `Produce`.
- **Gaps, stated.** (1) The fixture is an authored definition: a `Derivation` cannot declare a topic of the cluster (it may insert actions and steps, not change the cluster), so "a variation of an existing catalogue experiment" by derivation is not possible for a second topic; adding cluster topics to a derivation would be a wire change of `ComposeScenario` and is not part of this slice. (2) The Java managed executor cannot run an ungrouped subscribed consumer (`SUBSCRIBED_CONSUMER`: a franz-go behaviour, #359), so the Java fixture's independent consumers are the engine's own native readers (`ReadTopics`, one per topic), and the independent subscribed consumer over two topics is available to the Go side only. (3) `ReadTopics` embeds its expectation and is not part of the inputs-only vocabulary (S21), so a consumer's binding cannot yet perform a per-topic readback; only the managed executor does. (4) The actions listed above without the field address the primary topic only. (5) A named topic is a topic of the cluster definition; a topic created during the run (`CreateTopics`, `TopicAdmin`) cannot be addressed by name until the plan declares it, which is the existing `initiallyAbsentPartitions` question for the primary topic.

**Implementation notes (S18).** Generic state invariants and the combined-obligations fixture of the operation and evidence algebra ([algebra F8 and fixture 4](operation-evidence-algebra.md#54-fixture-4-combine-retry-identity-record-equality-cardinality-and-absence-obligations)). The design leaves the scope of "generic, composable invariants" to the algebra's F8 and fixture 4; the minimal coherent mechanism chosen, and what a reviewer can disagree with:

- **Four kinds on the existing mechanism, no new oracle and no new assertion type.** `StateInvariant` gains `CoordinatorIs(kind, key, broker, witnesses)` (a group's or transactional id's coordinator is a broker at every named topology witness; with several witnesses they are placed against each other by frontier, so "at both frontiers" names both), `CoordinatorChanged(kind, key, before, after)`, `TransactionClosed(witness, transactionalId)` and `GroupMembers(group, witness, count, previous, relation, heartbeatAfter)`. The coordinator kinds take the `CoordinatorKind` (group or transaction), so one invariant serves the namespaces that three oracles spelled separately; a group coordinator move, which no specialised oracle states, is the same invariant. The evaluation of each kind is the one of the oracle it generalises (same helpers, same undecidable cases), re-expressed as an invariant over the witnesses it names, so what the oracle judged is judged identically. `StateInvariantOracle.requires()` now adds each invariant's own backend capabilities (`StateInvariant.capabilities()`: the transaction-coordinator topology field for the transaction namespace, the group-member observation for the heartbeat tie), which the specialised oracles declared themselves; the equivalence test compares the declared witnesses and capabilities, not only the verdicts.
- **An equivalence fixture per oracle, positive and negative, and nothing consolidated.** `StateInvariantEquivalenceTest` judges each oracle and its generic invariant on the same evidence and requires the same verdict on all three outcomes (passed, failed, undecidable which ends the run `INVALID`): `CoordinatorPlacementOracle` and `TransactionPlacementOracle` as `CoordinatorIs`, `CoordinatorMovedOracle` as `CoordinatorChanged`, `TransactionClosedOracle` as `TransactionClosed` and `GroupMembershipOracle` as `GroupMembers` (count, stability, identities, the relation to an earlier witness and the observed-member tie), including reversed witnesses, a witness that does not cover the key, an id with no state and a member identity that is missing. The oracles, their wire messages and every catalogue use are untouched, so **no revision and no digest changed**: `DefinitionDigestGoldenTest` passes against the unedited baseline, no line of the golden file, no qualification justification and no runbook history was edited, and the digest projection needed no case of its own (the new kinds are members of the existing `StateInvariantSpec`, printed by the generic text form; the encoder and the decoder carry them explicitly). `LegacyDigestText` and `legacy_ordinal` are untouched. Retiring or merging any of the five is S19 and is gated by these fixtures.
- **Wire and feature (`scenario.state-invariants.v1`, contract rows C263 and C264).** `StateInvariantSpec` gains `coordinator_is` (10), `coordinator_changed` (11), `transaction_closed` (12) and `group_members` (13); the host derives the feature for a definition that uses one, advertises it, and refuses a client that does not list it `UNSUPPORTED` before any change; a claim that omits the broker or count it states, or the relation or kind, is refused `INVALID_ARGUMENT` (an absent number is never zero). The schema change is additive (`protoLint` and `protoBreaking` pass; the Go bindings are regenerated and committed). C263 runs in the Java host suite (a scripted backend that states the frontiers, so reversed witnesses and every falsification are deterministic) and in the Go conformance suite (the real kfake sidecar with one broker, whose real placement and group and transaction state are judged); C264 runs the generic and the specialised form over the same state on both and requires the same outcome and the same verdict per assertion.
- **Admission distinct from judgment.** Nothing here widens admission: a definition is admitted by the existing preflight (witnesses declared by steps, capabilities and the derived feature), and the invariants only judge. A fact the evidence shows is `Passed`, a fact it contradicts is `Failed` for that assertion alone, and missing, unanswered, unordered or wrongly ordered evidence is `Invalid`, never a pass and never a failure of the claim.
- **Fixture 4 is real, authored with public abstractions only.** `CombinedObligationsFixtureTest` runs "combine retry identity, record equality, cardinality and absence" on kfake with an unmodified idempotent producer: `RetryIdentityOracle` (retry identity), `ExactLogOracle` (record equality, byte exact), a `StateInvariantOracle` over `EndOffset` and two `CountOracle`s (cardinality: one record, two Produce requests, one InitProducerId), `NeverObservedOracle` (no `DUPLICATE_SEQUENCE_NUMBER`) and `NoUnjustifiedDuplicatesOracle`, all conjunctive. It adds no core type, no oracle and no wire field. The negative control keeps the premises (an idempotent producer and the same applied fault) and defeats only the recovery by resending from a new producer: the retry-identity, exact-log, cardinality and second-identity obligations each fail by name while the fault premise still passes, so no obligation masks another. The count of InitProducerId stands for "no second producer identity"; the algebra's sketch also gave the Produce count an `afterWitness`, which the fixture does not use because the whole-trace count is what the claim needs.
- **Gaps, stated.** (1) The remote form of the fixture is the generic invariants of C263 and C264; the combined lost-acknowledgement experiment itself runs through the Java engine on kfake and is not a remote binding workflow (a consumer's binding reports the send, not a retry identity, which needs the traffic evidence of an engine-run fault). (2) The invariants name witnesses; a placement is not asserted from a client's claim, so the lookup-bearing oracles (`CoordinatorLookupOracle`, `GroupBindingOracle`, `CoordinatorInitOracle`) stay as they are: they judge a client report against the placement, which is a request-versus-actual comparison (S21), not a state invariant. (3) `GroupMembers` keeps the heartbeat tie of `GroupMembershipOracle`, which reads the trace as well as witnesses; it is the one invariant that does, and it declares the group-member observation capability for it. (4) `CoordinatorIs` states one broker per invariant, so the placement of several groups is several invariants in one oracle. (5) The real kfake row of C263 cannot move a coordinator between two witnesses without a mutation; the movement itself is proven by the Java rows, while the Go row proves the falsifying case (no movement) and the wire. (6) The algebra's evidence-predicate DSL stays deferred (its trigger is unchanged).

**Implementation notes (S20).** Exact-wire version legality and the extensibility fixture "change a Kafka-version-specific exact-wire operation" ([algebra F6 and fixture 6](operation-evidence-algebra.md#56-fixture-6-change-a-kafka-version-specific-exact-wire-operation)). Contract rows C270 and C271 (the range starts at C270, well clear of the concurrent oracle-consolidation slice). The mechanism chosen, and what a reviewer can disagree with:

- **The action states a version; the target says which exist.** The constructors of `WireProduce`, `WireBatchProduce`, `WireAcksProduce`, `WireListOffset`, `WirePartitionRead`, `WireMetadata` and `WireInitProducerId` no longer hold a range of legal versions (`3..8 or 10`, `4..7`, `9..13 or 16` and the others): a version is only required to be a version of the protocol at all (a non-negative int16, `ActorWorkload.protocolVersion`), and an out-of-range one is malformed on both surfaces as before. `ExactWireVersions.of(plan)` derives, from the actions of a typed plan, one `CompatibilityRequirement.ApiVersions` (the API of the action, exactly its version) per distinct pair; `LookupCoordinator` is derived too. `PortableScenario` carries them in the scenario's `ScenarioCompatibility.exactWire` (replacing whatever a scenario it was composed from carried), so every path that runs or preflights a definition, Java or remote, sees the same list without a per-path call. They are derived and never authored: the definition encoder and `DefinitionDigests` read only the authored requirements, so **no digest changes** and no golden edit was made (the golden digest test and the catalogue digests pass unchanged). They are kept apart from `CompatibilityRequirements` because that type rejects two accepted ranges of one API that do not overlap, and a plan may legitimately exchange Produce v3 and v7.
- **Where each version is judged, and what the outcomes are.** `CompatibilityGate` judges each derived version on its own against the profile the registry declares, then the profile the backend promises (`resolveCompatibility`), both before anything is provisioned: a version the profile states it does not support ends the run `Inapplicable` (the existing outcome for an unsatisfied broker requirement, which fails by default and names the API, the version and the supported range), with no backend session and no capability preflight. A plan that authors no requirement does not become a negotiated scenario: a backend that cannot present the target (the stub, a real broker whose release is unknown) does not refuse the plan for its versions alone, and a promise that states no range for the API (a real broker before it runs states the release only) leaves the version to the session. When the **started session's** effective profile states the API and does not support the version, the run ends `Unsupported` at `RUNTIME` before the workload runs (`CompatibilityGate.verifyExactWire`, composed with the promise check in `ScenarioExecutionService`); it is not an `InfrastructureError`, because nothing the backend promised was broken. A version is never replaced by another: the executor sends exactly `version`, and the preflight outcome is the only response to its absence. kfake presents the version ranges of the release it is asked for before it starts (`ResolveCompatibility`), so on kfake the answer is always the preflight one; the registry (`VerifiedCompatibilityRegistry`) still states no API range of its own and none was invented for this slice.
- **Where a version selects a field, the executor refuses instead of dropping it.** The lower bounds the constructors held also guaranteed that a leader epoch the plan states always had a field to travel in (ListOffsets from v4, Fetch from v9). With the bounds gone, the Kafka serializer would drop the ignorable field of an older version and send a different request from the one the plan states, so `WireOperations` refuses an epoch stated for a version without one with the reason, before anything is sent (`WireVersionFieldsTest`). That rule names the field's own first version and never judges which versions exist.
- **Feature and wire (`scenario.exact-wire-versions.v1`, contract rows C270 and C271).** No field, message or tag changed (`protoLint` and `protoBreaking` pass, and the committed Go bindings are regenerated with no difference): the feature is the semantic change. The host derives it for a definition whose plan exchanges a version, advertises it, and refuses a client that does not list it `UNSUPPORTED` before any change, because a host without it holds the action to the range of its own codec. C270 (Java host suite and Go suite) states the negotiation and that a version no codec ever had is a request while a non-protocol version is `INVALID_ARGUMENT`; C271 states the outcomes: a version the target presents as unsupported ends the run `INAPPLICABLE` with nothing provisioned and the API and version named (the Go row on kfake, the Java row on a scripted backend that states ranges before and after start), a supported version runs and is judged from the report, and a target that states nothing before it starts but whose session then states it does not support the version ends the run `UNSUPPORTED`. A remote binding is handed the exact request including `version` (`ActionInputs`) and is expected to send exactly that version or report a failure; no reference binding exercises an exact-wire action, so that expectation is stated, not tested.
- **The extensibility fixture is real, authored with public abstractions only.** `ManagedExactWireVersionTest` runs "change a Kafka-version-specific exact-wire operation" on kfake through the managed executor: one exact Produce whose version is the only difference between the experiments. It adds no core type, no oracle, no receipt family and no wire field. The positive runs are Produce v7 and v10 on a 3.7 target (both pass, judged by the exact-wire response oracle and the log witness); the negative controls are v10 on a 3.6 target, which kfake presents without Produce v10 (`Inapplicable` already at target-depth preflight, nothing provisioned, while the same experiment at v7 still passes on that target: the version, not the target alone, changes the applicability), and a version no release has (v99, `Inapplicable` on every target).
- **Gaps, stated.** (1) **The done criterion "no action constructor holds a version literal" is not met in full.** The legality ranges are gone from the seven constructors above, but constructors that tie a version to the **shape** of the request keep the version they are about: `WirePartitionRead` (`version == 13` is the topic-ID Fetch and requires a Metadata reference, extent and token), `WireMetadata` (the offline-replicas field exists from v5), `LookupCoordinator` (one key up to v3, a batch from v4, and the retry only at v3), `WireThrottleProbe` (the probe is defined at Produce v7 and Fetch v12), `TopicAdmin` (the explicit version is the one exact version of each admin kind) and `TransactionExchange` (explicit v1 for InitProducerID and EndTxn). These are coherence rules between a version and the fields of the same action, not a statement of which versions exist, and the target is not asked about them differently, but moving them out of the constructors needs a registry of request shapes by version (the schema, which the verified compatibility registry does not hold) and was not invented here. `TopicAdmin`, `TransactionExchange`, `WireThrottleProbe` and `ProtocolProbePair` are not derived into preflight requirements either: the first three exchange one fixed version that the other rules pin, and the last probes an unsupported version on purpose. (2) **The registry states no API range.** `VerifiedCompatibilityRegistry` still declares only the consumer-group-protocol fact, so a version is judged on what a backend presents: kfake before it starts, a real broker only after it starts (its effective profile is read from the broker with `ApiVersions`). That after-start path is covered by the scripted-backend rows and the application tests; it was **not** run against a real Kafka broker here (it needs Docker, `realKafkaConformance`). (3) **Encoding is the client library's.** The managed executor builds exact requests with the pinned Kafka client library (3.9.2), which cannot encode a version newer than it knows: a plan that exchanges Produce v12 on a target that supports it fails when the library refuses, as an explicit failure of the exchange, not at preflight, because KESTREL holds no list of the library's versions and the slice must not invent one. The after-start path above is the same: a failure there is `Unsupported(RUNTIME)`, the library's refusal is an error of the exchange. (4) **Two versions, two definitions still.** "Variants versus workload selection" (the algebra's deferred item 6) is untouched: a typed plan requires a concrete scenario, so the same definition cannot carry the v7 and the v10 plan and select by target; the fixture authors one definition per version, or a derivation of a catalogue recipe. (5) A record format follows the version (a Produce below v3 is written in the older record format by the library, where the action's description formerly said magic 2); the oracle judges the response either way, and no recipe uses such a version. (6) The remote form is the definition and the host-side judgment; whether a consumer's own wire client can send a given version is the consumer's, and it reports a failure of the exchange rather than another version. (7) **Open item for S21:** the version literals that remain in the constructors named in (1) are not closed by S20. S21 moves each action's request, actual and expectation apart and rewrites the recipes as new revisions; it must either move those version-to-shape rules out of the constructors (into a request-shape description the plan is validated against) or record each as an intentional exception, and the architecture test of S21 should then forbid a new version literal in an action constructor. (8) **Order of the tests.** The domain, application and executor-guard tests were observed red before their implementation. The host rows C270 and C271, the feature test and the fixture were written after it, so they were checked by mutation instead: with the preflight judgment disabled, the application negotiation tests, C271 and the fixture's two negative controls fail; with the derivation disabled, `ExactWireVersionsTest`, the feature test, C270, C271 and the fixture fail; both mutations were reverted.

**Implementation notes (S21, first tranches: the exact-wire family and the partitioned offset requests; the slice is not complete).** Request, actual and expectation ([algebra F1, F2 and R2](operation-evidence-algebra.md)) are three statements: the action is the request, a receipt is what the performer observed, and what the experiment requires is an assertion of the definition. Contract row C272, the architecture test `RequestHoldsNoExpectationTest` and the Go row `TestC272` pin it.

- **What was separated.** `WireProduce`, `WireListOffset`, `WirePartitionRead` (error, high watermark, records and token), `GroupExchange` (error, and the offset a FETCH must answer; the COMMIT offset stays, it is a request) and `TransactionExchange` (outcome, error code and `requireNewIdentity`) no longer carry an expectation (`WireOutcome` is gone). The proto fields are reserved by number and name (`protoLint` and `protoBreaking` pass because each is reserved); no shim and no second representation exists. The expectation is the definition's `ActorWireOracle` (`ActorWireAssertion`), which was already the judge and is now also the author-stated source: `ActorWireAdmission.oracle(plan)` (the oracle derived from the request, with a check that the assertion equalled it) is removed, and `ActorWireAdmission.requireJudged` refuses a plan whose exact-wire request has no stated expectation, has two, or has one of another kind, for an action that is no such request, with an offset where the response answers none, or a group recovery exchange or first join stated with an answer it cannot end in. `ScenarioComposition` no longer re-derives the wire assertion; an inserted exact-wire request states its expectation in the extension's assertions or the composition is refused. A Fetch v16 answers in its own receipt but its error is stated like any partition read's (the oracle reads that receipt); a Fetch v13 states its extent in `TopicIdFetchOracle`, as before.
- **Admission is shape and attribution only.** `TopicIdFetchAdmission` no longer compares the receipt with the request's error and extent (the oracle does), and a refusal the client saw is an honest observation judged `Failed`, never an invalid report.
- **Something that was judged by the executor is now judged by the engine.** `requireNewIdentity` made the managed executor throw when an InitProducerId issued the identity it already held. It is now `ActorWireOracle.Distinct(later, earlier)` (`distinct_identities` of `ActorWireAssertion`), judged from the identity the client reports with the response (`ActorWireObservation.producer_id` and `producer_epoch`, a successful transaction INIT only): equal identities are `Failed`, a response reported without its identity is missing evidence. The managed executor reports the identity it received and judges nothing. Only `transaction.wire-unknown-producer-reinit` states it.
- **Plan validation no longer reads an expectation.** The membership and enrolment state that `ActorWorkload` tracked from the expected outcome of a join, a leave or an EndTxn is now tracked from the request: a JOIN always counts as joined and a LEAVE always ends the member identity (a refused leave and the later one name the same member). This only relaxes authoring checks; no verdict changed. The qualification restriction of a manual group consumer (`NativeActorSupport.isOffsetCommit`) counts a COMMIT exchange the plan asks for, whatever it must answer, because the executor no longer knows what the definition expects.
- **Consumer bindings.** The exact-wire requests (`wire_connect`, `wire_produce`, `wire_list_offset`, `group_exchange`, `transaction_exchange`, `establish_routing` and `wire_partition_read` other than Fetch v13 and v16) are now inputs-only and bindable: `ActionInputs.projectable` includes them, `ActorReportContract.admit` admits their response receipt one action at a time (`ActorWireReport` through `BoundSession`), and a plan that exchanges them is no longer `Unsupported(PREFLIGHT)` for a consumer's binding. The two offset-commit successors (`consumer.offset-commit-after-apply-timeout` 7 and 8) are therefore bindable by a consumer's binding. `LegacyPhaseRetirementTest` states the boundary.
- **Partitioned offsets.** `PartitionedOffsetCommit` now names the offsets it asks for (`CommitOffset`) and `PartitionedOffsetFetch` the partitions; the answer each must give is only the `PartitionedOffsetOracle` (its removal of the duplicate `checks` field is reserved on the wire: `ActorPartitionedOffsetCommit.offsets`, `ActorPartitionedOffsetFetch.partitions`). The definition must state one oracle naming the same partitions (and, for a commit, the same offsets). Their receipts are admitted one action at a time for a consumer's binding, so the partial commit is bindable.
- **Coordinator discovery and batched offsets.** `LookupCoordinator` names its keys, `InitAtCoordinator` its lookup, key and route, and `BatchOffsetFetch` its groups; what each key, init or group must answer is only the definition's `CoordinatorLookupOracle`, `CoordinatorInitOracle` and `BatchOffsetFetchOracle`, and the managed executor no longer judges any of it (its self-checks of the answered error and offsets are removed; admission checks shape and order). The wire fields are reserved (`ActorLookupCoordinator.keys` replaced by `key_names`, `ActorInitAtCoordinator.expected_error`, `ActorBatchOffsetFetch.groups` replaced by `group_names`). Lookup, init, group-binding and batched-offset receipts are admitted one action at a time for a consumer's binding, so coordinator discovery is bindable (`consumer.find-group-coordinator` 3). Three more catalogue entries moved one revision (`coordinator.ordered-directory-batches`, `transaction.coordinator-discovery`, `consumer.find-group-coordinator`).
- **Catalogue and digests.** Thirty-seven registered revisions held such a request; each is registered one revision on and its predecessor retired (`Catalogue.EXPECTATION_IDS`, and the recipe revisions of `RecipeCatalogue` 7, 8 and 3). Their golden digest lines were replaced as targeted edits by an aborting script that refused any other difference (owner approved on 2026-12-12: digest changes for S13-S22 as targeted documented edits); `.github/qualification-justifications.txt` names each retired revision and its successor.
- **Gaps, stated (the slice is NOT complete).** (1) The families that still embed an expectation are listed in `RequestHoldsNoExpectationTest.NOT_YET_SEPARATED`, which can only shrink: `NativeListOffset`, `PollRecords`, `MemberRequest`, `OffsetRequest`, `TopicCreation`, `TopicAdminResource`, `WireMetadata` (and the Metadata partitions), `EpochEndOffset`, `CheckConsumerErrors`, `WireThrottleProbe`, `ProduceAttempt`, `FailedCommit`, `ProduceEntity` of `WireBatchProduce`, and the data reads (`Readback`, `ReadTopics`, `ReadValuesWindow`, whose expected records the request still holds and the derived `ActorReadOracle` repeats). `ActionInputs` therefore still exists, and the Java `open()` inputs, `ReadTopics`' per-topic readback by a consumer's own binding, coordinator discovery and the partial commit remain unbindable. (2) No Java-bound or Go reference-binding run of the exact-wire actions exists: the managed executor performs them (every changed revision passes on kfake through it), the binding session admits their receipts (domain and host tests, `ActorReportAdmitTest`), but no consumer-written client was run against them, so the consumer-bound qualification of `GroupExchange`, the two offset commits and the exact-wire family is unqualified, not claimed. (3) The S20 gap (1) and S17 gap (4) are not touched: the version-to-shape literals remain in the constructors of `WirePartitionRead` (13), `WireMetadata` (5), `LookupCoordinator` (3, 4), `WireThrottleProbe`, `TopicAdmin` and `TransactionExchange` (explicit v1), with no request-shape registry to move them to, and the actions without a topic field still address the primary topic. (4) The tests of this tranche were written after the implementation, not before it: each new test was checked by reasoning about the removed behaviour (a plan without its expectation, a wrong kind, a foreign action and a skipped response are each refused), not observed red first.

**Implementation notes (S21, second tranche: the answers of the native, admin and Metadata operations).** One generic assertion states the answer of every operation whose receipt already carries it: `ActionAnswerOracle` (`ActionAnswerAssertion`, feature `scenario.action-answers.v1`, contract C273) has one answer kind per family (`ListOffset`, `EpochEndOffset`, `MemberError`, `OffsetCommit`, `OffsetFetch`, `CommitAttempt`, `ConsumerErrors`, `Throttle`, `TopicVerdicts`, `Metadata`, `ProduceAttempt`, `BatchProduce`) instead of one oracle and one proto message per family, and `ActionAnswerAdmission.requireJudged` is the mandatory-judgment check (one statement per operation, of its kind, plus the shape rules that used to be authored into the request: a retry bound only on an attempt required to be acknowledged, a client failure only with a delivery profile, a configuration value only on a description, a join on another member's behalf answered with an error). `NativeListOffset`, `MemberRequest`, `OffsetRequest`, `EpochEndOffset`, `TopicCreation`, `TopicAdminResource`, `WireMetadata` (its `MetadataPartition` expectation is now an answer), `WireThrottleProbe`, `ProduceAttempt`, `ProduceEntity` and `CheckConsumerErrors` no longer hold an expectation; `FailedCommit` is `CommitAttempt`, an attempt that reports a success as well as a refusal (a commit that must fail was an expectation in the name). Admission keeps shape and attribution only: an answer that differs from the stated one is an honest observation judged `Failed`, no longer an invalid report, and the managed executor no longer judges a member answer, a poll error or a commit outcome itself (`CheckConsumerErrors` waits for its stop condition `until_error`, then reports what it saw). Where a qualification restriction read the expected outcome (`CLIENT_FAILURE`, `FAILURE` during an outage) it now reads the definition's answers (`NativeActorSupport`); the transaction-recovery feature of a commit that must be refused with a stated error is derived from that answer. Fifty-two catalogue revisions moved one revision on (`Catalogue.ACTION_ANSWER_IDS`, the recipe revisions of `RecipeCatalogue` 3 and 4), their golden lines replaced as targeted edits by an aborting script (owner approved on 2026-12-12: digest changes for S13-S22 as targeted documented edits), and each predecessor is retired in `.github/qualification-justifications.txt`. Red first: the architecture test `RequestHoldsNoExpectationTest` was rewritten to the end state and observed failing on the first tranche (`CheckConsumerErrors, EpochEndOffset, FailedCommit, MemberRequest, MetadataPartition, NativeListOffset, OffsetRequest, PollRecords, ProduceAttempt, ProduceEntity, ReadTopics, ReadValuesWindow, Readback, TopicAdminResource, TopicCreation, TopicRead, WireMetadata, WireThrottleProbe` carry an answer) before the families were separated; the oracle and admission tests were written alongside the code, and the negative controls are the tests that a wrong answer is `Failed`, a missing receipt is missing evidence and a missing, mismatched or duplicate statement is refused (`ActionAnswerOracleTest`, `ActionAnswerAdmissionTest`, C273 in Java and Go, C254).
- **Gaps of the second tranche, stated (the slice is NOT complete).** (1) `PollRecords` (its expected records, error and matching mode, which also decide when the executor stops) and the data reads `Readback`, `ReadTopics` and `ReadValuesWindow` still hold their expectation, and `RequestHoldsNoExpectationTest.NOT_YET_SEPARATED` lists them (now with a semantic list of the read components); the owner's review asks for them an input model that separates request inputs (partition and topic selection, isolation, requested extent, observation window, deadline) from expectations (contents, visibility, cardinality, absence), which is designed but not done. (2) A semantic audit of every field of the vocabulary (the review lists `AwaitValues.values` and `exact`, `CheckRevocations.events`, `AwaitAssignment`, `AwaitRawProduce.responseError`, `AwaitTransactionInit.requireSuccess`, `StableOffsetFetch.partitionError` and `offset`, `ExternalFinish.values`, `NativeTimedProduce` bounds, `PollTopicRecords.records`, `ProduceKeyed.requiredPartitions`, `ResolveTransaction.requireAbort`) has not been done: each is a field the name-based regular expression cannot see, and until it is classified an empty exception list would be no proof of completion. (3) `ActionInputs`, `OperationBinding.unsupported(PortableScenario, ExecutionTarget)` and `open(ActorWorkload, BootstrapEndpoints, BindingContext)` still hand a binding the plan with its remaining expectations, and the managed executor still reads them; the inputs-only interfaces are not done. (4) The mandatory-judgment check exists for the families above, the exact-wire family, the partitioned offsets and the sends, but the coordinator lookup, init and batched offset families are still judged by their own oracles without a shared admission contract; one reusable contract for every verdict-bearing operation (with an explicit observation-only form) is not built. (5) Consumer-bound qualification stays at the admissible level for the exact-wire actions, `GroupExchange`, the two offset commits, coordinator discovery and the partial commit: no consumer-written Java or Go binding performs them with negative controls, and S7c is not complete. (6) The S20 version literals (`WirePartitionRead` 13, `WireMetadata` 5, `LookupCoordinator` 3 and 4, `WireThrottleProbe`, `TopicAdmin`, `TransactionExchange`) and the named topics of the remaining actions are untouched. (7) `LegacyDigestText` and `legacy_ordinal` are not removed (the owner approved their removal as its own later slice): what depends on them is `DefinitionDigests` (every assertion and the plan are hashed through `LegacyDigestText.text`), the `legacy_ordinal` option on every `ActionRef` field of the proto (including the new `ActionAnswer.action`), the 52 plus earlier replaced golden lines in the legacy-ordinal form, and `ActionRefs.Form.LEGACY_ORDINAL`.

**Implementation notes (S21, third tranche: the semantic audit of the operation vocabulary).** The owner's review of the second tranche asked that the vocabulary be audited by what each field means, including the nested request types and the expectations that an action carries without a field of its own, because a regular expression over names cannot see `AwaitValues.values`, `Readback.records` or the absence that `NoAcks` implies. The classification is a design record, not a support matrix: `kestrel-domain/src/test/resources/operation-vocabulary.tsv` has one row for every component of every record of the typed actor plan (`ActorWorkload` and its nested records), and `OperationVocabularyClassificationTest` fails when a component is added without a row, when a row names a component that is gone, when a row for an action-level expectation names no action, when the name-based check of `RequestHoldsNoExpectationTest` flags a field that is classified as anything but an expectation, and when the set of types that still carry an expectation differs from the recorded one. The name-based expression stays as a supplementary check only.

- **The five kinds.** An *actual operation input* says what the performer is to do (which client, topic, partition, record, version, wire field, isolation, requested extent). An *execution bound* limits how long or how often (a deadline, an observation duration, a retry budget). A *coordination requirement* orders or waits (a reference to an earlier action, a stop condition such as `CheckConsumerErrors.untilError`, `CaptureLeaderEpoch.increment`, a checkpoint). *Actor configuration* describes the client an actor is (`Actor`, `ProducerProfile`). A *behavioural expectation* states what the observation must show: contents, visibility, cardinality, absence, outcome or recovery. Only the last does not belong to a request.
- **Judgments that are not obvious.** `ProduceKeyed.requiredPartitions` is an expectation (the keyed records must reach those partitions; the executor stops sending when they have). `ResolveTransaction.requireAbort` is an expectation (the resolution must abort without an abort error). `AwaitTransactionInit.requireSuccess` is an expectation of the outcome and also drives plan validation (which actors hold an identity). `StableOffsetFetch.partitionError` and `offset` are an answer. `NativeTimedProduce`'s `minimumMillis`, `maximumExclusiveMillis` and `observedThrottleMillis` are expectations about the elapsed time and the throttle the client saw, while `timeoutMillis` is its bound. `ExternalFinish.values` is the exact readback the external consumer must report, whereas `ExternalOpen.readCount` is a requested extent (an input). `AwaitValues.values` and `exact`, `CheckRevocations.events`, `AwaitAssignment.assignments` and `partitions` (and `Assignment`) are the contents the group must have reached; the wait is the request and the contents are the expectation. `WireAcksProduce.mode` mixes an input (a fresh connection) with an outcome that admission judges (`ACKED` and `RECOVERED` answer 0, `UNAVAILABLE` a refusal). `PollNative.mode` mixes a stop condition (`NONEMPTY`) with what the poll must return (`CONTAINS_VALUE`, `EMPTY_CALL`). `ExternalSend.requireAcknowledgments` is a coordination (whether the send waits for the acknowledgments), not an outcome. `ReadValuesWindow.logWitness` is a coordination (it names the independent witness read beside the window).
- **Expectations that an action carries without a field**, found by reading the admission code of each receipt family and recorded as `Action#outcome` rows: `AwaitAcks` (admission requires every queued callback to be an acknowledgment without error), `NoAcks` (no completion in the interval: absence), `NoCommittedRecords` (nothing visible: absence), `StageTransactionalOffset` (both staging errors zero) and `MetadataPipeline` (a QUIET step must report no response). These are the cases a name-based check can never find; they are expectations judged by admission and so are the same defect as an embedded `expected*` field.
- **What the audit leaves open (the gap list, exactly).** The types classified as carrying an expectation are the list in `OperationVocabularyClassificationTest.EXPECTATION_CARRIERS`: `PollRecords` (with `OffsetValue`), `PollNative`, `PollTopicRecords` (with `TopicOffsetValue`), `AwaitValues`, `CheckRevocations`, `AwaitAssignment` (with `Assignment`), `Readback`, `ReadTopics`' `TopicRead`, `ReadValuesWindow`, `NoCommittedRecords`, `ExternalFinish`, `AwaitRawProduce`, `AwaitTransactionInit`, `ResolveTransaction`, `StableOffsetFetch`, `NativeTimedProduce`, `ProcessOne`, `FinalizedFeature`, `ProduceKeyed`, `WireAcksProduce`, `AwaitAcks`, `NoAcks`, `StageTransactionalOffset` and `MetadataPipeline`. The list can only shrink, and S21 is not complete until it is empty; it is longer than the second tranche's gap list because the audit found the families that carry an expectation without a name the expression knows.

**Implementation notes (S21, third tranche: the one mandatory-judgment contract).** Before this change four families each had their own "the definition must state it" check (`ActorWireAdmission.requireJudged`, `ActionAnswerAdmission.requireJudged`, `ClientOperationAdmission.requireJudged` and an inline loop for the partitioned offsets), and the coordinator lookup, init, group binding and batched offset families, the protocol probe, the scoped exchange, the share lookup, the topic-ID Fetch, the producer identity observation, the exact acknowledgment Produce, the controller-routed creation, the keyed Produce, the raw Produce and the overlapping init were judged only if an author happened to state their oracle, which is the shape of the #455 defect. They are one mechanism now: `OperationJudgment.require` (applied by `PortableScenario`, so Java, the remote host and the Go side meet the same rule) walks the plan and, for every operation a registered `Family` declares verdict-bearing (`JudgmentFamilies`), requires exactly one statement of what its observation must show, of its family's kind and shape, and refuses a statement for something that is not such an operation. A family is added in one place; the inventory `operation-judgment.tsv` (checked by `OperationJudgmentTest`) records, for every kind of operation of the vocabulary, whether it is verdict-bearing, judged elsewhere, pending its separation or not verdict-bearing and why, and fails when a new operation has no decision.

- **Observation only is explicit.** `ActionAnswerOracle.Observed` (wire: `ActionAnswer.observed_only`, 14) states that the experiment requires nothing of what an operation answered; the operation must still be performed and its receipt is a requirement of the completion (every family that admits it enforces the receipt at admission: the coordinator, partitioned offset, client operation and answer families all refuse a missing receipt). Omitting a statement is refused with a message that says to state it or to state that it is observed only, so an omission can never replace an intended expectation. The exact-wire family has its own unrestricted form (`Match.ANY`, which names the errors it accepts) and refuses `Observed`.
- **Shape of the new statements.** A coordinator lookup statement must name the request's actor, kind, version and keys in order; an init statement its actor, lookup, key and route; a group binding its actor, lookup actor, lookup and the actor's group; a batched offset statement its actor, partition (of the plan topic) and groups in order. These checks exist in no earlier tranche: they were left to the oracle, which then failed at run time instead of refusing a definition that names another request.
- **What the contract found.** `consumer.group-capacity-retained` declared two `BindGroupCoordinator` operations that no assertion judged; it now states them as observed only (its point is the second member's refusal, and the placement of the coordinator is not known statically), registered as revision 5 with revision 4 retired (`Catalogue.MANDATORY_JUDGMENT_IDS`, `.github/qualification-justifications.txt`, one golden line replaced by an aborting script that now also refuses an addition outside the approved revisions; owner approved on 2026-12-12: digest changes for S13-S22 as targeted documented edits). No other catalogue revision declared an unjudged operation of the registered families.
- **Not in the contract, stated.** `ResolveTransaction` (several `TransactionResolutionOracle`s may state one resolution, one per log, so exactly one statement cannot be required), `MetadataPipeline`, `ProbeApiVersions` and `CaptureLeaderEpoch` (a bespoke oracle judges the receipt beside the operation and the receipt is a claim no verdict reads alone) and the data reads, whose `ActorReadOracle` is still derived from the plan: the reads join the contract with the read input model, below, and the polls and awaits with their separation. `OperationJudgmentTest.theOperationsThatPendSeparationAreExactlyTheExpectationCarriersOfTheVocabulary` ties the two inventories together.
- **Negative controls per family.** For every registered family the test strips the family's statements from a catalogue entry that declares it (a missing judgment), adds a second statement (observed-only beside the stated one), names an action that is no operation of the family, and, for the families that cannot be observed only, refuses `Observed`; the structurally valid but incorrect observation is the oracle's verdict and is covered by the oracle tests of each family (`ActionAnswerOracleTest`, `CoordinatorDiscoveryOracleTest`, `BatchOffsetFetchOracleTest`, `PartitionedOffsetJudgmentTest`, the exact-wire and client operation oracle tests). C274 pins the contract over the wire in Java and Go. Red first: the contract was run against the catalogue before any revision moved and failed twenty-eight catalogue-dependent tests, all naming the two unjudged bindings, which is how the finding above was made; the negative controls were written with the mechanism, not before it. A family that is missing from `JudgmentFamilies` is not detected by the controls (they iterate the registered families); the guard is the inventory, whose decision for a new operation must say whether a family judges it.
 

**Implementation notes (S19).** Oracle consolidation, directed by the owner's review of S18 to optimise the final assertion vocabulary and not the oracle count or the digests of unreleased revisions. For each specialised oracle of the algebra inventory the choice was Replace (a generic primitive states the whole obligation: the class, its wire message and every obsolete representation are deleted), Generalize (give the generic primitive a coherent reusable dimension, then prove equivalence) or Retain (a genuine semantic necessity, written below). What a reviewer can disagree with:

- **Replaced.** `CoordinatorPlacementOracle`, `TransactionPlacementOracle`, `CoordinatorMovedOracle`, `TransactionClosedOracle` and `GroupMembershipOracle` no longer exist. Their facts are `StateInvariant.CoordinatorIs`, `CoordinatorChanged`, `TransactionResolved` and `GroupMembers`; the catalogue states them through those (named as the oracles were named, so a consumer's results keep the names of the obligations they read), the five wire members (`group_membership` 21, `coordinator_moved` 36, `group_placement` 38, `transaction_placement` 40, `transaction_closed` 55) and their messages are removed with the numbers and names reserved, and the legacy digest projection no longer carries them. No compatibility projection, redundant message or retained class remains.
- **Equivalence was proved before the removal and is kept as expectations.** In S18 each oracle and its invariant gave the same verdict (passed, failed, undecidable which is `Invalid`) and needed the same witnesses and capabilities; the verdicts of the oracles are now the expectations of `StateInvariantFactsTest` and of the host contract (C263, with C264 for the retired kinds). Every consolidated revision is also held, assertion by assertion, to what its predecessor declared: position, name, the witnesses it takes with their orderings and the backend capabilities it requires (`OracleConsolidationTest`, against a table recorded from the predecessors before the change). The failure *detail* text of an assertion is the invariant's, not the oracle's; verdicts, witnesses and capabilities are identical.
- **`TransactionClosed` was not a general closure and is now a typed resolution.** The invariant accepted only an empty or completed-abort state, so a committed transaction failed a fact whose name said "closed". It is `TransactionResolved(witness, transactionalId, resolution)` with `CLOSED` (no open transaction however it ended: empty, completed abort or completed commit), `ABORTED` (empty or completed abort) and `COMMITTED` (completed commit); the unspecified resolution is refused on the wire, never read as closed. The experiments that stated the old fact state `ABORTED`, so their obligation is exactly what it was (the abort-specific one); `CLOSED` and `COMMITTED` are new, stated claims with their own positive and negative cases. S18's `TransactionClosed` was never released, so it is renamed directly (`transaction_resolved` 12 with a `TransactionResolution` enum).
- **Helpers.** The invariants and the retained oracles read witnesses through one internal `WitnessReading` (frontier of a witness, the coordinator a topology witness places for a group or transactional id, the requests of an API in a window, the one answer of a request, group naming of a request), extracted from the public oracle classes that used to hold them as package-private statics; no obsolete oracle is kept as a utility container.
- **Digests and revisions (owner approval of 2026-12-12, the runbook rule).** Each catalogue revision that stated one of those facts with a specialised oracle is registered one revision on and the predecessor is retired (`.github/qualification-justifications.txt`; the set is held equal to the entries that state such a fact by `OracleConsolidationTest`). The golden file was edited by a script that replaced exactly those lines in place with their successors' and the one hand-built line whose assertion changed form (the group-membership claim is now the generic invariant), and aborts, writing nothing, on any other registration or digest difference; every other digest was verified identical. The acceptance criterion of the S19 row of the plan ("catalogue digests unchanged against the golden baseline") is superseded by the approved digest policy: the digests of consolidated revisions change, deliberately and documented, and unchanged digests are not a goal.
- **Assessed and retained, with the reason (not a count target).** *`GroupRecoveryOracle`*: it judges the group stable with at least N members, every required partition assigned to exactly one of them and, against a baseline, an epoch that advanced. `GroupMembers` states an exact count and the identities' relation and has no notion of assignment coverage or epoch, so the composition the algebra named does not preserve the obligation; making it do so needs two new invariant kinds with one consumer, which is a harder abstraction for no simplification. *`PartitionResponseWindowOracle`*: a response is attributed by its own partition entity inside a request window (request identity, broker, group scope and the entity's code are all part of the claim); a count with those dimensions is a union of the oracle's own fields, harder to author and to read than the oracle. *`PartitionRequestWindowOracle` and `NeverObservedOracle`*: see the open items below.
- **Open items, stated.** (1) The windowed request count and the count with an error filter are coherent reusable dimensions of `CountOracle` (it already scopes by a named topic and a witnessed window); they were not generalised in this slice and remain the algebra's `generalize` candidates, to be decided before S22. (2) Fixture 4 (`CombinedObligationsFixtureTest`) still runs through the scenario execution service and the step runner, which are internal; a version through the public `Kestrel` facade, an `ExecutionRequest` and a public workload binding, and its remote-consumer equivalent, is not done here and must be done before S22. (3) The remaining `compose`/`generalize` entries of the algebra are workload actions, not oracles, and are the receipts and exact-wire slices' business (S20, S21).

### 8.5 Remote operation binding (amends O5 and the earlier deferral)

**Amendment.** The first version of this document (O5) deferred a host-to-consumer stream and left non-JVM consumers on the external lane. The owner rejected that at Gate 2. This section **amends the earlier decision deferring host-driven bindings** (section 8.6 as first proposed, and the "hybrid managed execution, in the owning JVM" and "consumer callbacks remain local" lines of the [SDK proposal](consumer-sdk-contract-proposal.md)). The premise "the host never calls consumer code" is narrowed, not dropped: no code is serialized and nothing is executed on the host on the consumer's behalf; the host sends typed, closed `ActorAction` invocations over a stream the consumer opened, to operations the consumer registered. A second engine and a second recipe walker are still excluded: the host runs the one canonical engine.

**Ownership.** For a remote consumer using a remote binding:

| Owned by KESTREL (the host engine) | Owned by the consumer |
|---|---|
| The sequence of actions, the engine-owned checkpoints and resumes, synchronization and barriers it declared | Registering which operations it supports (and interventions and barriers) |
| Fault injection, mutations, witnesses and the trace | Performing each invoked operation with its own client against the published endpoints |
| Receipt admission, completion, cleanup order, judging and the verdict | Returning the **actual** observation of each operation as a typed receipt |
| Deadlines, cancellation and the terminal outcome | Idempotent handling of a redelivered invocation |

The consumer **never** sees the recipe: no catalogue id, no list of checkpoints, no next action, no expectation. It cannot reproduce a recipe's sequence because it is never told it; it receives one invocation at a time.

Remote paths for the common goals:

| Goal | Remote path |
|---|---|
| Run a recipe with KESTREL's client | `CreateManagedRun` with an installed provider |
| **Run a recipe with my implementation (the ordinary path)** | `PreflightRun` with a declared remote binding, `CreateBoundRun`, then serve one `OpenBindingSession` stream (8.6 to 8.8); read the verdict with `StreamRunEvents` / `GetRun` |
| Have the host run my JVM code | Run your own host with your provider installed (`--managed-executor <class>`): same SPI, selected by `CreateManagedRun` |
| **Advanced escape hatch:** my process owns the whole control lane | `CreateRun` + `StreamRunEvents` + `SignalRun` (typed signals, receipt rides the arrival). Retained unchanged; used only when the consumer must own sequence (a product loop KESTREL cannot invoke operation by operation, or an authoring experiment that drives the lane by hand). Documentation positions it as advanced, not as the way to bind an implementation. |

### 8.6 Mechanism: creation, attachment and invocation

Three lanes, three creation RPCs (D4). Each is a distinct RPC name so that an old host answers `UNIMPLEMENTED` and can never read a new request as another lane:

| Lane | Creation | Who executes operations |
|---|---|---|
| External | `CreateRun` | the consumer drives the control lane |
| Managed | `CreateManagedRun` | a host-installed provider |
| Remote operations binding (new) | `CreateBoundRun` | the consumer, invoked by the host through `OpenBindingSession` |

The run-creation idempotency-key namespace is shared by all three (ADR-0016): one key cannot create two runs through two RPCs, and a wrong-lane replay is a conflict. `CreateBoundRun` carries the definition, the target, a `BindingDeclaration` (the registered operations, intervention and barrier support, runtime profiles, the client profile) and `required_features` including `scenario.binding-session.v1`. The declared operations are named by `ActorAction` kind and are checked by the same pure admission as an in-process `OperationBinding` (`unsupported(...)` and `capabilities()`, 8.3 step 1): an action the declaration lacks is `Unsupported(PREFLIGHT)` naming the action ids, with nothing provisioned; `PreflightRun` accepts the same declaration (11.2) so a consumer learns this before creating anything.

Lifecycle: `CreateBoundRun` admits the run in `AWAITING_BINDING` and provisions nothing. The consumer opens `OpenBindingSession` and sends `Attach` (run id, host instance id, features, the declaration digest, the session epoch it expects). The host verifies the declaration equals the admitted one, provisions, and sends `Open` with the endpoints and the per-run client id prefix (8.8); the consumer opens its clients and answers `Opened`. The engine then sends one `Invoke` per non-checkpoint action, **strictly serially and in plan order** (one outstanding invocation per run), waits for the matching `Receipt`, admits it, and continues. Engine-owned checkpoints, fault steps, witnesses and resumes never reach the consumer. After the last action the host sends `Finish`; the consumer releases its clients and answers `Closed` within the cleanup bound; the host publishes completion, closes the cluster session, drains the trace and judges. A run whose binding does not attach within the host's attach bound ends `InfrastructureError("binding never attached")` with nothing provisioned.

Interventions: at an intervention checkpoint the host sends `Intervene` (checkpoint ref, bound choice, run identity, bound) at most once, and the consumer answers with an `InterventionReceipt` that must equal the bound choice, exactly the Java rules of 8.3 step 3. Declared external barriers are signalled by the consumer with `BarrierReached`; an undeclared barrier is refused.

The verdict is never carried by the session. The host sends the terminal outcome kind in `Closed`'s acknowledgement for the consumer's convenience; the authoritative result is `Run.outcome` (`GetRun`, `StreamRunEvents`), exactly as for every other lane.

**Inputs, not expectations (C3).** `Invoke.request` carries the **operation inputs only**: what to do (topic, key, value, partition, versions, wire fields, the client to use), never what the engine expects to observe. The final contract (after S21) is that no action record embeds an expectation (R2), so the action *is* the inputs and `Invoke.request` is that action unchanged. **Before S21**, several actions still embed `expected*` fields that the executor judges today (`WireProduce`, `WireListOffset`, `GroupExchange`, `TransactionExchange`, `EstablishRouting`, and the other exact-wire exchanges of algebra F1 and F2). For those, the host's `RemoteOperationBinding` (and the Java in-process adapter, so both sides are equivalent) sends a **projection** `ActionInputs.of(action)`: the same `ActorAction` message with every embedded `expected*` field cleared. The **engine retains the original action with its expectations** and judges the executor's *actual* receipt against them (a receipt family is added where it is missing, scheduled as S13, S14 and S21); an executor is never told an expectation and never returns a verdict. The old immutable revisions keep their obligations and digests, so nothing about the stored definition changes. A contract test walks every action kind and asserts that the projection contains no populated `expected*` field before S21 and that no `expected*` field exists after it (architecture test, R2).

### 8.7 Messages (schema in 11.5)

Client to host: `Attach`, `Opened`, `DeliveryAck` (receipt of an `Open`, `Invoke` or `Intervene` delivery; **never** a receipt and never evidence), `Receipt` (typed), `Failure` (binding failure only), `InterventionReceipt`, `BarrierReached`, `Pong`, `Resume` (on reattach), `Closed`, `Detach`. Host to client: `Attached`, `Open`, `Invoke`, `Intervene`, `Ping`, `Cancel`, `Finish`, `Fence`. Every message after `Attach` carries the **session epoch**; every `Invoke`/`Receipt` pair is identified by the **invocation id** `<run id>/<action id>`, which is stable across redelivery. A receipt for an action whose result is an *error response the action describes* (for example a Produce answered with `NOT_ENOUGH_REPLICAS`) is an ordinary typed receipt: it is an actual. `Failure` is only for the binding itself failing (an operation it declared but cannot perform, an internal fault, an unknown outcome) and always ends the run `InfrastructureError`.

### 8.8 Idempotency, reconnect, loss, cancellation, deadlines, admission, attribution

**Idempotency.** KESTREL does not claim exactly-once external effects. It guarantees: one outstanding invocation; an invocation id that never changes across redelivery; a `delivery` counter (1 for first delivery); and that it never re-issues a *different* invocation for the same action. The consumer must treat a redelivered invocation id as "report what you did", not "do it again": if it already performed the operation it returns the stored receipt. A consumer that cannot know whether it performed the operation answers `UNKNOWN_OUTCOME`, and the run ends `InfrastructureError` (a possibly performed effect is never retried and a receipt is never fabricated). **An ambiguous effect is never blindly repeated (C1):** a delivery is redelivered only when it was *provably not acted on* (the consumer attests, from its own journal, that it never saw it or saw it and had not started; rule D3 of 8.8.1). In every other case, including "no acknowledgement arrived", the host does not redeliver and the `UNKNOWN_OUTCOME` rules of 8.8.1 apply.

**Reconnect.** Runs are not durable (ADR-0017), so only the *session* is recoverable, not a host loss. If the stream drops, the engine pauses at the outstanding invocation and waits for a reattach for the host's `reattach_bound` (the run deadline keeps running). The consumer reconnects with `Attach` and a bumped epoch and sends `Resume` listing the state of the invocation it was handling: `COMPLETED` with the receipt, `RUNNING` (it continues, deadline unchanged) or `UNKNOWN`. The host replies with `Attached` and redelivers the invocation (`delivery` 2) only under rule D3 of 8.8.1; an invocation reported `COMPLETED` is admitted from the resumed receipt. A reattach with a higher epoch **fences** the previous session: its later messages are refused with `FAILED_PRECONDITION` and ignored, and the old stream is closed with `Fence`. A second concurrent `Attach` at the same epoch is `ALREADY_EXISTS`. Expiry of `reattach_bound` ends the run `InfrastructureError("binding lost")`. A host restart is handled as for every run: the instance id changes and the consumer is told the run is gone (existing rule); no new recovery path is designed.

**Duplicates and conflicts.** An identical repeated `Receipt` is acknowledged without effect; a *different* receipt for an admitted invocation is refused `ALREADY_EXISTS` and ends the run `InfrastructureError("conflicting receipt")`; a receipt for an invocation that is not outstanding is refused and recorded.

**Heartbeat.** The host sends `Ping` every heartbeat interval and counts missed `Pong`s; the allowed misses are a host constant. A miss budget exhausted is treated as a drop. Tests inject the clock (test-determinism); no test sleeps.

**Cancellation and deadlines.** `CancelRun` (existing) sends `Cancel` to the session; the consumer aborts its in-flight operation, releases clients and answers `Closed` within the cleanup bound; the run ends `Cancelled` unless a terminal outcome is already recorded (terminal results are never rewritten). Each `Invoke` carries `deadline_millis` = min(action bound, remaining run deadline) as a relative duration (no shared clock is assumed). The consumer's enforcement is advisory; the host enforces: on overrun it sends `Cancel` for the invocation and ends the run `InfrastructureError("binding exceeded bound")`, never advancing the lane (the intervention rule of 8.3 step 3).

**Receipt admission reuse.** A `Receipt` body is the existing typed receipt family of the action (the same `ActorObservation` pieces, keyed by `ActionRef`), admitted by the **same** `ActorReportContract` rules as Java and as the external completion, through one incremental entry point `admit(action, receipt)` added in S7b (shape, ids, ordering, receipt family required by the action). The final completion is assembled by the host from admitted receipts and passes the whole-plan validation that exists today; a consumer never sends a completion in this lane. An action whose receipt family does not exist yet (ordinal-only today, algebra F1) returns `Done{action}`, and the plan is admitted only for actions whose receipt rules the contract can enforce; slices S13, S14, S16 and S21 retire those gaps for the effect-bearing actions. A missing required observation ends the run `Invalid`; receipts are claims, never substitute independent evidence (8.3 step 4).

**Evidence and attribution.** New run events (11.5) record `binding_attached`, `binding_lost`, `binding_reattached`, `invocation_sent`, `receipt_admitted` with epoch and invocation id, and the trace carries the same facts, so a result shows which session performed which operation. Broker-side attribution of the consumer's own client traffic uses the host-issued per-run, per-actor **client id** (`<prefix>.<actor>`) from `Open`, plus the declared `ClientProfile`; this is the same attribution input a managed executor uses. A consumer that does not use the issued client id leaves attribution-dependent oracles without their evidence: the run ends `Invalid`, never `Passed`. `ExecutionProvenance` gains `binding_kind` (`REMOTE_SESSION`), `binding_digest` and the consumer's self-reported implementation name and version, labelled as self-reported.

**Implementation notes (S7b, remote).** Where the code departs from the sketches of 8.6 to 8.8 and 11.5 (each is an interpretation, recorded so a reviewer can disagree); the rest is implemented as designed and is asserted in the rows C244 to C250, `BindingMachineTest`, `BindingMachineRaceTest` and `BindingDisconnectMatrixTest`:

- **`CreateBoundRun` returns an `Operation`** like `CreateRun` and `CreateManagedRun` (the sketch said `CreateRunResponse`), and carries `evidence_policy`.
- **The session messages are prefixed `Binding`** (`BindingOpened`, `BindingReceipt`, `BindingFailure`, ...) because `Opened` already names a session result; the run events for the session are `SessionAttached`, `SessionLost` and `SessionReattached`, and `InvocationSent`, `ReceiptAdmitted`, `DeliveryAcked`, `ReceiptLate`, `InvocationUnknown`. `InterventionChoice` is the existing `InterventionBinding`, and the intervention receipt is the existing `InterventionReceipt`.
- **`BindingReceipt.report` is an `ActorCompletionReport` fragment** (only that action's control and read receipts, keyed by its `ActionRef`) rather than a bare `ActorObservation`: the families a binding can be handed (`ActorReportContract.admitsIncrementally`: `Open`, `Close`, `Metadata`, `Produce`, `QueueProduce`, `AwaitAcks`, `NoAcks`, `Readback`) live in that envelope. Admission is incremental over the prefix of the plan, then the whole completion is validated again by the unchanged `validateJava`.
- **The epoch is the consumer's.** The first attach claims any epoch of at least 1; a reattach claims a strictly higher one; a lower one is fenced in-band (`Fence`, there is no `FAILED_PRECONDITION` kind), and an equal one of a live session is `ALREADY_EXISTS`. `Attached.resume_expected` tells a process that takes a session over (a fresh one, which cannot attest) that it owes a `Resume`. A different process that reaches the host while the session that opened the clients still looks attached is refused (`UNRESOLVED_CONFLICT`) and that session is left alone; the loss of it is then an ordinary loss, ended at the reattach bound as `binding lost`. The same process pair in the other order (the loss seen first) ends the run as an unknown outcome naming the invocation. The two streams are on two channels and are not ordered by the order they were started, so a consumer or test that needs the second outcome establishes that the host recorded the loss first.
- **`Open` carries the experiment's `topic`** (an in-process binding is given `plan.topic()`); a plan is never sent.
- **`Resume` names the latest delivery the consumer holds.** One that names a delivery the host has already settled holds nothing newer, which is `NOT_SEEN` for the outstanding one; `NOT_SEEN` and `UNKNOWN` may name no subject.
- **An acknowledged delivery is never redelivered, whatever the consumer then says** (`RECEIVED_NOT_STARTED` after an acknowledgement is `UNKNOWN_OUTCOME`), following the table of 8.8.1 and not rule D3 alone; and the cleanup bound of a detached consumer reports `binding lost during cleanup`.
- **The host sends no acknowledgement of `Closed`**: it ends the stream and the verdict is `Run.outcome`. The bounds (attach, reattach, heartbeat, miss budget, open, cleanup, per action) are host constants carried by `RunLimits.binding` and `HostMain --binding-*-millis`, and the host's scheduler (`BindingTimers`) is the one clock a test replaces.
- **The reference binding's cleanup is one attempt with a retained result.** Releasing the clients is attempted once; a failure or a bound that ran out is kept and returned by every later call (the deferred cleanup of `Serve` included), so two attempts never overlap and a late finish never turns an unresolved release into a success. An operation that does not stop within its bound is reported, not ignored. `Closed` is sent only when the operations ended and the release succeeded; otherwise the consumer sends a `Failure` and the run ends as an infrastructure error.
- **Barriers and external runtime profiles** are in the schema (`BindingDeclaration.barriers`, `external_runtime_profiles`, `BindingBarrierReached`), but no plan can use them (8.4 note in S7: no action signals a barrier), so a plan that needs one is `Unsupported` for every binding and a `BarrierReached` ends the run.

### 8.8.1 Session state machine, delivery acknowledgement and race rules (C1)

One host-side state machine per run, mutated only on the run's single event lane (one writer; session messages, timers, `CancelRun`, `Attach` and run completion are all events on that lane, processed one at a time in lane order; arrival timestamps are never used for ordering). `DETACHED(prev)` means the stream is lost or fenced while in state `prev`; the reattach bound and the run deadline both keep running.

| State | Entered by | Normal exit | Disconnect while here |
|---|---|---|---|
| `AWAITING_BINDING` | admission by `CreateBoundRun` | `Attach` verified | nothing attached; attach bound expiry ends the run `InfrastructureError("binding never attached")`, nothing provisioned |
| `OPENING` | host sent `Open` (provision done) | `Opened` (after `DeliveryAck`) | `DETACHED(OPENING)`. On reattach `Resume.state` is `OPEN_DONE` (continue) or anything else: the host resends `Open` (same `open_id`, delivery +1); `Open` is idempotent by contract (the consumer closes any client it already created under the issued prefix, then opens again), because opening clients has no Kafka effect beyond connections. `open_bound_millis` expiry, or a reattach bound expiry, ends the run `InfrastructureError`, then cleanup |
| `READY` | `Opened`, or a receipt admitted with actions remaining | next `Invoke`, checkpoint, `Intervene`, `Finish` or `Cancel` | `DETACHED(READY)`: nothing outstanding; on reattach the host simply continues. Engine-owned checkpoints, faults and witnesses that need no consumer keep running; otherwise the engine waits, and the bounds above apply |
| `INVOKED(id, delivery)` | `Invoke` sent | `DeliveryAck` -> `ACKED` | `DETACHED(INVOKED)`: ack unknown; decided by `Resume` and D1 to D4 |
| `ACKED(id, delivery)` | `DeliveryAck` for the current delivery | `Receipt` admitted -> `READY`; `Failure` -> end; deadline -> end | `DETACHED(ACKED)`: the operation may have been performed; **never redelivered**; the consumer reports `Resume` with `STARTED`, `COMPLETED(receipt)` or `UNKNOWN` |
| `INTERVENING(checkpoint, delivery)` | `Intervene` sent (same ack discipline as `Invoke`) | `InterventionReceipt` equal to the bound choice -> `READY` | as `INVOKED`/`ACKED`; an intervention is at most once: after `DeliveryAck` it is never redelivered |
| `FINISHING` | all actions admitted, `Finish` sent | `Closed` | `DETACHED(FINISHING)`: `Finish` is idempotent; on reattach it is resent and the consumer answers `Closed` again (already released is a success). With no reattach within the bound the run ends `InfrastructureError("binding lost during cleanup")`; a success is never synthesized (8.3 step 5) |
| `CANCELLING` | `CancelRun` or an invocation deadline | `Closed` | as `FINISHING`; the outcome is already determined (race rules below) and cleanup still runs |
| `TERMINAL` | outcome recorded | none | late messages are refused and recorded; `Attach` after terminal returns `Attached` with the terminal `Run` and no redelivery |

**Delivery acknowledgement.** `DeliveryAck{subject_id, delivery}` is a message distinct from `Receipt`: it says "this delivery reached me and I have recorded it in my journal; I am about to act". It carries no observation and the engine never treats it as evidence or as completion. The consumer MUST write the delivery to its journal, send `DeliveryAck`, and only then perform the operation. `Invoke.delivery` is the delivery counter (1 on first delivery).

Redelivery and ambiguity rules:

- **D1** The host records, per outstanding subject, the highest `DeliveryAck` received.
- **D2** `Resume` (mandatory on every reattach, with the consumer's `consumer_instance_id` from `Attach`) reports one `ResumeState` for the outstanding subject: `NOT_SEEN`, `RECEIVED_NOT_STARTED`, `STARTED` (running, will send a receipt), `COMPLETED` (with receipt) or `UNKNOWN`.
- **D3** The host redelivers (delivery +1, same invocation id) **only** when the consumer attests `NOT_SEEN` or `RECEIVED_NOT_STARTED` **and** the attestation comes from the same `consumer_instance_id` that holds the journal. A fresh process cannot prove `NOT_SEEN` and must answer `UNKNOWN`. A missing `DeliveryAck` never, on its own, justifies redelivery: the consumer may have acted and the ack been lost with the stream.
- **D4** `STARTED` waits for the receipt within the deadline. `UNKNOWN`, a missing `Resume`, or an `ACKED` subject whose consumer reports `NOT_SEEN` (a contradiction) is **`UNKNOWN_OUTCOME`**: the run ends `InfrastructureError("unknown outcome: <id>")`; the action is never repeated; no receipt is fabricated; cleanup runs; the verdict is never `Passed`; run events record `invocation_unknown`. The same outcome applies when the consumer itself sends `Failure{UNKNOWN_OUTCOME}`.

**Race resolution** (all decided by lane order, so every race has one deterministic result; each rule has a test that controls lane order with an injected clock and scheduler, never real time):

| Race | Resolution | Test |
|---|---|---|
| Cancel vs receipt | If `CancelRun` is processed first the state is `CANCELLING`: a later `Receipt` is recorded as `receipt_late`, not admitted, and the run ends `Cancelled`. If the receipt is processed first it is admitted; a cancel that then arrives before the outcome is recorded still ends `Cancelled` (any remaining action is not invoked); a cancel after the outcome is recorded changes nothing (terminal results are never rewritten) | both orders, plus the last-action receipt as a third case |
| Reattach vs completion | If the terminal outcome is recorded first, `Attach` returns `Attached` with the terminal `Run`, no redelivery, and the session is closed. If `Attach` is processed first, the run continues under D1 to D4 and completes later; a completion in flight never admits a receipt from a fenced epoch. The outcome is recorded when the run becomes visible as terminal (`GetRun`, the `CancelRun` answer, the event stream), so an `Attach` made after a consumer saw the run end is always the first order: the host hands the end to the lane before the `Attach` whenever the outcome is already recorded | both orders |
| Deadline vs late receipt | The deadline is a lane event enqueued by the host's monotonic timer. A receipt processed **before** the deadline event is admitted; one processed after is `receipt_late`, not admitted, and the run ends `InfrastructureError("binding exceeded bound")` (or the run-deadline outcome when the run deadline fired). Same tick: the event enqueued first wins, and the timer's enqueue point is fixed by the test | before, after, same tick |
| Reattach vs reattach | The higher epoch fences the lower; its in-flight messages are refused `FAILED_PRECONDITION`; equal epoch is `ALREADY_EXISTS` | concurrent attach with two epochs |
| Heartbeat loss vs receipt | A receipt processed before the miss budget is exhausted is admitted; after, the session is `DETACHED` and the receipt arrives only through `Resume` | both orders |
| Disconnect vs `DeliveryAck` | Ack processed first: `ACKED`, never redelivered. Disconnect first: `DETACHED(INVOKED)`, decided by `Resume` under D3 | both orders |
| Reattach bound vs run deadline | Whichever event is processed first ends the run; both outcomes are `InfrastructureError` with distinct detail | both |

**Disconnect matrix test (required, S7b).** For each state above, and for each of: a drop before the host's last message, a drop after it, a reattach with the same instance, a reattach with a fresh instance and no reattach, a scripted transport and a stub consumer assert the resulting state, the events and the outcome and, for `INVOKED`, `ACKED` and `INTERVENING`, that the operation stub was performed **at most once** on every path. A stub that performs the effect and then drops without acking is the negative control for D3 (the host must not redeliver). The matrix is generated from the state table, so a new state without rows fails.

### 8.9 Java and remote equivalence, reference consumer, workflow and ergonomics

**One engine.** `OperationBinding` (8.2) is the only binding contract. In Java the consumer passes it inline (`Operations`); on the host a `RemoteOperationBinding` adapter implements the same `OperationBinding.Session`: `execute` sends `Invoke` and awaits the admitted receipt; `intervene` sends `Intervene`. The engine, `ManagedActorExecution.driver`, admission, cleanup order and judging are shared; there is no remote-specific runner. **Equivalence test (a contract row, not a workflow):** the same typed plan with the same stub operations through a Java local binding and through the Go reference binding must produce the same definition digest, the same admitted receipts after normalising transport facts, the same assertion verdicts and the same outcome; a defective implementation (one that never retries) must fail identically in both; the only differences allowed are `binding_kind` and the session events.

**Reference consumer.** `kestrel-tests/remote-go/reference-binding/`, using only the generated Go bindings (`remotev1`) and a Go Kafka client for the operations. It is **not a Go SDK**: no published API, no reusable library; it is a test-owned session loop (attach, journal and acknowledge each delivery, serve invocations by dispatching on the action kind, dedupe by invocation id, reconnect with `Resume`, honour `Cancel`, answer `Closed`) plus one handler per registered operation. Its size is bounded by the targets in 14.2 and measured with the counting rule there.

**Acceptance workflow** (W2r in 14.1): Given a recipe and a consumer registering a subset of operations; When the consumer attaches and serves invocations; Then the run is `Passed` for a correct implementation and `Failed` on KESTREL's witnesses for a defective one; an unsupported registration is `Unsupported(PREFLIGHT)` before provisioning; a dropped stream in each state of 8.8.1 resumes without a second effect or ends `UNKNOWN_OUTCOME`; a cancel and a deadline overrun end the run as specified; an old host refuses `CreateBoundRun`; the consumer code contains no recipe constants, no checkpoint loop and no final signal.

**Before and after.** Baseline (14.2, Go external quickstart): 44 control lines, 12 definition-load lines and 25 verdict lines, five lifecycle duties, a hand-written poll loop, a final signal and three assertion names. Target for a remote binding: the consumer writes handlers only (its own client code, not counted) plus a session loop of at most 30 lines in the reference (**an ergonomic target only (C7)**: it never justifies omitting the journal and `DeliveryAck`, `Resume` on reattach, epoch handling, cancellation handling or `Finish`/`Closed` cleanup of 8.8.1; if correct behaviour needs more lines, the lines are written and the measurement records the excess, or repeated duty moves into generated helpers; correctness is never traded for the count), zero checkpoint, lane or final-signal lines, zero recipe constants and zero verdict lines beyond reading `Run.outcome`.

**Escape hatch.** The external lane and its `SignalRun` variants are unchanged and remain the advanced path; they are not deprecated. A recipe is runnable through either, and the same definition and digest are used.

---

## 9. JUnit over the facade

### 9.1 Today

`@Kestrel(backend, options, brokers, topics, kafka, requires, unsupported, inapplicable)` is an annotation in `adapters.junit5` and shares its simple name with the facade `api.Kestrel`; a test file that needs both must qualify one. `Scenarios` offers only `run(Scenario)` and `run(Scenario, WorkloadDriver)`: no portable definitions, no catalogue, no managed, no external, no preflight, and it exposes the engine port `WorkloadDriver`. The extension owns one `BackendRegistry` per root context and resolves `Scenarios` and `ClusterHandle`.

### 9.2 Decision

```java
@KestrelTest(backend = "kfake")                 // renamed annotation; same attributes, same defaults and policies
class OrderPublisherTest {
    @Test void recovers(Kestrel kestrel, Scenarios scenarios) {              // the real facade is injected
        var request = ExecutionRequest.of(kestrel.catalogue().instantiate(REF, Arguments.of("topic", "orders")))
                .managed(KafkaActorExecutorProvider.REFERENCE);              // target defaults to the annotation's backend
        scenarios.require(kestrel.scenarios().run(request, Duration.ofMinutes(5)));   // only Passed returns
    }
}
public interface Scenarios {                    // reshaped, outcome mapping only
    <R extends WorkloadObservations> RunHandle.Result<R> require(RunHandle.Result<R> result);   // ADR-0008 table via OutcomeMapping
    <R extends WorkloadObservations> RunHandle.Result<R> run(ExecutionRequest.Hosted<R> request); // convenience: start + await + require
}
```

- The extension is an integration layer: it builds one `Kestrel` per root context over the shared registry, injects `Kestrel`, `Scenarios`, `ClusterHandle`, closes the facade (which cancels runs and closes clusters) and reports a failed cleanup.
- **Outcome mapping is unchanged** (ADR-0008 table, `OutcomeMapping`): `Passed` returns; `Failed` -> `ScenarioFailedError`; `Unsupported`/`Inapplicable` fail by default and abort only under the explicit `SuitePolicy.UNSUPPORTED_IS_SKIP` / `InapplicablePolicy.INAPPLICABLE_IS_SKIP`; `Invalid` -> `ScenarioNotVerifiedError`, never skippable; `InfrastructureError` and `Cancelled` -> their own exception types; an unknown outcome kind is a failure. The KESTREL outcome is never rewritten; the policy only picks `FAILED` vs `ABORTED`.
- **`@Kestrel` naming clash**: rename the annotation to `@KestrelTest`. The facade `Kestrel` is fixed, so the annotation moves; `@KestrelTest` states the role without suggesting a second entry point. (Not an owner decision; flagged for review in the PR.)
- `Scenarios.run(Scenario)` and `run(Scenario, WorkloadDriver)` are removed; a no-workload `Scenario` is `buildPortable()` + `unbound()`, a native workload is `Workload<R>`.
- `ClusterHandle` injection stays (`brokers`, `topics`, `kafka`, `requires` attributes), released with the test context on every exit path.

**Implemented (#525, S9), with the choices the design left open.** `@KestrelTest` has the attributes of `@Kestrel` plus `executors`, the provider classes (each with a public no-argument constructor) that the test's facade installs, because nothing is discovered and a managed request needs its executor registered. The extension builds **one `Kestrel` per test** over the run's shared registry (the design said one per root context): the annotation's backend and options are the facade's default target, which differs per class and method, and a facade per test is what releases a run or cluster the test left open on every exit path, with a failed cleanup failing the test. The registry is still one per run, closed when the run ends. `Scenarios` is `target()` (the annotation's backend and options as an `ExecutionTarget`, because a request names where it runs and the design's example left it implicit), `require(RunHandle.Result)`, `run(request)` and `run(request, awaitBound)`; the wait of `run(request)` is the definition's own deadline plus the cleanup bound plus a fixed margin, so a run that reaches its deadline ends `Failed(DEADLINE_EXCEEDED)` before the wait gives up, and a wait that ends first is a `ScenarioWaitTimeoutException` (the run was cancelled and closed): a caller's wait timeout, never an outcome. `ClusterHandle` injection opens through `kestrel.clusters().tryOpen`, so the facade owns and tracks the handle. The outcome mapping and its tests are unchanged and gained two checks: the mapping aborts exactly when the domain's `SuitePolicy.failsBuild` lets the build pass, for every outcome and every policy, and the annotation defaults are the domain's (an unsupported and an inapplicable scenario fail unless skipping is explicit). Two behaviours changed because the engine is now the facade's: an unknown backend name is an `Invalid` outcome (`ScenarioNotVerifiedError`, never skippable) naming the backends there are, where it used to surface as an `IllegalArgumentException`; and a portable definition with nothing to assert cannot be constructed at all (the type refuses it), so the tests' mis-defined definition is a declared workload that nobody binds. W12 is `JUnitWorkflowTest` (a catalogue experiment through the managed executor, a defective binding, an unsupported plan failing by default and aborting under an explicit policy, and a run the test awaited itself); the remote has no equivalent (a test framework is not a remote concern) and the outcome table it shares is the one asserted by `OutcomeMappingTest`. No wire change.

---

## 10. Outcomes, evidence, provenance, lifecycle

### 10.1 Outcome contract for the new surface

| Situation | Outcome | Where decided |
|---|---|---|
| Definition cannot mean one thing; binding does not match; combination in an `Invalid` cell | `Invalid` | preflight and start |
| Plan, executor, receipt vocabulary or capability not supported | `Unsupported(PREFLIGHT)` with capability ids, before provisioning | preflight and start |
| Required workload observation never reported (for example a bare completion of a readback recipe) | `Invalid` (existing runner contract, commit `6915f3b3`) | run end |
| Reported observation differs from the obligation | `Failed` | oracle |
| Variant cannot be selected on the negotiated target | `Inapplicable` (fails by default in `SuitePolicy` and JUnit) | run |
| Binding throws, intervention fails, session close fails | `InfrastructureError` | run |
| Cancel requested and the run was not already an infrastructure error | `Cancelled`; a recorded terminal result is never rewritten | run |
| Run deadline exceeded | `Failed(DEADLINE_EXCEEDED)` | run |

Only `Passed` is a pass. A remote pass additionally requires at least one verdict assertion, all passed (row C82, unchanged).

### 10.2 Evidence

`RunHandle.Result(scenario, report, judgedEvidence)` and `RunPolicy.evidence` (`SUMMARY_ONLY` | `RETAIN_JUDGED_EVIDENCE`) map to `RunEvidencePolicy` (`RETAIN_TERMINAL`), `ExportRunReport` (summary, not evidence) and paged `ReadRunEvidence` (typed, frozen at terminal, bounded by `max_run_evidence_*`). A workload report is a claim; a pass rests on independent witnesses and the complete trace. All unchanged.

### 10.3 Provenance (completing what the issue asked for)

Read from the code: `Kestrel.provenanceOf(...)` constructs `RunProvenance(name, revision, parameters, Optional.empty(), backend, Optional.empty(), executor)`. **The definition digest and the backend implementation version are always empty in Java**, and the host never sets `ExecutionProvenance.implementation_version` (only reads it). The sidecar's internal `NegotiateResponse.backend_version` exists but no port exposes it.

```java
public record RunProvenance(DefinitionIdentity definition, ExecutionIdentity execution) {}
public record DefinitionIdentity(String name, Optional<String> revision, Map<String,String> parameters,
        String digest, Optional<String> derivedFromDigest) {}           // digest: definition/v1, always present for portable definitions
public record ExecutionIdentity(String backend, Optional<String> implementationVersion,
        Optional<ActorExecutorProvider.Descriptor> executor, Optional<String> bindingDigest,
        Optional<ClientProfile> declaredClient) {}                      // never target options, endpoints or credentials
```

- **Digest (O3):** the canonical `definition/v1` digest is a walk over the *protobuf* definition (`Fingerprint.definitionBody`, hand-written, ~970 lines in `kestrel-host`), and the domain-to-proto encoder is `RemoteCatalogue.authored` in the same module. Java cannot compute it today. Extract encoder, decoder and digest into a shared module consumed by `kestrel-host` and `kestrel-core`; Java and remote then report identical digests for identical definitions, proven by a parity test over every catalogue entry. Native definitions (callbacks) have no digest and say so (`Optional`).
- **Backend version:** add `Optional<String> ClusterBackend.implementationVersion()` (SPI; kfake maps `backend_version` from the sidecar handshake; real Kafka reports the broker release it was started with, absent if unknown); populate `ExecutionIdentity.implementationVersion` and the remote `implementation_version`. Absent stays absent; never invented.
- Retained from the SDK design: provenance identifies the admitted concrete definition and the actual execution choice, not a trusted catalogue origin; a Java `Catalogue.Entry` start verifies the exact revision first; the managed provider descriptor is fixed at admission with its profile as a declaration; provenance is readable after terminal cleanup; no secret ever appears.

### 10.4 Lifecycle, ownership, cancellation, cleanup, concurrency

| Concern | Contract |
|---|---|
| Ownership | `Kestrel` owns every run and cluster it started; a run owns its cluster session, its binding session and any workload thread. `Kestrel.close()` seals admission, cancels and joins runs (bounded), closes clusters, closes the registry only if it owns it, and reports incomplete cleanup as `IllegalStateException` with suppressed causes; the facade stays closed. A shared registry is never closed by the facade. |
| Cancellation | `cancel()` is a request, cooperative by interrupt; a run that finishes cancellation is `Cancelled` unless it was already an infrastructure error; a terminal result is immutable; `await` timeout never cancels; cancelling the event stream never cancels the run. Remote `CancelRun` waits up to 15 s and returns the run as it stands. |
| Cleanup | Close order: binding session, then cluster session, then trace drain, then assertions (ADR-0012). `close()` waits up to `RunPolicy.cleanupBound` (15 s default) and throws if the run did not finish; a cleanup that fails is an `InfrastructureError`, never a pass. A run cannot close itself. |
| Concurrency | `Kestrel`, `RunHandle`, `ExternalRun` are thread-safe (the lane is serialised on one monitor). Remote: `max_concurrent_runs` bounds non-terminal runs (new key at the cap: retryable `RESOURCE_EXHAUSTED`, nothing queued), `max_runs_per_principal` is a lifetime cap, `max_streams_per_run` bounds streams. Java has no host cap; a facade-level `maxConcurrentRuns` is not added until a consumer needs it. |
| Idempotency and reconciliation | Remote creation is `(principal, key, request)`; a lost response is reconciled by replaying the key or `Operations.Get(run_creation_scope)`, never by a new key. `SignalRun` has no key and is idempotent by state with per-variant replay rules (11.1). Java has no keys: a run is a value, not a retried command. |
| Host restart | Runs, sessions and operation records do not survive; a client holding an old `host_instance_id` is refused `HOST_RESTARTED`; the host never infers that an earlier operation did or did not happen. |

---

## 11. Remote schema changes

### 11.1 `SignalRun`: a discriminated signal

Current `SignalWorkloadRequest` is a flat message with five optional fields (`barrier=4`, `report=5`, `checkpoint=6`, `intervention_receipt=7`, `actor_report=8`) whose meaning is decided by which combination is present, and **an empty request means "the workload has finished"**. Read in `HostRuns.signal`: checkpoint and barrier and final each have different field legality, enforced by hand. The replacement:

```proto
// New RPC name on purpose: an old host answers UNIMPLEMENTED; it can never read a new request as an empty final signal.
rpc SignalRun(SignalRunRequest) returns (SignalRunResponse);

message SignalRunRequest {
  string run_id = 1;
  repeated string required_features = 2;     // must include scenario.signals.v1
  string host_instance_id = 3;
  oneof signal {                             // exactly one; none set is INVALID_ARGUMENT, never "finished"
    BarrierSignal       barrier            = 10;
    CheckpointArrival   checkpoint_arrival = 11;
    LegacyCompletion    legacy_completion  = 12;
    ActorCompletion     actor_completion   = 13;
    BareCompletion      bare_completion    = 14;
  }
}
message BarrierSignal     { string name = 1; }
message CheckpointArrival {
  string name = 1;
  InterventionReceipt receipt = 2;           // present exactly when the binding bound an EXTERNAL intervention at this checkpoint
  uint32 await_resume_millis = 3;            // 0 = return at once; otherwise wait up to this (<= Limits.max_await_millis) for resume, state-based
}
message LegacyCompletion  { WorkloadReport report = 1; }   // records and/or readbacks; at least one present
message ActorCompletion   { ActorCompletionReport report = 1; }
message BareCompletion    {}
message SignalRunResponse { Run run = 1; SignalDisposition disposition = 2; }
enum SignalDisposition { SIGNAL_DISPOSITION_UNSPECIFIED = 0; ADMITTED = 1; REPLAYED = 2; }   // REPLAYED: exact replay, state unchanged
```

Reserved: nothing is reserved on `SignalRunRequest` (new message). `SignalWorkload`, `SignalWorkloadRequest` and its tags 4-8 are removed; the old RPC name is reserved by never reusing it. The `WorkloadReport.readbacks` field and the report messages are unchanged.

Every existing signal is covered:

| Existing signal (Java `ExternalRun`) | Variant | Presence and invalid-combination rules | Replay rule |
|---|---|---|---|
| `signalBarrier(name)` | `barrier` | `name` nonempty, declared by the definition (`externalBarriers`); allowed before the workload is active; refused after terminal or cancel admission | repeat of a given barrier: `REPLAYED`, no change |
| `arrive(checkpoint)` | `checkpoint_arrival` without `receipt` | `name` is the next selected checkpoint and the workload is active; refused if the binding bound an intervention at it (receipt required) | repeat of an admitted arrival: `REPLAYED` |
| `arrive(checkpoint, receipt)` (intervention receipt) | `checkpoint_arrival` with `receipt` | receipt must equal the binding's explicit choice for that checkpoint; refused if none bound; carried **only** with arrival (a receipt without arrival has no meaning) | exact replay `REPLAYED`; changed receipt `ALREADY_EXISTS` |
| `complete(Legacy)` | `legacy_completion` | definition has no typed plan; some assertion reads the workload report (`readsReport`); the report holds at least one record or readback (mirrors `ExternalRun.Legacy`); after every checkpoint has resumed | identical report `REPLAYED`; different `ALREADY_EXISTS` |
| `complete(Actors)` | `actor_completion` | definition has a typed plan and a bound actor binding; validated by `ActorReportContract.validateJava` against the plan; actions keyed by `ActionRef` | identical `REPLAYED`; different `ALREADY_EXISTS` |
| `complete(Bare)` | `bare_completion` | allowed for a definition without typed plan; accepted as a claim even when the definition requires a report: the run then ends `Invalid` at judgment (the runner contract), it is not refused at signal time | repeat `REPLAYED` |

Common rules (all variants): a managed run, or a run with no external workload, is `INVALID_ARGUMENT` and changes nothing; a terminal run is returned unchanged (`REPLAYED`); signals are refused once cancellation is admitted; a client that did not list `scenario.signals.v1` is refused `UNSUPPORTED`.

### 11.2 `PreflightRun`

```proto
rpc PreflightRun(PreflightRunRequest) returns (PreflightRunResponse);   // read-only; feature scenario.preflight.v1
message PreflightRunRequest {
  ScenarioDefinition definition = 1;
  ExecutionTarget target = 2;                 // optional: absent = definition/binding/executor checks only
  oneof binding { google.protobuf.Empty none = 3; ManagedExecutorReference managed_executor = 4; ActorBinding external = 5; BindingDeclaration remote_binding = 8; }   // 8: Gate 2, host-driven remote binding (11.5)
  repeated string required_features = 6;
  string host_instance_id = 7;
}
message PreflightRunResponse {
  PreflightStatus status = 1;                 // ESTABLISHED | REFUSED | UNDETERMINABLE; unspecified/unknown is never established
  repeated PreflightCheck checks = 2;         // one per part: DEFINITION, BINDING, EXECUTOR, TARGET
  ValidateScenarioResponse inspection = 3;    // capability ids, per-variant sets, digest, required_feature_ids
  Unsupported refusal = 4;                    // set when the start outcome would be Unsupported(PREFLIGHT)
  RunOutcomeKind refusal_kind = 5;            // INVALID or UNSUPPORTED when REFUSED
}
```

Absence of `target` means no capability question is asked (the Java `Depth.STRUCTURAL`). An invalid definition is still `INVALID_ARGUMENT` as `ValidateScenario` answers it; an unknown executor is `NOT_FOUND` (as today); a well-formed unsupported plan is a normal response with `status = REFUSED`.

### 11.3 Other schema edits (additive unless stated)

| Change | Detail |
|---|---|
| `RunEvent` | new bodies `endpoints_published = 7`, `completion_accepted = 8`, `intervention_recorded = 9`; existing 2-6 unchanged. Tier-1 unknown-body rule makes this safe for old readers. |
| `ScenarioDefinition` | `external_workload = 9` and `actor_workload = 17` replaced by `WorkloadContract workload = 19` (algebra document); tags 9 and 17 reserved; legacy-shaped contracts hash exactly as before. Feature `scenario.workload-contract.v1`. |
| `ActorAction` / receipts | `string id = 200` and `ActionRef` (section 5.4). Feature `scenario.action-ids.v1`. |
| `ScenarioExtension` (in `ComposeScenarioRequest`) | adds `repeated ActionInsertion` and a `derive` request variant (section 5.5). Feature stays `scenario.additive-composition.v1`; derived definitions add `scenario.derivation.v1`. |
| `ExecutionProvenance` | `implementation_version` actually populated; adds `optional string binding_digest`. |
| `DefinitionProvenance` | adds `optional string derived_from_digest`. |
| Catalogue | `ListScenarios` (tag/rpc) and `DescribeScenario` removed; `CatalogueScenario` retained as the `InstantiateScenario` result. |
| Reserved names | removed fields/RPCs are `reserved` by number and name; nothing is reused. |

### 11.4 Streaming vs polling, terminal result and evidence retrieval

Streaming is the primary observation path (`StreamRunEvents`: gap-free sequence, bounded replay window with typed `OBSERVATION_LOST`, terminal event last and immutable, a cursor at the terminal event completes immediately, a stream that ends any other way is not a result). Polling is the authoritative fallback (`GetRun`). Terminal result: `Run.outcome` (immutable). Evidence: `ExportRunReport` (deterministic summary; unavailable until terminal: `BUSY`) and `ReadRunEvidence` (opt-in, paged, frozen). A client never infers success from stream end, from `workload_signalled`, or from lost events.

### 11.5 Host-driven remote binding (Gate 2, amends O5)

Feature `scenario.binding-session.v1` (also requires `scenario.action-ids.v1` and `scenario.preflight.v1`). Two new RPC names, so an old host answers `UNIMPLEMENTED`:

```proto
rpc CreateBoundRun(CreateBoundRunRequest) returns (CreateRunResponse);                 // idempotency key shared with CreateRun and CreateManagedRun
rpc OpenBindingSession(stream BindingClientMessage) returns (stream BindingHostMessage);

message InterventionChoice {                     // the actual choice per declared checkpoint (mirrors ActorBinding.Intervention)
  string checkpoint = 1;
  ActorBinding.Intervention choice = 2;          // DIRECT_CONTROL, or EXTERNAL + stable action id
}
message BindingDeclaration {
  repeated string operations = 1;                // ActorAction kinds the consumer can perform (closed vocabulary, validated)
  repeated InterventionChoice interventions = 2; // not a boolean: one choice per checkpoint the definition declares; a mismatch with the definition is INVALID
  repeated string barriers = 3;  repeated string external_runtime_profiles = 4;
  ClientProfile client_profile = 5;
  string implementation_name = 6;  string implementation_version = 7;   // self-reported, recorded as such
}
message CreateBoundRunRequest {                   // binding carries the actual intervention choices (BindingDeclaration.interventions)
  ScenarioDefinition definition = 1;  ExecutionTarget target = 2;  BindingDeclaration binding = 3;
  string idempotency_key = 4;  repeated string required_features = 5;  string host_instance_id = 6;
}

message BindingClientMessage {
  uint64 epoch = 1;                              // 0 only on Attach
  oneof body {
    Attach attach = 10;   Opened opened = 11;   Receipt receipt = 12;   Failure failure = 13;
    InterventionReceipt intervention_receipt = 14;   BarrierReached barrier = 15;
    Pong pong = 16;   Resume resume = 17;   Closed closed = 18;   Detach detach = 19;   DeliveryAck delivery_ack = 20;
  }
}
message BindingHostMessage {
  uint64 epoch = 1;
  oneof body {
    Attached attached = 10;   Open open = 11;   Invoke invoke = 12;   Intervene intervene = 13;
    Ping ping = 14;   Cancel cancel = 15;   Finish finish = 16;   Fence fence = 17;
  }
}
message Attach  { string run_id = 1; string host_instance_id = 2; repeated string required_features = 3; string declaration_digest = 4; string consumer_instance_id = 5; }   // consumer_instance_id: the process holding the journal (D3)
message Attached{ Run run = 1; uint32 heartbeat_interval_millis = 2; uint32 reattach_bound_millis = 3; }
message Open    { BootstrapEndpoints endpoints = 1; string client_id_prefix = 2; uint32 open_bound_millis = 3; string open_id = 4; uint32 delivery = 5; }
message Invoke  { string invocation_id = 1; ActionRef action = 2; ActorAction request = 3; uint32 deadline_millis = 4; uint32 delivery = 5; }   // request: operation INPUTS only (C3, 8.6); expected* fields are cleared before S21 and do not exist after it
message DeliveryAck { string subject_id = 1; uint32 delivery = 2; }                                              // invocation id, intervention id or open id; distinct from Receipt, never evidence (8.8.1)
message Receipt { string invocation_id = 1; oneof body { Done done = 2; ActorObservation observation = 3; } }   // observation: the action's existing typed receipt family
message Failure { string invocation_id = 1; FailureKind kind = 2; string detail = 3; }                         // UNSUPPORTED | UNKNOWN_OUTCOME | INTERNAL; never an observed Kafka error
message Resume  { string subject_id = 1; ResumeState state = 2; Receipt receipt = 3; }                           // NOT_SEEN | RECEIVED_NOT_STARTED | STARTED | COMPLETED | UNKNOWN | OPEN_DONE (D2)
message Intervene{ string checkpoint = 1; ActorBinding.Intervention choice = 2; string run_id = 3; uint32 bound_millis = 4; string intervention_id = 5; uint32 delivery = 6; }
```

Rules: exactly one `body` is set (none is `INVALID_ARGUMENT`); the first client message must be `Attach`; an unknown body or enum value is never success; `Invoke.request` is the closed typed `ActorAction`, never a map or a script; every message is bounded by `Limits`. `RunEvent` gains `binding_attached = 10`, `binding_lost = 11`, `binding_reattached = 12`, `invocation_sent = 13`, `receipt_admitted = 14`, `delivery_acked = 15`, `receipt_late = 16`, `invocation_unknown = 17` (the tier-1 unknown-body rule keeps old readers safe). `ExecutionProvenance` adds `binding_kind`, `binding_digest` and the self-reported name and version.

---

## 12. Java and remote divergences

| Capability | Java | Remote | Class | Reason |
|---|---|---|---|---|
| Native (`Workload<R>` / `NativeAssertion`) execution | yes | no | intentional | Callbacks are never serialized; remote has closed schema and standard oracles. |
| Operations binding invoked by KESTREL | yes (in-process `OperationBinding`) | yes, through `OpenBindingSession` (same engine, same admission) | implemented (S7b) | Gate 2 rejected the earlier deferral (O5). Same canonical engine; the remote form is a host-side adapter (8.9). The external lane stays as the advanced escape hatch. A definition with no typed plan (an untyped external workload) has no remote binding and is run on the external lane. |
| Binding transport faults (session loss, redelivery, fencing) | n/a (in process) | yes (8.8) | intentional | A stream can drop; a JVM call cannot. Equivalence is asserted on evidence and verdicts, not on transport events. |
| `Invoke` inputs vs embedded expectations | the request holds none; the engine judges the actual receipt against the definition's assertion | same | incomplete until the S21 inputs-only interfaces are complete (see its record) | C3: after S21 no action embeds an expectation, so the request is the invocation and no projection exists. |
| Synchronous `run(request, bound)` | yes | no | intentional | Remote runs are resources with a stream. |
| `Preflight.Depth.STRUCTURAL` vs `TARGET` | both | target depth when a target is sent | intentional | Host owns the registry. |
| `RunPolicy.cleanupBound` | settable | host constant | intentional | Remote cleanup is host policy. |
| Typed `Arguments` | typed builder | `map<string,string>` canonical text | intentional | Wire parameters are textual by contract. |
| Run events as `RunEvent` values | yes (after S2) | yes | incomplete until S2 | Java has no event cursor on a run today. |
| `endpoints_published` event | `awaitEndpoints` (blocks on the lane) | none until S2 | incomplete | Section 7.3. |
| Tracked faults | `faultLifecycle()` optional; `faults()` raw | tracked only | incomplete (Java) | Fixed by D7. |
| Definition digest | always empty | required, always set | incomplete (Java) | Fixed by D10 / O3. |
| Backend implementation version | empty | never set | incomplete (both) | Needs `ClusterBackend.implementationVersion()`. |
| Catalogue: `list/get/bind` | present | `ListScenarios`/`DescribeScenario` present | redundant (both) | Removed together. |
| Action identity | ordinals | ordinals | incomplete (both) | D6. |
| Result-bearing mutations | `executeWithResult` | `ExecuteMutationWithResult` | unsupported beyond five kfake kinds | Real-backend results tracked in #57; capability-honest. |
| `FaultApplied.errorOrigin = BROKER` | representable | representable | unsupported | No backend reports it; nothing is advertised. |
| Managed execution of plans beyond the adapter's | refused `Unsupported(PREFLIGHT)` | same | unsupported (both, same) | 5 of 162 plans per the accepted SDK status; not a divergence. |
| Distribution | Maven artifacts + pinned archive | host from the pinned archive | incomplete (both) | Runnable host and Go bindings module (13.3). |

---

## 13. Compatibility, migration and distribution

### 13.1 Policy

Pre-1.0 (`0.1.0-alpha.*`): reviewed breaking changes are allowed, listed in the release notes, and carry no compatibility shims by default. The two documented exceptions are representational, not shims: legacy `#<n>` action ids (they preserve digests and semantics of immutable catalogue revisions) and the legacy-shaped definition hash. Java source/binary compatibility, protocol schema evolution and Kafka protocol compatibility remain separate (API_DESIGN.md): a protocol minor bump plus new feature ids for every wire change; field numbers are never reused; unknown enum/oneof values are never success. After 1.0 a sealed-hierarchy addition at the consumer level is breaking (ADR-0008 B).

### 13.2 What breaks (Java and remote) and the release-note text

| Break | Replacement |
|---|---|
| Java: `ScenarioAccess` start/validate overloads, `RunOptions`, `startActors`/`runActors`/`startManaged`, `Kestrel.catalogue().list/get/bind` | `ExecutionRequest`, `preflight`, `start`/`startExternal`/`run`, `descriptors/describe/instantiate` + `Arguments` |
| Java: `ScenarioBuilder` import path; `ClusterHandle.faults()` return type; `ActorExecutor` package; `KestrelBootstrap` package | `api.authoring.ScenarioBuilder`; `faults()` tracked, `spi().rawFaults()`; `api.spi`; `api.spi.KestrelBootstrap` |
| Java: action ordinals in constructors and `ActorReportContract.Completion` | `ActionId`/`ActionRef`, `PlanBuilder`, completion by ids |
| Java JUnit: `@Kestrel`, `Scenarios.run(Scenario[, WorkloadDriver])` | `@KestrelTest`, facade injection, `Scenarios.require/run(request)` |
| Remote: `SignalWorkload`, `ValidateManagedRun`, `ListScenarios`, `DescribeScenario` | `SignalRun`, `PreflightRun`, descriptors + `InstantiateScenario` |
| Remote (additive, not a break): host-driven binding | `CreateBoundRun`, `OpenBindingSession` (`scenario.binding-session.v1`); the external lane is unchanged |
| Remote: ordinal reference fields, `external_workload`/`actor_workload` fields | `ActionRef`, `WorkloadContract` (tags reserved) |

Release-note text (to be placed in the release PR, not here): "KESTREL 0.1.0-alpha.N reshapes the consumer API. Execution is now one value, `ExecutionRequest`, with a structured `Preflight`; the per-mode start methods, `RunOptions`, and the duplicated catalogue accessors are removed. The remote API replaces `SignalWorkload` with `SignalRun` (typed signal variants; an empty signal no longer means 'finished'), `ValidateManagedRun` with `PreflightRun`, and removes `ListScenarios`/`DescribeScenario`. Portable definitions identify actions by stable symbolic ids; existing catalogue revisions keep their digests. `@Kestrel` (JUnit) is renamed `@KestrelTest`. Hosts and clients negotiate the new features `scenario.preflight.v1`, `scenario.signals.v1`, `scenario.run-sync.v1`, `scenario.action-ids.v1`, `scenario.workload-contract.v1`, `scenario.binding-session.v1`; an older host refuses them explicitly. Migration table and before/after examples: docs/guide/using/consumer-workflows.md."

### 13.3 Distribution and installation (O4)

Today a pinned consumer gets the four Maven artifacts plus per-platform sidecars from the checksummed pin archive (`:kestrel-dist:pinnedArchive`, `kestrel-pin.sh`); the host is not an artifact (a non-Gradle consumer assembles its classpath by hand, #445.4), the optional Kafka actor executor is not an approved artifact (so the packaged consumer test states "the packaged distribution has no managed workload executor"), and the Go bindings are generated or vendored per consumer (#445.5).

Proposal (all inside the existing pinned-archive route; publication stays a separate authorised step per ADR-0008 F, and nothing here publishes or tags):

1. **Runnable host distribution**: `kestrel-host-<version>.zip` containing `lib/*.jar`, a `bin/kestrel-host` launcher (`HostMain`), a manifest entry in the pin archive and a check in `:kestrel-dist:verifyDistribution` that the launcher starts, prints `kestrel-host-ready`, and exits cleanly on stdin close. Flags unchanged (`--managed-executor`, `--no-scenarios`, limits).
2. **Optional executor artifact** `kestrel-kafka-actors` (the existing `kestrel-adapters/kafka-actors` module; the name is the approved one and is the name used by ADR-0008, `docs/RELEASING.md` and `THIRD_PARTY.md`), added to the pin archive and the host distribution as an opt-in `--managed-executor` class, with Kafka client dependencies still absent from domain, application and base SDK. The owner approved this at Gate 2 (O4); the "not a newly approved published artifact" wording of ADR-0022 is withdrawn by the amendment text in 16.3. Publication stays separate and unauthorised here.
3. **Go bindings module**: a generated, versioned module (`remotev1`, tracked by `generateRemoteBindings`) published from the release, with `protocol_minor` recorded in its docs; the repository's own acceptance consumer imports it exactly as an outside consumer would.
4. **Generated managed-qualification inventory** (13.4) runs against the distributed provider and is part of the acceptance.
5. **Acceptance on the pin**: `:kestrel-dist:acceptPinnedConsumption` runs the Java and Go workflow suites (section 14) against only these artifacts, in a clean consumer without Go toolchain for the Java side and without KESTREL source on either side.

### 13.4 Generated managed-qualification inventory (mandatory, scheduled as S15)

The set of recipes the distributed `kestrel-kafka-actors` provider can run is **never listed by hand** (AGENTS.md: no redundant support matrices). Instead a **generated test factory** enumerates **every registered catalogue revision** from the registry at build time and, for each, produces a test that asks the distributed provider (the artifact on the pin, not the source tree) three separate questions and reports each as its own status:

| Status | Meaning | Established by |
|---|---|---|
| **preflight-admitted** | the provider's pure admission accepts the revision's plan (`unsupported(...)` is empty) | `PreflightRun`/`preflight` against the distributed provider |
| **source-verified** | the executor code path for every operation of the plan has a contract test over a recorded or fake client, so the operation is implemented, not merely admitted | the adapter's contract tests, mapped to the plan's actions by the factory |
| **artifact-qualified** | the revision actually ran through the distributed provider against a backend and ended with a recorded outcome judged on independent evidence | a real run through the pin, outcome and backend recorded per run |

The three are never collapsed: admission is not source verification, and source verification is not qualification. A revision registered later gets its tests automatically; a revision whose admission changes, or an admitted revision that cannot be run, fails the build by name. Version-specific conformance claims are derived from these runs only. Nothing in the repository lists the results; a report is produced from the run.

---

## 14. Consumer workflow acceptance suite and ergonomics

### 14.1 The suite (Java and remote)

Java tests live in `kestrel-consumer-acceptance/src/test/java/example/consumer/workflows/` (pinned artifacts only). Remote tests live in `kestrel-tests/remote-go/workflows/` and use only the generated bindings. Each row is Given/When/Then; "positive and deliberately negative" is mandatory for every workflow that judges something.

| # | Workflow | Java test (class.method) | Remote (Go) test | Given / When / Then |
|---|---|---|---|---|
| W1 | Reuse | `ReuseWorkflowTest.aCatalogueScenarioRunsManagedAndIsJudgedOnIndependentEvidence` | `workflow_reuse_test.go: TestWorkflowReuse_ManagedRunPasses` | An exact revision with a typed plan and an installed provider / bind, preflight, start / `Passed`, judged evidence present, provenance carries digest, revision, backend version and provider. Negative: `consumer.concurrent-produce-poll` is `Unsupported(PREFLIGHT)` with no provisioning. |
| W2 | Bind my implementation (typed plan, Java) | `BindOwnImplementationWorkflowTest.aConsumerBindingIsInvokedByKestrelAndADefectiveOneFails` | n/a (see W2r) | A consumer client / KESTREL invokes it in process / correct client `Passed`, a client that never retries `Failed` on KESTREL's witnesses. |
| W2r | Bind my implementation (remote, host-driven) | `RemoteBindingEquivalenceTest.aJavaLocalAndAGoRemoteBindingAreJudgedIdentically` | `workflow_bind_test.go: TestWorkflowBind_HostDrivenSession`, `...ReconnectDoesNotRepeatTheEffect`, `...UnsupportedRegistrationIsRefusedBeforeProvisioning`, `...CancelAndDeadlineEndTheRun`, `...OldHostRefusesCreateBoundRun` | Reference Go consumer (generated bindings only) registering a subset of operations / `PreflightRun`, `CreateBoundRun`, serve `OpenBindingSession` / a correct implementation `Passed`; a defective one `Failed` on KESTREL's witnesses; a dropped stream resumes with the same invocation id and no second effect; an unknown outcome ends `InfrastructureError`; an unsupported registration is `Unsupported(PREFLIGHT)` with nothing provisioned; the consumer holds no recipe constants, checkpoint loop or final signal; the Java local binding yields the same digest, receipts and verdicts. |
| W2x | External lane (advanced escape hatch) | `ExternalLaneWorkflowTest` (existing external-run suite, re-keyed) | `workflow_bind_test.go: TestWorkflowBind_ExternalLaneWithTypedSignals` | The consumer owns the lane / typed signals and `SignalRun` / same verdicts as before; documented as the advanced path. |
| W2b | Bind (a recipe that was a list of phases) | `BindOwnImplementationWorkflowTest.theLostAcknowledgementRecipeIsBoundLikeEveryOtherExperimentAndADefectivePublisherFailsIt` | `equivalence_test.go: TestEquivalence_TheGoRemoteBindingIsJudgedLikeTheJavaLocalBinding` (`lost-acknowledgement-retry`, `lost-acknowledgement-retry-defective`) | `produce.after-apply-response-loss-retry` r9 / `OperationBinding` / `Passed`; the defective publisher `Failed` on the retry identity, in both bindings, with the same digest, assertions and receipts. |
| W3 | Author | `AuthorWorkflowTest.aNewExperimentIsAuthoredValidatedAndRun` | `workflow_author_test.go: TestWorkflowAuthor_DefinitionRoundTripsAndRuns` | Builder-authored definition with fault factory and symbolic action ids / inspect, preflight, run / `Passed`; a stopped-short implementation `Failed`; the same definition decoded remotely has the same digest. |
| W4 | Intervene | `InterveneWorkflowTest.aProductInterventionRunsOnceAtADeclaredCheckpoint`, `...aFailedInterventionNeverResumesOrPasses` | `workflow_intervene_test.go: TestWorkflowIntervene_ReceiptRidesTheArrival` | Plan with an intervention checkpoint, reference product binding / run / invoked exactly once with a stable run identity, receipt equals the bound choice, effect asserted independently; failure ends `InfrastructureError`, no resume. |
| W5 | Compose | `ComposeWorkflowTest.anExtensionAddsObligationsWithoutWeakeningTheBase`, `...anInsertionAtADeclaredSlotKeepsEveryReferenceValid`, `...aReadInsertionWithoutASlotIsRefusedEvenThoughItIsReadOnly`, `...aNonNeutralOrEffectfulChangeIsADerivedDefinitionWithLineage`, `...aFrozenLegacyCompositeRoundTripsInIdForm` | `workflow_compose_test.go: TestWorkflowCompose_*` | Base + extension / compose, run / both verdicts judged; added failure and preserved base failure are failures; an insertion not covered by a declared slot is refused as an extension (even when `READ_ONLY`) and accepted as a derivation with `derived_from_digest`; a legacy base with an inserted named action encodes in id form with a stable digest. |
| W6 | Async | `AsyncRunWorkflowTest.endpointsAndCheckpointsAreAwaitedWithoutPolling` | `workflow_async_test.go: TestWorkflowAsync_EndpointsEventThenArriveAndResume` | External run / `awaitEndpoints`, `arriveAndAwaitResume` / no poll loop, terminal-first returns the result. |
| W7 | Cancel | `CancelWorkflowTest.cancelNeverRewritesATerminalResultAndCleansUp` | `workflow_cancel_test.go: TestWorkflowCancel_*` | Running run, cancel racing terminal / `Cancelled` or the recorded terminal, cleanup complete, no residual sidecar. |
| W8 | Preflight refusal | `PreflightWorkflowTest.refusalsAreStructuredAndNothingIsProvisioned` | `workflow_preflight_test.go: TestWorkflowPreflight_*` | Invalid definition, unsupported capability, unknown executor, incompatible combination / `preflight` / per-part diagnostics, `Invalid` or `Unsupported(PREFLIGHT)`, backend never launched at structural depth. |
| W9 | Missing observations | `MissingObservationsWorkflowTest.aBareCompletionOfAReadbackRecipeIsInvalidAndADifferingReadbackFails` | `workflow_missing_observations_test.go: TestWorkflowMissing_*` | Readback recipe / bare completion, wrong readback / `Invalid`, `Failed`; correct readback `Passed` (preserves #455 contract). |
| W10 | Imperative control | `ImperativeClusterWorkflowTest.aTrackedFaultIsArmedAwaitedAndCleanedUp` | `workflow_imperative_test.go: TestWorkflowImperative_*` | `Kestrel.clusters().open`, `cluster.faults().arm`, await, `disarmAll(scope)` clean / residual reported, finish evidence. |
| W11 | Remote reconciliation | n/a | `workflow_reconcile_test.go: TestWorkflowReconcile_LostResponsesReplayEveryMutation` | Replay `CreateRun`/`CreateManagedRun`/`SignalRun` after a dropped response / same operation or `REPLAYED`, same run id, no second run; wrong-lane replay conflicts. |
| W12 | JUnit | `JUnitWorkflowTest` (`@KestrelTest`) | n/a | Test method with `Kestrel` + `Scenarios` / only `Passed` passes; each non-pass maps per ADR-0008; skip only under explicit policy. |
| W13 | Pinned distributions | extension of `PinnedConsumptionTest` runs W1-W12 and the generated managed-qualification inventory (13.4) | `acceptPinnedConsumption` Go step (includes W2r) | Clean consumer on the pin archive, runnable host + executor + Go bindings / all rows above / pass with no KESTREL source; the inventory reports preflight-admitted, source-verified and artifact-qualified separately for every registered revision. |

Lane-safety conformance (3.6) and parity (Java digest equals remote digest for every catalogue entry) are contract rows in `HostContractTest`, not workflows.

### 14.2 Baseline measured on commit `8c83b0ea` and targets

Counting rule: non-blank, non-comment lines of consumer-owned orchestration (not the system under test's own client code, not assertions on KESTREL's behaviour). "Distinct abstractions" = distinct KESTREL public types a consumer names in the workflow. "Lifecycle duties" = things the consumer must remember to open, wait for, or close. "Generic assertions outside KESTREL" = Kafka-level checks the consumer writes itself. "Recipe-specific knowledge" = constants the consumer must know about the recipe's internals.

| Workflow (baseline source) | Orchestration lines | Distinct abstractions | Lifecycle duties | Generic assertions outside KESTREL | Recipe-specific knowledge |
|---|---|---|---|---|---|
| W2b Bind, legacy phases (`PackagedCatalogueTest.aCatalogueExperimentRunsWithAWorkloadTheTestDrives`, lines 86-132) | **42** (35 test body + 7 `arriveAndAwaitResume`) plus 39 lines of producer/readback helpers | 11 imports from 6 packages (`Kestrel`, `ExecutionTarget`, `RunOptions`, `Catalogue.Reference/Entry`, `ExternalWorkloadBinding`, `ExternalRun`, `ExternalRun.State`, `ExternalRun.Legacy`, `ReadbackReport` + 2 nested, `ReadIsolation`, `ScenarioOutcome`) | 5: close `Kestrel`, close `ExternalRun`, wait for endpoints in a loop, arrive and wait for resume per checkpoint (x3), complete with an exact report | 0 (outcome is decoded by the test) | 4 constants: checkpoint names `ready/baseline/retried`, readback positions 2 and 3, record values, revision `8` |
| W2 Bind, typed plan (`ConsumerWorkflowsTest.driveLostResponse` + `awaitState` + `pause`, lines 129-181) | **35** (19 drive + 11 awaitState + 5 pause) | 34 imports from 10 packages in the file; the workflow itself names `Kestrel`, `ExternalRun`, `ExternalWorkloadBinding`, `ActorBinding`, `ActorBinding.Intervention`, `ActorReportContract.Completion`, `ClientProfile`, `RunHandle.Result` | 6: as above plus handling a run that ends before the awaited control state | 1 (`readBack(...).containsExactly("before","retried")`) | 5: checkpoint names, the completed-ordinal list `1..7`, actor id `writer`, intervention action id, record values |
| W3 Author portable (`ConsumerWorkflowsTest.ledgerExperiment` + `authorAndExecuteANewExperiment`) | 23 (definition) + 24 (run) | many (types from `domain.scenario`, `assertion`, `state`, `cluster`, `capability`, `compatibility`) | 4 | 0 | n/a (own experiment) |
| W3' Author native + JUnit (`PackagedLostAcknowledgementTest`) | **37** (scenario) + 31 (tests) + 25 (workload) + **35** (two hand-written `ApplicationAssertion`s) | **35 KESTREL imports from 11 packages** (51 imports in all; #445.3 says "about fifty") | 2 (JUnit owns the rest) | 2 (the two `ApplicationAssertion`s, each with an unchecked `(Outcome) workload` cast, #445.1) | fault phase and occurrence spelled out as a three-part selector |
| W1 Reuse, Java managed (`ManagedReuseWorkflowTest.reuseACatalogueScenarioThroughTheManagedProvider`) | ~12 (describe, executors, instantiate, validate, start, await, assert) + 8 lines of provenance assertions | 9 (`Kestrel`, `RunOptions`, `ExecutionTarget`, `Catalogue.*`, `ActorExecutorProvider.*`, `RunHandle`, `ScenarioOutcome`) | 2 | 0 | 1 (provider reference) |
| W1 Reuse, Go managed (`managed_test.go TestManaged_a...`, lines 50-102) | **50** | generated messages: 8 request/response types | 4: feature negotiation, replay check, terminal wait helper, signal-refusal check | 0 | 1 (recipe id) |
| Go external quickstart (`quickstart_test.go`, lines 143-247) | **44** control (5 channel+auth, 15 create, 17 await closure, 3 wait ready, 3 signal, 1 terminal) + 12 definition load + **25** verdict check | 6 generated messages | 5: poll loop, final signal, terminal wait, definition file, auth header | **25 lines**: hand-written assertion-name matching against the three assertion names | 3 assertion names |
| W10 Imperative (`PackagedClusterTest`, `open()` lines 101-105) | 5 to open (`BackendRegistry.discover`, `KestrelBootstrap.openCluster`, `OpenCluster.open`, `ClusterOpening.opened`) | 4 across `bootstrap` and `application.port` | registry close, handle close | n/a | n/a |

Targets after the redesign (stated before building, to be measured in the same way by the suite in 14.1):

| Workflow | Orchestration lines | Distinct abstractions | Lifecycle duties | Generic assertions outside KESTREL | Recipe-specific knowledge |
|---|---|---|---|---|---|
| W2b Bind, legacy phases | <= 8 (build request, `startExternal`, `run.drive(phaseExecutor)`, `await`, assert) | <= 7 | 2 (close facade, close run) | 0 | 0 (positions and checkpoint names come from `readbackObligations()` and `checkpoints()`) |
| W2 Bind, typed plan (operations binding) | <= 10, all inside the `OperationBinding` the consumer owns; no lane code | <= 8 | 2 | 0 | 0 recipe constants (action ids come from the plan) |
| W3' Author native + JUnit | <= 25 for the scenario via factories and `Selectors`/`Faults`; 0 `ApplicationAssertion` classes for these two checks | <= 25 KESTREL imports, <= 6 packages | 1 | 0 (typed `NativeAssertion<R>` or independent evidence) | 0 |
| W1 Reuse, Java | <= 6 | <= 6 | 2 | 0 | 1 |
| W1 Reuse, Go | <= 25 (create, await terminal over the stream, read verdict) | <= 6 messages | 2 | 0 (the verdict helper is the client's single `outcome.kind == PASSED && all assertions passed` check) | 1 |
| Go external (advanced escape hatch) | <= 25 control lines (stream endpoints, `arrive` with `await_resume_millis`, completion) | <= 6 | 3 | 0 | 0 |
| Go remote binding (W2r, replaces the external quickstart as the ordinary path) | session loop <= 30 lines in the reference (ergonomic target only, never at the expense of reconnect, cancellation or cleanup correctness, C7); 0 checkpoint, lane or final-signal lines; handlers are the consumer's own client code | <= 8 generated messages (`CreateBoundRunRequest`, `BindingDeclaration`, the session messages, `Run`) | 2 (create the bound run, serve the session) | 0 (the verdict is read from `Run.outcome`) | 0 recipe constants |
| W10 Imperative | 2 (`kestrel.clusters().open(request)`, close) | 2 | 2 | n/a | n/a |

### 14.3 Measured after S7 (Java operation binding)

Measured with the counting rule of 14.2 on the executable workflows of S7 (`kestrel-consumer-acceptance`, pinned artifacts only; the same bindings
also run in `kestrel-tests/kfake-backend`). This records what the tests show, including where a target is not met. Remote rows (W2r) are S7b and
are not measured here; nothing below is a claim about the remote surface.

| Workflow | Orchestration lines in the test | Distinct KESTREL types the test names | Lifecycle duties | Kafka assertions outside KESTREL | Recipe-specific knowledge |
|---|---|---|---|---|---|
| W2 Bind, typed plan (`BindOwnImplementationWorkflowTest.aConsumerBindingIsInvokedByKestrelAndADefectiveOneFails`, snippet `bind-implementation`) | **0 lane lines**; 4 lines to bind the catalogue entry, build the request, run and assert (baseline 35) | 5 (`Kestrel`, `Arguments`, `Catalogue.Reference`, `ExecutionRequest`, `ExecutionTarget`) (baseline 8) | 2: close `Kestrel`; `run` closes the run (baseline 6) | 0 (baseline 1) | **0 in the binding**; 1 in the test (which experiment to run). Checked by `OperationBindingWorkflowTest.theBindingSourceNamesNoCatalogueEntryCheckpointOrRecordValue` and by one binding serving four distinct experiments |
| W2b Bind, legacy phases (`...aPhaseExecutorDrivesAPhaseRecipeWithoutHardCodedPositions`, snippet `bind-phases`) | **3** to bind, run and assert (baseline 42, plus 39 lines of producer and readback helpers) | 4 (`Kestrel`, `Arguments`, `Catalogue.Reference`, `ExecutionRequest`) plus the consumer's `PhaseExecutor` (baseline 11) | 1 (baseline 5) | 0 | **0 in the executor** (no checkpoint name, record value or readback position); 1 in the test (the revision) (baseline 4) |
| W4 Intervene (`InterveneWorkflowTest.aProductInterventionRunsOnceAtADeclaredCheckpoint`, snippet `intervene`) | 5 to derive, bind the choice, start, await and assert; the intervention itself is inside the binding (7 lines) | 19 imports, 10 of which are the consumer's own derivation, witness and obligation (`Derivation`, `Step`, `StateRequest`, `StateQuery`, `ConsistencyGuarantee`, `StateInvariantOracle`, `StateInvariant`, `Comparison`, `TopicPartition`, `PortableScenario`) | 2 | 0 | 1 (the checkpoint the consumer's own derivation declares, `baseline`); 0 in the binding |

**Where a target is not met.** The W2 target said at most 10 lines of orchestration, all inside the binding. There are no lane lines at all, but the reference binding
is **98 lines**, because it declares eight operation kinds (publish, queue and await acknowledgements, a negative interval, metadata, read back, open, close) and one
intervention, 20 of them are the consumer's own readback client and 17 the typed acknowledgement receipts those experiments require; the `PhaseExecutor` is 33. These
are the consumer's operations and receipts, not experiment orchestration, and a binding that declares fewer operations is shorter and runs fewer experiments; but the
number is recorded rather than the target. This measurement predates S13, which gave `Produce` and `SeedRecord` their receipts (8.4, implementation notes S13): a binding now reports what each record was acknowledged as, a few lines more; the measurement is rerun for S22.

### 14.4 Measured after S7b (remote operation binding)

Measured with the counting rule of 14.2 on the executable workflows of S7b (`kestrel-tests/remote-go/workflows`, the generated bindings alone), including where a target is not met. The consumer is `kestrel-tests/remote-go/reference-binding`.

| Workflow | Orchestration lines in the test | Distinct generated messages the test names | Lifecycle duties | Kafka assertions outside KESTREL | Recipe-specific knowledge |
|---|---|---|---|---|---|
| W2r Bind, remote (`TestWorkflowBind_HostDrivenSession`, snippet `bind-remote`) | **6** (declare, select, preflight, create, serve, read the verdict), **0 lane, checkpoint, completion or assertion lines** (baseline: 44 control, 12 definition-load, 25 verdict) | 4 (`BindingDeclaration`, `PreflightRunRequest`, `CreateBoundRunRequest`, `Run`) plus the session messages the reference consumer sends (`BindingAttach`, `BindingResume`, `BindingReceipt`, `BindingDeliveryAck`, `BindingOpened`, `BindingFailure`, `BindingClosed`, `InterventionReceipt`) | 2 (create the bound run, serve the session) | 0 | **0 recipe constants**, checked by `TestReferenceBinding_NamesNoCatalogueEntryCheckpointOrRecordValue` over the source against the whole catalogue (with a negative control) and by one registration serving four distinct experiments |

**Where a target is not met.** The target said a session loop of at most 30 lines in the reference, as an ergonomic target that never permits omitting reconnect, cancellation or cleanup (C7). The reference consumer is 313 lines of session machinery (`binding.go`: the stream loop is 56 lines, `invoke` 41, `intervene` 29, plus the writer, the reconnect and release handling), 118 lines of journal (`journal.go`) and 342 lines of product (`orderpublisher.go`: its own client code, operations and receipts, eight operations and one intervention). The 460 lines of session and journal are the duties of 8.8.1 written out (journal before acknowledgement, acknowledgement before acting, never acting twice on a repeated delivery, pings answered while an operation runs, reattach at a higher epoch with `Resume` from the journal, cancel and finish releasing), the same for every experiment and every product; they are the candidate for a generated helper, not a place to cut. The number is recorded, not the target. The consumer-facing call is one line (`Serve`).

---

## 15. Ordered implementation plan (cohesive BDD slices)

Each slice is a vertical, test-first capability that migrates consumers/docs/examples in the same change and removes what it supersedes; none merges, tags or publishes without authorization. Dependencies are strict unless marked parallel. **The operation and evidence work (S13 to S21) is part of this programme and is not complete merely because the inventory and the admission rules of the algebra document were approved**: each of those slices has done-criteria that are executable.

| Slice | Delivers (acceptance = the named suite rows, written first) | Depends on | Migrates / removes |
|---|---|---|---|
| **S1 Execution request and preflight (Java)** | `ExecutionRequest`, drafts, `RunPolicy`, `Preflight`, `ScenarioAccess` reduced to the new set; W8 | none | Removes the 23 old start/validate/run overloads and `RunOptions`; migrates `ConsumerWorkflowsTest`, `ManagedReuseWorkflowTest`, `PackagedCatalogueTest`, JUnit and docs to the new calls |
| **S2 Provenance and codec** (parallel with S1) | Shared definition codec + digest module (O3; protobuf runtime allowed, domain and application stay protobuf-free, ArchUnit-checked); `RunProvenance` complete; `ClusterBackend.implementationVersion()`; parity test. **First deliverable, before any S5 code: the golden digest baseline of 5.4**, captured from the current encoder and committed on its own | none | Removes the empty-provenance gap; moves `Fingerprint.ofDefinition` and `RemoteCatalogue` encoding out of the host |
| **S3 Run synchronization** | `Run`, `RunEvent`, `RunCondition`, `awaitEndpoints`, `arriveAndAwaitResume`; remote events and `await_resume_millis`; W6, W7 | S1 | Removes consumer-owned wait loops (`awaitState`, `arriveAndAwaitResume` helpers) |
| **S4 Remote signals and preflight** | `SignalRun` and `PreflightRun`, lane-safety rows, reconciliation W11 | S1, S3 | Removes `SignalWorkload`, `ValidateManagedRun`; regenerates Go bindings; migrates `quickstart_test.go`, `consumer_workflow_test.go`, `managed_test.go` |
| **S5 Portable model revision** | `WorkloadContract` union, `ActionId`/`ActionRef`/`PlanBuilder`, typed refs, `Arguments`; the two wire forms of 5.4 (legacy-ordinal and id form, canonical encoding, mixed and non-canonical refusal); re-keyed receipts and completion. **Done when the digest test passes against the checked-in golden baseline from S2** (not against a second changed encoder) | S2 | Removes ordinal fields (Java and remote) and the `externalWorkload`/`actorWorkload` pair; catalogue code switches to `PlanBuilder.addLegacy` |
| **S6 Composition** | `ActionInsertion` with the footprint and insertion-slot rule of 5.5, `Effect`, freezing and the frozen composite, `Derivation` with lineage; W5 (including the negative control that a `READ_ONLY` insertion without a slot is refused) | S5 | Extends `ScenarioValidation.compose`, `ComposeScenario` |
| **S7 Operation bindings (Java)** | `OperationBinding`, `Capabilities`, intervention lifecycle, `PhaseExecutor`, reference product binding, #360/#361 closure criteria; W2, W2b, W4, W9 | S1, S5 | Removes `startActors`/`startManaged` paths (done by S1) and moves the managed executor onto the contract; closes the "managed refuses interventions" gap for consumer bindings |
| **S7b Remote operation binding** | `CreateBoundRun`, `OpenBindingSession`, `BindingDeclaration`, `RemoteOperationBinding` adapter, incremental `ActorReportContract.admit(action, receipt)`, session events, `PreflightRun.remote_binding`, `scenario.binding-session.v1`; the Go reference binding on generated bindings; **the complete session state machine, `DeliveryAck`, `Resume` rules D1 to D4, the intervention choices in `BindingDeclaration` and the race rules of 8.8.1**; input-only `Invoke` (C3); W2r, W2x, the Java/Go equivalence test, the old-host refusal row. **Done when** the generated disconnect matrix (every state x drop/reattach case, at-most-once effect asserted, the stub that acts then drops without ack as negative control) and every race row of 8.8.1 pass with an injected clock and lane, and a contract test proves no populated `expected*` field is sent | S3, S4, S5, S7 | Retires the "external lane only" guidance for binding an implementation (the lane stays as the advanced path); regenerates Go bindings |
| **S7c Legacy phase recipe migration** (C2) | Typed actor-plan successors for every legacy phase recipe, the retirement of the phase revisions and the removal of the `PhaseExecutor` bridge and the phase API (owner approval of 2026-12-11); done-criteria in 8.4 | S5, S7, S7b, S13 | Adds twelve immutable revisions, removes the sixteen golden lines of the retired revisions (own commit, recorded approval); rewrites W2b; structural migration implemented, consumer-bound qualification of the successors outstanding until S21 (the two offset commits are performable since the S21 tranche) |
| **S8 Fault lifecycle and factories** (parallel) | tracked `cluster.faults()`, `spi()`, connection-rule and hold handles, `Selectors`, `Faults`; W10 | none | Removes the raw-by-default `faults()` and `faultLifecycle()`; migrates `PackagedClusterTest`, examples |
| **S9 API levels and JUnit** | classification grammar, `@Spi`/`@Consumer`, boundary ArchUnit rule, `api.authoring`/`api.spi` moves, `@KestrelTest`, reshaped `Scenarios`; W12 | S1, S8 | Removes `WorkloadDriver` from consumer signatures; renames the annotation |
| **S10 Remote catalogue consolidation** | Remove `ListScenarios`/`DescribeScenario`; Java `list/get/bind` removed (if not already by S1) | S1 | Migrates docs |
| **S11 Distribution and acceptance** | Runnable host, `kestrel-kafka-actors` in the pin and host distribution, Go bindings module, pinned-consumption run of W1-W13, ergonomics measurement recorded | S3-S10, S7b, S7c | Rewrites `docs/guide/using/consumer-workflows.md` with measured before/after. This is the **interim** acceptance; the **final** acceptance of S11 is the S22 rerun against the completed API and algebra |
| **S12 ADR and documentation** (alongside every slice) | ADR-0022 amendment text (16.3), ADR-0017/0016/0008 touch points, `java-remote-mapping.md` | each slice | Updates implementation statuses with each slice, never ahead of it |

Operation and evidence slices (the algebra document, [section 10](operation-evidence-algebra.md#10-completion-scheduled-slices-and-done-criteria)). Receipts follow R3 (typed receipt before effect) and R2 (request, actual, expectation); every slice that changes an action's wire shape reserves tags and derives a feature id (R6) and ships a deliberate-negative control.

| Slice | Delivers | Done when (executable) | Depends on |
|---|---|---|---|
| **S13 Client-operation receipts** | Typed receipts for `Produce`, `SeedRecord`; `Metadata` inspected for verdict-bearing observations | `Produce` and `SeedRecord` report ack, offset or error and identity, and a plan that skips one is `Invalid`; the definition states what each send must have done (acknowledged or failed) and the engine judges the receipt against it (a violation is `Failed`), the managed executor and a consumer's binding reporting a failed send alike; every catalogue use of `Metadata` is audited: where a verdict reads its response (topic, partition, leader, broker set) it gains a metadata receipt family, otherwise it is recorded ordinal-only-by-design with the reason in the inventory test. `ActorReportContract.ordinalOnly` no longer contains these | S5 |
| **S14 Transaction lifecycle receipts** | Typed receipts for `BeginTransaction`, `EndTransaction`, `AbandonTransaction` | each reports the actual state transition (identity, epoch, commit or abort outcome); a skipped or reordered transaction action is `Invalid`; negative control with a stub that does not perform it | S5 |
| **S15 Generated managed-qualification inventory** | The generated test factory of 13.4 | enumerates every registered revision with no manual matrix; reports preflight-admitted, source-verified and artifact-qualified separately; a newly registered revision is picked up with no edit; adding a revision the provider admits but cannot run fails by name; runs against the distributed provider on the pin. Interim acceptance here; the final acceptance is the S22 rerun | S11 |
| **S16 `WaitInterval` elapsed-time enforcement** | The engine measures the wait and the receipt reports requested and elapsed time | with an injected clock, a completion before the declared interval has elapsed is refused (`Invalid`); the same applies to `NoAcks`, `NoCommittedRecords` and `ReadValuesWindow` observation intervals; no test sleeps | S5 |
| **S17 Multi-topic action addressing** | Optional `TopicRef` on every data-addressing action (algebra F4, fixture 2) | `Produce`, `QueueProduce`, `ProduceKeyed`, `WireProduce`, `WireBatchProduce`, `WireAcksProduce`, `WireListOffset`, `WirePartitionRead`, `CommitRecord` and the others address a named topic; absent means the primary topic and legacy digests are unchanged (golden baseline); fixture 2 is an executable test with a negative control; feature `scenario.topic-addressing.v1` | S5 |
| **S18 Generic state-invariant improvements** | Coordinator, transaction-state and group-state invariant kinds (algebra F8) | each fact carried by `CoordinatorMovedOracle`, `CoordinatorPlacementOracle`, `TransactionPlacementOracle`, `TransactionClosedOracle` and `GroupMembershipOracle` is expressible as a `StateInvariant`, with an equivalence fixture per oracle (positive and negative) | S5 |
| **S19 Conditional oracle consolidation** | The `compose`/`generalize` merges of the algebra inventory, one merge at a time | each merge is gated by its equivalence fixture (P4, R8): every existing consumer obligation preserved, no weakened assertion; the optimisation target is the final assertion vocabulary (Replace, Generalize or Retain per oracle, each retention written), not the oracle count or the digests of unreleased revisions: the digests of consolidated revisions change as targeted, documented golden edits under the approved digest policy of the runbook; a merge without its fixture does not land | S18 |
| **S20 Exact-wire version validation** | Version legality moves from constructor literals (`WireProduce` 3..8 or 10, and the other exact-wire ranges) to preflight against the verified compatibility registry (algebra F6) | no action constructor holds a version literal; an unsupported version is `Inapplicable` or `Unsupported(PREFLIGHT)` per the existing outcome table, never silently another version; fixture 6 is an executable test | S5 |
| **S21 Request, actual and expectation separation** | Removes every expectation from the operation vocabulary (algebra F1, F2): an action is a request, a receipt is what the performer observed, and what the experiment requires is stated once, in the definition's assertion (`ActorWireAssertion`, `ActionAnswerAssertion`, the read, offset and coordinator assertions), never in the request and never judged by an executor | **Direct replacement (pre-release policy, no migration path):** a definition whose operation stated its expectation is replaced, in the same change, by a new immutable revision whose request holds no expectation and whose assertion states it, and the earlier revision is retired (justified in `.github/qualification-justifications.txt`, its golden digest line replaced as a targeted documented edit); the embedded form, its wire fields (reserved per ADR-0017) and the executor's own check of it are deleted, not kept beside the new one, so there is one model; an architecture test (R2) refuses a request that states its answer, supplemented by a semantic inventory of every field of the vocabulary; the earlier revision is retired in the change that registers its replacement | S13, S14, S20 |

| **S22 Final integration (gate)** (C6) | The last slice, with no feature work of its own. It reruns, from the **pinned artifacts only** (no source-tree classpath), against the completed API and algebra: the generated managed-qualification inventory of S15 (its final acceptance), W1 to W13 (the final acceptance of S11), the digest test against the golden baseline of S2, the disconnect matrix of S7b and the ergonomics measurement of 14.2 | **all** of S1 to S21: S1 to S6, S7, S7b, S7c, S8 to S12, S13, S14, S15, S16, S17, S18, S19, S20, S21 | Records the final measured before/after; nothing may be declared complete, and no ADR implementation status moved to complete, before S22 passes |

**S22 done when** each rerun passes on the pinned archive and the pinned Go bindings; the gate enumerates the required slices from this table and fails by name for any whose executable done-criteria are not present and green (a deliberately removed slice is the negative control); the ergonomics numbers are re-measured and recorded, not carried over; and any divergence-table row still marked "incomplete" is either closed or a recorded intentional divergence. Interim acceptance of S11 and S15 does not satisfy this gate.

Dependency graph (an arrow means "must be done first"):

```text
S2 (golden baseline first) -> S5 -> S6
S1 -> S3 -> S4 -> S7b
S1, S5 -> S7 -> S7b
S5 -> S13, S14, S16, S17, S18, S20
S18 -> S19
S13, S14, S20 -> S21
S1, S8 -> S9
S1 -> S10
S5, S7, S7b, S13 -> S7c
S3-S10, S7b, S7c -> S11 -> S15
S1 ... S21 (every required slice, including S7c and S13-S21) -> S22
S12 runs alongside every slice
```

---

## 16. Governance

### 16.1 The nine API_DESIGN.md artifacts

| # | Required artifact | Where |
|---|---|---|
| 1 | Consumer workflows and Given/When/Then | 14.1, and the algebra document's six fixtures |
| 2 | Domain concepts and lifecycle/state model | 3.1, 7.1, 8.3, 10.4 |
| 3 | Java API sketch | 3.2, 4, 5.2, 5.5, 6, 7.2, 8.2, 9.2, 10.3 |
| 4 | Versioned remote API sketch | 2.2, 11 |
| 5 | Mapping between them | 3.5, 7.3, 8.5, 12 |
| 6 | Capability, error, evidence and concurrency semantics | 3.3, 3.4, 10.1-10.4, 11.1 |
| 7 | Compatibility and evolution policy | 4.3 (sealed caveat), 13 |
| 8 | Explicit out-of-scope | 1, 16.2, algebra document section 7 |
| 9 | ADR conflicts, unresolved choices, validation plan | 0.2, 16.2-16.4, 14, 15 |

### 16.2 Out of scope (explicit)

The Go SDK and the YAML adapter (P2; design implications: the typed signal variants and `PreflightRun` are the stable contract a Go helper wraps, and the portable definition with symbolic ids is the form a YAML adapter would emit); a CLI; a published Go SDK (the reference binding of 8.9 is test-owned, not a library); real-Kafka qualification claims; new Kafka operations; changes to the backend SPI beyond `implementationVersion()` and the boundary classification; durable run storage; admission of more than the existing managed plans.

### 16.3 ADR touch points and the ADR-0022 amendment

- **ADR-0022 amendment (proposed text):** "*Execution request and bindings.* The consumer entry point remains `Kestrel`. Execution is one value, Definition x Target x Binding x Policy, with a canonical structured preflight; hosted runs return `RunHandle`, consumer-driven runs return `ExternalRun`. Bindings are None, Managed, Operations and Native; Managed and Operations share one SPI and one driver, and an Operations binding may declare interventions and barriers, which the engine invokes at most once at a declared checkpoint. *Remote binding.* A remote consumer may register the operations it supports and be invoked by the host over a consumer-opened bidirectional session (`CreateBoundRun`, `OpenBindingSession`); the host engine owns sequence, synchronization, faults and verdicts, the consumer returns actual observations as typed receipts, and no code is serialized. This supersedes the earlier statements that consumer callbacks remain local and that the host never invokes consumer operations; the external lane remains as the advanced escape hatch. The statement 'preserve `start`, `startActors`' in the consumer SDK amendment is superseded for entry-point shapes only; the capabilities they provided are retained. *Identity.* Portable actions carry stable symbolic ids; ordinals survive only as the derived execution index and in legacy-shaped definitions whose digests are immutable. *Remote.* `CreateRun`, `CreateManagedRun` and `CreateBoundRun` are separate RPCs, one per lane, so an old host cannot start another lane; `SignalWorkload` is replaced by `SignalRun` with a discriminated signal; `ValidateManagedRun` by `PreflightRun`. The optional Kafka executor (`kestrel-kafka-actors`) and a runnable host may be distributed through the pinned archive; publication remains a separate authorised act."
- **ADR-0016:** identity table gains action id, checkpoint ref, witness ref, readback ref; the run-creation key namespace is stated to be shared by `CreateRun`, `CreateManagedRun` and `CreateBoundRun`.
- **ADR-0017:** the changes in section 11 (new RPCs including the bidirectional `OpenBindingSession` and its session, reconnect and fencing rules, removed RPCs, new events, new features, reserved tags); the tiered unknown-item rule is unchanged and covers the new event bodies.
- **ADR-0008:** consumer/authoring/spi levels in the public-boundary section; JUnit annotation rename; runnable host and executor distribution; Go bindings module. The Inapplicable default and the outcome table are untouched.
- **ADR-0014:** `faults()` is the tracked lifecycle; raw port behind `spi()`.
- Implementation statuses in `docs/adr/README.md` change only as each slice lands.

### 16.4 Where the code contradicted the issue text or the ADRs

1. **Tracked faults.** ADR-0008 ("a developer does not call `faults().arm` directly") and the proposal's "canonical tracked `cluster.faults()`" assume the tracked path is ordinary. In code `ClusterHandle.faults()` is the raw `FaultInjectionPort` and `faultLifecycle()` is an optional default that throws `CapabilityMissing`.
2. **Provenance.** The accepted SDK design says Java provenance carries the digest "when the canonical algorithm can be satisfied" and the backend version "if known". In code both are hard-coded empty in `Kestrel.provenanceOf`, the host never sets `implementation_version`, and the canonical digest exists only over the protobuf form inside `kestrel-host`.
3. **Two catalogue vocabularies.** `Kestrel.catalogue()` offers both `list/get/bind` and `listDescriptors/describe/instantiate`; the remote has `ListScenarios`/`DescribeScenario` beside the descriptor RPCs. `Catalogue.list()` instantiates every entry.
4. **SDK decision 1** ("preserve `start`, `startActors`, native callbacks, direct clusters and the external control lane") conflicts with the consolidation in D1 as to entry shapes. The capabilities are preserved.
5. **Stale RPC comments.** `ComposeScenario`, `ListManagedExecutors`, `ValidateManagedRun`, `CreateManagedRun` and `ExecutionProvenance.managed_executor` are commented PROPOSED although implemented and accepted ("Implemented" in the SDK status table); `RunProvenance` is still described as "Proposed".
6. **Two ways to open a cluster.** `PackagedClusterTest` uses `KestrelBootstrap.openCluster`; `Kestrel.clusters().open` is the facade path. Both public.
7. **`WorkloadDriver` is a port in a consumer signature**: the JUnit `Scenarios.run(Scenario, WorkloadDriver)` and the packaged example lambda expose an engine port; #445.3 observes the same.
8. **Artifact name and approval.** Section 13.3 of the first version said `kestrel-actors-kafka` and that the executor was not an approved artifact; ADR-0008, `docs/RELEASING.md` and `THIRD_PARTY.md` already name `kestrel-kafka-actors` as an optional artifact of the pin. The approved name is used everywhere.
9. **Packaged managed workflow.** `PackagedCatalogueTest`'s own javadoc says the packaged distribution has no managed executor, so the managed reuse workflow cannot be accepted on pinned artifacts today (O4).

### 16.5 Validation plan

Executable: the suite in 14.1 on the pin archive (including the Java/Go binding equivalence test); the digest test against the checked-in golden baseline; the generated managed-qualification inventory (13.4); lane-safety and parity rows in `HostContractTest`; `PublicApiBoundary` with the new level rule; `ReceiptAdmissionTest`/`ControlLaneAdmission` tests re-keyed to ids; a digest-stability test over every catalogue revision; the existing `ConsumerContractTest`, `ExternalRunTest`, `HostContractTest` and Go `conformance` suites unchanged in meaning. Process: `./gradlew build -Pkestrel.verify.fresh` and `:kestrel-dist:verifyDistribution` before review readiness (AGENTS.md); generated Go bindings regenerated and committed with each schema slice. Measurement: the ergonomics table is recomputed from the migrated suite with the same counting rule and recorded in the consumer workflows guide, not in a progress file.
