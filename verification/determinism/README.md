# Determinism stabilization — replacement snapshot verification

Basis: owner-supplied `kestrel-kafka-20261130-174356.zip`. This is a complete source-tree replacement, not a release or a verified merge candidate. The changes include the previous shutdown and proactive-audit patches. The verification logs are evidence from this environment, not from repository CI. No issue was closed, no PR merged, and no new release was made.

## Deliberate contract decisions

- Shared Java/remote validation now rejects unordered conflicting parallel effects and any possible rule/WaitFor arming after workload start. Common barriers order effects. Different selectors alone do not prove independence of an external workload. Subsequent increments replace WaitFor with named prepared observations and remove implicit activation. `StartWorkload` and `AwaitWorkload` now declare the mandatory workload lifecycle. Safe late arming still requires a cooperative phase model.
- `FAIL_FAST` remains on the Java/wire surface for decoding but is invalid at scenario validation; `WAIT_ALL` aggregates actual branch outcomes using fixed precedence and declaration order. A broken barrier is induced cancellation, not a competing failure. Existing clients must migrate; this is a behavioural compatibility break in the alpha API, reflected in ADRs 0012/0017. This is an owner-authorized architectural direction for this replacement, not an assertion that upstream has accepted an ADR amendment.
- Bounded joins report an infrastructure failure if a branch or foreign workload fails to terminate. Java cannot forcibly stop an arbitrary non-cooperative thread. This bounds reporting but is not proof of resource reclamation under adversarial workloads.
- Retained-response ordered cases are exact deliberate-flaw detectors; racing release/close is separate stress coverage. Exact timing/partial-delivery tests remain in synctest virtual-clock suites. Real TCP tests exercise full transport delivery and eventual effects without sampling a short early window. Removed redundant real TCP timed races; untimed TCP hold/close and exact virtual timed ordering still cover their respective contracts. A full suite must confirm equivalence.
- No guarantee is made about outcome-determining actions inside an uncontrolled external workload. Those must be cooperatively ordered by its owner. General deterministic scheduling/virtual time across external processes is not implemented.

## Finding ledger (previous audit D01–D19)

| ID | Implementation disposition | Verification |
|---|---|---|
| D01 | Atomic close reason in real Kafka interposer; timer-free test peer and controlled regressions | Prior isolated codec-substituted probe: 200 corrected cases; full integration not run |
| D02 | Barrier graph cycles rejected | Java probe |
| D03 | Composed late arming rejected | Java probe |
| D04 | Live replay cursor fixed at subscription | Java probe |
| D05 | Subscription and terminal callback serialization | Java probe |
| D06 | Reject legacy fail-fast, stable aggregation including unexpected errors | Definition probe; application BDD tests not run |
| D07 | Shared causal model across start paths | Java probe; full remote conformance not run |
| D08 | Conservative unordered effect rejection, including mutations and immediate witnesses | Added BDD cases; full tests not run. External workload interference and general commutativity proof not solved |
| D09 | Bounded branch/workload joins and explicit infrastructure failure | Production compilation; cleanup tests and non-cooperative ownership guarantees not fully verified |
| D10 | Remove deliberate-flaw exemptions, ordered retained cases, complete-trace stress | Updated detector matrix is provisional until full bites suite confirms exact expected failure sets |
| D11 | Remove short timer race prerequisites from TCP timed hold tests; virtual exact cases retained | Go 1.26 suite not run |
| D12 | Remove short partial-read scheduling premises from TCP pacing/stall tests; keep complete delivery and virtual exact cases | Go 1.26 suite not run; wall-clock lower bounds remain transport smoke checks, not precise virtual-clock evidence |
| D13 | Remote cancellation smoke no longer uses an arbitrary 300 ms delay; existing host case tests in-flight cancellation | Host and remote tests not run |
| D14 | Reject potentially truncated thread enumeration in logical-time driver | Remaining actor/quiescence audit incomplete; driver tests not run |
| D15 | Rejected event factory does not consume sequence; subscriber exception isolation | Factory gap baseline crashes; corrected probe passes; all backends not audited |
| D16 | Go hold registry publishes a winning close cause for every pending resolution, concurrent session close waits for completion | Isolated actual hold.go test fails two baseline cases, passes 80 corrected cases with race detector; full session integration not run |
| D17 | Exact detector completeness check forbids race exemptions | Systematic all-capability verification remains incomplete |
| D18 | Existing dependency retry classifier and incrementality helper controls exercised | Standalone checks passed; build-dependent scripts and live CI blocked |
| D19 | No change to external networking investigation | F-CONN-1 and issue/PR status remain unresolved; no environment evidence to establish root cause |

## Reproduction and limitations

`bash verification/determinism/run-probes.sh .` compiles the domain/application and real observation recorder with Java 17 language/API target and executes 19 controlled probe cases. In the supplied baseline three pass, fifteen fail assertions and the last crashes on the sequence gap. In this replacement all nineteen pass. `java-baseline.log`, `java-fixed.log` record both outcomes.

The Go regression in `kestrel-backends/kfake/adapter/hold/close_cause_test.go` was copied alongside actual `hold.go` into an isolated directory, run with `GO111MODULE=off go test -race -count=20 -v` on Go 1.23.2, and separately run against the original hold.go. Logs included. This is not the Go 1.26 sidecar module build. `gradle-bootstrap.log` records that Gradle 8.13 download fails with UnknownHostException, after correcting the snapshot's missing wrapper executable bit. `ci-script-checks.log` includes the isolated classifier/helper checks and the initial build-dependent attempts blocked by the wrapper permission; the subsequent bootstrap proves the remaining download blocker. The source inventory from the earlier audit is not a completed semantic review of every test.

Required next verification from a dependency-capable environment (Java 17+, Go 1.26, repository prerequisites):

```sh
./gradlew build -Pkestrel.verify.fresh
bash .github/scripts/test-go-incrementality.sh
bash .github/scripts/test-remote-go-reuse.sh
```

Review all changed detector expectations against the exact full suite, including negative controls. Run the existing real-network, race, remote and real-Kafka suites, and verify the remaining D14/D17–D19 scope. The complete repository is delivered so it can be tested as a unit; **it is not certified deterministic, and not all earlier audit findings have been closed**. Do not merge or release on the basis of the isolated probes alone.


## Phase 1 increment: shared causal composition

The baseline is the replacement archive plus baseline patches 01–03. The local owner reported a successful backend-contract module build after patch 03; other ordinary build components had passed in the preceding runs, not in one combined successful build.

`ParallelPlan` provides a single causal graph implementation for definition checks: shared barrier vertices, topological order, predecessor sets and reachability. A barrier joins facts guaranteed by its participants; conditional alternatives still intersect definite facts. Runtime uses the existing scoped barrier protocol, and no longer performs a contradictory flattened hold-reference check. Nested scopes own their barriers, and full repetition ancestry is retained in witness keys. `#` in declared witness names is reserved to prevent evidence overwrite. The Java/remote wire shape is unchanged; the ADR-0012/0017 semantic amendments are review candidates.

Verification: `bash verification/determinism/run-probes.sh .` compiles actual domain/application and the existing ScriptedCluster fixture with strict lint and Java 17 targeting. Previous 19 cases pass; eight new causal-plan cases pass, versus two passing and six failing on the baseline. The new cases cover ordered/unordered cross-branch references, conditional non-guarantees, nested barriers, and witness identity. The repository JUnit tests are added but the complete Gradle suite requires the owner's environment.

Remaining architecture work: explicit workload activation and preparation, deterministic observation trigger registration, cooperative external workload phase boundaries, structured actor ownership and cleanup, stable result/progress publication, and comprehensive semantic audit. This is not a complete deterministic scheduler and does not establish determinism for arbitrary external traffic. Keep current restrictions on late arming and fail-fast until the coherent replacement API is designed and verified.

## Phase 1 increment: prepared observations

Basis: the previous replacement and all baseline/causal-composition/contract patches. Owner-supplied `kestrel-stabilization-phase1-02.log` reports `BUILD SUCCESSFUL` (2m 7s, 25 tasks executed, 80 up-to-date); this is the verified ordinary-build checkpoint, not proof of full stabilization or release verification.

The pre-release API now replaces `WaitFor` with `PrepareObservation(id, selector)` and `AwaitObservation(id)`. No compatibility execution path is retained. The rule is armed once before traffic, its cursor is mandatory, and repeated awaits read the same retained match without rearming or consuming it. Both fault and observation rules share one namespace. Preparation requires definite causal ordering and is forbidden within repeats and after possible startup. The new steps and feature are reflected in ADR-0012/0017 (implementation candidates). Workload start remains implicit for this increment; the next increment must make activation and completion explicit, and ultimately support causally safe later phases. Removing FAIL_FAST from the public schema also remains outstanding.

Local checks: all 45 standalone probes pass (30 composition, 4 event recorder, 8 causal runner, 3 prepared-observation runner). The new runtime tests verify past matches in reversed/repeated await order, missing match at the exact virtual deadline, and absent cursor preventing startup; an isolated mutation deleting the production match wait fails at the intended premature-Passed assertion before time advances. The Java 17 parser checks every first-party Java file. Schema descriptors were checked with available protoc 3.13 using minimal temporary standard Empty/Timestamp definitions, not the pinned generation toolchain. Remote and JUnit test execution is still required. Generated Go bindings are intentionally not edited by hand: run the pinned `:kestrel-tests:remote-go:generateRemoteBindings` task before the build, stage its outputs and include them in the checkpoint.

### Explicit-workload integration correction

Owner log `kestrel-stabilization-phase1-04.log`: ordinary build failed solely at `:kestrel-host:test` (six of 229 tests); all other executed test tasks passed, including Go remote conformance. The six host failures stemmed from malformed migrated fixtures (C81 missing direct lifecycle; C84/C85 lifecycle erroneously appended inside each branch; C95–C97 missing per-variant lifecycle). Keep production validation unchanged. Complete each workload-bearing variant, preserve exact branch contents, and require missing lifecycle in even an unselected variant to be refused. Java and Go C95 now isolate the no-workload/client-profile contradiction from lifecycle validation and check the actual rejection reason. The Go C95 negative cases execute in stable order. The domain probes exercise the corresponding valid and invalid topology; these are not executions of the remote fixtures themselves. Full host/remote test verification remains required. No schema changes or regeneration required for this correction.

## Phase 1 increment: cooperative workload checkpoints

Owner logs `kestrel-stabilization-phase1-04.log` and `kestrel-stabilization-phase1-05.log` establish that the explicit lifecycle implementation and corrected host/remote fixtures passed their respective ordinary verification modules. The latter was a targeted build of host and Go remote tests (32s, 3 executed/29 up-to-date), not a complete combined fresh build. Use this checkpoint before applying the cooperative workload change.

Design and scope: [cooperative workload phases](../../docs/design/cooperative-workload-phases.md) is a proposed amendment to ADR-0012/0017. A named mandatory top-level checkpoint pair establishes a two-sided pause/resume handshake. Late arming is legal only in preparation or an established pause, not arbitrary active traffic. Java and remote share the actual runner-owned checkpoint controller; remote callers assert their own quiescence and wait for a separate permission record. No changes to backend SPI. Checkpoint names, arrivals and grants are exposed in the remote run and its event stream, and the names participate in the semantic definition fingerprint. Cancellation wins over later host grants. This does not prove that an arbitrary external SUT is truly quiescent or resolve independent resource-ownership, progress publication, logical clock/scheduler, mutation interference, or F-CONN-1 findings.

Verification here: `bash verification/determinism/run-probes.sh .` compiled actual domain/application, scripted cluster, observation recorder and test cases with Java 17 targeting and repository lint flags including `-Werror`. 79/79 reported cases passed (72 previous plus 7 new checkpoint case groups, including 11 malformed definition structures and pre-provision noncooperative-driver refusal). The seven new case groups passed 10 consecutive runs (70/70); the exact-deadline missing-arrival case failed on an isolated mutant that removed the arrival wait, with the intended premature return diagnostic. 612/612 first-party Java files parsed with no syntax errors. Available protoc 3.13 accepted the remote schema using temporary standard proto imports; this is not pinned generation. Native JUnit wrappers, host contract tests, remote Go conformance (including real kfake traffic), and regenerated bindings require the owner's full Gradle build. No CI or real-Kafka conformance claim. Do not consider the complete stabilization effort finished.

Next: regenerate `:kestrel-tests:remote-go:generateRemoteBindings`, then `./gradlew build -Pkestrel.verify.fresh --no-build-cache --continue`. Review all unresolved stabilization work, especially structured resource ownership and clock advancement on explicit actor state rather than JVM thread enumeration.

### Cooperative-workload integration correction

Owner log `kestrel-stabilization-phase1-06.log`: full build failed only at `:kestrel-host:test` (one of 231 tests); all other executed modules, including remote Go conformance and quickstart, passed. The new Java checkpoint test was provisioned against a scripted fixture advertising only general request observation. Preflight correctly refused the four missing capabilities (`fault.arming`, `fault.observe.api-0`, `observation.event.rule-armed`, `observation.event.rule-matched`). Configure the existing fault-capable scripted fixture for this test only. Do not change production preflight or capability declarations. The host test's polling helper now fails immediately on an unexpected terminal state; C125 verifies the specific terminal diagnostic against a deliberately unsupported run. This avoids burning the full watchdog after an impossible milestone. A satisfied predicate still returns normally, including a predicate explicitly awaiting terminal state.

Local verification: strict Java 17 standalone probes passed again (79 reported cases). An isolated capability probe compiled the actual host ScriptedBackend against the domain/application classes, with an unused gRPC Context stub solely to satisfy its transport-context dependency; it reproduced exactly the missing capability set and verified that enabling faults supplies every required capability. This does not verify gRPC, host test execution or the polling helper at runtime. The owner must run `:kestrel-host:test` with fresh verification. No protocol regeneration is needed. Structured actor ownership remains outstanding.

## Phase 1 increment: structured actor ownership

Owner log `kestrel-stabilization-phase1-07.log`: host correction passed (32s, 2 executed/18 up-to-date); together with phase1-06, ordinary verification modules passed. Basis for this patch is the cooperative checkpoint implementation plus its host fixture correction, with owner's regenerated remote bindings retained unchanged.

`RunActors` registers all engine-created work (workload and nested branches) and restoration actors, registering launch batches before start and sealing scopes against new launches. Root cancellation no longer requires logical clock advancement to join descendants; an interrupt swallowed by a port cannot authorize the next step. Workload reports and actor termination are distinct boundaries. Join the work scope before rule restoration; surviving work actors prevent restoration and produce an infrastructure outcome. A restoration timeout seals its scope, requests cancellation, and bounds termination with a real watchdog. An unanswered cleanup operation is infrastructure failure even when cancellation or a behavioural deadline originally ended execution. Original cause and assertion diagnostics are retained. The two native cleanup-bound tests now explicitly establish disarm entry before advancing the logical clock and require infrastructure classification. Restoration errors that have actually answered retain existing aggregation semantics; thrown failures retain suppressed cleanup diagnostics. ADR-0012 amendment is an implementation candidate.

Verification here: strict Java 17 standalone build and probes passed (79 previous + 8 new case groups = 87). New cases cover batch registration/sealing, cooperative nested cancellation before restoration, swallowed-interrupt rejection, surviving branch, frozen-clock cancellation, surviving workload, restoration timeout preventing subsequent disarms, and reporting restoration errors. New case groups passed ten consecutive runs (80/80). Removing the restoration-scope seal guard from an isolated copy of the actual runner caused `a cancelled restoration actor started another disarm` (intentional detector failure). Native JUnit and complete Gradle verification require the owner's environment. No protocol regeneration required.

Remaining scope: explicit actor wait/readiness state and clock advancement, session close safety for outstanding foreign calls, process/registry ownership and remote lifecycle, progress publication and terminal freezing, and full production/test audit. No claim of arbitrary in-process thread reclamation, deterministic external I/O scheduling, or complete stabilization.
