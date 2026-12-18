# Consumer API review pack (#525), before S22

**Status:** A point-in-time review for the owner, presented before the final integration gate S22. It is not a progress file and is not maintained: it describes the surface at the head `f8e5b1d6` of the integration branch plus the identity change of the branch `525-s21z-gap-audit-api-review`, dated 2026-12-14. Nothing in it changes a policy, an accepted ADR or the vision. Every change it recommends needs a decision of the owner and none is made here, except the one the brief allowed (section 7).

**What it evaluates.** The cumulative consumer-facing Java and remote API against [API_VISION.md](../policy/API_VISION.md) and [API_DESIGN.md](../policy/API_DESIGN.md). The design record is [consumer-api-consolidation.md](consumer-api-consolidation.md) and its algebra companion [operation-evidence-algebra.md](operation-evidence-algebra.md); this pack does not repeat them.

**Method and limits.** Statements about the code were read from the code and the tests of the head. Measurements use the counting rule of section 4 and nothing else; where a number is a hand count it says so. The scripts that produced the counts ran from a scratchpad and are not committed; the rule is written so that anyone can repeat them. Not run for this pack: anything needing Docker or a real Kafka broker, and the pinned-artifact reruns that are S22's work.

## 1. Summary

The surface does what the vision asks of the two principal workflows, on both languages, with the engine owning sequence and judgment:

- **Bind an implementation.** A Java consumer binds a catalogue experiment in four lines of orchestration and a remote consumer in six statements (section 4), against 35 and about 81 lines on the external lane at the baseline. KESTREL holds the sequence, the pauses and the verdict; the binding names no recipe.
- **Receipts are admitted and judged by one engine.** A request holds no expectation, a receipt is what the performer observed, the definition states what it must show, and a missing receipt is `Invalid` (S13 to S21). The two surfaces use the same admission function.

Where it falls short of the vision, in order of how much a real consumer would feel it:

1. **Composition by insertion is not usable on a catalogue experiment as shipped.** No catalogue revision declares an insertion slot, so inserting an action is a derivation, and the consumer's code in the shipped workflow names positions of the recipe's plan (`ActionRef.generated(5)`, `ActionRef.generated(7)`). Section 6. *Resolved after this review (#525, S23b): catalogue revisions now declare named insertion points that a consumer discovers and inserts at by id; see [the consolidation design](consumer-api-consolidation.md).*
2. **Authoring states every operation twice.** The request and its statement are written separately and paired by a position index that the author computes (`ActionRef.generated(actions.size())`, 330 times in the domain's production sources), through three builder classes that compile to three assertion types, beside nineteen judgment families. Section 5.
3. **There are two read receipts and one of them is judged outside the definition.** A window compared with a named log witness is a different receipt family, keyed by witness name, and the engine adds its comparison to the verdict although no assertion of the definition states it. Section 8.
4. **A remote consumer re-writes about 780 lines of session machinery** that nothing distributes (section 4).
5. **The ergonomic targets recorded in 14.2 are met for the bind workflows and missed for reuse in Java, for native authoring and for the size of a binding** (section 4).

The pack closes with a ranked list of recommended changes and the decision each needs (section 10).

## 2. The surface as it stands

**Java.** `Kestrel` is the one entry point; execution is one value, `ExecutionRequest` (definition, target, binding, policy), judged by `Preflight` and started by `start` (a `RunHandle`) or `startExternal` (an `ExternalRun`). Bindings are none, managed (an installed executor), operations (the consumer's own `OperationBinding`, in process) and native (`Workload<R>`); the external lane is the advanced escape hatch. Three API levels are classified in `kestrel-dist/package-classification.txt`: consumer, authoring and SPI. By a count of public top-level types in the production packages of the published jars (nested types, such as the 94 action kinds of `ActorWorkload`, are not counted): 139 consumer, 204 authoring, 28 SPI. The authoring level is dominated by `domain.assertion` (110 types), which is also where a binding author finds the receipt types.

**Remote.** Nine services and 39 RPCs; `ActorAction` has 94 kinds, `ScenarioAssertion` 68 members. A remote consumer reuses (`InstantiateScenario`, `PreflightRun`, `CreateManagedRun`), binds (`CreateBoundRun`, then serves `OpenBindingSession`), authors and composes (`ComposeScenario`), drives the external lane (`SignalRun`) and controls a cluster imperatively. Every feature a definition needs is derived and negotiated (`required_features`), so an old host refuses what it does not know.

**The vocabulary.** A definition is a plan of 94 kinds of action, steps, witnesses and assertions. Every kind has a classification row (`operation-vocabulary.tsv`, `operation-judgment.tsv`) and the build fails for a kind without one. Nineteen judgment families say what must be stated of an operation's observation: four generic (exact wire, answers, client operations, reads), five of a shared shape (partitioned offsets, coordinator lookup, init, binding, batched fetch) and ten judged by an operation-specific oracle.

## 3. Evaluation against the vision and the design policy

| Vision | Evidence on the head | Reading |
|---|---|---|
| 1. Reuse without orchestration or polling | Java managed reuse is eight lines by hand count; the remote managed run is about nine statements; no loop on either | Met |
| 1. Bind an implementation | Java 4 lines (`bind-implementation`), remote 7 code lines (`bind-remote`); equivalence of Java and Go bindings is held by recorded fixtures that both must produce | Met; the binding itself is larger than at S7 (section 4) |
| 1. Compose | Obligations can be added to any experiment; an action can be inserted only into a derived revision that declares slots, which the consumer writes | Met for assertions, **not met** for insertion into a catalogue experiment (section 6) |
| 1. Author | Authored plans, scoped fragments and derivations work; fixtures 1 to 6 of the algebra are executable | Met, with the repetition of section 5 |
| 1. External and imperative control | Retained and tested (W6, W7, W10) | Met |
| 2. One semantic model, two first-class APIs | One engine; one admission function; one canonical digest (S22) and a test that Java and remote agree | Met; divergences are listed in section 9 |
| 3. Three levels, one request model | Classification and an architecture test; no mode-specific overloads | Met. `domain.assertion` carries both authoring and receipt types |
| 3. Few meaningful RPCs | 39 RPCs, one creation RPC per lane, one preflight, one signal | Met |
| 4. Consumer-bound execution on both surfaces, no recipe interpreter | Both surfaces; source checks that a binding names no recipe, checkpoint or value | Met |
| 4. Native and exact-wire operations kept apart | Separate action kinds; no silent substitution; a Java client that cannot perform one refuses at preflight with the blocker named | Met |
| 5. Stable symbolic identities | Names and generated ids; references resolve at construction; an insertion retargets nothing | Met |
| 5. Multi-topic addressing | `TopicRef` on the data-addressing actions of the exact-wire family and `Produce` | **Partly**: the other actions address the primary topic only (consolidation S21 audit note) |
| 5. Three forms of composition | Extension, fragment (scoped ids) and derivation with lineage | Met; action-level fragments stay deferred by decision |
| 5. Insertion needs declared contracts | Slots are author-declared data and require fixtures | Met, and unused: no catalogue revision declares one |
| 6. New experiments by composition | Fixtures 1 to 6 add a topic, a consumer, a version and combined obligations without a core type | Met for those; ten operation families still have an operation-specific oracle, each justified in the record |
| 6. Request, actual and expectation separate | An architecture test and a classification of every field; the carrier inventory is empty | Met, with two exceptions in section 8 |
| 6. Typed evidence for verdict-bearing results | Mandatory judgment per family; `Observed` is explicit and still requires the receipt | Met |
| 7. Preflight, capabilities, qualification | Structured preflight; admission is derived; qualification is recorded runs, not a matrix | Met |
| 8. No unjustified pass | A missing, misattributed or replaced receipt is `Invalid`; the engine measures elapsed time | Met, with the exception of the implicit read comparison (section 8) |
| 9. Digests, provenance, lineage | One canonical digest; lineage and provider recorded | Met |
| 9. Usable artifacts and bindings | Pinned archive holds the host and the optional executor; Go bindings are generated by the consumer | Met for Java; for Go the session helper is not distributed (section 4) |
| 10. Real consumers can express, execute and verify with less effort | Section 4 | Mostly; the gaps are sections 5, 6 and 8 |

**Against API_DESIGN.** The nine artifacts exist (consolidation 16.1). The policy asks that a material design change revisit the whole model and the affected ADRs; the amendment text of ADR-0022 in 16.3 is still a proposal (this branch corrected its sentence about ordinals surviving "in legacy-shaped definitions whose digests are immutable", which the canonical digest made untrue), and the ADR itself is unchanged here. Its implementation status stays "Partial" until S22.

## 4. Ergonomics measurements

**Counting rule** (the rule of 14.2, applied to the head): *code lines* are the non-blank, non-comment lines between the `--8<-- [start:x]` and `--8<-- [end:x]` markers of a workflow's source, excluding lines that are only a brace or a closing parenthesis; *KESTREL types named* are the imported KESTREL simple names that occur in those lines (Java), or the distinct `remotev1.` messages (Go); *binding size* is the non-blank, non-comment lines of the binding's source without imports; *raw lines* are `wc -l`. A consumer's assertions about KESTREL's own behaviour are not orchestration and are excluded where a snippet includes them (hand-counted, and said so).

### Consumer workflows

| Workflow | Baseline (14.2, commit `8c83b0ea`) | Measured now | Target (14.2) |
|---|---|---|---|
| Bind, Java (`bind-implementation`) | 35 orchestration lines, 8 types, 6 lifecycle duties, 1 outside assertion, 5 recipe constants | **4** code lines, 3 types in the snippet (5 counting the constants it uses), 2 duties (close the facade; the run closes itself), 0 outside assertions, 0 recipe constants in the binding | at most 10 lines, 8 types: met |
| Bind, remote Go (`bind-remote`) | 44 control + 12 definition + 25 verdict lines | **7** code lines: declare, instantiate, preflight with its failure, create, serve, finish | at most 25 control lines: met |
| Reuse, Java managed (`reuse`) | about 12 + 8 provenance lines | 20 code lines in the snippet, of which **8** are orchestration by hand count (the rest assert provenance) | at most 6: **not met** (8) |
| Reuse, Go managed | 50 lines for the whole test | about 9 statements of orchestration by hand count; no snippet exists | at most 25: met |
| Author a portable experiment, Java (`author-experiment`, `author-and-run`) | 23 + 24 | 21 + 17 code lines; 16 + 6 types named | not stated |
| Author native with JUnit (`lost-ack-scenario`) | 37 scenario lines, 35 imports, 2 hand-written assertions with an unchecked cast | 36 code lines, 23 types named in the snippet, 33 KESTREL imports in the file, 2 typed `NativeAssertion<Outcome>` | at most 25 lines and 25 imports: **not met**; the casts are gone |
| Compose (`compose-fragment`, `compose-slot`) | not recorded | 6 + 7 code lines, 6 + 4 types; **2 recipe constants** (the positions `#5` and `#7` of the base plan) | 0 recipe constants for a binding; not stated for compose |
| Intervene (`intervene`) | not recorded | 5 code lines, 2 types | not stated |

### What a binding costs

| | At S7 (`957cc3a4`) | At S13 (`78ead033`) | Head |
|---|---|---|---|
| Java `OrderPublisherBinding`, code lines without imports | 99 | 121 | **123** |
| Operations performed / interventions | 8 / 1 | 8 / 1 | 8 / 1 |

The Java binding performs eight operations and one intervention and references 10 imported KESTREL types, 19 nested types and 5 types of its own contract (`Capabilities`, `Session`, `BindingContext`, `InterventionContext`, `InterventionReceipt`). To report what it did it builds three receipt families (`ClientOperationReport`, `ControlLaneReport`, `ActorReadReport`) out of ten receipt constructors, including two different `Ack` records: one for a synchronous send (`ClientOperationReport.Ack`) and one for a queued send that is awaited later (`ControlLaneReport.Ack`).

The remote reference consumer, in raw lines: `binding.go` 573 (313 at S7b), `journal.go` 207 (118), `orderpublisher.go` 648 (342). The session loop, the journal, reconnect, cancel and release are the duties of 8.8.1 written out; they are the same for every experiment and every product, and the design recorded them as the candidate for a generated or published helper. A remote consumer today writes them again, and the pinned archive does not carry them.

### What a consumer has to learn, by workflow

- **Reuse:** `Kestrel`, `Catalogue.Reference`, `Arguments`, `ExecutionRequest`, `ExecutionTarget`, `RunHandle`, `ScenarioOutcome`. No Kafka knowledge beyond the experiment's name.
- **Bind (Java):** the contract (`OperationBinding`, `Capabilities`, `Session`) plus the receipt types of every operation it declares; the 94-kind vocabulary is reached only through the kinds it performs.
- **Compose and author:** `PlanBuilder`, `ActionRef`, the oracles and statements, the three statement helpers (section 5), `InsertionSlot` and `Footprint` for an insertion, `Derivation`.

The numbers show that the bind workflows were the ones the programme optimised, and that the reuse and authoring workflows, which the design only targeted loosely, were not. The targets that are missed are recorded as missed; none is re-set here (recommendation 11).

## 5. Authoring ergonomics, and the three statement helpers

**What the author writes.** A request is added to a plan (`PlanBuilder.add` returns the `ActionRef`), and what it must show is stated in a second place: `ReadExpectations` (4 methods) compiles to `ActorReadOracle`, `ActionAnswers` (47 methods) to `ActionAnswerOracle`, `WireExpectations` (14 methods) to `ActorWireOracle`, and the acknowledgement of a send is a fourth statement (`ClientOperationAdmission.oracle(plan)` for the common case, or `ClientOperationOracle` written out, as in the `author-ids` snippet, with fully qualified names). The catalogue pairs a request with its statement by a position index:

```java
actions.add(new Readback(READ_COMMITTED, ReadExtent.of(expected)));
reads.readback(ActionRef.generated(actions.size()), READ_COMMITTED, expected);
```

`ActionRef.generated(` occurs 330 times in the production sources of `kestrel-domain`, and 52 files there build plans with `PlanBuilder.generated`. The pairing is by position and it is the author's arithmetic: inserting an action above shifts every later `actions.size()`. The mandatory-judgment contract (S13, S21) turned a silent omission into a refusal, which is right, and also made the omission possible to write: the statement is a separate act the author must remember, and the diagnostic arrives at definition time.

**Assessment.**

- The separation is right as a *semantic* rule (a request holds no expectation; the digest names what judges the run) and wrong as an *authoring* rule. Nothing in the rule says the author must write the two in two places; the engine only needs two canonical structures.
- Three helpers with different vocabularies make the author learn which family an operation belongs to before stating it: a `Readback` is stated through `ReadExpectations.readback`, a `Produce` through the client-operation oracle, a `NativeListOffset` through `ActionAnswers.listOffset`, a `WireListOffset` through `WireExpectations.listOffset`. The fourteen families beyond the four generic ones add their own statement types, each reached by writing the oracle directly.
- The unification does not need a new canonical form. One authoring value, returned by `add` and carrying the statement, can compile to the existing canonical structures; the golden digests then stay byte-identical, and that identity is the test that the refactor changed nothing. Sketch (not a proposal of exact names):

```java
var read  = plan.add("read-orders", new Readback(READ_COMMITTED, ReadExtent.of(expected)))
                .expecting(Reads.prefix(expected));          // compiles to ActorReadOracle.Prefix on this action
var sent  = plan.add("send", new Produce("writer", records)).acknowledged();   // compiles to ClientOperationOracle
var offs  = plan.add("list", new NativeListOffset("c", 0, EARLIEST)).expecting(Answers.offset(0));
```

  The builder would refuse an operation of a verdict-bearing family that is added without a statement or an explicit `observed()` at the call, instead of at definition time.
- Cost: a mechanical migration of the 52 catalogue files, which the golden digest test verifies; no wire change; no behaviour change. This is recommendation 2.

## 6. Composition, insertion slots and stable identity

**What works.** The identity of an action is stable through composition, and it is tested: a composite of a base plan of generated ids with two inserted named actions has the ids `#1 #2 #3 #4 early-read #5 #6 late-read #7`, the base's references keep resolving, the composite round-trips in id form with its own digest, and the lineage records the base (`ComposeWorkflowTest`, the Go equivalent `workflow_compose_test.go`). An extension can add obligations to any experiment without a slot, because it adds no action and no step; a base obligation is never removed or weakened.

**What does not.** An insertion needs a slot the *base definition* declares, and no catalogue revision declares one (`InsertionSlot` appears in the catalogue's sources nowhere). The shipped workflow therefore:

1. derives a new revision of the base, restating every assertion (`Derivation.from(entry).restateAll()`);
2. declares two slots at `ActionRef.generated(5)` and `ActionRef.generated(7)`: the consumer must know that the lost-response recipe's plan has an anchor at its fifth and seventh position;
3. composes the extension that inserts the named reads at those anchors.

That is the opposite of the vision's compose workflow, "add product-specific behavior at supported extension points ... without recreating the generic experiment". Two things are wrong: the extension points are not published by the catalogue, and they would have to be addressed by a name the recipe's author chose, not by a generated position that is only stable because the revision is immutable. A consumer who writes `generated(5)` has coupled to a recipe's internal sequence, which is the "recipe-specific knowledge" the baseline counted and the programme set out to remove.

**Proposal.** Publish named extension points in the catalogue, opt-in per recipe: a recipe that wants to be extended names its anchor actions (`plan.add("before-retry", ...)` beside generated ids, which the change of section 7 allows) and declares its slots with their fixtures, as a new revision. The descriptor lists the slots, so `ListScenarioDescriptors` shows where an experiment can be extended. This changes the digest of the revisions that adopt it and of no other. It is recommendation 1; the alternative, renaming every generated id of the catalogue to a semantic name, is a digest event for all revisions and needs its own approval (recommendation 5).

**Other limits found while checking.** A derivation cannot declare a topic of the cluster, so a variation that needs a second topic cannot be derived (a wire change of `ComposeScenario`). An inserted action must be named (a generated id numbers a position of one plan and would collide with the base's). Action-level fragments remain deferred, so a reusable sequence is a plain function over `PlanBuilder.Scope` (the `epochProbe` example), which is adequate for Java and not available to a remote author.

## 7. Generated and named action ids: the construction mode

**The question.** `ActionId.legacy`, `ActionRef.legacy`, `PlanBuilder.addLegacy` and `PlanBuilder.legacy` existed to preserve the digests of historical catalogue revisions: a plan was either "legacy" (`#<n>` ids) or named, a builder refused to mix them, and the inserted-action refusal said "the reserved legacy form". After the canonical-digest slice (S22) there is one canonical encoding, a digest is a function of what a definition says, and nothing is preserved: the `#<n>` ids are only the ids the catalogue's plans happen to carry.

**What was done (the one change this pack makes, in the branch's first commit).** It is mechanical and digest-neutral:

- the construction API is renamed to what it is: `ActionId.generated`, `ActionRef.generated`, `PlanBuilder.addGenerated`, `PlanBuilder.generated`, `ActionId.isGenerated` and `generatedOrdinal`; no alias was left;
- the two modes are gone: one builder holds names and generated ids in any order (`PlanBuilderTest`, red first by compile failure and green after); the refusals "a legacy plan cannot gain a named action" and "a named plan cannot gain a legacy action" are removed;
- a name still cannot spell a generated id (a name never begins with `#`), which is a property of the grammar and not a mode, so the two never collide; an inserted action must still be named, with a message that says why;
- the id grammar, the wire and every digest are unchanged, and `DefinitionDigestGoldenTest` passes against the unedited golden file.

The commit touches 119 files because the identifiers occur about 1,100 times; it is a rename that the compiler verified, in its own commit so that it can be reverted whole. Other open branches that use the old names will fail to compile after a merge and are repaired by the same rename.

**What is proposed and not done.** The `#<n>` literal says nothing a diagnostic can use ("action `#7` failed"). Three options, in order:

1. *Keep `#<n>`* for the recipes that are never extended, name the anchors of the recipes that are (section 6). No digest changes except for revisions that adopt names.
2. *Generate readable, stable ids*: `<kind>-<n>` counted per kind (`produce-2`, `await-acks-1`), which insertion of another kind never moves. Every catalogue digest changes, so it needs a one-time golden migration with the approval the runbook requires; the S22 script `verification/canonical-digest/migrate_golden.py` is the model, and its partition check (what was equal stays equal) is the safety net. Value: diagnostics; cost: one digest event.
3. *Name everything in the catalogue*: the same digest event, a larger edit, the best diagnostics.

**Terminology still to decide.** "Frozen" still appears for the generated form in comments, the wire documentation (`ActorAction.id`), Go test helpers and the design record ("frozen composite"). It is a lesser instance of the same problem, left because the proto comment is generated into the committed Go stubs. `ExternalRun.Legacy`, `LegacyCompletion` and `WorkloadReport` name the completion of a workload with no typed plan; that is a different use of the word and a wire name, and is recommendation 8.

## 8. Receipts: representations, abstractions, separation and integrity

### Two read receipts

| | `ActorReadReport.Read` | `NamedLogReadReport.Read` |
|---|---|---|
| Keyed by | `ActionId` | the name of a witness of the definition |
| Carries | topic, partition, offset, key, value per record; isolation; kind (`READBACK`, `READ_TOPICS`, `READ_WINDOW`, `NO_COMMITTED_RECORDS`); elapsed time | partition, isolation, elapsed time, values only |
| Wire family | `reads` | `logs` |
| Judged by | a statement of the definition (`ActorReadOracle`) | `NamedLogReadReport.compare`, called by `StepScenarioRunner` after the assertions, comparing the values with the log the witness holds |

They report the same thing: what a client read from a partition. They differ in how they are keyed and in who judges. The second is produced for a `ReadValuesWindow` whose `logWitness` names a witness. Its judgment, "client read agrees with <witness>", is added to the verdict by the runner and is not an assertion of the definition: nothing in the digest states it except the request's `logWitness` field, which the S21 classification calls a coordination field. That is the shape S13 and S21 removed everywhere else (an obligation implied by the request, judged where an author cannot see or change it), and it is the only place I found where a verdict-bearing comparison is not in the definition's assertion list (found by reading the runner, not by a systematic search for others).

**Proposal (recommendation 3).** One read receipt, keyed by action, carrying offsets; the agreement with an independent witness becomes a statement of the definition (`ActorReadOracle.Window` naming the witness), judged like every other read. Wire-breaking (the `logs` family is removed, ADR-0017 reviewed breaking change) and it changes the digest of the revisions whose window names a witness. Value: one receipt family, no implicit judgment, offsets in the evidence of a window.

### Redundant abstractions

- Two acknowledgement receipts (section 4): the synchronous send and the queued send. `QueueProduce` and `AwaitAcks` keep a control-lane receipt that names no topic, so they cannot take a `TopicRef` (S17), and a send is reported in one of two shapes depending on how the plan queued it. Merging them is a wire change (recommendation 4) and it unlocks the named topic for queued sends.
- Ten operation-specific oracles, each with its own receipt record, for operations that the generic families do not state. The record justifies each; the pack does not ask for their removal, and notes that they are where "protocol specificity" has become "recipe specificity" in the vision's sense (a probe pair, a scoped multi-topic exchange, a share coordinator lookup).
- `ClientOperationOracle` states, per send, `ACKNOWLEDGED` or `FAILED` (S13), and the same words mean "completed as the action says" and "the client saw an error" for a transaction transition (S14): kept on purpose to leave the S13 wire alone, and a vocabulary a new author has to be told about.

### Request, actual and expectation

Enforced, not only designed: an architecture test refuses a request that states its answer, a classification row exists for every field of the vocabulary, and the set of types that carry an expectation is empty. Exceptions to state: (1) the implicit read comparison above; (2) `ExternalFinish` and the other external actions are requests whose answer is the definition's `ExternalValues` statement, but their receipts are admitted per action only since the eighth tranche, and the external lane as a whole still reports one completion that the engine can bound in time and cannot attribute interval by interval.

### Receipt integrity

What holds, with the test that holds it:

- A receipt is admitted for exactly the action it names and the actor that performs it, against the plan's order, by one function (`ActorReportContract.admit`) that the host calls per receipt and the engine calls per Java invocation; a missing one is `Invalid` (`ReceiptReplay` in `ManagedQualificationTest` removes and shifts each).
- A cumulative Java snapshot cannot replace an admitted observation (`AdmittedClaims`, `OperationBindingTest`; red observed).
- Elapsed time is the engine's own measurement (`IntervalReport`), which a consumer cannot send.
- `Observed` states that nothing is required of an answer and still requires the receipt (host row C284 and its Go counterpart).
- A failed send, a refused commit and a wrong answer are honest observations, judged `Failed`, never an invalid report.

What is weaker:

- A receipt is a claim. The producer identity of a `Began` receipt is read reflectively from the pinned client on 3.9 and is absent on another series; it is judged against the broker's trace, never taken as evidence.
- A binding builds domain receipt records itself, with validating constructors; a binding that builds the wrong family is refused at admission, but nothing guides a binding author to the right one (recommendation 7).
- The implicit read comparison (above).

## 9. Java and remote divergences

Classes: *intentional* (the two idioms differ and the semantics do not), *temporarily incomplete* (the end state is the same on both and one side lacks it), *unsupported by design* (neither surface offers it, and says so).

| Divergence | Java | Remote | Class | Reason |
|---|---|---|---|---|
| Native `Workload<R>` and `NativeAssertion` | yes | no | intentional | Callbacks are never serialised. |
| Synchronous `run(request, bound)`, the JUnit adapter | yes | no | intentional | A remote run is a resource with a stream. |
| Typed `Arguments` | typed builder | `map<string,string>` canonical text | intentional | Wire parameters are textual by contract. |
| `RunPolicy.cleanupBound` | settable | host constant | intentional | Remote cleanup is host policy. |
| `Preflight.Depth` | structural or target | target when a target is sent | intentional | The host owns the registry. |
| Binding receipts | cumulative snapshot, admitted after each invocation | one receipt per invocation | intentional | One admission function and one verdict; the cumulative snapshot may add and never withdraw. |
| Binding transport faults (loss, redelivery, fencing) | none, in process | specified and tested | intentional | A stream can drop; a JVM call cannot. |
| Controller endpoint for a binding | `Capabilities.withControllerEndpoint()` | `BindingDeclaration.controller_endpoint` with its feature | none | Negotiated alike; no backend presents an endpoint, so both refuse at preflight. |
| Untyped external completion | `ExternalRun.Legacy` | `LegacyCompletion` | intentional, name under review | Completion of a workload with no typed plan; no remote binding (recommendation 8). |
| `IntervalReport` | in the evidence | no wire form | unsupported by design | The engine's own measurement; nothing for a consumer to send. |
| Result-bearing mutations beyond five kfake kinds | refused | refused | unsupported by design (#57) | No other backend reports a result. |
| `FaultApplied.errorOrigin = BROKER` | representable | representable | unsupported by design | No backend reports it and nothing is advertised. |
| Go session helper and Go bindings | not applicable | generated by the consumer from the pinned `remote.proto`; the reference session loop is test-owned and carried in the pin | intentional | Pre-release: there is no published Go SDK (consolidation 16.2); the pin carries the bindings and session machinery for pinned acceptance. Publication remains a separately authorised act. |
| Recipes a Java client cannot perform (ungrouped subscription, minimum metadata refresh age, per-request throttle) | refused at preflight with the blocker named | the Go reference binding can perform some | not a divergence of the API | The contract is the same; qualification of a recipe requires both surfaces to have performed it. |

The earlier table in design section 12 listed rows as incomplete (action identity, run events, `endpoints_published`, tracked faults, the Java digest, the backend implementation version, the catalogue vocabularies) that the code has closed; they were removed from it in this branch.

## 10. Recommended changes, ranked by value

Each item is a recommendation. None is made here. The decision the owner would need to make is stated with it. "Digest event" means the golden file changes and the runbook's approval rule applies; "wire-breaking" means an ADR-0017 reviewed breaking change.

1. **Publish named extension points in the catalogue (opt-in per recipe).** Value: the only way the compose workflow of the vision works on a catalogue experiment, and it removes the recipe knowledge a consumer writes today (`generated(5)`). Cost: new revisions for the recipes that adopt it; no wire change. *Decision:* which recipes first; whether descriptors list slots; approval of the digest changes of those revisions.
2. **One authoring surface for an operation and its statement.** Value: halves the authoring statements, removes the 330 position-index pairings, refuses an unjudged operation where it is written; the golden digests must stay identical, which is a test, not a hope. Cost: a mechanical migration of 52 catalogue files; no wire change. *Decision:* approve the API shape (the sketch in section 5 is not a proposal of names) and the migration.
3. **One read receipt, and the named-window comparison as an assertion.** Value: removes the only implicit judgment and a receipt family. Cost: wire-breaking and a digest event for the revisions whose window names a log witness. *Decision:* approve the breaking change and those digest changes.
4. **One acknowledgement receipt.** Value: a send is reported one way, and `QueueProduce` and `AwaitAcks` can take a `TopicRef`, which starts the remaining S17 work. Cost: wire-breaking, a digest event for the revisions that queue. *Decision:* approve; then decide whether the consumer and group actions take a topic (the #359 question).
5. **Readable generated ids (`<kind>-<n>`), or names throughout the catalogue.** Value: diagnostics that say `produce-2`, and the end of the "frozen" vocabulary. Cost: a digest event for every revision, one golden migration. *Decision:* approve a second migration, or keep `#<n>` (recommendation 1 does not depend on it).
6. **Distribute the session machinery of a remote binding.** Value: every remote consumer today writes about 780 lines (`binding.go`, `journal.go`) before its first operation; the vision asks for usable protocol bindings. Cost: a generated or published helper; publication is a separately authorised act. *Decision:* a generated helper in the pin, a published module, or the documented reference only.
7. **A receipt recorder for a Java binding.** Value: a binding reports through one object and cannot build the wrong family; today it constructs three families and two kinds of acknowledgement. Cost: additive, authoring level. *Decision:* approve the addition; it is independent of 3 and 4 and easier after them.
8. **Decide the untyped external completion.** `ExternalRun.Legacy`, `LegacyCompletion` and `WorkloadReport` serve a workload with no typed plan, which has no remote binding. *Decision:* keep it as a first-class form and rename it (wire-breaking), or remove it; the pre-release rule favours removal if nothing in the catalogue needs it.
9. **The version-to-shape rules in six action constructors.** Either build a registry of request shapes by version and move the rules into it, or record each as an intentional exception and add an architecture test that forbids a new version literal in a constructor. Value: closes the S20 done-criterion honestly. *Decision:* which.
10. **The response count with a partition scope.** S19b retained `PartitionResponseWindowOracle` with its reasons; extending `CountOracle` would not retire it. Value: low. *Decision:* record the retention as final and close the item.
11. **Ratify or re-set the ergonomic targets.** Reuse in Java (8 against 6), native authoring (33 imports against 25) and the binding's size (123 against a recorded 99) miss their targets. *Decision:* accept the figures as the baseline for S22, or direct a change; the pack does not move a target to fit a number.
12. **A derivation that declares a topic of the cluster.** Value: lets a derived variation add a second topic (S17 gap 1). Cost: a wire change of `ComposeScenario`. *Decision:* approve, or accept that a second topic is an authored definition.

Items 1 and 2 are independent of the others, additive in behaviour and verifiable by the golden file, and are where a real consumer would feel the difference first.

## 11. What this pack did not do

- It made one change, the identity rename of section 7, and its documentation.
- It did not perform the qualification work that the gap audit lists as doable but large (a real topic-ID Fetch consumer, a transactional group client, the throttle probes at Fetch and Metadata, now doable on the merged probe-family infrastructure, the named topic of the remaining actions): the audit note in the design record states each with its reason.
- It did not run the real-Kafka conformance, the pinned-artifact reruns or the remote-host distribution beyond what the branch's build runs.
- Its measurements are of the head named above; S22 repeats them on the pinned artifacts, and a change to a workflow's source changes them.
