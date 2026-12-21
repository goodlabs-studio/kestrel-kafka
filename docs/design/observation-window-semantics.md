# Proposal: observation completion in catalogue scenarios

Status: **direction reviewed, public contracts not decided.** It concerns how the portable workload vocabulary expresses observation (and one field of the versioned `kestrel.remote.v1` surface, ADR-0017, Experimental), so any new action, field or backend evidence is the owners' decision, not an implementation detail. Nothing public is implemented. Tracked by #494.

This investigation supports the [fast-execution product requirement](../policy/PROJECT_VISION.md) and [acceleration design direction](accelerated-scenario-execution.md). Keep these semantic corrections separate from any future clock or client changes: eliminating an unnecessary wait does not authorize shortening a sustained observation or moving a witness before its causal boundary.

## The problem

`ReadValuesWindow(partition, isolation, values, durationMillis, optionalValues, logWitness, topic)` is declared by about two dozen recipe steps of the catalogue (26 windows across the 119 definitions the consumer's suite instantiates). Its implementations read the partition **until the window's full duration has passed**: after every poll they check that nothing unexpected or duplicated has arrived, and compare the complete list with `values` when the window closes. They never return earlier, even when every expected value was read in the first second. That is now an obligation the engine enforces rather than a habit of the executors: it measures the window around the invocation on the run's clock and a window that returned earlier is `Invalid` (slice S16). The Java native executor (`KafkaActorSession.window`) does the same, and the action's own documentation says so.

Some recipes use a window for what it was not designed for. `produce.acknowledgment-modes` says its windows "wait for actual data visibility before advancing". Others are deliberate: a four-second window for a read-committed reader behind an aborted transaction shows that a record stays invisible.

## What it costs

Per-action timing of the slowest plans of the Java executor's exhaustive run against kfake, and of a consumer's protocol suite on CI, show the same thing: almost all of the time of the slowest plans is spent inside `ReadValuesWindow` (windows of 20 and 30 s), plus one 44 s wait for a consumer to rejoin (below). Every other action of those plans, including produces, transactions, fault injection and leader moves, takes a second or less. The cost is not backend provisioning, orchestration or Kafka execution. It is what the definitions ask the actor to wait for.

Declared window time across the 119 definitions the consumer's suite instantiates: 332 s in windows that name a backend log witness (`logWitness` set), 91 s in windows that name none; windows of 20 s or longer are 87 % of it. The time is not idle: the actor polls throughout, so it cannot be told from work in a trace. Declared time is an upper bound on what could be saved, not a forecast of it.

## A correction to the earlier version of this proposal

An earlier version argued that for a window that names a log witness "the elapsed time adds nothing the witness does not already give", because an extra record written after the actor stopped reading would make the witness differ. That holds only if the witness is read **after** the extra record can have been written. Where the witness runs immediately after the window, finishing the window earlier moves the witness earlier too, and a late effect (a retried Produce, a transaction resolving, a released hold) can then arrive after both. Several catalogue recipes exist precisely to catch such effects. So the claim is withdrawn: **the justification for ending an observation early is the assertion's causal scope, not the presence of a witness.**

## Observation obligations

Establishing that something happened, that a bounded piece of state is complete, and that something did not happen over time are different assertions, not different performance settings. A definition has to say which it makes.

| Obligation | Ends when | Must never |
| --- | --- | --- |
| **A. Eventual satisfaction**: the required values become observable before a deadline | the obligation is satisfied, then promptly (see the note below) | run on after it is satisfied beyond the batch processing, evidence admission and cleanup that satisfaction itself needs, or pass without it |
| **B. Complete observation of bounded state**: the records within a justified state boundary have been completely seen | the specified state has been observed; activity outside the boundary may legitimately continue | treat "the current end offset or LSO was reached" as proof that no effect **within the assertion's scope** is still to come |
| **C. Sustained temporal observation**: no forbidden effect occurs throughout an interval | the interval expires, or at once on a violation | succeed early because nothing has appeared yet |

Absence over state (B) or over time (C), exact cardinality and duplicate detection are discharged by B or C, never by A. An **observed rejection or explicit error verdict** (a response carrying an error code, a client exception) is different: it is a positive observation, an instance of A, not an absence. A recipe that asserts "the write was refused" waits for the refusal and may end when it arrives.

*Prompt completion.* "Complete promptly once satisfied" is compatible with finishing the poll batch in hand, admitting the evidence the observation produced, and closing the reader. It is not compatible with a fixed remaining interval.

## Existing independent-reader primitives, and the vocabulary's real gap

`AwaitValues(actor, values, timeoutMillis, exact)` waits on the values received by a **live group member** actor. It cannot serve a plan whose actors are wire or producer actors (`produce.acknowledgment-modes` has only wire actors); adding a member adds JoinGroup, Heartbeat and Fetch traffic that the plan's traffic oracles would see.

`Readback(isolation, records)` and `ReadTopics(isolation, topics, timeoutMillis)` are the independent-reader actions that already exist. Both use `readExpected`: a fresh assigned reader, seek to offset 0, explicit isolation, **completes as soon as every expected record is consumed**, and checks each record's offset, key and value. They are already eventual satisfaction on an independent reader.

| Requirement | `Readback` | `ReadTopics` | `ReadValuesWindow` | `AwaitValues` |
| --- | --- | --- | --- | --- |
| Independent assigned reader, from offset 0 | yes | yes | yes | no (a live member) |
| Explicit isolation | yes | yes | yes | no |
| Completes when satisfied | yes | yes | no (full interval) | yes |
| Deadline | fixed 30 s in the Java executor | declared | declared (also the observation length) | declared |
| Offset and key checked | yes | yes | no (values only) | no |
| Optional values | no | no | yes | no |
| Named log-read receipt (feeds a witness oracle) | no | no | yes, when `logWitness` is set | no |
| Not a proof of absence after the prefix | stated in `Catalogue.Readback` | same | n/a | n/a |

**Consequence.** For a window with no `logWitness` whose values are a predictable prefix (offsets and keys known), `Readback` already expresses the obligation, and no new action is needed. A new action is justified only for what these cannot say: **optional values and a named log-read receipt**, which several witnessed windows (the native-producer windows, the final window of the acknowledgment-modes recipe) use. That narrower gap, not a general lack of a positive primitive, is what an `AwaitLogValues` would have to close, and it should be added only if the existing actions cannot be extended compatibly to close it.

**Measured, provisionally.** An authored variant of `produce.acknowledgment-modes` in which its three unnamed visibility windows are `Readback` passed all 13 of its assertions, including every exact-acknowledgment oracle (acks 1, 0 and -1), every extent invariant and the final log comparison, and took 24.3 s against 82.2 s for the unmodified plan (one run each; the fourth window, which names a witness, was left unchanged). This is now `produce.acknowledgment-modes` revision 2 (revision 1 is retired; see the lifecycle in [remote-catalogue.md](remote-catalogue.md#catalogue-revision-lifecycle)). Its first three visibility waits are `Readback`; the fourth window, which supplies a named log-read receipt, is unchanged. Revision 2 passes on kfake in 24.2 s in a second run.

## What "satisfied" means: matching semantics

A and its existing spellings disagree at the exact point that matters. `Catalogue.Readback` is documented as a "consumer-visible prefix obligation, not authoritative backend evidence or proof of absence after the prefix", yet `readExpected` fails with "unexpected readback record" if a record for a partition arrives **in the same poll batch** after that partition's expected records are exhausted, and never sees one that arrives in a later poll. Whether a duplicate or extra record fails the observation therefore depends on where the client's poll boundary happened to fall. A contract must define it instead. The proposal:

- Satisfaction is positional: the reader has consumed, in offset order, exactly the declared records (offset, key, value), per partition.
- A record **before** satisfaction that differs from the declared record at its offset (including a duplicate of an earlier value) fails the observation: it is a mismatch, not a delay.
- A record **after** the last declared record, in the same batch or a later one, is outside the obligation. The observation neither accepts nor rejects it; absence of further records is B or C, judged by an oracle or a witness. The executor must not fail on it, and must not silently discard it either: it is retained in the observation's evidence so that an oracle can judge it.
- A deadline reached without satisfaction fails with the missing records named, never a harness timeout.

This changes today's executor behaviour for extras in the same batch, so it is a contract decision for the owners, with a migration note, not a refactoring.

## Scoped completion evidence

Two concepts were conflated in an earlier version, and must be kept apart.

- **Bounded-state completeness**: all relevant records within a specified boundary have been observed. Activity outside the boundary may continue. Nothing requires every actor to close or every transaction to resolve: an assertion about the committed prefix of a partition can be made while another transaction is open, and that transaction is part of the intended experiment.
- **Causal experiment completeness**: nothing outstanding **within the assertion's scope** can invalidate the witness that follows.

Completion evidence is therefore relative to an explicit scope. The candidate scopes, listed so that the smallest abstraction can be found rather than to propose six APIs:

| Scope | Example |
| --- | --- |
| Operation | one Produce and its possible retries |
| Actor | every write submitted by one producer |
| Transaction | resolution of one transactional operation |
| Partition | relevant mutations of one log |
| Workload | all causally relevant workload effects |
| Session | all outstanding activity of the backend session |

A barrier must establish that nothing outstanding in the scope can invalidate the assertion, not that the whole Kafka environment is idle: long-lived Fetch requests, heartbeat traffic, intentional holds and response-less operations are legitimate and must not have to terminate.

| Evidence | Can establish | Cannot establish alone |
| --- | --- | --- |
| Expected values observed | positive visibility | absence of later duplicates |
| End offset reached | consumption through a log boundary | that no further write will land |
| LSO reached | consumption through a transactional visibility boundary | that no transaction is still to resolve |
| Workload completed | completion under the workload's contract | that no unrelated or outstanding effect remains |
| Scope's actors closed, scope's requests terminal, no hold of the scope pending, no scope transaction open, then an independent witness | the scope's own effects are complete | anything outside the scope |

**Gap in today's backend contract.** The settled response watermark (`/sessions/<id>/settled`) is, by its own documentation, not a stimulus-completion boundary: a connection the backend closed or reset, a request still being processed, and a response held, retained or withheld are not counted by it ([test-determinism, section 6](../development/test-determinism.md)). A scoped barrier would need defined evidence the backend does not offer today. It is a **separate architectural investigation**: the same barrier would serve fault synchronization, independent state witnesses and deterministic execution, not only observation, so it is not designed here as an observation option, and nothing in the first migrations depends on it.

## Representation options

| Option | Shape | Assessment |
| --- | --- | --- |
| 1. A distinct action for A on an independent reader | one new action in the sealed `Action` set and in `kestrel.remote.v1` | approved in principle **only for the gap above** (optional values, named receipt); not for what `Readback` already expresses |
| 2. A completion mode on `ReadValuesWindow` | one additive field | rejected: one action would carry two obligations and the field name would decide what an assertion means |
| 3. Composable observation policy | a new small model | deferred; the place to converge if B and C need combining, designed before B is added so that A is not later contradicted |

No option changes an existing definition by default: a recipe changes only when its author migrates it.

## What must hold for any migration

- **Existing semantics unchanged unless migrated.** A definition that is not migrated behaves as today.
- **An obligation is never converted into a pass.** If the evidence that would justify completion is incomplete or unavailable, the run is not passed: it waits to its bound and fails, or it is unsupported at preflight.
- **Bounded either way.** An observation that never completes ends at its deadline and fails.
- **The complete assertion is preserved**, not just the part the wait covered. A migrated recipe states which oracle or witness now carries each negative obligation the window used to carry, and a mutation shows it still fires **at the new timing**. For the acknowledgment oracle (`WireAcksOracle`), the absence of a response to an `acks=0` write is judged over the whole trace, not the interval between its two witnesses, and a test now fixes that (a response recorded after the later witness fails; the same witnesses without it pass; weakening the oracle to the witness window makes that test fail, which the existing checks did not).
- **A migrated recipe is a new revision.** Revisions are immutable, so a changed definition is a new revision; the superseded revision is then retired (its registration removed, so no sweep runs it and a request for it is an unknown revision), once the replacement is qualified and known consumer references are addressed. See the catalogue revision lifecycle in [remote-catalogue.md](remote-catalogue.md#catalogue-revision-lifecycle).
- **Oracle and execution are verified separately.** A test of an oracle on constructed evidence does not show that the optimized execution still collects the evidence the oracle needs. For `acks=0`, one test fixes the oracle (a response after the later witness fails) and another applies the same late response to the evidence of a real run of the migrated recipe, which passes unmutated and fails mutated; weakening the oracle to the witness window fails both.
- **Documented.** The semantics of every observation primitive are written in `portable-workload-contract.md`.

## Incidental client timing

Not every wait is observation. One 44 s wait in the exhaustive run is a native consumer rejoining after an `UNKNOWN_MEMBER_ID` Heartbeat error (`consumer.live-unknown-member`).

**Mechanism, from the run's trace and kfake's source.** After the injected error the client sends JoinGroup, which is answered at once with `MEMBER_ID_REQUIRED`; it sends JoinGroup again with the issued id, and that second JoinGroup gets no response for 44 s (revision 1) or 10 s (revision 2), then SyncGroup, Fetch and LeaveGroup follow with no FindCoordinator, which is the recovery the plan asserts. kfake's `rebalance()` completes at once only when every existing member has rejoined, and otherwise waits; the stale member leaves only when its session timer fires (`atSessionTimeout`, `expireSession`), and the 300 s rebalance deadline is never reached. So the hold tracks the member's session timeout, which is the Java consumer's default 45 s unless the plan states one.

**Contract.** `Actor` already carried `sessionTimeoutMillis` and `heartbeatMillis`, the executor already applied them independently of `group.instance.id`, and the host already requires `scenario.external-intervention.v1` for any actor that declares them. The restriction was only `Actor`'s validation. Membership identity and consumer timing are now independent: a dynamic member may state its timing without an instance id (`Actor.timedConsumer`), session and heartbeat are stated together, and a static member still has to state its timing. The remote field comments say the same. No new field, feature or wire message was added; a remote consumer that implements the feature applies the timing as declared, which is a clarification of that Experimental feature rather than a new capability.

**Result.** `consumer.live-unknown-member` revision 2 states a 10 s session timeout and 3 s heartbeat (the usual one-third ratio, with room for a stalled runner) and ran in about 14 s instead of about 49 s on kfake, passing through the Java executor and the remote host, with the same injected error, the same recovery and the same traffic bounds. One run each; provisional. Whether the revision 1 registration is retired is the catalogue lifecycle decision for that recipe.

A shortened timeout must not change the behaviour under test: a scenario that verifies session expiry, delivery timeout or transaction expiry keeps its real timeouts, and a scenario whose recovery order depends on the timeout must still prove the intended error and recovery. A wider typed timing configuration, with producer delivery, request and retry settings, is not proposed: the existing fields suffice, `Actor` already has many components, and any further representation must respect canonical definition digests, remote encoding and provider capability contracts.

## Adversarial acceptance scenarios

Each is a Given/When/Then that an implementation must satisfy, and each has a mutation that must make it fail.

1. **Late duplicate after the expected values.** Given an idempotent producer whose acknowledged Produce response is lost and retried, when the expected values are observed and a duplicate of the first record is then appended before the workload completes, then the run fails on the exact-log assertion. Mutation: end the observation at the first complete read and take the witness at that instant; the duplicate must be shown to escape, which is why the witness waits for scoped completion evidence.
2. **Late duplicate after an offset boundary was captured.** Given the end offset is captured and reached, when a delayed retry then appends a record, a completion justified only by the offset boundary is not accepted for this recipe.
3. **Outstanding retry or transaction in scope.** Given a retry or an open transaction **of the asserted scope** that can still change observable state, an observation of kind B does not complete until its terminal event, or its resolution and the LSO advance.
4. **Expected values visible late but within the deadline.** A completes when they appear and passes; if they do not appear by the deadline, the run fails on the missing values, not on a harness timeout.
5. **Authoritative witness incomplete or unavailable.** The run is never passed (unsupported at preflight, or failed at its bound). This has its own test because it is the case that fails silently if the evidence is assumed.
6. **Transactional visibility.** Given a read-committed reader and a transaction whose commit marker is not yet written, data records present but the marker absent are not visible and A does not complete; when the marker is written they become visible and A completes.
7. **Sustained observation is not shortened.** For C, when nothing forbidden occurs the observation runs its full interval; when a forbidden record arrives at any time within it, the run fails at once.
8. **Unexpected record in the same poll batch as the final expected value.** Behaves as the matching semantics say (outside the obligation, retained as evidence, not discarded and not failed by A), never according to where the poll boundary fell.
9. **Duplicate observed before satisfaction.** A repeated value at a later offset before the prefix is complete is a mismatch and fails, as declared.
10. **Cancellation during observation.** The observation is classified as cancelled, never Passed.
11. **Unsupported observation action in an older provider.** Rejected explicitly before execution (preflight), never run as something else.
12. **Delayed illegal response to an `acks=0` write.** The acknowledgment oracle fails the run wherever the response is recorded relative to the witnesses (fixed by a test; see above).
13. **Bounded read while an unrelated transaction stays open.** Completes if that transaction is outside the obligation's scope, and does not wait for it.
14. **Shortened dynamic-member timeout changes recovery order.** The scenario still proves the injected error and the recovery it was designed to prove.

## Order of work

Not every improvement waits on the hardest design.

1. **Existing-primitive review**: `Readback` and `ReadTopics` against every window of the acknowledgment-modes recipe. Done for the three unnamed windows (above); the fourth, which supplies a named log-read receipt, is separate and stays a window until a receipt-capable primitive exists.
2. **Migrations that existing contracts already allow**, each with its complete obligation preserved and a mutation, individually approved. Done: the three unnamed windows of `produce.acknowledgment-modes` (revision 2).
3. **Dynamic consumer timing** decoupled from static membership, with the unknown-member recovery verified. Done (revision 2 of `consumer.live-unknown-member`).
4. **The missing eventual-satisfaction capability** (optional values and named receipt), only if the existing actions cannot be extended compatibly.
5. **Scoped causal completion evidence**, as its own architectural investigation.
6. **Wider classification and migration**, measured, with Java and remote qualification both enforced.

Report two numbers separately throughout: the time currently spent in observation, and the time that proves realizable once windows are migrated. This document claims no saving beyond the measurements stated above.

## Follow-up work

The implemented increment (#494) is the migrations and timing change described above. The open questions are tracked separately: scoped causal-completion evidence (#495), batch-independent matching semantics for positive observation (#496), classifying and migrating the remaining observation waits, including bounded-state observation and any named-receipt capability (#497), and consolidating the pinned catalogue counts (#498).

## Not decided here

Whether and how a named-receipt eventual-satisfaction capability is added, the matching semantics' migration, the scoped completion evidence and its backend contract, and any wider client timing representation. No wire field changes with this document.
