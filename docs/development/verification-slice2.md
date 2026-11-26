# Verification of slice 2 (#56, merged at 8d039a0)

Verification and hardening of the capabilities merged at `8d039a0` (per-group error scope, OffsetCommit partial `-1`, `include_pending`,
the hold that answers with a typed error, the `api-10` broker cell, retained responses). Branch `56-verify-slice2`, worktree
`.claude/worktrees/verify-slice2`. Nothing here is a refactor: a defect is fixed only where a test showed it, and what was missing is a
test, a negative control or a wording. Every verdict below names the test that was run, not the code that was read.

Commands (PowerShell, Gradle; Go from `kestrel-backends/kfake` after `:kestrel-backends:kfake:generateGoWire`):

```
go test ./adapter/control/ -run '<name>' -count=1 [-race]
KESTREL_PENDING_RACES=400 go test ./adapter/control/ -run 'TestArmingARuleAsAParked|TestAParkedFetchWhose|TestARuleThatIncludesPending|TestADisarmed|TestClosingTheSessionWhileAFetch' -count=10 -race
bash negative-controls.sh                       # in kestrel-backends/kfake, on a clean tree
.\gradlew.bat :kestrel-tests:kfake-backend:test --tests '*KfakeBackendContractTest*' '-Pkestrel.pin.bash=C:/Progra~1/Git/usr/bin/bash.exe'
.\gradlew.bat :kestrel-tests:backend-contract:test :kestrel-adapters:grpc:test --continue '-Pkestrel.pin.bash=...'
```

## 1. `HoldRequest.answeringWith(error)` against the original frozen answer

**Verdict: faithful for the one original that uses it (ORKA `TestStaleNotLeaderAnswerDoesNotRedirectLaterProducesToOldLeader`, Z-11).
It is not a retained native response, and it was never meant to be: the original is not one either.**

What the original does (`internal/fakekafka/ops_ghtz_faulted.go`, `HoldFaultedResponse`): kfake's own handling of the request is *skipped*
("the request is never applied to the cluster at all, so the held reply is purely the synthesized error"). The control function sleeps the
request; on release it builds, from the request alone, an error for every entity the request named (Produce: every partition with
`BaseOffset`, `LogAppendTime` and `LogStartOffset` -1; OffsetCommit: every partition; Heartbeat and EndTxn: the response's error code) at
the request's version, and writes it. No throttle, no leader hint, nothing read from cluster state. Its only user is Z-11 on Produce.

| Dimension | Original | `answeringWith` (kfake backend) | Equal |
|---|---|---|---|
| Is the request applied natively before the freeze or at release | never | never (a released hold that answers is answered by the executor; kfake never sees the request) | yes |
| State effect (was the record appended) | none | none: the end offset stays at the other client's record (`TestAHeldProduceThatIsToBeAnswered...`, and the Java contract through an independent state witness) | yes |
| When the answer is formed | at release, from the request alone | at release, from the request alone | yes |
| Content of the answer | code on every entity; offsets -1; throttle 0; request's version | code on every entity; `BaseOffset`, `LogAppendTime`, `LogStartOffset` -1; throttle 0; request's version (decoded off the wire in `TestTheAnswerOfAHeldProduceHasTheFieldsOfTheOriginalFrozenAnswer`) | yes |
| Leader hint | none | none | yes |
| Causal order: hold, leader move, a second client learns the leader, release, delivery | as written in the scenario | reproduced with real franz-go clients in `TestZ11TheStaleNotLeaderAnswerDoesNotRedirectLaterProducesToTheOldLeader`: the victim's record is absent from the log while held, the moves and the other client's Produce happen under the hold, the victim recovers by retrying, the log is `warm, learn-new-leader, stale-victim, after-release`, and every Produce after the release reaches the new leader | yes |
| Overlapping rules | the hold is its own control | unchanged: the earliest armed rule decides (not touched) | n/a |

Where it differs, and why it is not material for Z-11: the original covers Produce, OffsetCommit, Heartbeat and EndTxn; the cell
`fault.before-apply.hold.api-N.answer-error` is advertised for Produce (0) and OffsetCommit (8) only. A Heartbeat or EndTxn original would
need its own cell and contract evidence (none exists in the corpus: Z-11 is the sole user). A retained *native* response
(`WithholdResponse`) is a different mechanism with a different state effect (the request *is* applied) and is the right one for the
late-genuine-answer class; the two are not interchangeable and the contract names say which is which.

No defect was found and no mechanism change was needed. The synthetic pre-apply rejection under the existing hold lifecycle is the
original's mechanism. Tests added: `adapter/control/hold_answer_z11_test.go` (two tests). Z-11 is therefore migratable on the hold that
answers (the ORKA ledger row is ORKA's to update).

## 2. `include_pending` (Fetch; `RequestSelector.includingPending`, control 9, remote `include_pending`, kfake patch 5)

Design as read and then proven: a Fetch that may park is remembered by the engine (`pend`); when kfake wakes it (data or wait end) the
controls registered with `ControlKeyOnWake` are given it again with `Woken() == true`; the engine hands it only to rules that asked and
were armed after the request arrived (`a.seq > armedThrough`), counted once, with no second `RequestObserved`; the executor then answers
it in the same turn. kfake parks a Fetch once (`w == nil`), so a wake happens at most once per request.

| Property | Test | Result |
|---|---|---|
| Armed while parked, asks: answer is the fault, no records, observed once, one `FaultApplied` at before-apply for that request | existing `TestARuleArmedWhileAFetchIsParkedAnswersThatFetchWhenItIsCompleted` | pass |
| Default unchanged: a rule without the flag does not act on a parked Fetch and stays armed | existing `...DoesNotActOnItUnlessItAsksTo`; and in the race test with `include_pending=false` | 400 iterations, 0 faulted |
| Armed before arrival counts the Fetch once (not again at wake) | existing `...CountsItOnceWhenItWakes` | pass |
| Arming exactly as the Fetch completes; wake concurrent with arming | `TestArmingARuleAsAParkedFetchCompletesAnswersTheFetchExactlyOnce` (sweeps the relative timing of the arming and the completing Produce by up to 3 ms either way) | 10 x 400 iterations under `-race` (4000 per variant): 171 faulted / 229 genuine in one 400-run, so both orders occur; every iteration: one observation, exactly one response written, at most one fault, and the answer and the trace agree (code 70, no records, one `FaultApplied` or code 0, records, none). Never both, never two |
| Adopted Fetch counts as an occurrence, once | `TestARuleThatIncludesPendingRequestsCountsEachAdoptedFetchOnce` (two parked Fetches, a single-fire rule armed after both, one Produce wakes both) | exactly one is faulted, one `FaultApplied` in all |
| Disarm while parked | `TestADisarmedRuleDoesNotActOnTheParkedFetchItWasArmedWhileParked` | genuine answer, no fault |
| Session close while parked | `TestClosingTheSessionWhileAFetchIsParkedWithAPendingRuleLeavesNothingApplied` | the client is not left waiting, no fault delivered or recorded |
| Connection loss of the parked Fetch's client | `TestAParkedFetchWhoseClientIsGoneIsNotAnsweredTwiceAndTheRuleCountsItOnce` | see "Findings" |

Findings (no defect needing a code change; recorded as known behaviour):

- **A parked Fetch whose client has gone is still adopted.** kfake does not cancel a parked Fetch when its connection closes, so a rule
  armed afterwards with the flag is offered it at the wake: a `FaultApplied` is recorded for that request, no `ResponseWritten` follows
  (no write on a closed connection), and the rule's single fire is spent on a request nobody can receive. At most one fault and one
  response are recorded (asserted). A scenario that arms a pending-aware rule after its client abandoned a long poll would see the rule
  consumed; the trace shows it (a `FaultApplied` with no response). Closing it would need the engine to know the connection is gone
  (the transport knows); not done, because it changes what a rule is counted against and nothing in the corpus needs it.
- **Occurrence order is by wake, not by arrival.** An adopted Fetch counts at its wake, so a Fetch that arrived after the rule was armed
  and woke first can be the rule's occurrence 1 although the parked one arrived earlier. Documented in ADR-0005 terms: a rule acts on
  the requests that arrive after it is armed, plus, with the flag, the pending ones when they complete.
- **A real gap in the contract was found and fixed.** `PendingRequestContract` did not assert that the parked request got exactly one
  response and one fault; a double that answered with the fault and then wrote the data as well passed it (the new negative control
  `ANSWERED_TWICE` first slipped through). The contract now asserts one `ResponseWritten` and one `FaultApplied` for the parked request.

## 3. G21 per-group scope

**Verdict: genuinely group-scoped; unaffected groups verified by independent state witnesses.** Matching is on the request's group set
(`req.GroupID` or `req.GroupIDs`, `keysFor`), the entry rewrite touches only the selected group's entry.

- Existing: a batched OffsetFetch v8 of `ga, gb, gc` with a `gb` rule fails only `gb`'s entry (error, no offset), `ga` and `gc` report
  their own offsets, request order kept; a rule of an absent group never matches; a whole-request error selected by one group answers
  every group; a per-group error on a batch of one is that group's error; and `TestAMixedBatchOnTwoBrokers...` (the v8 original: A and B
  coordinated by the asked broker, C by the other: A genuine, B per-group error, C `NOT_COORDINATOR`).
- Added (`group_scope_verify_test.go`): a batch naming `ga` and `gc` only is unmatched, does **not** consume the rule (a later batch naming
  `gb` fails `gb` alone), and the committed offsets of all three groups are read back through single-group requests (`ga` 10, `gb` 11,
  `gc` 12: no group's state altered); on OffsetCommit a `gb` rule fails `gb`'s commit and does not apply it while `ga`'s and `gc`'s
  commits before and after are applied (independent reads: 20, 11, 22); a batched FindCoordinator v4 is matched by any group it names and
  a batch naming none of the rule's groups is genuine.
- Negative controls (`negative-controls.sh`): a selector that does not search the batch, and one that matches every group, each fail four
  Go tests.

## 4. G07 retained hold: release, write attempt and receipt

The ADR text was already careful (ADR-0006 `ResponseWritten` "does not mean the client received it"; ADR-0015 amendment "`RELEASED`
says the response left the hold, never that it was delivered"; `ResponseDelivery` "a claim about its socket and never about the peer";
ADR-0017 reader rules "only a consistent `WRITTEN` is a hand-off to the socket, and never receipt"). Grepping every ADR, proto comment,
Java and Go doc comment and contract text for delivery language found these overclaims, now fixed:

- `RetainedResponseContract`: "a response not delivered" and "the response was not delivered" now say what is evidenced (the write was
  not recorded `WRITTEN`; no write of the response is claimed).
- `EventTrace` (message of the invariant it enforces): "nothing is delivered on a terminated connection" is now "no write is claimed on a
  terminated connection"; the matching comment likewise.
- ADR-0018 section on identity: "the writer says what was delivered" is now "what was written to the socket (never what the peer
  received)".
- ADR-0015 amendment gained an explicit paragraph, "Three facts, never conflated": (a) the *release* of a retained response, (b) the
  *delivery record* (the one write attempt on the backend's own socket; `WRITTEN` is every byte accepted), and (c) *receipt by the peer*
  (for ORKA, the proxy reading the answer), which the backend cannot observe and which only the peer's own witness proves.

The field name `delivery` and the type names `ResponseDelivery`/`HoldOutcome.delivery` are kept: renaming a wire field is a compatibility
change, and every definition of them states the socket-only meaning. The contract method
`aHalfClosedPeerIsReadAsAClosePeerAndWhatItReadsIsNeverClaimedAsDelivered` negates the overclaim and is kept.

## 5. Skipped tests of the backend contract suites

Accounted for all: **KfakeBackendContractTest 353 run, 14 skipped, 0 failed; `:kestrel-tests:backend-contract:test` 890 run, 71 skipped,
0 failed; `:kestrel-adapters:grpc:test` 397 run, 15 skipped, 0 failed.** A skip is `Assumptions`-based; none hides an advertised
capability.

**KfakeBackendContractTest (14)**, checked against `capability.Advertised()` of the sidecar:

| Test | Skipped because | Class |
|---|---|---|
| `aBackendThatDoesNotAdvertiseEndpointsRefusesAScenarioThatNeedsThem` | `cluster.endpoints` is advertised | legitimate (tests the unadvertised case) |
| `aConfiguredTopicIsRefusedAtRuntimeWhenConfigurationIsNotAdvertised`, `aScenarioThatNeedsUnadvertisedTopicConfigurationOrAutoCreationIsRefusedAtPreflight` | `cluster.topic.config` and `cluster.topic.auto-create` are advertised | legitimate |
| `aLifecycleChangeTheBackendDoesNotAdvertiseIsRefusedNotIgnored` | `add-broker` and `remove-broker` are both advertised | legitimate |
| `anUnadvertisedObservationPortRejectsTheSubscriptionInsteadOfIgnoringIt` | `observation.events` is advertised | legitimate |
| `closingConnectionsIsRefusedNamingTheMissingIdWhenNotAdvertised` | `close-broker-connections` advertised | legitimate |
| `whatTheBackendDoesNotAdvertiseIsRefusedNamingTheMissingId` | `set-broker-availability.crashed` advertised | legitimate |
| `whereRequests/Responses/ClosesDoNotAdvertiseConnectionIdentityNo...NamesOne` (3) | the three connection-identity fields are advertised | legitimate |
| `aLogReadReturnsTheRecordsInOrder...`, `aLogReadOfAnEmptyPartition...`, `aLogReadThatStopsAtItsBound...` (3) | `state.read.log` is not advertised (kfake exposes no record contents; AGENTS.md) | legitimate unadvertised capability; a **known capability gap**, not a hidden one |
| `aTopicIsGrownToTheRequestedNumberOfPartitions` | `cluster.mutation.expand-partitions` is not advertised | legitimate unadvertised capability; known gap |

**backend-contract (71)** are all in test classes that run the contract suite against *doubles that advertise less on purpose*, so they
are the unadvertised-case skips by design: `InMemoryStubContractTest` 24 (the stub has no lifecycle/topic mutations or topic config),
`CommittedOffsetsOnlyStateContractTest` 12 (a state double with committed offsets only), `DeleteOnlyBackendContractTest` 10,
`PartialObservingBackendContractTest` 7 (a double that advertises only part of the connection identity) and `AsynchronousObservingBackendContractTest` 4 (the absence tests),
`ObservationWithoutArmingContractTest` 4, `ArmingOnlyContractTest` 4, and `ObservingBackendContractTest` 6. Of these last, four are the
absence tests (connection identity and an unadvertised observation port) and two are advertised-case contracts the full double does not
advertise on purpose: `everyAdvertisedAfterApplyErrorAppliesTheCommitAndOnlyChangesTheAnswer` and
`aHeldRequestThatIsToBeAnsweredWithAnErrorIsNeverProcessed...`. **The latter was a coverage hole in the Java suite** (the double did not
implement the hold that answers, so the contract never ran against a double, and there was no bite). It is now covered by
`HoldContractBitesTest` with the answer cells advertised (item 6). The same two tests are the skips of `GrpcAdapterContractTest`.

**grpc (15)**: 6 are the `GrpcAdapterContractTest` mirror of the above, 4 the `AsynchronousGrpcAdapterContractTest` absence tests, and 5
`SidecarExecutablesTest` tests that `assumeTrue(posix())` (symbolic links and file modes of the sidecar cache): a Windows platform skip,
not a capability skip; they run on Linux CI.

## 6. Negative controls of the contracts added since pin 16

| Contract | Before | Now |
|---|---|---|
| `RetainedResponseContract` | `RetainedResponseContractBitesTest`: 15 flaws + flawless | unchanged (confirmed passing) |
| `PartialErrorContract` | `PartialErrorContractBitesTest`: 8 flaws including `MATCHES_NO_BATCHED_GROUP` | unchanged (confirmed passing); the group scope's "other group not altered" is covered by the Go controls |
| `PendingRequestContract` | none (the contract ran only against the sidecar) | **added**: the double parks a Fetch (`ObservingBackend.pendingTraffic()`) with 7 deliberate flaws (`ADOPTS_EVERY_RULE`, `NEVER_ADOPTS`, `OBSERVED_AGAIN_ON_WAKE`, `ANSWERED_TWICE`, `ANSWER_CARRIES_RECORDS`, `ANSWER_NOT_ATTRIBUTED_TO_THE_FAULT`, `RULE_NOT_SPENT_BY_THE_PARKED_FETCH`) in `PendingRequestContractBitesTest` (9 tests, flawless double fails none, each flaw caught). `ANSWERED_TWICE` exposed the missing assertion, now added |
| hold `answer-error` | none | **added**: 4 flaws on `HoldFlaw` (`ANSWER_PROCESSES_THE_REQUEST`, `ANSWER_IS_THE_GENUINE_ACKNOWLEDGEMENT`, `ANSWER_NEVER_SENT`, `ANSWER_NOT_ATTRIBUTED_TO_THE_HOLD`); `HoldContractBitesTest` now advertises the answer cells and the flawless double passes them (27 tests) |
| `BrokerPredicateContract`, `CoordinatorMoveContract`, `RawErrorCodeContract`, error + patch composition | none in the Java suite (the double did not implement them); Go negative controls only | **Go negative controls** (`kestrel-backends/kfake/negative-controls.sh`) **and, added at the final verification, Java doubles** (`RequestScopeDouble` over `ObservingBackend.scribe(...)`, `RequestScopeContractBitesTest`, 44 tests): the flawless double passes each contract test and the test checks that it ran (a skip is not a pass); every flaw fails it (broker predicate: `IGNORES_THE_BROKER`, `COUNTS_OTHER_BROKERS_REQUESTS`, `RECORDS_A_MATCH_FOR_OTHER_BROKERS`, `MATCHES_THE_NEXT_BROKER`; coordinator move, for groups and transactions alike: `MOVES_EVERY_KEY`, `NEXT_BROKER_IS_THE_SAME_BROKER`, `DESTINATION_IGNORED`, `SAME_DESTINATION_ACCEPTED`, `UNKNOWN_BROKER_ACCEPTED`, `REFUSED_MOVE_STILL_MOVES`; raw codes: `ANSWER_CODE_LOST`, `MINUS_ONE_ANSWERED_AS_ANOTHER_CODE`, `REQUEST_STILL_APPLIED`, `FIRES_EVERY_TIME`, `NOT_RECORDED`, `WRONG_PHASE`; composition: `PATCH_DROPPED_WHEN_THE_ERROR_IS_FIRST`, `ERROR_DROPPED_WHEN_THE_PATCH_IS_FIRST`, `TWO_PATCHES_BOTH_ACT`, `TWO_ERRORS_BOTH_ACT`, `COMPOSED_PATCH_NOT_RECORDED`). A flaw confined to one API is shown to fail that API's cell alone (api-0/1/10 broker cells; api-1, api-8 code -1 and api-11 code 30). No contract assertion was changed |

`negative-controls.sh` (15 controls, all caught on this revision): broker predicate ignored; group scope (batch not searched, any group
matches); pending (flag ignored, armed-before counts again, parked Fetch never adopted); hold answer (the release processes the request);
coordinator move (same-broker accepted, wrong next broker); raw error code (JoinGroup answer loses its code, Fetch words every code as 0);
composition (the error and patch pair never composes). The raw-code control exposed that no Go test covered the raw codes, so
`adapter/control/raw_error_code_test.go` was added (JoinGroup 30 creates no group; Fetch and OffsetCommit -1 as encoded, the commit
not applied, the rule fired once).

The remote row of `fault.before-send.patch.api-60.set-controller-id` (DescribeCluster) was the one cell of C214 without its own evidence: C214 drove
Metadata only. **C217** adds it (Java host test `HostContractTest.c217_...`, Go conformance `TestC217_...` against the real sidecar, `contracts.tsv`):
stated broker, not-set refused, a session lacking the cell refused naming it, a persistent rule makes every DescribeCluster answer name the
advertised broker while the native controller (witnessed through the unpatched Metadata) is untouched, and disarming restores the native one.

## Unresolved verification gaps (for the integrated review)

1. The parked Fetch of a vanished client still consumes an `include_pending` rule (documented; changing it is a counting-semantics
   decision).
2. The hold that answers is advertised for Produce and OffsetCommit only; the original's Heartbeat and EndTxn variants have no user in
   the corpus and no cell.
3. ~~No Java doubles for `BrokerPredicateContract`, `CoordinatorMoveContract`, `RawErrorCodeContract` or the composition~~ closed at the final verification
   (section 6): `RequestScopeContractBitesTest`. Limit: the double is a model of the contract's own stimuli, so it shows the contract bites, not that
   kfake is right (the sidecar run and the Go controls do that). The contracts do not assert that a group move leaves the same key's
   transaction coordinator alone (the key spaces are separate); that is untested, not claimed.
4. `state.read.log` and `cluster.mutation.expand-partitions` are not advertised by kfake (4 skipped contract tests): real gaps, not hidden.
5. Real-Kafka behaviour of these mechanisms was not in scope (kfake only). The strengthened `PendingRequestContract` passes against the sidecar (`KfakeBackendContractTest` 353 run, 14 skipped, 0 failed, rerun after the change).
