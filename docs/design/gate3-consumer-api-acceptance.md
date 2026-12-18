# Gate 3 — Consumer API consolidation acceptance

> Historical implementation/acceptance record. Slice identifiers, one-time qualification baselines and completion gates below describe the consolidation work, not ongoing release requirements. See [pinned consumption](../development/pinned-consumption.md) for current verification.

**Status:** Ready for owner review. Stopped without merge to `main`, tag or publish.

**Product tip for Gate 3 contract correction (preflight admission + terminal provenance):** `8aad2605`. Earlier tips remain: S22 `4d64f345`, #615 Go qualification `ae34bc01`. Historical qualification comparison still uses the converted pre-consolidation baseline.

**This report** records verification of `8aad2605`. Prior product runs for `ae34bc01` / `4d64f345` are retained below for lineage; they do not stand in for this tip.

## Integrated tip

| Item | Evidence |
|---|---|
| Integration base | `88edd33f` — merge of PR #617 (Topic-ID Fetch v16) into the feature branch; CI run [49611215126](https://github.com/goodlabs-studio/kestrel-kafka/actions/runs/49611215126) succeeded (`jvm`, `dist`, `go`, `qualification-gate`, `docs`) |
| Residual Gate 3 commit | `53c01bf2` — historical qualification baseline conversion; Java authored experiments; ObserveProducerIdentity refused on apps |
| Slice-gate hygiene + ergonomics | `4d64f345` — exclude nested `.claude`/`.cursor` worktree results from `SliceGate`; remasured consumer-workflow ergonomics |
| #615 Go qualification + handler contracts | `ae34bc01` — real remote Go equivalence experiments; CommitAttempt local-deadline honesty; AbandonTransaction timeout budget; ProduceAttempt key/partition fidelity |
| Preflight / Result contract correction | `8aad2605` — `refusalOutcome` / `isRefused` / `canProceed`; STRUCTURAL `target.not-asked`; frozen `Result.provenance`; fail-closed remote admit |
| Gate 3 report | this file |

S1–S21 and S23/S24a–g were already on `88edd33f`. No stacked PR merges remained.

## Obligation completion

| Obligation | Disposition |
|---|---|
| Historical #525 baseline (8→9 fields, `source=not-assessed`) | Converted; committed at `.github/qualification/pre-consolidation-baseline.tsv`; preservation tests in `HistoricalQualificationBaselineTest`; default for `compareQualification` |
| #615 ProduceAttempt / CommitAttempt / AbandonTransaction | Operation-family quals via authored experiments executed against Kafka on **both** surfaces: Java `TransactionVariantClientTest` / `TransactionVariantEquivalenceTest`, Go `TestEquivalence_theRemainingTransactionVariantsAreJudgedLikeTheJavaLocalBindingJudgesThem` (shared definitions and `.shape` fixtures under `contracts/equivalence`). Positive runs and missing-receipt negative controls; commit-refusal then abandon included |
| #615 ObserveProducerIdentity | Intentional client/adapter boundary: managed-only; refused by name on consumer applications (`TransactionVariantClientTest`, `transaction_variants_test.go`) |
| Abort / commit-refusal paths | Positive + refused-commit-then-abandon exercised where kfake permits; unexercised leader-crash abort remains a named disposition |
| Topic-ID Fetch v16 | Already landed in #617; S22e language reconciled |
| External limits / intentional deferrals | Preserved (#410, #532, #379, #534, #359, #372, #360, #363, kfake topic-incarnation; no controller endpoint invention; no published Go SDK; Java cumulative receipts) |
| Review-pack “Go helper not published” | Closed as intentional pre-release divergence: `bindingsession` travels in the pin, unpublished on a module proxy |

## Commands and results

```text
# Prior S22 product tip 4d64f345 (historical baseline + slice-gate). Fresh build was first
# green on 53c01bf2; distribution and qualification comparison on 4d64f345.
./gradlew build -Pkestrel.verify.fresh -Pkestrel.pin.bash=C:/Progra~1/Git/usr/bin/bash.exe
→ BUILD SUCCESSFUL in 39m 34s (on 53c01bf2)

./gradlew :kestrel-dist:verifyDistribution docs -Pkestrel.pin.bash=C:/Progra~1/Git/usr/bin/bash.exe
→ BUILD SUCCESSFUL in 39m 18s (on 4d64f345)
→ pin 0.1.0-alpha.6-SNAPSHOT @ 4d64f345 (sha256=0155a521c235347c955fdb15f342940b494261237fe1c4fe44b69c7b9a425304)
→ slice gate: passed (S12 named as documentation-only)
→ acceptPinnedConsumption / HostLauncher / Remote / RemoteConsumer / RemoteManaged green

./gradlew :kestrel-tests:simulator-conformance:compareQualification \
  -Pkestrel.qualification.source=…/kfake-backend/build/qualification/source.tsv \
  -Pkestrel.qualification.pinned=…/kestrel-consumer-acceptance/build/qualification/pinned.tsv
→ qualification gate: passed
→ 174 source rows + 174 pinned rows vs converted historical baseline + justifications

# #615 correction tip (Go remote execution + handler contracts). Targeted equivalence and
# ledger tests green; distribution / pinned acceptance / qualification / docs re-run on the
# clean product tip that precedes this report's documentation commit (see integrated tip).
./gradlew :kestrel-tests:kfake-backend:test --tests TransactionVariantEquivalenceTest \
  --tests TransactionVariantClientTest --tests SuccessorQualificationTest \
  --tests TransactionalProducerSettlementTest \
  :kestrel-tests:remote-go:goTest -Pkestrel.goRun=TestEquivalence_theRemainingTransaction
→ BUILD SUCCESSFUL (Java local + Go remote shapes match; derived ledger lists the five
  transaction-variant experiments with positive and unreported negative controls)

./gradlew :kestrel-dist:verifyDistribution docs \
  -Pkestrel.pin.bash=C:/Progra~1/Git/usr/bin/bash.exe
→ BUILD SUCCESSFUL in 39m 16s (on ae34bc01)
→ pin 0.1.0-alpha.6-SNAPSHOT @ ae34bc01 (sha256=0fa386158cdabd8090a05467e1d644ad9cf2381ab54810a9036082313e54b2af)
→ slice gate: passed (S12 named as documentation-only)
→ acceptPinnedConsumption / HostLauncher / Remote / RemoteConsumer / RemoteManaged green

./gradlew :kestrel-tests:simulator-conformance:compareQualification \
  -Pkestrel.qualification.source=…/kfake-backend/build/qualification/source.tsv \
  -Pkestrel.qualification.pinned=…/kestrel-consumer-acceptance/build/qualification/pinned.tsv
→ qualification gate: passed
→ 174 source rows + 174 pinned rows vs converted historical baseline + justifications

# Contract correction tip (preflight admission + terminal provenance). Fresh build,
# distribution / pinned acceptance / qualification / docs re-run on the clean tip.
./gradlew build -Pkestrel.verify.fresh -Pkestrel.pin.bash=C:/Progra~1/Git/usr/bin/bash.exe
→ BUILD SUCCESSFUL in 39m 29s (on 8aad2605)

./gradlew :kestrel-dist:verifyDistribution docs \
  -Pkestrel.pin.bash=C:/Progra~1/Git/usr/bin/bash.exe
→ BUILD SUCCESSFUL in 34m 52s (on 8aad2605)
→ pin 0.1.0-alpha.6-SNAPSHOT @ 8aad2605 (sha256=6006528a9bba09d512309f8f0279d95a0c814c73d911d408bffa7b3376289947)
→ slice gate: passed (S12 named as documentation-only)
→ acceptPinnedConsumption / HostLauncher / Remote / RemoteConsumer / RemoteManaged green

./gradlew :kestrel-tests:simulator-conformance:compareQualification
→ qualification gate: passed
→ 174 source rows + 174 pinned rows vs converted historical baseline + justifications
```

Local note: the first `verifyDistribution` attempt on `4d64f345` failed only because `SliceGate.results` merged stale nested-worktree JUnit XMLs under `.claude/worktrees`. The prune in `4d64f345` makes the gate read this checkout only. CI on `88edd33f` never saw that pollution. Pinning requires a clean tree (`-Pkestrel.pin.allowDirty` is local experiment only).

## Ergonomics (remasured, same counting rule as 14.2 / review pack §4)

Recorded in [`docs/guide/using/consumer-workflows.md`](../guide/using/consumer-workflows.md); not carried from design §14.5.

| Measure | S22 tip |
|---|---|
| Bind Java (`bind-implementation`) | 4 code lines |
| Bind remote (`bind-remote`) | 7 code lines |
| Reuse Java (`reuse`) | 20 code lines (~8 orchestration by hand count) |
| Java `OrderPublisherBinding` (acceptance) | 114 code lines without imports |
| Go `bindingsession/session.go` / `journal.go` / `orderpublisher.go` | 614 / 207 / 655 raw lines |

Getting-started guides ([java](../guide/getting-started/java.md), [remote](../guide/getting-started/remote.md)) still lead with managed catalogue → bind → author.

## Intentional limitations (not defects of this gate)

- No published Go SDK; pin-carried `bindingsession` + generated bindings only.
- `ObserveProducerIdentity` not on consumer apps.
- Named backend/client refusals listed under S22e remain refusals.
- Receipt-recorder / wholesale identity migration stay closed decisions.
- No merge to `main`, tag or Release Please without explicit owner approval.

## Recommendation

Accept product tip `8aad2605` (S22 tip `4d64f345`, #615 tip `ae34bc01`, plus the preflight/result contract correction) as Gate 3 complete for the consumer API consolidation programme on the feature branch. Ergonomics follow-ups are filed as #621–#624 and are not part of this tip. Stop for owner approval. This report does not authorize merge to `main`, tagging or publication.
