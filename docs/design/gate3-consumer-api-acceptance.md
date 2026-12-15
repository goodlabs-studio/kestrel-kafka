# Gate 3 — Consumer API consolidation acceptance

**Status:** Ready for owner review. Stopped without merge to `main`, tag or publish.

**Product S22 tip (pinned + qualification evidence):** `4d64f3453f40521cc7f5586484f21b290baf6e9f` on `feature/consumer-api-consolidation`.

**This report** is documentation-only on top of that tip (commits that touch only this file and related issue comments). Re-run `./gradlew docs` on the branch tip that contains this document so the report commit is covered by docs evidence; do not treat an earlier S22 product run as covering untested later product changes.

## Integrated tip

| Item | Evidence |
|---|---|
| Integration base | `88edd33f` — merge of PR #617 (Topic-ID Fetch v16) into the feature branch; CI run [49611215126](https://github.com/goodlabs-studio/kestrel-kafka/actions/runs/49611215126) succeeded (`jvm`, `dist`, `go`, `qualification-gate`, `docs`) |
| Residual Gate 3 commit | `53c01bf2` — historical qualification baseline conversion; ProduceAttempt / CommitAttempt / AbandonTransaction Java+Go authored experiments; ObserveProducerIdentity refused on consumer apps |
| Slice-gate hygiene + ergonomics | `4d64f345` — exclude nested `.claude`/`.cursor` worktree results from `SliceGate`; remasured consumer-workflow ergonomics |
| Gate 3 report | this file (documentation-only commits after `4d64f345`) |

S1–S21 and S23/S24a–g were already on `88edd33f`. No stacked PR merges remained.

## Obligation completion

| Obligation | Disposition |
|---|---|
| Historical #525 baseline (8→9 fields, `source=not-assessed`) | Converted; committed at `.github/qualification/pre-consolidation-baseline.tsv`; preservation tests in `HistoricalQualificationBaselineTest`; default for `compareQualification` |
| #615 ProduceAttempt / CommitAttempt / AbandonTransaction | Operation-family quals via authored experiments on Java (`TransactionVariantClientTest`) and Go (`TestTheRemainingTransactionVariantsArePerformedOrRefusedByName`) |
| #615 ObserveProducerIdentity | Intentional client/adapter boundary: managed-only; refused by name on consumer applications |
| Abort / commit-refusal paths | Positive + refused-commit-then-abandon exercised where kfake permits; unexercised leader-crash abort remains a named disposition |
| Topic-ID Fetch v16 | Already landed in #617; S22e language reconciled |
| External limits / intentional deferrals | Preserved (#410, #532, #379, #534, #359, #372, #360, #363, kfake topic-incarnation; no controller endpoint invention; no published Go SDK; Java cumulative receipts) |
| Review-pack “Go helper not published” | Closed as intentional pre-release divergence: `bindingsession` travels in the pin, unpublished on a module proxy |

## Commands and results

```text
# Product tip 4d64f345 (Git usr/bin on PATH so architecture docs-publish script tests
# resolve dirname/cat/sed). Fresh build was first green on 53c01bf2; tip then advanced
# with SliceGate + ergonomics only, and distribution was re-run on 4d64f345.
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

# Documentation-only report commits after 4d64f345
./gradlew docs
→ BUILD SUCCESSFUL (covers the tip that contains this report)
```

Local note: the first `verifyDistribution` attempt failed only because `SliceGate.results` merged stale nested-worktree JUnit XMLs under `.claude/worktrees` (480 aggregated tests / 16 skips for `PinnedConsumptionTest`). That is not a product failure of the tip; the prune in `4d64f345` makes the gate read this checkout only. CI on `88edd33f` never saw that pollution.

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

Accept product tip `4d64f345` (with this report on the documentation tip that follows it) as Gate 3 complete for the consumer API consolidation programme on the feature branch. Owner may merge the feature branch to the default branch when ready; this report does not authorize that merge.
