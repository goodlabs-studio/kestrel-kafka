# AI-driven development workflow

This is the canonical development-process policy for KESTREL. `AGENTS.md` carries the short mandatory rules and links here; the architecture itself lives in `docs/adr/` and `docs/design/`, not in this file. If the policy changes, change it here first.

## 1. Priorities

In order: **correctness** (BDD acceptance criteria and deterministic verification); **context efficiency** (minimise repeated discovery, instructions and architectural reconstruction); **agent autonomy** (enough scope to finish coherent work without repeated decisions); **integration** (complete behavioural capabilities, not disconnected API fragments); **review efficiency** (human attention reserved for architectural decisions and material risks). **Traceability** (issue and ADR history) supports all of these and is not the organising principle.

The measure of progress is the number of complete, BDD-verified capabilities delivered per human intervention, without compromising architectural correctness: not issues closed, PR size or backlog granularity.

## 2. Work units

| Unit | What it is |
|---|---|
| **Issue** | Tracks a requirement, defect or architectural decision. It need not correspond to one assignment. File a new issue only for an independently actionable defect or decision |
| **Agent assignment** | A bounded, independently verifiable behavioural objective with enough related work to produce a meaningful result, spanning whatever modules it needs |
| **Pull request** | One reviewed, tested change that delivers an assignment's result. It may resolve several issues |

The constraint is **semantic cohesion**, not file or line counts. *Complete does not mean large*: several modules in one PR is preferable to six fragmented PRs, but unrelated behaviour in one PR is equally undesirable. Decompose only where it creates a meaningful architectural boundary, independent acceptance criteria or lower integration risk.

## 3. Agent responsibilities

Given an objective and its governing contracts, the agent: reads the relevant ADRs and design documents (not the whole history); distinguishes **proposed** designs from **authoritative** (accepted) contracts; specifies the observable behaviour as Given/When/Then; writes the failing acceptance tests first; implements across the necessary modules; runs the verification CI runs (`./gradlew build`); updates the affected ADRs, `docs/ARCHITECTURE.md` and other documentation in the same change; and reports what remains limited or unverified.

**Autonomy.** Once the objective and its governing contracts are established, the agent carries the work through to a reviewable PR without seeking permission for routine intermediate decisions. Design work (no code) follows the same rule and ends in a single cohesive proposal.

## 4. Human review gates

Escalate, and stop at that decision, only for:

1. a **genuine architectural fork** the contracts do not resolve;
2. a conflict with an **accepted ADR** (or a change to an accepted contract);
3. an unexpected **compatibility break** (public Java API, SPI, wire or artifacts);
4. an **inability to satisfy the acceptance contracts**, or a verification failure the agent cannot resolve.

Everything else is the agent's call. Never publish, tag a release or merge without the human decision that authorises it.

## 5. Completion criteria

A change is complete when: the acceptance tests run and pass, with evidence (command and result) in the PR; relevant regression tests pass; documentation and ADR status are aligned with the code (the source comments of a changed public Java API or versioned schema are true, since the generated references, `./gradlew docs`, are built from them) (an ADR that says something is unimplemented, or an overview that calls an accepted ADR "proposed", is a bug); and the PR states the remaining limitations plainly, without overstating what was verified.
