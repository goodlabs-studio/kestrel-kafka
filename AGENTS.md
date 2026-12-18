# AGENTS.md

KESTREL runs repeatable Kafka failure and recovery scenarios against replaceable backends. Scenario semantics and the reusable scenario catalog are the product; simulators are infrastructure.

## Commands

Java 17, Gradle wrapper, Go (version in go.mod).

```sh
./gradlew build
./gradlew checkFast   # or checkBackend, checkRemote: tiers of build, chosen by the behaviour changed
./gradlew :kestrel-dist:verifyDistribution
./gradlew docs
```

Before standalone Go builds/tests or after backend schema changes:

```sh
./gradlew :kestrel-backends:kfake:generateGoWire
```

On Windows, pin tasks may require `-Pkestrel.pin.bash=C:/Progra~1/Git/usr/bin/bash.exe`. Read `docs/development/runbook.md` before constructing build, pin or integration procedures. `./gradlew spotlessApply` repairs SPDX headers; never edit third-party notices.

Use targeted verification during development (a tier, a module or a `--tests` filter; reuse is safe, results are keyed on complete inputs). Before review readiness run `./gradlew build -Pkestrel.verify.fresh` (nothing recorded or cached stands in for it), and `verifyDistribution` for distribution, protocol or release changes; `build` does not assemble `kestrel-dist`. See `docs/development/build-performance.md`.

## Engineering rules

- Follow BDD: observable acceptance criteria, failing tests, implementation, refactoring.
- Design coherent public Java and remote APIs before implementing slices.
- All work follows clean architecture and ports and adapters: dependencies point inward, the core owns ports, adapters implement them.
- Java owns orchestration and semantic contracts; backend-local execution stays local. Preserve backend independence; no consumer-product-specific logic in KESTREL.
- Advertise only contract-verified capabilities. Unsupported operations must fail explicitly.
- Never fabricate evidence, weaken assertions or convert non-passing outcomes into passes. Assert on recorded evidence, not test-thread scheduling.
- **Deterministic tests:** Control time and asynchronous execution wherever feasible; synchronize on explicit state transitions, not elapsed time. Use real time and I/O only to verify intrinsic integration behaviour or bound test execution. See `docs/development/test-determinism.md`.
- Inspect existing reference implementations before reinventing mechanisms or escalating backend limitations.
- Deliver complete behavioural capabilities. Continue independent work; escalate material architectural, compatibility or product decisions.
- **Pre-release:** Until KESTREL's first public release, prioritize optimal API and architecture over compatibility with unreleased code. Make breaking changes directly, remove legacy paths rather than adding shims, and update callers/tests/docs together; respect accepted ADR change control.
- Evaluate API changes against `docs/policy/API_VISION.md`, not only issue criteria or milestones. Never modify the vision or governing policy documents without explicit owner approval, and never weaken the intended end state because implementation is difficult: resolve it or escalate a genuine blocker.

## Git and documentation

- Branches: `<issue-number>-<slug>`.
- Commits: Conventional Commits (`feat:`, `fix:`, `chore:`) with `Refs #<n>` or `Closes #<n>` as a footer; Release Please reads them.
- PR titles are Conventional Commit subjects (`feat: ...`); the title becomes the squash commit and CI checks it.
- Preserve accepted ADRs; update affected decisions, implementation statuses, contracts and developer documentation (`docs/`, published by `kestrel-docs`) together.
- Never merge, tag or publish without authorization. A release is authorized by merging the Release Please PR, or by recovering an unpublished candidate at a named commit on `main`.
- Derive scenario availability and execution support from executable contracts, runtime admission and capability negotiation, derive version-specific Kafka conformance claims from actual qualification runs, and track unfinished work in issues; never maintain redundant support matrices, implementation inventories or progress counts in the repository.

## Read when relevant

- `docs/policy/PROJECT_VISION.md` — product vision; `docs/policy/PROJECT_PRINCIPLES.md` — scope and principles.
- `docs/policy/ARCHITECTURE.md` — ownership and dependency rules.
- `docs/policy/API_DESIGN.md` — public API changes; `docs/policy/API_VISION.md` — the consumer API end state.
- `docs/policy/DEVELOPMENT_METHOD.md` — BDD requirements.
- `docs/development/ai-workflow.md` — agent autonomy and review gates.
- `docs/development/test-determinism.md` — time, scheduling and completion in tests.
- `docs/adr/README.md` — authoritative decisions and status; `docs/ARCHITECTURE.md` — architecture navigation.
- `docs/RELEASING.md` — distribution and release procedures.

Keep this file under 60 lines. Do not duplicate discoverable information, implementation details or task-specific instructions.
