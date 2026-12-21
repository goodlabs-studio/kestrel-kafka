# AGENTS.md

## Commands (Java 17, Gradle wrapper, Go version in go.mod)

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

## Always

- Follow BDD: observable acceptance criteria, failing tests, implementation, refactoring.
- Design coherent public Java and remote APIs before implementing slices.
- All work follows clean architecture and ports and adapters: dependencies point inward, the core owns ports, adapters implement them.
- Java owns orchestration and semantic contracts; backend-local execution stays local. Preserve backend independence; no consumer-product-specific logic in KESTREL.
- Advertise only contract-verified capabilities. Unsupported operations must fail explicitly.
- **Fast, faithful testing:** Separate tests of KESTREL, Kafka conformance and tests using KESTREL (real SUT). Control time/scheduling where feasible; finish on causal evidence, not sleeps. Preserve semantic durations and real integration obligations. Measure performance-sensitive changes; see `docs/development/test-determinism.md` and `docs/policy/DEVELOPMENT_METHOD.md`.
- Inspect existing reference implementations before reinventing mechanisms or escalating backend limitations.
- Deliver complete behavioural capabilities; continue independent work.
- **Pre-release:** Until KESTREL's first public release, prioritize optimal API and architecture over compatibility with unreleased code. Make breaking changes directly, remove legacy paths rather than adding shims, and update callers/tests/docs together; respect accepted ADR change control.
- Evaluate changes against `docs/policy/PROJECT_VISION.md` and, for APIs, `docs/policy/API_VISION.md`, not only issue criteria.
- Preserve accepted ADRs; update decisions, implementation statuses, contracts and documentation together.
- Derive scenario availability/support from executable contracts, admission and capabilities; derive version-specific Kafka conformance from actual qualification; track unfinished work in issues.

**Ask first:** material architectural, compatibility or product decisions (including acceleration contracts, client/backend patches); changes to accepted ADRs, vision or governing policy.

**Never:** fabricate evidence, weaken assertions or the intended end state, silently alter the SUT/semantics for speed, report non-passing outcomes as passes, or maintain redundant support matrices/inventories/progress counts. Resolve or escalate genuine blockers. Assert on recorded evidence, not thread scheduling.

## Git and documentation

- Branches: `<issue-number>-<slug>`. Commits: Conventional Commits (`feat:`, `fix:`, `chore:`) with `Refs #<n>` or `Closes #<n>` as a footer; Release Please reads them.
- PR titles are Conventional Commit subjects (`feat: ...`); the title becomes the squash commit and CI checks it.
- Never merge, tag or publish without authorization. A release is authorized by merging the Release Please PR, or by recovering an unpublished candidate at a named commit on `main`.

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
