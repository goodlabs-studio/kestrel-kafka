# Development runbook

Verified build, verification and pin procedures for working on KESTREL (Windows and Git Bash). Only commands that worked are listed. The commands themselves are in `AGENTS.md`; the distribution and release policy is in `docs/RELEASING.md` and `docs/development/pinned-consumption.md`. This file records what is not obvious from them.

## Verification tiers

- **Development:** one Go package, one contract class or one `--tests` filter, or a tier: `checkFast` (no real process), `checkBackend` (the backend contract, the real sidecar, the sidecar's Go checks) or `checkRemote` (the host and the Go consumer suite). Choose the tier by the behaviour you changed, not by which is fastest. Do not run the whole build per change.
- **Milestone:** the module's full suite, plus an immutable numbered pin when a consumer needs the change.
- **Review readiness:** `./gradlew build -Pkestrel.verify.fresh` (everything runs; nothing recorded or cached stands in for it), and `:kestrel-dist:verifyDistribution` for anything under `kestrel-dist`, the protocol or the release.
- **Release candidate:** `./gradlew build`, `:kestrel-dist:verifyDistribution`, and the archive reproducibility check below.

What each tier covers and leaves out, what Gradle reuses and when, and how to measure: [build performance](build-performance.md). `build` does not assemble the `kestrel-dist` artifacts (five cross-compiled sidecars among them); only the distribution gates do. A second run of anything unchanged is seconds because Gradle reuses a verified result whose complete inputs are unchanged; `-Pkestrel.verify.fresh` is how to run it again for real (CI does).

## Infrastructure acceptance scripts (on demand, not in CI)

Routine CI verifies the product and its current distributable artifacts. These scripts test the infrastructure that builds, releases and
documents it, so CI does not repeat them: run the ones that match a change, and say which you ran in the PR. They stay in `.github/scripts/`.

| Changed | Run |
| --- | --- |
| The inputs, outputs, caching or up-to-date policy of a Gradle task (the Go tasks, `goTest`, the dist sidecars), the diagnostic modes, or the lifecycle (`checkFast`/`checkBackend`/`checkRemote`, what `build` depends on, the dev/dist split) | `check-build-lifecycle.sh` (seconds), `test-go-incrementality.sh` (about 100 s) and, for the remote suite, `test-remote-go-reuse.sh` (about 4 minutes) |
| `incrementality-lib.sh` | `test-incrementality-lib.sh` (seconds), then the two above |
| The release scripts | `test-release-flow.sh` |
| `check-pr-title.sh` | `test-check-pr-title.sh` |
| `gradle-retry.sh` | `test-gradle-retry.sh` |
| `docs-publish-verify.sh` | `test-docs-publish-verify.sh` (also run by the architecture tests) |
| The documentation toolchain (tool versions, the virtual-environment handling, anything that could make the site differ between builds) | `docs-venv-recovery.sh`, `docs-reproducibility.sh` |

The incrementality scripts edit and restore two Go files and refuse to start if either has an uncommitted change. CI still runs the real
release packaging, the PR title check and the normal documentation build. Detail: [build performance](build-performance.md#when-to-run-the-infrastructure-acceptance-scripts).

## Running Gradle

- PowerShell: `.\gradlew.bat <tasks> '-Pkestrel.pin.bash=C:/Progra~1/Git/usr/bin/bash.exe'`. **Quote every `-P` property**: PowerShell splits an unquoted `-Pkestrel.version=0.1.0-pin.14` at the dot and Gradle answers `Task '.version=0.1.0-pin.14' not found`.
- To keep a plain-text log use `cmd /c ".\gradlew.bat ... > build.log 2>&1"`; PowerShell 5.1 `*>` writes UTF-16.
- After one task fails, Gradle still lets the tasks already running finish; the build is over when it prints `BUILD FAILED`/`BUILD SUCCESSFUL` last, not at the first `FAILED`.

## Targeted verification

- Go: in `kestrel-backends/kfake`, `go test ./adapter/cluster/ -run '<name>' -count=1` and `go vet ./...` (after `:kestrel-backends:kfake:generateGoWire` in a fresh checkout).
- Backend contract against the real sidecar, about 2 minutes: `:kestrel-tests:kfake-backend:test --tests '*KfakeBackendContract*'`. The contract is seven partition classes (`KfakeBackendContract<Family>Test`) on parallel forks (`-Pkestrel.test.forks`, default 4), and `KfakeContractCompletenessTest` fails if a contract is in none; a new contract interface goes into a partition (`KfakeContractPartitions`). The counts are in `kestrel-tests/kfake-backend/build/test-results/test/TEST-*KfakeBackendContract*.xml`. The skipped tests are the conditional ones for capabilities kfake does not advertise; check that they are before accepting a run.

- Determinism checks for converted Go tests (see [test-determinism](test-determinism.md)): in `kestrel-backends/kfake`, `go test -race -shuffle=on -count=50 -run '<name>' ./adapter/<pkg>/`, repeated under `GOMAXPROCS=1`, `2` and `8`. `-race` needs cgo and a C compiler. Temporary production mutations to prove a negative assertion bites are restored from a backup copy, and `git diff` must show only intended changes.
- Remote Go suite (`-race`, about 20 seconds; a host shared by the session-scoped tests, `-Pkestrel.goParallel`, default `min(16, processors)`; `-Pkestrel.goJson=<file>` writes `go test -json`, `-Pkestrel.goCount=<n>` repeats every test to hunt a flake). A filtered, repeated or JSON run is never recorded or cached as the suite's result. A few rows: `.\gradlew.bat :kestrel-tests:remote-go:goTest '-Pkestrel.goRun=TestC20[678]_'`. A `|` in the expression is split on the way from PowerShell to the wrapper (`'TestC113' is not recognized`): use a character class. After a change of `remote.proto`, `generateRemoteBindings` and `checkRemoteBindings` are two Gradle invocations (Gradle refuses both in one).
- `:kestrel-tests:backend-contract:test` takes about 15 seconds (`-Pkestrel.test.parallelism`, default 4): a bites double that omits an expected event concludes at a controlled logical deadline, and the flaw expectations in `src/test/resources/flaw-expectations/` say which contract methods must detect each flaw ([test-determinism](test-determinism.md)). For one contract, `--tests '*RetainedResponseContractBitesTest*'` runs its bites and the flawless double. A `--tests` filter after a task name applies to that task only, so one invocation can run a filtered task beside whole ones.
- A Go change under `kestrel-backends/kfake` is checked first with `go test ./adapter/... -count=1` and `go vet ./...` in that directory; do not run `gofmt -w adapter` over the tree (it reformats test files this change does not own): format only the files you edited.

## License headers

- `./gradlew spotlessApply` inserts a missing license header block, or replaces an existing one in full, with the template in `gradle/license-header/header.txt`; `./gradlew spotlessCheck` verifies it (ADR-0020). To change the notice, edit `header.txt`, then run in this order: `./gradlew spotlessApply`; `./gradlew :kestrel-tests:remote-go:generateRemoteBindings` (Spotless leaves the generated `*.pb.go` files alone; they take the block from `remote.proto`); `./gradlew build`. Every covered file is rewritten at once, in one mechanical commit. Spotless sees only files git tracks: `git add` a new source file first, or both tasks ignore it.
- A file with a duplicate, unpaired or reversed `LICENSE HEADER` marker, a block that is not at the top of the file (below a shebang or encoding line) or has a line inside it without the comment prefix, or a Python file whose line-2 encoding declaration follows an ordinary comment, is refused with a message: fix the file by hand, then rerun. Do not edit the text between the markers; `spotlessApply` overwrites it.
- Once the follow-up that adds `.git-blame-ignore-revs` (the squash commit of the header change) has merged, run `git config blame.ignoreRevsFile .git-blame-ignore-revs` once to hide it from blame.

## Pins

- A pin is built from a committed revision: `writePinManifest` refuses a dirty tree (`-Pkestrel.pin.allowDirty` exists for a local experiment and never for a pin).
- `./gradlew build --no-build-cache :kestrel-dist:verifyDistribution :kestrel-dist:pinnedArchive -Pkestrel.version=<version>` takes about 12 minutes and writes `build/pinned/kestrel-pinned-<version>.tar.gz`, its `.sha256` and its manifest.
- **Reproducibility:** use the [byte-reproducibility gate](pinned-consumption.md#qualifying-archive-reproducibility) on the final committed candidate. It builds and consumes two independent archives, compares their bytes and preserves an extracted-tree diff on mismatch. This is a release-candidate check, not a per-iteration one. On Windows use a short external evidence path with an existing parent (see the linked gate); worktree cleanup failure is a failed gate, even if the archives match.
- Causes found so far (2026-11-25): `maven-metadata.xml` `<lastUpdated>` and its checksums (normalized to the commit time by `normalizeStagingMetadata`), and the host jars of earlier builds that stayed in `build/host-pin` and went into the next pin (the Sync now owns the whole directory). A pin built before that fix, including pin 13, carries old host versions.

## Negative controls

A contract that never fails proves nothing, so the request-scope capabilities of the kfake backend have Go negative controls: `bash negative-controls.sh` in `kestrel-backends/kfake`, on a clean tree and after `:kestrel-backends:kfake:generateGoWire`. Each control makes one deliberate departure in the production code (a broker predicate ignored, a group scope that searches no batch, an `include_pending` flag ignored, a hold answer that processes the request, a coordinator move to the same or a wrong broker, a raw error code lost, an error and a patch that never compose), runs the Go tests that must catch it, requires them to fail, and restores the file from Git. A control whose tests still pass means the tests do not bite, and the script exits non-zero. The Java contracts have their own bites tests (`*ContractBitesTest`) with deliberately flawed doubles; those show the contract bites, not that kfake is right, which the sidecar run and the Go controls do.

Known verification gaps, stated rather than hidden:

- A parked Fetch of a client that vanished still consumes an `include_pending` rule (documented; changing it is a counting-semantics decision).
- The hold that answers with a typed error is advertised for Produce and OffsetCommit only; Heartbeat and EndTxn have no cell.
- Nothing asserts that a group coordinator move leaves the same key's transaction coordinator alone (the key spaces are separate): untested, not claimed.
- kfake has a candidate bounded `state.read.log` implementation, activating its shared log contract tests; `cluster.mutation.expand-partitions` remains unadvertised and its tests skip. the other contract skips are the absence tests that run against doubles advertising less on purpose, and the POSIX-only `SidecarExecutablesTest` cases that run on Linux CI.
- That an InitProducerId error leaves producer-id allocation untouched is not witnessed: the -1 id and epoch in the answer are evidence of the response, and the rest is the typed-answer control returning the response as handled. The Java producer's reaction to an InitProducerId authorization error (31, 53) when its record is buffered before the answer is handled is not driven: it needs a hold that answers an InitProducerId with an error, which is advertised for Produce and OffsetCommit only, and a hold does not compose with an error rule on one request (#282). The record-appended-after case is driven.
- Real-Kafka behavior of these mechanisms is compared for one family only: a Produce response withheld at `BEFORE_SEND` (`produce.lost-ack-retry`, ADR-0021). The rest is kfake only.

## The real Kafka backend (opt-in, needs Docker)

`./gradlew :kestrel-tests:kfake-backend:realKafkaConformance` (add `'-Pkestrel.pin.bash=C:/Progra~1/Git/usr/bin/bash.exe'` on Windows) runs every test tagged `real-kafka`; it fails, never skips, without a Docker daemon, and is never part of `build`. A filter selects one class: `--tests '*RealKafkaBackendContractTest*'` (the backend contract suite against Apache Kafka 3.9.2, about 3 minutes, one broker container per test), `*LostAckRetryDifferentialTest*` and `*BeforeApplyDisconnectDifferentialTest*` (the comparisons with kfake, which write `build/conformance/<scenario>.json`), `*RealKafkaEffectiveProfileTest*`, `*RealKafkaWitnessIsolationTest*`, `*RealKafkaBackendLifecycleTest*`, `*RealKafkaRemoteScenarioTest*`. A pipe that ends in `grep` hides the Gradle exit code: read `BUILD SUCCESSFUL` or run without the pipe.

A harness written in Go reaches the same backend through a real host with `./gradlew :kestrel-tests:remote-go:goTestRealKafka` (opt-in, the tag `realkafka`; the host carries the managed provisioner; fails, never skips, without Docker).

Without Docker: `:kestrel-backends:kafka-real:test` (the interposer against a scripted upstream, not evidence about Kafka), `:kestrel-tests:kfake-backend:test --tests '*RealKafkaBackendHonestyTest*'` (capability honesty and refusals), `--tests '*InterposerOverKfakeTest*'` (the interposer in front of the kfake sidecar, with pipelined real frames) and `:kestrel-tests:simulator-conformance:test` (the negative controls of the scenario and the catalogue, which re-evaluates the retained results).

The conformance tests read `docs/conformance` and the list of what kfake advertises, and those are declared inputs of the test task, so a change to a row or a retained result alone re-runs them (an undeclared input once let a stale pass hide a changed catalogue).

To retain a new result: run the differential, copy `build/conformance/<scenario>.json` to `docs/conformance/results/`, and update the catalogue row; `FidelityCatalogueTest` then recomputes the verdict from the stored runs and refuses a row that does not follow from them. Container start can fail when Docker cannot bind a pre-chosen host port; the managed provisioner retries with fresh ports and reports any other failure at once.

## Known failures

| Symptom | Cause | Resolution |
|---|---|---|
| `:kestrel-dist:acceptPinnedConsumption` `OutOfMemoryError: Java heap space` | the tests read the whole archive into memory (default test heap 512 MB); a pin that had collected the host jars of old builds was 355 MB | fixed at the cause (the archive is 63 MB; acceptance passes at the default heap, checked 2026-11-25). If the archive ever approaches a few hundred MB again, stream it in the tests rather than raising the heap |
| `writePinManifest`: working tree has uncommitted changes | dirty tree | commit it |
| A test sidecar outlives its build | the owner JVM or Gradle worker is still running | the sidecar is started with `--exit-on-stdin-eof`; check the parent process before stopping anything |

## System verification

For a clean local candidate revision, run the [acceptance campaign](system-verification.md). It records each stage and the exact revision, runs ordinary verification, documentation, pinned distribution, separate real-Kafka suites, regression controls and repeated verification without retries. Do not use `kestrel.pin.allowDirty`, omit Docker-dependent stages, or treat a reduced campaign as full acceptance.

## Third-party notices

What a distribution redistributes carries the notices of it, derived from what it is built from (policy: `THIRD_PARTY.md`; headers: ADR-0020).

- **Sidecar jars** (Go): `:kestrel-dist:kestrel-backend-kfake-sidecar:sidecarNotices-<platform>` runs `go-licenses` (pinned `goLicensesVersion`, installed from the Go module cache or proxy into `build/tools`, so the first run needs the network or a warm cache) on the package graph of the executable for that GOOS/GOARCH. It fails on a licence it cannot identify or that is not in `allowedGoLicenses`; review the licence before adding it. `verifySidecarNoticeGateBites` proves the gate refuses.
- **Host jar** (Java, pin only): `hostAllJar` keeps each bundled dependency's licence and notice files under `META-INF/licenses/<group>-<artifact>-<version>/`. A dependency whose jar has no licence text fails the build: establish its licence, then add `kestrel-host/legal/<group>-<artifact>/LICENSE` (and a `NOTICE` if the project has one) with a `SOURCE.txt` saying where the text and the licence were established. `:kestrel-host:verifyHostLegalMerge` is the fixture test of the merge.
- `:kestrel-dist:verifyDistribution` checks the results in the staged jars, the host jar and the pinned archive.

### Dependency updates and licence compliance

Treat a dependency update and its licensing obligations as one atomic change.

Agents may amend a Dependabot PR directly to resolve a licensing-gate failure, without separate approval, provided they:

- verify the licence terms and attribution requirements against the exact dependency version and authoritative sources (the artifact's POM, its source headers, the upstream release), and use the licence text that applies to the artifact rather than a broader repository-wide file;
- preserve the applicable licence text, copyright notices and any required attribution, and keep the verified copyright statement in the legal metadata that accompanies the distributed artifact (the `SOURCE.txt` and `NOTICE` of `kestrel-host/legal/<group>-<artifact>/` are packaged with it; an absent upstream `NOTICE` does not remove the copyright notice);
- record provenance with the existing `legal/` conventions (`LICENSE`, a `NOTICE` where the project has one, and a `SOURCE.txt` naming the coordinates, the version reviewed and where the licence was established);
- leave every licensing gate unchanged, bring the PR up to date with `main` so CI exercises the gate on the integration candidate, and pass the applicable distribution verification (`hostAllJar`, `:kestrel-dist:verifyDistribution`).

Escalate incompatible, ambiguous or unverifiable licence terms for human review. Never bypass a licensing gate to admit a dependency update.

## Definition digest baseline

`kestrel-host/src/test/resources/golden/definition-digests.golden` is the baseline of the definition digest (`definition/v1`) of every registered catalogue revision and of a few fixed hand-built definitions, as the encoder serialises and hashes the entire definition. A digest is a published identity (a run's provenance names it), so `DefinitionDigestGoldenTest` fails on any difference between the file and the current encoder: a changed digest, a registered revision with no line and a line with no registration; its negative controls show that a changed digest, a changed definition, a missing line and an extra line are each detected. The golden tests are regression controls: an unexpected difference is a defect until it is explained by an intentional change. Nothing in the build writes the file.

Until the first public release, the optimal API and architecture take priority over compatibility with unreleased code, and the owner approved on 2026-12-12 that digest changes made within the approved API redesign (#525, slices S13 to S22) are justified edits and not defects, without a further owner approval for each change. A line may change, appear or disappear only when **all** of these hold:

- **Deterministic canonical encoding.** The digest is still the one the canonical encoder produces over the entire definition, the same on every JVM and in every order of construction. No second encoder, and no value computed anywhere but by the encoder, is written into the file.
- **Documented.** The change is stated where it is made: the commit message and the design record (`docs/design/consumer-api-consolidation.md`) say what changed in the definition and why, and the retirement or replacement of a catalogue revision is justified in `.github/qualification-justifications.txt` where the qualification gate needs it.
- **Intended obligations preserved.** A change never weakens an assertion, drops an obligation or turns a non-passing outcome into a pass to keep or to obtain a digest; it adds, strengthens or restates. Where a definition's identity changes, the changed definition is a new immutable revision (the superseded revision is retired, see `docs/design/remote-catalogue.md`), never an edit that reinterprets the old one.
- **Targeted.** The golden file is edited, appended to and trimmed line by line: the lines of the affected revisions are replaced, added or removed, and every other line is untouched. It is never regenerated, and the commit that changes it says which lines changed and why.
- **Java and remote equivalence verified.** The Java-built and the remote-submitted forms of every changed definition produce the same digest and the same verdict (the bound-equivalence fixtures and the remote conformance tests), so a changed line is the same change on both surfaces.

- The baseline is compared with the digest of the **current** encoder. When the encoder changes shape (#525, S5: the workload union and the `ActionRef` messages) the *legacy digest projection* (`LegacyDigestText`) reproduces the text the base encoder hashed, field for field, so the baseline does not move with a change of encoding alone; a change that makes a line differ without an intentional change of its definition is the bug, not the baseline.
- A new catalogue revision or fixture **appends** the line the test prints. A retired revision (its registration removed) loses its line, in the same change that retires it and replaces it.
- The history of the file's exceptions, kept so the rule above is read against what happened: the base encoder wrote a witness query's partition set in a per-JVM iteration order, so two lines (`consumer.subscription-all-partitions` 1 and `produce.mixed-topic-outcomes` 1) were amended once because their captured values were arbitrary permutations; S7c (owner approval of 2026-12-11) removed the sixteen lines of the legacy phase-recipe revisions in their own commit; S13 (owner approval of 2026-12-12) replaced the lines of every revision that sends records with the lines of the revision that judges what each send did; S14 (the same approval) replaced the lines of every revision that begins, ends or abandons a transaction with the lines of the revision whose client operation assertion also judges those operations; S19 (the same approval) replaced the lines of every revision that stated a coordinator placement, a coordinator movement, a closed transaction or the members of a group with a specialised oracle with the lines of the revision that states it as a generic state invariant, and the hand-built `assertions` line, whose group-membership claim is now that invariant; it was done by a script that replaces exactly those lines in place and aborts, writing nothing, on any other registration or digest difference; S21 (the same approval, first tranche) replaced the thirty-seven lines of every revision whose exact-wire, group or transaction request held the response it expects with the lines of the revision whose definition states it in an assertion, by the same kind of aborting script (it refused any digest that changed without its revision, any unmatched removal and any unplaced addition). The second tranche of S21 (the same approval) replaced the fifty-two lines of every revision whose native offset lookup, member or offset request, epoch lookup, exact Metadata, topic administration, throttle probe, batched Produce, Produce attempt, commit attempt or consumer error check held the answer it expects with the lines of the revision whose definition states it in an `ActionAnswerAssertion`, by the same aborting script (it refused any digest that changed in place, any removal outside the revisions that moved and any unplaced addition). The third tranche of S21 (the same approval) replaced the one line of `consumer.group-capacity-retained`, whose two group coordinator bindings no assertion judged and which now states them explicitly as observed only under the one mandatory-judgment contract, by the same aborting script (extended to refuse any addition outside the approved revisions). The read input model (the same approval) then replaced the lines of the sixty-seven revisions that hold data reads or state them differently (sixty-eight lines: the two offset commits move to revisions 9 and 10 so that no revision number changes its digest in place) by the same script, and updated only the experiment revision and digest of the eight equivalence fixtures of `kestrel-tests/remote-go/contracts/equivalence`. S21's fourth tranche (the same approval) replaced the lines of the nineteen revisions that held an await, a quiet interval, a staged offset, a finalized feature, a timed Produce or a stable offset fetch whose outcome the request or its admission judged, and of the eight that held a raw-Produce await, an initialization await, an acknowledgment probe, a transaction resolution or a keyed Produce with such an outcome, with the lines of the revisions whose definitions state it; the aborting script refused any other difference. S21's fifth tranche (the same approval) replaced the lines of the fifty-nine revisions that held a poll, an await, a revocation check, a group transaction's processing or an external finish whose result the request or its admission judged, and that `Catalogue.OBSERVATION_IDS` moves one revision on, with the lines of the revisions whose definitions state each result in an `ActionAnswerAssertion` (`Polled`, `TopicDelivery`, `ValuesReceived`, `Revocations`, `AssignmentShares`, `ExternalValues`, `ProcessedInput`); the same aborting script refused every digest that changed in place, every removal outside the moved revisions and every unplaced addition, and each superseded revision is retired in `.github/qualification-justifications.txt`. The consumer-bound qualification that followed (S7c successors, S20) changed no digest and so no line.
- A change that moves, reshapes or re-encodes the codec (the shared definition codec, the `ActionRef` wire forms) is proved against this file, never against a second changed encoder.
