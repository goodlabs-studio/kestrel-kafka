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

## Kafka client lines (3.x and 4.x)

The build compiles and tests against the catalog's `kafka-clients` (3.9.x) unless `-Pkestrel.kafkaClients=<version>` selects another release, for example `./gradlew checkFast checkBackend -Pkestrel.kafkaClients=4.4.0`. The property moves every module and the consumer acceptance build (`acceptConsumer`) to that release; without it nothing changes. A 4.x run is a second run, never a substitute for the 3.x one.

- Production code must link against every supported line, because a consumer's build may resolve a newer `kafka-clients` than the one KESTREL declares. Do not import `org.apache.kafka.common.record`, `org.apache.kafka.common.utils.AppInfoParser` or the `AbstractRequest.parseRequest`/`AbstractResponse.parseResponse(ApiKeys, …)` overloads in main sources: they moved or changed between 4.1 and 4.4. The real Kafka backend reaches them through `KafkaClientsCompat`, which calls the same kafka-clients method main always called, looked up by the signature the line on the classpath has (on 3.x, the 3.x method itself, so the default path is unchanged); generated `*Data` messages and `parseResponse(ByteBuffer, RequestHeader)` are the same on every line.
- The wire actors (`kestrel-adapters/kafka-actors`) do the same through their own `internal/KafkaClientsCompat`: Produce, EndTxn, TxnOffsetCommit, OffsetCommit and OffsetFetch builders, OffsetFetch answers, `parseResponse`, record batches and `AppInfoParser.getVersion()`. On 4.x the EndTxn and TxnOffsetCommit builders are asked for the classic transaction protocol (`isTransactionV2Enabled = false`). `ProducerIdentityProbe` reads producer internals of the 3.9 series only and refuses any other line explicitly, so native producer identity observation is unavailable on a 4.x client (the 4.0 to 4.4 clients keep the same internals; binding the probe to them is a separate decision).
- Tests that build record batches use `KafkaRecordsFixture` and `KafkaClientsFixture` (`kestrel-tests/kafka-records-fixture`): the root build adds the `common` sources and the `public` (before 4.3) or `internal` (4.3 and later) record variant to a module's test sources.
- With `-Pkestrel.kafkaClients` every test JVM gets the system property `kestrel.kafkaClients`, so a test can hold the client on the classpath to the line the build selected. On a 4.x line, deprecation and removal warnings are not errors for test sources (their replacements, such as `KafkaConsumer.close(CloseOptions)`, do not exist in 3.x); main sources keep `-Werror` and suppress such a call narrowly.
- The kfake sidecar presents any release franz-go's `kversion` knows (4.0 to 4.4 at franz-go v1.22.3) through `KafkaTarget`. The managed real-Kafka broker stays `apache/kafka:3.9.2` by default; `-Pkestrel.realKafka.image=apache/kafka:<tag>` runs every `real-kafka` test against another release (`./gradlew :kestrel-tests:kfake-backend:realKafkaConformance -Pkestrel.kafkaClients=4.4.0 -Pkestrel.realKafka.image=apache/kafka:4.4.0`). `RealKafkaFixture` derives the release, the `KafkaTarget` and the release-specific expectations (the Produce versions the broker states) from the image; a release it has no row for is refused, not guessed. Running another release does not record conformance cells: the fidelity catalogue is updated only from a reviewed run.
- From Produce version 13 (4.1 clients against a 4.1+ broker) a Produce names its topics by id only (KIP-516). The interposer names each id as the broker answers for it (`TopicNames`: a topic-id lookup through the witness listener, cached for the session, the on-miss lookup a Kafka proxy makes; its admin client is created on the first id, so a 3.x client, which never sends one, opens nothing), before any rule is matched, so a rule that selects a topic by name applies however the client addressed it. An id the broker does not answer for stays `Unresolved(<topic id>)` and a rule by name does not match it: the scenario fails rather than passing on a fault that was never applied.
- A 4.4.0 broker states Produce 0 to 13 in ApiVersions although a 4.x client parses only 3 and later (KIP-896).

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

Apply the project compatibility and versioning policy when changing definitions and their encoding. A line may change, appear or disappear only when **all** of these hold:

- **Deterministic canonical encoding.** The digest is still the one the canonical encoder produces over the entire definition, the same on every JVM and in every order of construction. No second encoder, and no value computed anywhere but by the encoder, is written into the file.
- **Documented.** The change is stated where it is made: the commit message and the relevant design record say what changed in the definition and why, and the retirement or replacement of a catalogue revision is justified in `.github/qualification-justifications.txt` where the qualification gate needs it.
- **Intended obligations preserved.** A change never weakens an assertion, drops an obligation or turns a non-passing outcome into a pass to keep or to obtain a digest; it adds, strengthens or restates. Where a definition's identity changes, the changed definition is a new immutable revision (see `docs/design/remote-catalogue.md`), never an edit that reinterprets the old one.
- **Targeted.** The golden file is edited, appended to and trimmed line by line: the lines of the affected revisions are replaced, added or removed, and every other line is untouched. It is never regenerated, and the commit that changes it says which lines changed and why.
- **Java and remote equivalence verified.** The Java-built and the remote-submitted forms of every changed definition produce the same digest and the same verdict (the bound-equivalence fixtures and the remote conformance tests), so a changed line is the same change on both surfaces.

- The baseline is compared with the digest of the **current** encoder, which is the canonical encoding (`CanonicalMessageText`), so a change that makes a line differ without an intentional change of its definition is the bug, not the baseline.
- A new catalogue revision or fixture **appends** the line the test prints. A retired revision (its registration removed) loses its line, in the same change that retires it and replaces it.
- A change that moves, reshapes or re-encodes the codec (the shared definition codec, the canonical message text) is proved against this file, never against a second changed encoder.
