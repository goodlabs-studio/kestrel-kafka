# Pinned consumption of KESTREL

How a consumer's CI obtains KESTREL by a **version and a SHA-256**, with the same bytes on every run, without Maven Central, without KESTREL source and without a Go toolchain. The decision and its alternatives are ADR-0008 F (#122). This is a procedure for consuming a distribution; the release process is in [RELEASING.md](../RELEASING.md).

## What a pinned distribution is

- A pin is **one archive** (`kestrel-pinned-<version>.tar.gz`) and the two values a consumer records: the **version** and the **SHA-256 of that archive**. Inside are `repo/`, `PIN-MANIFEST.properties` and `PIN-FILES.sha256`.
- `repo/` holds a Maven repository with these artifacts, plus every platform's sidecar:
    - `kestrel-core`
    - `kestrel-backend-kfake`
    - `kestrel-backend-kfake-sidecar`
    - `kestrel-junit5`
    - `kestrel-backend-kafka`
    - `kestrel-backend-kafka-managed`
    - `kestrel-kafka-actors`
- The archive also carries the **Go bindings module** of `kestrel.remote.v1` (`repo/studio/goodlabs/kafka/kestrel/kestrel-remote-go-bindings/<version>/remotev1`, with its `go.mod` and `go.sum`): the generated stubs of the schema of that very version, so a Go consumer takes them from the pin instead of generating them. Like the host it is staged beside the Maven publications, is not a Maven artifact and is not published to a module proxy (the manifest says `unpublished=kestrel-host-all,kestrel-remote-go-bindings,kestrel-remote-go-binding-session`); a consumer resolves it with a `replace` to the extracted directory.
- The archive also carries the **Go binding session module** (`repo/studio/goodlabs/kafka/kestrel/kestrel-remote-go-binding-session/<version>/bindingsession`, sources, `go.mod`, `go.sum` and a README): the reusable session machinery of a Go consumer that binds its own implementation (stream and handshake, journal and delivery acknowledgement, reconnection at a higher epoch and fencing, reconciliation of a repeated invocation, cancellation and cleanup), without any product. It is version-aligned with the host and the bindings of the same pin, unpublished, and not a Go SDK; the consumer supplies its operations and resolves the module, and its `remotev1` requirement, with a `replace` to the pin's copies.
- The archive also carries the **packaged remote host**, a self-contained jar. It is part of the distribution but is **not a Maven artifact**: it is staged beside the Maven publications, not published as one, and it is not independently published to Maven Central (see [Starting the remote host](#starting-the-remote-host)).
- The manifest records the version, the **source revision** the artifacts were built from, the Java minimum, the platforms packaged, the platforms KESTREL's CI exercises (`linux-amd64` only), and the number of files. `PIN-FILES.sha256` holds the SHA-256 of every file.
- A **development pin** can be produced independently of a release (see [Producing a development pin](#producing-a-development-pin)). Producing one creates no tag and no GitHub Release, and it is not signed. **Official GitHub Releases include the pinned archive as a release asset**, in the same format. A consumer can pin either a development distribution or a released distribution by recording its version and SHA-256. Do not describe a development pin as a release.
- A pin makes **no platform claim** beyond `linux-amd64`. The archive carries the sidecar of every platform the build cross-compiles; only `linux-amd64` is exercised by KESTREL's CI. That the `windows-amd64` sidecar ran (packaged, checksum-verified launch, no Go) on one Windows 11 machine during the integration spike (#118) is **observed evidence, not support**. A packaged platform is not a verified platform.
- The consumer needs `bash`, `tar`, `sha256sum` or `shasum`, and a **Java runtime at the declared minimum** (17 today; the manifest says). It does not need KESTREL source, Go, Docker or network access to Maven Central for KESTREL. Third-party dependencies (for example `kafka-clients`) still resolve from the consumer's normal dependency repositories.

## Obtaining a released distribution

Official KESTREL releases are distributed through the project's GitHub Releases. Each release includes a versioned pinned archive and `SHA256SUMS`. KESTREL artifacts are not published to Maven Central. Development pins may be retained separately by their producers or consumers.

1. Open the [GitHub Releases](https://github.com/goodlabs-studio/kestrel-kafka/releases) page and select the release you want. Select the documentation and generated bindings of **that** version; the current source tree may be ahead of any release.
2. Download `kestrel-pinned-<version>.tar.gz` and `SHA256SUMS`.
3. Record the version and the archive's SHA-256 (the line for the archive in `SHA256SUMS`) in your repository, in one reviewed change.
4. Consume and verify the archive as described next. The archives are not signed; the SHA-256 recorded by you is the pin.

The same release holds the sidecar executables of each platform, listed in `SHA256SUMS`. A consumer of the archive does not need them separately. The release process, including how a release is authorized and published, is in [RELEASING.md](../RELEASING.md).

## Consuming and verifying the archive

The consumer vendors `kestrel-consumer-acceptance/pin/kestrel-pin.sh` and records the version and the SHA-256 (two values, changed together):

```text
bash kestrel-pin.sh consume --archive kestrel-pinned-<version>.tar.gz \
  --version <version> --sha256 <64 hex digits> --into build/kestrel
```

The last line it prints is `repo=build/kestrel/repo`. The consuming build resolves `studio.goodlabs.kafka.kestrel:*` from that directory **only** (as a file Maven repository restricted to that group), declaring the core, the backend, the JUnit adapter if used, and the sidecar of its platform as `kestrel-backend-kfake-sidecar:<version>:<platform>`; see `kestrel-consumer-acceptance/build.gradle.kts`, which is the reference for a Gradle consumer. A non-JVM consumer starts the JVM that does the orchestrating from that repository's jars, as the next section describes.

The script does, in this order, and stops at the first failure, leaving nothing in `--into`:

| Check | Failure (exit status) |
| --- | --- |
| The archive exists and its SHA-256 equals the pin, before anything is read from it | archive not found, or "does not match the pin", naming both checksums (11) |
| The archive has no absolute path, parent directory or link entry | (12) |
| It is a pin (manifest, file list, `repo/`), and its version is the one asked for; a SNAPSHOT needs `--allow-snapshot` | (13, 14) |
| A Java is usable at the manifest's minimum (`JAVA_HOME` if set, never replaced by another Java silently; else the `java` on the `PATH`) | no java, version unreadable, or "needs Java 17 or newer, found Java N" (16) |
| Every file is the one `PIN-FILES.sha256` lists, none is missing, none extra | "does not match the manifest", "is missing", "not listed in the manifest", naming the file (13) |
| The sidecar of this platform is in the pin (`KESTREL_PIN_PLATFORM` overrides detection) | "no sidecar for platform X in this pin: it covers ..." (15) |

The sidecar is then verified a second time by the launcher against the checksum embedded in the backend jar, before every launch. A tampered extracted executable is never run (pinned by `PackagedBackendFailuresTest`).

How consumption is verified:

- **A consumer** verifies by consuming: the script above is the verification, and a changed archive fails before anything is used. A consumer that wants a second opinion compares `source.revision` in `PIN-MANIFEST.properties` with the commit it expects.
- **KESTREL** verifies with `:kestrel-dist:acceptPinnedConsumption` (part of `verifyDistribution`, so of CI's `dist` job): it consumes the freshly built archive with the script, runs `PackagedScenarioTest` from the verified repository only, runs every consumer workflow of the plan (the `workflows` package of the acceptance project: reuse, bind, external lane, author, intervene, compose, async, cancel, preflight refusal, missing observations, imperative control and JUnit; a workflow that did not run, ran no test or was skipped fails the task), with no Go on the `PATH`, runs `PackagedManagedQualificationTest` (only here: the plain `acceptConsumer` run excludes it by its `packaged-qualification` tag and keeps the representative `PackagedManagedCatalogueTest`), a generated inventory of every registered catalogue revision that declares an actor plan, run with the distributed managed provider and the packaged sidecar (an admitted revision must `Pass`; a refused one must be refused at preflight with its blocker named; the inventory lists no revisions and counts nothing, see [managed actors](../guide/using/managed-actors.md)), and runs `PinnedConsumptionTest`, which feeds the script a corrupted archive, a truncated one, the wrong pin, a missing archive, a substituted artifact inside an archive that matches its own pin, an extra file, a missing platform jar, a platform the archive does not cover, a wrong version, a SNAPSHOT, a `JAVA_HOME` with no Java, a Java older than the minimum and a Java whose version cannot be read. Each must fail with its reason and leave nothing unpacked.

## Managed qualification report and regression gate

The managed qualification inventories (the source one, `ManagedQualificationTest`, and the packaged one run by `acceptPinnedConsumption`) each write a
tab-separated report, in a deterministic order, with one record per registered catalogue revision: id, revision, provider reference, backend,
admission status (`admitted` or `refused-at-preflight`), source-verification status (`verified`, `unverified` or `not-assessed`), the result of the run
in that lane (`passed` or `not-qualified`; artifact qualification in the pinned lane), the blocker text verbatim and the lane (`source` or `pinned`). The
three statuses are separate fields and none is derived from another: the source lane takes the source status from the operation kinds whose contract tests
(`@SourceVerifies`, in `kestrel-adapters/kafka-actors`) passed in the same build, which `:kestrel-adapters:kafka-actors:sourceVerification` records and the source
inventory depends on; the pinned lane sees only artifacts and writes `not-assessed`. They are written to `kestrel-tests/kfake-backend/build/qualification/source.tsv` and
`kestrel-consumer-acceptance/build/qualification/pinned.tsv`. They are generated evidence of one run: never committed, not a support matrix.

`:kestrel-tests:simulator-conformance:compareQualification` reads them (it runs no inventory) and fails when

- the source and the pinned lane disagree on any revision (admission, result, blocker, provider or backend), or one lane lacks a revision the other has;
- an admitted revision in the source lane is not source-verified (the operation kind of its plan that has no passing contract test is the cause), the
  source lane assessed no source verification at all, or the pinned lane claims one;
- compared with a baseline report, a revision that passed there is refused, not qualified or absent now, unless a justification names it (reduced
  admission must be justified).

A revision that newly passes is reported as an improvement and a justification that matches no regression as unused; neither fails. Parameters:

```text
./gradlew :kestrel-tests:simulator-conformance:compareQualification \
    '-Pkestrel.qualification.pinned=<pinned.tsv>' \
    '-Pkestrel.qualification.baseline=<the report of a previous build>' \
    '-Pkestrel.qualification.justifications=<file>'
```

`kestrel.qualification.source` defaults to the source report of the checkout. A justification file has one `<id>@<revision> <reason>` line per
revision (`#` starts a comment; the reason is required). CI's `qualification-gate` job runs it on every build: it downloads the two lane artifacts,
takes as the baseline the source report artifact of the last successful `build` workflow run on `main` (without one, for instance on the first run
or after the artifact expired, it compares the lanes only and says so) and reads justifications from `.github/qualification-justifications.txt`, so a
justified reduction is a reviewed line in the pull request that makes it. To compare against a build of your own, download its
`managed-qualification-source` artifact and pass it as the baseline.

The S22 final acceptance comparison uses the **pre-consolidation historical baseline** preserved from [#525](https://github.com/goodlabs-studio/kestrel-kafka/issues/525#issuecomment-7625051059): the original eight-field TSV (no `source` column) is kept under `kestrel-tests/simulator-conformance/src/test/resources/qualification/pre-consolidation-source.8field.tsv` and converted by `HistoricalQualificationBaseline` to the current nine-field form with `source=not-assessed` (never inferred from admission or from a pass). The converted file is committed at `.github/qualification/pre-consolidation-baseline.tsv`. `:kestrel-tests:simulator-conformance:compareQualification` defaults to that baseline and to `.github/qualification-justifications.txt` when the Gradle properties are omitted; for S22 both the source and the pinned reports of the final tip must be supplied so the regression gate covers artifact qualification, not only the source inventory.

## The final integration gate

`:kestrel-tests:simulator-conformance:verifySliceGate` (part of `verifyDistribution`) is the executable gate of the final integration slice (S22 of the
[consolidation design](../design/consumer-api-consolidation.md#15-ordered-implementation-plan-cohesive-bdd-slices)). It lists nothing: the **required slices** are
the rows of the plan table of that design (without the gate's own row and the documentation row that is carried alongside every slice, which it names in a
note); the **evidence** of a slice is the test classes that declare it with a JUnit tag, `@Tag("slice:S13")`, one tag to a line on the class; and **green** is
read from the JUnit results the build produced. The gate fails, by slice name, when

- a slice of the plan has no test that declares it (the negative control: remove the evidence of a slice and the gate names that slice);
- a declared test class has no result (it did not run) or is not green (no test, a failure, an error or a skipped test);
- a tag names a slice the plan does not hold, so a mark can neither outlive its slice nor be misspelt into silence.

It depends on the `test` tasks of the modules that own tagged tests, found from their sources, and on `acceptPinnedConsumption` for the tests that run from
the pin, so running it runs those tests (or reuses their recorded results). It establishes that the declared evidence exists and passed; that the declared
tests are enough for a slice's done-criteria remains a review judgement. A new test that is the evidence of a slice carries the tag of the slice in the same
change, and a slice added to the plan is required with no edit to the gate. `SliceGateTest` holds the controls, including one over the real plan.

## Starting the remote host

The pin carries the remote host as one **self-contained jar** under `repo/studio/goodlabs/kafka/kestrel/kestrel-host/<version>/kestrel-host-<version>-all.jar` (its own classes and its third-party runtime dependencies, with the KESTREL modules left out). Both development pins and released pinned archives include it. It is the packaged **host assembly**, not a Maven artifact that is published or resolved as a dependency: it is staged beside the staging repository, so no release step publishes it to Maven Central or verifies it as a Maven publication, and the manifest says `unpublished=kestrel-host-all,kestrel-remote-go-bindings,kestrel-remote-go-binding-session`. A consumer that is not a JVM project starts the host as a child process:

```text
java -cp kestrel-host-<v>-all.jar:kestrel-core-<v>.jar:kestrel-backend-kfake-<v>.jar:kestrel-backend-kfake-sidecar-<v>-<platform>.jar \
     studio.goodlabs.kafka.kestrel.host.HostMain
```

(on Windows, use Windows-form paths such as `D:/...` separated by `;`; Git Bash paths such as `/d/...` are not understood by the native `java`) writes `sha-256:<hexadecimal SHA-256 digest of its secret>` on the host's standard input, reads the `kestrel-host-ready` line from its standard output, and dials the printed address with generated gRPC bindings. When the host's standard input closes, it releases what it owns and exits. `:kestrel-dist:acceptPinnedRemote` (part of `verifyDistribution`) does exactly that with the Go suite of `kestrel-tests/remote-go`, from the verified pin only, with every directory holding `go` taken off the host's PATH and a temporary directory nobody used, so the packaged sidecar can only have been extracted from the pinned artifact.

### The host distribution and its launcher

The same directory holds `kestrel-host-<version>.zip`, the runnable form of the host: `lib/*.jar` (the self-contained host jar, `kestrel-core`, the kfake backend and the sidecar jar of every packaged platform), `bin/kestrel-host`, and the project's `LICENSE`, `NOTICE` and `THIRD_PARTY.md`. The manifest names it (`host.distribution=kestrel-host-<version>.zip`) and `PIN-FILES.sha256` carries its checksum like every other file of the pin. Like the host jar it is not a Maven artifact and is not published on its own.

```text
unzip kestrel-host-<version>.zip -d kestrel-host
printf 'sha-256:<hex of sha-256 of your secret>\n' | KESTREL_JAVA=/path/to/java kestrel-host/bin/kestrel-host
```

`bin/kestrel-host` is a POSIX shell script (on Windows run it with Git Bash or WSL, or use the `java -cp` command above). It uses `KESTREL_JAVA`, else `$JAVA_HOME/bin/java`, else `java`, puts `lib/*` on the classpath and passes its arguments to `HostMain` unchanged (`--no-scenarios`, the limits, `--managed-executor CLASS`). It prints `kestrel-host-ready ...` once the credential line has been read and exits 0 when its standard input closes.

To install the optional managed executor, put its jar from the pin's `repo/` (`kestrel-kafka-actors-<version>.jar`) and the Kafka client with its dependencies (which you resolve from your own repository) on `KESTREL_HOST_CLASSPATH`, in the form your platform's `java -cp` uses, and name the provider:

```text
KESTREL_HOST_CLASSPATH=/path/kestrel-kafka-actors-<version>.jar:/path/kafka-clients-<v>.jar:... \
  kestrel-host/bin/kestrel-host --managed-executor studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider
```

`:kestrel-dist:acceptPinnedHostLauncher` (part of `verifyDistribution`) extracts the zip from the verified pin, checks that the launcher is executable and the legal files are present, starts `bin/kestrel-host`, requires the `kestrel-host-ready` line and requires a clean exit when standard input closes.

## Updating a pin

1. Obtain the new release (above), or produce a development pin from the commit the consumer should move to.
2. In the consumer's repository change the **version and the SHA-256 together**, in one reviewed change, and note the `source.revision` of the manifest in the change description.
3. The consumer's CI consumes the new pin. If any check of the table fails, the update is rejected as it stands; nothing falls back to the old pin on its own.
4. The previous archive may be discarded only when nothing pins it.

## Producing a development pin

This is a maintainer and development workflow. A consumer of a released distribution does not need it.

From a clean checkout of the commit to pin, with Go on the `PATH` (the build cross-compiles the sidecar):

```text
./gradlew :kestrel-dist:verifyDistribution :kestrel-dist:pinnedArchive -Pkestrel.version=<fixed version>
```

- Use a **fixed version** (for example `0.1.0-pin.1`) on the command line; `gradle.properties` is not edited. A `-SNAPSHOT` is republished under new timestamps on every build, so it is not a pin, and the consuming script refuses one unless it is told otherwise.
- The tree must be clean: the manifest records `git rev-parse HEAD`, and the build refuses uncommitted changes (`-Pkestrel.pin.allowDirty` exists for a local experiment and is never for a pin).
- `verifyDistribution` includes `acceptPinnedConsumption`, which consumes the archive just built exactly as a consumer does and runs the scenarios from it, so a pin that is produced has already passed its own consumption. `pinnedArchive` alone repeats every other check (version coherence, import graph, reproducible sidecar, consumer acceptance from the staged repository).
- The build runs the pin script, so it needs `bash` and `tar`. On Windows a WSL `bash` can come first on the `PATH`; name Git Bash with `-Pkestrel.pin.bash=<path to bash.exe>`. Windows is observed only (see [Verification boundaries](#verification-boundaries)).
- Output in `build/pinned/`: `kestrel-pinned-<version>.tar.gz`, `kestrel-pinned-<version>.tar.gz.sha256` and `kestrel-pinned-<version>.manifest.properties` (the manifest with the archive name and checksum added, for a person to read without unpacking). The build prints `pin: version=<version> sha256=<hex>`.
- **Store the verified archive.** The pin is the bytes. The archive task normalizes publication metadata, timestamps and archive order for byte reproducibility, as described in [the release process](../RELEASING.md). Qualify that property by comparing independently built archives of the same committed revision, version and build inputs before publishing a release; a successful single build does not establish reproducibility. Keep the verified archive somewhere the consumer can retrieve it (an Actions artifact with a retention the consumer can live with, or the consumer's own cache). Recording the revision and the checksum in the consumer's repository is the pin; the archive is how those bytes reach CI. Where a development pin is kept is its producer's decision, and nothing here uploads it.

## Qualifying archive reproducibility

For the committed release candidate, run the explicit byte-reproducibility gate from Bash. The output directory must not exist, its parent must exist, and it must be outside the checkout. Supply a fixed version and, on Windows, the documented Git Bash override if needed. On Windows use a short, new output path (for example `D:/Developer/e7/rp` with an existing parent): nested evidence directories also contain the temporary build worktrees and may exceed filesystem path limits during cleanup. If cleanup fails, the gate fails even when archive checksums match. Preserve the evidence, remove only the exact worktrees recorded by that invocation, and rerun at a short path. Never delete unrelated temporary directories or worktrees:

```bash
bash verification/release/reproduce-pin.sh 0.1.0-candidate.1 ../pin-reproducibility
```

The gate builds the same commit and version in two new detached worktrees without the Gradle task-output cache or recorded verification reuse. It checks both archive checksums, consumes each through the supported pin consumer, checks the manifest revision/version/clean state and compares the **archive bytes**, not just extracted files. It records both archives, extracted distributions, checksums and build/consume logs in the output directory and removes the disposable worktrees. On mismatch the extracted-tree diff is diagnostic only: identical payloads with different archive bytes still fail. Use the verified first archive as the downstream candidate. The separate system acceptance campaign remains required; this packaging gate is not that campaign.

The gate's synthetic controls (`bash verification/release/test-reproduce-pin.sh`) test a byte-identical pair, changed payload, different archive metadata with identical payload, wrong revision, wrong checksum and failed second build, plus refusal of dirty source and an existing output directory. They exercise the real pin consumer, but do not establish actual KESTREL archive reproducibility.

## Verification boundaries

- Not covered by the consumption tests: a missing Java is tested through `JAVA_HOME` (nonexistent, too old, unreadable); the case of no `java` on the `PATH` and no `JAVA_HOME` is the same code path with a different message and is not run. Only `linux-amd64` is exercised by CI; the script and `acceptPinnedConsumption` have been run on Windows 11 with Git Bash, and the script on Linux under WSL 2, by hand: observation, not support. In the plain `acceptConsumer` run `PinnedConsumptionTest` is skipped (no pin is handed to it); the pinned run is `acceptPinnedConsumption`.
- Real-Kafka conformance (#26) is recorded in the fidelity catalogue (`docs/conformance/fidelity-catalogue.tsv`), which is authoritative. Two fault-free baselines and two fault scenarios have been reproduced against Apache Kafka 3.9.2: `produce.acked-durable`, `txn.commit-abort-visibility`, `produce.lost-ack-retry` (`withhold-before-send` only), and `produce.before-apply-disconnect`. These results are restricted to kafka-clients 3.9.2 and the recorded configurations. Other fault scenarios and variants remain unverified.
- Real-Kafka conformance is **not a mandatory release gate**: the `real-kafka-conformance` workflow is opt-in, not required.
- A development pin does not satisfy any release step (the release PR, the draft and its publication, [RELEASING.md](../RELEASING.md)). Using a pin in a consumer's CI does not weaken, bypass or satisfy any of them.
