# Pinned consumption of KESTREL

How a consumer's CI obtains KESTREL by a **version and a SHA-256**, with the same bytes on every run, without Maven Central, without KESTREL source and without a Go toolchain. The decision and its alternatives are ADR-0008 F (#122). This is a procedure, not a release.

## What a pin is and is not

- A pin is **one archive** of the staged repository (`kestrel-pinned-<version>.tar.gz`) and the two values a consumer records: the **version** and the **SHA-256 of that archive**. Inside are `repo/` (a Maven repository with the four artifacts and every platform's sidecar), `PIN-MANIFEST.properties` and `PIN-FILES.sha256`.
- The manifest records the version, the **source revision** the artifacts were built from, the Java minimum, the platforms packaged, the platforms KESTREL's CI exercises (`linux-amd64` only), and the number of files. `PIN-FILES.sha256` holds the SHA-256 of every file.
- A pin is **not a release**. Producing one creates no tag and no GitHub Release, and it is not signed. A release is made by the release workflow, which verifies its inputs and the distribution again. A pin must not be described as a release.
- A pin makes **no platform claim** beyond `linux-amd64`. The archive carries the sidecar of every platform the build cross-compiles; only `linux-amd64` is exercised by KESTREL's CI. That the `windows-amd64` sidecar ran (packaged, checksum-verified launch, no Go) on one Windows 11 machine during the integration spike (#118) is **observed evidence, not support**.
- The consumer needs `bash`, `tar`, `sha256sum` or `shasum`, and a **Java runtime at the declared minimum** (17 today; the manifest says). It does not need KESTREL source, Go, Docker or network access to Maven Central for KESTREL.

## Producing a pin

From a clean checkout of the commit to pin, with Go on the `PATH` (the build cross-compiles the sidecar):

```text
./gradlew :kestrel-dist:verifyDistribution :kestrel-dist:pinnedArchive -Pkestrel.version=<fixed version>
```

- Use a **fixed version** (for example `0.1.0-pin.1`) on the command line; `gradle.properties` is not edited. A `-SNAPSHOT` is republished under new timestamps on every build, so it is not a pin, and the consuming script refuses one unless it is told otherwise.
- The tree must be clean: the manifest records `git rev-parse HEAD`, and the build refuses uncommitted changes (`-Pkestrel.pin.allowDirty` exists for a local experiment and is never for a pin).
- `verifyDistribution` includes `acceptPinnedConsumption`, which consumes the archive just built exactly as a consumer does and runs the scenarios from it, so a pin that is produced has already passed its own consumption. `pinnedArchive` alone repeats every other check (version coherence, import graph, reproducible sidecar, consumer acceptance from the staged repository).
- The build runs the pin script, so it needs `bash` and `tar`. On Windows a WSL `bash` can come first on the `PATH`; name Git Bash with `-Pkestrel.pin.bash=<path to bash.exe>`. Windows is observed only (below).
- Output in `build/pinned/`: `kestrel-pinned-<version>.tar.gz`, `kestrel-pinned-<version>.tar.gz.sha256` and `kestrel-pinned-<version>.manifest.properties` (the manifest with the archive name and checksum added, for a person to read without unpacking). The build prints `pin: version=<version> sha256=<hex>`.
- **Store the verified archive.** The pin is the bytes. The archive task normalizes publication metadata, timestamps and archive order for byte reproducibility, as described in [the release process](../RELEASING.md). Qualify that property by comparing independently built archives of the same committed revision, version and build inputs before publishing a release; a successful single build does not establish reproducibility. Keep the verified archive (a private release asset or an Actions artifact with a retention the consumer can live with, or the consumer's own cache). Recording the revision and the checksum in the consumer's repository is the pin; the archive is how those bytes reach CI. Where the archive is kept is the maintainer's decision, and nothing here uploads it.

### Qualify archive reproducibility

For the committed release candidate, run the explicit byte-reproducibility gate from Bash. The output directory must not exist, its parent must exist, and it must be outside the checkout. Supply a fixed version and, on Windows, the documented Git Bash override if needed. On Windows use a short, new output path (for example `D:/Developer/e7/rp` with an existing parent): nested evidence directories also contain the temporary build worktrees and may exceed filesystem path limits during cleanup. If cleanup fails, the gate fails even when archive checksums match. Preserve the evidence, remove only the exact worktrees recorded by that invocation, and rerun at a short path. Never delete unrelated temporary directories or worktrees:

```bash
bash verification/release/reproduce-pin.sh 0.1.0-candidate.1 ../pin-reproducibility
```

The gate builds the same commit and version in two new detached worktrees without the Gradle task-output cache or recorded verification reuse. It checks both archive checksums, consumes each through the supported pin consumer, checks the manifest revision/version/clean state and compares the **archive bytes**, not just extracted files. It records both archives, extracted distributions, checksums and build/consume logs in the output directory and removes the disposable worktrees. On mismatch the extracted-tree diff is diagnostic only: identical payloads with different archive bytes still fail. Use the verified first archive as the downstream candidate. The separate system acceptance campaign remains required; this packaging gate is not that campaign.

The gate's synthetic controls (`bash verification/release/test-reproduce-pin.sh`) test a byte-identical pair, changed payload, different archive metadata with identical payload, wrong revision, wrong checksum and failed second build, plus refusal of dirty source and an existing output directory. They exercise the real pin consumer, but do not establish actual KESTREL archive reproducibility.

## The remote host in a pin (B1, #54)

A pin also carries the remote host as one **self-contained jar** under `repo/studio/goodlabs/kafka/kestrel/kestrel-host/<version>/kestrel-host-<version>-all.jar` (its own classes and its third-party runtime dependencies, with the KESTREL modules left out). It is **not a published artifact**: it is staged beside the staging repository, not in it, so no release step publishes or verifies it as a release artifact, and the manifest says `unpublished=kestrel-host-all`. A consumer that is not a JVM project starts the host as a child process:

```text
java -cp kestrel-host-<v>-all.jar:kestrel-core-<v>.jar:kestrel-backend-kfake-<v>.jar:kestrel-backend-kfake-sidecar-<v>-<platform>.jar \
     studio.goodlabs.kafka.kestrel.host.HostMain
```

writes `sha-256:<hex of its secret>` on the host's standard input, reads the `kestrel-host-ready` line from its standard output, and dials the printed address with generated gRPC bindings. `:kestrel-dist:acceptPinnedRemote` (part of `verifyDistribution`) does exactly that with the Go suite of `kestrel-tests/remote-go`, from the verified pin only, with every directory holding `go` taken off the host's PATH and a temporary directory nobody used, so the packaged sidecar can only have been extracted from the pinned artifact.

## Consuming a pin

The consumer vendors `kestrel-consumer-acceptance/pin/kestrel-pin.sh` and records the version and the SHA-256 (two values, changed together):

```text
bash kestrel-pin.sh consume --archive kestrel-pinned-0.1.0-pin.1.tar.gz \
  --version 0.1.0-pin.1 --sha256 <64 hex digits> --into build/kestrel
```

The last line it prints is `repo=build/kestrel/repo`. The consuming build resolves `studio.goodlabs.kafka.kestrel:*` from that directory **only** (as a file Maven repository restricted to that group), declaring the core, the backend, the JUnit adapter if used, and the sidecar of its platform as `kestrel-backend-kfake-sidecar:<version>:<platform>`; see `kestrel-consumer-acceptance/build.gradle.kts`, which is the reference for a Gradle consumer. A non-JVM consumer (ORKA's Go tests) starts the JVM that does the orchestrating from that repository's jars; how it does is the supported interface of #54, not this document.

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

## Verifying a pin

- **A consumer** verifies by consuming: the script above is the verification, and a changed archive fails before anything is used. A consumer that wants a second opinion compares `source.revision` in `PIN-MANIFEST.properties` with the commit it expects.
- **KESTREL** verifies with `:kestrel-dist:acceptPinnedConsumption` (part of `verifyDistribution`, so of CI's `dist` job): it consumes the freshly built archive with the script, runs `PackagedScenarioTest` from the verified repository only, with no Go on the `PATH`, and runs `PinnedConsumptionTest`, which feeds the script a corrupted archive, a truncated one, the wrong pin, a missing archive, a substituted artifact inside an archive that matches its own pin, an extra file, a missing platform jar, a platform the archive does not cover, a wrong version, a SNAPSHOT, a `JAVA_HOME` with no Java, a Java older than the minimum and a Java whose version cannot be read. Each must fail with its reason and leave nothing unpacked.
- Not covered: a missing Java is tested through `JAVA_HOME` (nonexistent, too old, unreadable); the case of no `java` on the `PATH` and no `JAVA_HOME` is the same code path with a different message and is not run. Only `linux-amd64` is exercised by CI; the script and `acceptPinnedConsumption` have been run on Windows 11 with Git Bash, and the script on Linux under WSL 2, by hand: observation, not support. In the plain `acceptConsumer` run `PinnedConsumptionTest` is skipped (no pin is handed to it); the pinned run is `acceptPinnedConsumption`.

## Bumping a pin

1. Produce the new pin (above) from the commit the consumer should move to.
2. In the consumer's repository change the **version and the SHA-256 together**, in one reviewed change, and note the `source.revision` of the manifest in the change description.
3. The consumer's CI consumes the new pin. If any check of the table fails, the bump is rejected as it stands; nothing falls back to the old pin on its own.
4. The previous archive may be discarded only when nothing pins it.

Permanent pin archives are to be stored as **release assets in a separate private repository** (ADR-0008 F, revised for GitHub Free; **not built**): a consumer downloads the asset with an authorised credential and verifies the recorded SHA-256 with `kestrel-pin.sh`. A private Maven repository is deferred. Until the maintainer approves the storage and a manually authorised publishing step, nothing publishes.

## What is not verified yet

Recorded in the fidelity catalogue (`docs/conformance/fidelity-catalogue.tsv`); none of it is a release condition:

- Real-Kafka conformance (#26): two fault-free baseline scenarios are Reproduced against Apache Kafka 3.9.0, but no fault scenario has been compared against real Kafka. The `real-kafka-conformance` workflow is opt-in, not required.
- A development pin does not satisfy any release step (the release PR, the draft and its publication, `docs/RELEASING.md`).

Using a pin in a consumer's CI does not weaken, bypass or satisfy either.
