# Releasing KESTREL

This is the procedure and the failure handling for [ADR-0008](adr/0008-consumer-api-distribution-release.md)'s release policy, as implemented by #31. **No release has been made.** Every step below can be rehearsed with the dry run, which publishes nowhere and needs no credential.

## What a release is

One release version (`kestrel.version` in `gradle.properties`) names four Maven artifacts, published together, and a set of native executables:

| Artifact (`studio.goodlabs.kafka.kestrel`) | Contents |
| --- | --- |
| `kestrel-core` | the domain, application, composition root and compatibility registry, merged into one jar; no gRPC |
| `kestrel-backend-kfake` | the gRPC adapter, the generated control-protocol classes and the SHA-256 of every packaged executable |
| `kestrel-backend-kfake-sidecar` | the sidecar executable, one classified jar per platform (`linux-amd64`, `linux-arm64`, `darwin-arm64`, `darwin-amd64`, `windows-amd64`) |
| `kestrel-junit5` | the optional JUnit 5 adapter (`@Kestrel`, `Scenarios`); it brings `kestrel-core` and JUnit's API and chooses no backend |

Each has a main jar, sources, Javadoc, a POM with the metadata Maven Central requires, checksums and (when signed) `.asc` signatures. The executables are also attached, with the complete pinned distribution archive `kestrel-pinned-<version>.tar.gz` (the same archive and format as a development pin, byte-reproducible; a consumer fetches it by tag `v<version>` and verifies it by its SHA-256, which `SHA256SUMS` lists), `SHA256SUMS` and the release notes, to a GitHub Release, which is published only after Maven Central has published the artifacts. `kestrel-scenarios` does not exist yet, so it is not published.

## Rehearse it (no credentials, nothing published)

```text
./gradlew :kestrel-dist:verifyDistribution     # publish to build/staging-repo and verify everything
./gradlew :kestrel-dist:releaseGates           # which gates are met and which are pending
./gradlew :kestrel-dist:releaseAssets          # build/release/assets: executables, kestrel-pinned-<version>.tar.gz, SHA256SUMS, release notes
./gradlew :kestrel-dist:verifyReleasePinnedAsset  # dry run of the archive asset (no gates, nothing published)
```

`verifyDistribution` needs Go (it cross-compiles the sidecar) and checks:

- every artifact has its jar, sources, Javadoc and POM, the four checksums, and (with `-Pkestrel.requireSignatures` and `KESTREL_SIGNING_KEY`) a signature;
- every POM has name, description, URL, licence, SCM and developer, the right group, artifact and version, and no dependency on an internal module (`kestrel-core` has no dependency at all; `kestrel-junit5` depends on `kestrel-core` and `junit-jupiter-api`, and on no backend or transport);
- `kestrel-core` has only core packages and no transport; `kestrel-backend-kfake` only the gRPC adapter; `kestrel-junit5` only the adapter package; no class needs a newer Java than the declared minimum (`kestrel.javaRelease`); every jar carries the licence and `Implementation-Version` equal to the release version;
- each sidecar jar holds exactly one executable, a real binary of its platform, whose SHA-256 is the one `kestrel-backend-kfake` embeds, and the executable of the machine running the check reports `kestrel-kfake <version>`;
- the sidecar is reproducible (the linux-amd64 build is made twice and must be identical) and its import graph does not include the feasibility spike (#12);
- a release tag, if given (`-Pkestrel.release.tag=v<version>`), equals `v` plus the version;
- the **consumer acceptance** (`:kestrel-dist:acceptConsumer`, the project `kestrel-consumer-acceptance`, ADR-0014 F): a separate Gradle project that resolves KESTREL only from the staging repository, with no Go on its PATH, opens a cluster through `BackendRegistry` and the public API (the sidecar is the packaged one, verified and launched by the registry), runs an unmodified Kafka producer and consumer in another process, adds a broker and removes another under it, and reads the log independently; and, through `kestrel-junit5`, runs a deterministic scenario with an unmodified producer (the pass, a client that does not recover, an unsupported scenario that fails, an explicit abort, a mis-defined scenario, a missing executable and an absent sidecar, a tampered cached executable that is replaced by the verified one), four scenarios at a time on one registry. Its test task has a temporary directory of its own, emptied first, so the launcher's default cache can only come from the staged artifact; afterwards the build fails if nothing was extracted, a sidecar is still running or anything of ours but the cache is left behind. Run it alone with `./gradlew :kestrel-dist:acceptConsumer`; CI runs it as part of `verifyDistribution` in the `dist` job, and so does the release workflow.
- the **pinned consumption** (`:kestrel-dist:acceptPinnedConsumption`, #122, [development/pinned-consumption.md](development/pinned-consumption.md)): the verified staging repository is packed as one archive with a manifest (version, source revision, platforms, a checksum per file), obtained by version and SHA-256 with `kestrel-consumer-acceptance/pin/kestrel-pin.sh`, and the consumer acceptance scenarios run from what the script verified; a corrupted archive, a substituted or missing artifact, an uncovered platform and a missing or too old Java each fail before a scenario can run. A pin is not a release: it tags, releases and publishes nothing, and every release gate still applies to a public release.

The release workflow's **dry run** does the same on a CI runner, with a throwaway signing key, and verifies every signature. Run it from the Actions tab: *release* → *Run workflow* → version, *Dry run* ticked (the default).

## Release gates

The release workflow publishes only after these.

| Gate | How |
| --- | --- |
| JVM compilation and tests, ArchUnit rules, backend contract tests, Go build, vet and the race detector | `./gradlew build`, run by the `verify` job |
| Packaging, POMs, artifact contents, signatures, version coherence between the Java artifacts and the sidecar | `:kestrel-dist:verifyDistribution` |
| Credentials isolated from pull requests | `WorkflowSecurityTest` (part of `build`) reads the workflow files |
| **Pending, recorded and never skipped silently** | `kestrel-dist/pending-gates.properties`, printed by every dry run and written into the release notes |

Pending gates are of two kinds:

- **Mandatory**: none is pending. The minimum contract of any public release (ADR-0008, E: an unmodified Kafka client completing a deterministic scenario against the packaged backend, from a project with only the published artifacts, with the result reported through the JUnit adapter) is met by `kestrel-consumer-acceptance` (ADR-0014 F, #99, #32), and it runs in every `verifyDistribution`, so it cannot silently stop being met. A mandatory gate **can never be accepted or waived**: if one is added again and is pending, publish mode refuses and so does the workflow.
- **Waivable**: `real-kafka-conformance` (#26). A **pre-release** (`-alpha`, `-beta`, `-rc`) may accept it explicitly (`accept_pending_gates` in the workflow, or `-Pkestrel.release.acceptPending=<ids>`), and the acceptance is listed in the release notes. A **stable** release can accept none.

So, today, the dry run works, and a **pre-release** can proceed once it explicitly accepts `real-kafka-conformance`: no outcome has been compared against real Kafka, and the release notes will say so. A stable release cannot, so none is possible until #26 delivers. A distribution that makes no claim of usability would need its own designation and its own decision; it is not offered here.

### What is verified on which platform

One sidecar is built for each of the five platforms, and every executable is checksummed and shipped, but **only `linux-amd64` is exercised by CI**: the `dist` job runs the acceptance on a Linux runner (the sidecar of the machine running the check is the one that is run). The other platforms are built, packaged and checksummed, and the maintainers have run the acceptance on `windows-amd64` by hand; nothing else has been run, so those are labelled experimental in the release notes and no support is claimed for them. On a platform with no packaged sidecar the launcher fails before anything starts and says which platform it is and which ones are packaged (pinned by `SidecarExecutablesTest`).

## Procedure for a real release

1. Decide the version (`0.1.0-alpha.1`, `0.1.0-beta.1`, `0.1.0`, ...). Edit **only** `kestrel.version` in `gradle.properties`, and add a `## [<version>]` section to `CHANGELOG.md` (the release notes are that section). Merge it by pull request.
2. Run the workflow as a **dry run** on that commit and read the result: the gates table, the platform table (a platform that was built but not exercised is labelled experimental), the artifacts.
3. Run it again with *Dry run* unticked and the pending gates you accept, if any. The `verify` job repeats the dry run in strict mode (publish mode: the tag, signatures and gates are enforced). The `publish` job then waits for **approval** in the protected `release` environment.
4. After approval, `publish` rebuilds with the real signing key, checks that the executables are byte-identical to the verified ones (the executables only: the Maven artifacts are signed there with the real key and are not compared digest by digest with the verify job), and uploads the artifacts to the **OSSRH Staging API** of Maven Central.
5. It then **hands the staging repository over to the Central Portal** (`POST /manual/upload/defaultRepository/<namespace>?publishing_type=user_managed`, from the same job and so the same IP as the upload, which Sonatype requires) and waits until the Portal reports the deployment `VALIDATED`. It fails closed: it refuses an ambiguous deployment (more than one for the namespace) or one that is not exactly the four artifacts of this version, and it fails if validation fails or does not finish. See `.github/scripts/central-handoff.sh`; its decisions are tested against a local mock in CI (`test-central-handoff.sh`).
6. It then attests build provenance for the executables, records what it prepared in `release-manifest.properties` (the version, the commit, the Central deployment id, the digests of `SHA256SUMS` and the notes), keeps that manifest, `SHA256SUMS` and the notes as the **preparation record** (the Actions artifact `preparation-<version>`, which nobody can edit afterwards, kept 90 days), and only then creates a **draft** GitHub Release with the executables, the checksums, the notes and the manifest. A draft is not public and **has no tag**, and it can be edited, so it is never trusted on its own word.
7. **Nothing is released to Maven Central automatically** (the deployment is user managed). In the Central Portal, check the validated deployment (names, versions, signatures), then **publish** it, or drop it.
8. Once Central shows the deployment as published, run **release-finalize** (*Actions*, version). It runs in the same protected `release` environment and uploads nothing. It refuses unless:
   - the tag is **known** not to exist (`tag-absent.sh`: the authenticated API answered 404; a tag that exists, and any lookup that fails, stop it);
   - the preparation record is there, unexpired and exactly one, and comes from a **successful, manually started run of `release.yml`** that built the commit the record names (`verify-record.sh`);
   - there is exactly one release of the version and it is still a draft, and **it is what the record says** (`verify-draft.sh`): it targets the recorded commit, its **body** (what GitHub shows) is the recorded notes, its manifest, checksums and notes are byte-identical to the record's, the executables match the recorded checksums, and the assets are exactly those. An executable, its checksum and the manifest replaced together are caught, because the record is not in the draft;
   - **the deployment id in the record** (never a search by version) is `PUBLISHED` and holds exactly the four artifacts of this version (`central-published.sh`; `VALIDATED` means a person has still to publish it, `PUBLISHING` is waited for within bounds).

   Only then does it publish the draft, which creates the immutable tag `v<version>` on the recorded commit, and it reads the tag back through the API to confirm the commit. Publishing is the last action, so **no tag or public release exists for a version that Central has not published, and a dropped deployment leaves nothing to undo on GitHub**.

Maintainer setup that the repository cannot do for itself, and that a release depends on:

- a GitHub **environment** named `release` with required reviewers, holding the secrets `KESTREL_SIGNING_KEY` (an armored private key), `KESTREL_SIGNING_PASSWORD`, `CENTRAL_USERNAME` and `CENTRAL_PASSWORD` (a Central Portal user token). They must exist nowhere else;
- a verified Central namespace for `studio.goodlabs.kafka.kestrel`, recorded as the variable `CENTRAL_NAMESPACE` of the `release` environment (for example `studio.goodlabs`; it is account configuration, the workflow has no default and the handoff refuses to run without it, so confirm it against the Central Portal before a real release), and the public signing key published to a key server;
- a **tag ruleset** protecting `v*` (no update, no deletion) so a release tag is immutable. The workflows also refuse to release a version whose tag already exists.

## Failure handling and recovery

| What happened | What to do |
| --- | --- |
| The dry run or `verify` fails | Nothing was published. Fix it and run again. A failed or incomplete verification can never produce a release: `publish` needs `verify`. |
| `publish` is rejected or times out at approval | Nothing was published. |
| The build or signing in `publish` fails, or the executables differ from the verified ones | Nothing was uploaded yet. Investigate (a difference means the build is not reproducible, which is a bug), fix, run again. |
| The Central upload fails, or the handoff or validation fails (the script prints the Portal errors) | There is no tag and no draft. Drop the deployment in the Central Portal (and any stale staging repository), fix the cause, run again with the same version. |
| The handoff reports more than one deployment for the namespace | A stale one exists. Drop it in the Central Portal, then run again. The script never guesses which is ours. |
| The deployment was validated and the draft step failed | The validated deployment waits in the Portal and there is no tag. Either create the draft for the same verified commit by hand (with a manifest naming the deployment), or drop the deployment and run again. |
| The release workflow says a release of the version already exists | A draft of an earlier run is left. Delete it (and drop its deployment if it is still validated), then run again. |
| The deployment is dropped in the Central Portal instead of published | Nothing was released and there is no tag. Delete the draft and run the release workflow again with the same version. |
| `release-finalize` says the deployment is only `VALIDATED` | A person has still to publish it in the Central Portal. Publish it, then run `release-finalize` again. |
| `release-finalize` says the deployment is still `PUBLISHING`, or stops at the bound | Central is still working. Run it again once the Portal shows the deployment as published; it uploads nothing, so a retry is safe. |
| `release-finalize` says the record is missing, expired or ambiguous | The record lives 90 days. If it expired, or earlier attempts left more than one, delete the stale ones (and the stale draft) and run the release workflow again; a release that cannot be checked is not finalized. |
| `release-finalize` cannot find out whether the tag exists | A lookup that fails is not read as "free". Fix the access (token, network) and run it again. |
| `release-finalize` refuses the draft (changed commit, body, assets, checksums or notes) | The draft is no longer what the record says. Do not publish it. The Maven artifacts are on Central already, so find out what changed; if the draft cannot be trusted, delete it and publish the executables and notes again by hand from the verified commit, or release a new version. |
| `release-finalize` failed after Central published | Run it again: nothing is uploaded, and it publishes the draft once every check passes. If the draft was published already, it says the tag exists and stops. |
| A Central deployment was released and something is wrong | **A released Central version cannot be deleted or changed.** Do not reuse the version. Publish the next version (`-alpha.2`, `0.1.1`) with the fix, say in its changelog what was wrong, and mark the GitHub Release of the bad version as a pre-release or withdraw it in its notes. |
| The tag exists but the release is wrong | The tag is immutable by policy. Treat it like the previous row: a new version. |

## What is not covered yet

The Central upload repository definition, the handoff to the Portal and the check for `PUBLISHED` are the one part no dry run exercises (they need the credentials). The two scripts are tested against a local mock of the endpoints (what they send and what they refuse: a dropped deployment, another deployment id, `PUBLISHING`, `VALIDATED`, a wrong component set, that the check only ever reads), not against Central, so their first real use is their test; this is why the deployment is user managed and a person releases it. Likewise the finalization's reading of the Actions artifact API (the artifact's run and commit, the zip download) and of the draft's `body`, which the checks compare with the record while ignoring only line-ending style, have been exercised only against made-up objects. And the draft release's timing (a draft has no tag, and publishing it creates the tag on `target_commitish`, against the `v*` tag ruleset) follows GitHub's documentation and has not been exercised: **before the first real release, rehearse it with a disposable release in a throwaway repository with the same ruleset.** The Portal API paths and the shape of the search response follow the published Sonatype documentation and have not been confirmed against a live account. Snapshots are not published anywhere. Signing keys and key rotation, SBOM generation and a binary-compatibility check for the public API (ADR-0008, E) are not implemented.
