# Releasing KESTREL

This is the procedure and the failure handling for [ADR-0008](adr/0008-consumer-api-distribution-release.md)'s release policy, as implemented by #31. **No release has been made.** Every step below can be rehearsed with the dry run, which publishes nowhere and needs no credential.

## What a release is

One release version (`kestrel.version` in `gradle.properties`) names three Maven artifacts, published together, and a set of native executables:

| Artifact (`studio.goodlabs.kafka.kestrel`) | Contents |
| --- | --- |
| `kestrel-core` | the domain, application, composition root and compatibility registry, merged into one jar; no gRPC |
| `kestrel-backend-kfake` | the gRPC adapter, the generated control-protocol classes and the SHA-256 of every packaged executable |
| `kestrel-backend-kfake-sidecar` | the sidecar executable, one classified jar per platform (`linux-amd64`, `linux-arm64`, `darwin-arm64`, `darwin-amd64`, `windows-amd64`) |

Each has a main jar, sources, Javadoc, a POM with the metadata Maven Central requires, checksums and (when signed) `.asc` signatures. The executables are also attached, with `SHA256SUMS` and the release notes, to a GitHub Release. `kestrel-junit5`, `kestrel-scenarios` and the launcher do not exist yet, so they are not published; the pending gates below say so.

## Rehearse it (no credentials, nothing published)

```text
./gradlew :kestrel-dist:verifyDistribution     # publish to build/staging-repo and verify everything
./gradlew :kestrel-dist:releaseGates           # which gates are met and which are pending
./gradlew :kestrel-dist:releaseAssets          # build/release/assets: executables, SHA256SUMS, release notes
```

`verifyDistribution` needs Go (it cross-compiles the sidecar) and checks:

- every artifact has its jar, sources, Javadoc and POM, the four checksums, and (with `-Pkestrel.requireSignatures` and `KESTREL_SIGNING_KEY`) a signature;
- every POM has name, description, URL, licence, SCM and developer, the right group, artifact and version, and no dependency on an internal module (`kestrel-core` has no dependency at all);
- `kestrel-core` has only core packages and no transport; `kestrel-backend-kfake` only the gRPC adapter; every jar carries the licence and `Implementation-Version` equal to the release version;
- each sidecar jar holds exactly one executable, a real binary of its platform, whose SHA-256 is the one `kestrel-backend-kfake` embeds, and the executable of the machine running the check reports `kestrel-kfake <version>`;
- the sidecar is reproducible (the linux-amd64 build is made twice and must be identical) and its import graph does not include the feasibility spike (#12);
- a release tag, if given (`-Pkestrel.release.tag=v<version>`), equals `v` plus the version.

The release workflow's **dry run** does the same on a CI runner, with a throwaway signing key, and verifies every signature. Run it from the Actions tab: *release* → *Run workflow* → version, *Dry run* ticked (the default).

## Release gates

The release workflow publishes only after these.

| Gate | How |
| --- | --- |
| JVM compilation and tests, ArchUnit rules, backend contract tests, Go build, vet and the race detector | `./gradlew build`, run by the `verify` job |
| Packaging, POMs, artifact contents, signatures, version coherence between the Java artifacts and the sidecar | `:kestrel-dist:verifyDistribution` |
| Credentials isolated from pull requests | `WorkflowSecurityTest` (part of `build`) reads the workflow files |
| **Pending, recorded and never skipped silently:** `packaged-smoke-test` and `external-consumer-acceptance` (#32), `real-kafka-conformance` (#26), `launcher` (the launcher, the JUnit and programmatic API of ADR-0008) | `kestrel-dist/pending-gates.properties`, printed by every dry run and written into the release notes |

A pending gate blocks a release. A **pre-release** (`-alpha`, `-beta`, `-rc`) may accept pending gates explicitly (`accept_pending_gates` in the workflow, or `-Pkestrel.release.acceptPending=<ids>`), and the accepted gates are listed in the release notes. A **stable** release can accept none. No part of this assumes the release eligibility of ADR-0008 has been met: while any gate is pending, publishing is a conscious, recorded exception.

## Procedure for a real release

1. Decide the version (`0.1.0-alpha.1`, `0.1.0-beta.1`, `0.1.0`, ...). Edit **only** `kestrel.version` in `gradle.properties`, and add a `## [<version>]` section to `CHANGELOG.md` (the release notes are that section). Merge it by pull request.
2. Run the workflow as a **dry run** on that commit and read the result: the gates table, the platform table (a platform that was built but not exercised is labelled experimental), the artifacts.
3. Run it again with *Dry run* unticked and the pending gates you accept, if any. The `verify` job repeats the dry run in strict mode (publish mode: the tag, signatures and gates are enforced). The `publish` job then waits for **approval** in the protected `release` environment.
4. After approval, `publish` rebuilds with the real signing key, checks that the executables are byte-identical to the verified ones, uploads the artifacts to a **Maven Central staging** repository, attests build provenance for the executables, and last creates the GitHub Release and its tag `v<version>`, on the verified commit.
5. **Nothing is released to Maven Central automatically.** In the Central Portal, check the staged deployment (names, versions, signatures, validation result), then release it, or drop it.

Maintainer setup that the repository cannot do for itself, and that a release depends on:

- a GitHub **environment** named `release` with required reviewers, holding the secrets `KESTREL_SIGNING_KEY` (an armored private key), `KESTREL_SIGNING_PASSWORD`, `CENTRAL_USERNAME` and `CENTRAL_PASSWORD` (a Central Portal user token). They must exist nowhere else;
- a verified Central namespace for `studio.goodlabs.kafka.kestrel`, and the public signing key published to a key server;
- a **tag ruleset** protecting `v*` (no update, no deletion) so a release tag is immutable. The workflow also refuses to release a version whose tag already exists.

## Failure handling and recovery

| What happened | What to do |
| --- | --- |
| The dry run or `verify` fails | Nothing was published. Fix it and run again. A failed or incomplete verification can never produce a release: `publish` needs `verify`. |
| `publish` is rejected or times out at approval | Nothing was published. |
| The build or signing in `publish` fails, or the executables differ from the verified ones | Nothing was uploaded yet. Investigate (a difference means the build is not reproducible, which is a bug), fix, run again. |
| The Central upload fails or the staging repository is rejected | The tag does not exist (the GitHub Release is last). Drop the staging repository in the Central Portal, fix the cause, run again with the same version. |
| The Central upload succeeded and the GitHub Release step failed | The staging repository exists and the tag does not. Either re-run `gh release create` for the same verified commit by hand, or drop the staging repository and run again. |
| A Central deployment was released and something is wrong | **A released Central version cannot be deleted or changed.** Do not reuse the version. Publish the next version (`-alpha.2`, `0.1.1`) with the fix, say in its changelog what was wrong, and mark the GitHub Release of the bad version as a pre-release or withdraw it in its notes. |
| The tag exists but the release is wrong | The tag is immutable by policy. Treat it like the previous row: a new version. |

## What is not covered yet

The Central upload repository definition is the one part no dry run exercises (it needs the credentials), so its first use is its test; this is why the upload goes to a staging repository that a person releases. Snapshots are not published anywhere. Signing keys and key rotation, SBOM generation and a binary-compatibility check for the public API (ADR-0008, E) are not implemented.
