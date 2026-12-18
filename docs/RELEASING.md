# Releasing KESTREL

This is the procedure and the failure handling for [ADR-0008](adr/0008-consumer-api-distribution-release.md)'s release policy. Alpha releases and their version history are recorded in the changelog. A release is made by merging a pull request that [Release Please](https://github.com/googleapis/release-please) maintains. If that candidate fails before publication, the owner may authorize recovery of the same unpublished version at a later commit on `main`.

## What a release is

One version, written in `version.txt` and nowhere else, names a GitHub Release `KESTREL <version>` at the tag `v<version>`. Its assets:

| Asset | Contents |
| --- | --- |
| `kestrel-kfake-<version>-<platform>[.exe]` | the sidecar executable of each platform (`linux-amd64`, `linux-arm64`, `darwin-arm64`, `darwin-amd64`, `windows-amd64`) |
| `kestrel-pinned-<version>.tar.gz` | the complete pinned distribution: the Maven repository of `kestrel-core`, `kestrel-backend-kfake`, `kestrel-backend-kfake-sidecar`, `kestrel-junit5`, `kestrel-backend-kafka`, `kestrel-backend-kafka-managed` and `kestrel-kafka-actors`, the remote host (as a self-contained jar and as the runnable `kestrel-host-<version>.zip` with its `bin/kestrel-host` launcher) and the Go bindings module of `kestrel.remote.v1` and the Go binding session module, in the same archive and format as a development pin, which a maintainer can produce independently of a release without creating a tag or a release (designed for byte reproducibility; qualify with the gate for the actual revision/version and environment; [development/pinned-consumption.md](development/pinned-consumption.md)) |
| `SHA256SUMS` | the SHA-256 of the executables and of the archive (`sha256sum` format) |

A consumer fetches the archive by tag and verifies it by its SHA-256, as [obtaining a released distribution](development/pinned-consumption.md#obtaining-a-released-distribution) describes. The remote host is part of the archive as the packaged host assembly; it is not a separate Maven artifact. GitHub Releases are the only destination: nothing is published to Maven Central, and nothing is signed. Release Please writes the body of the first candidate from the conventional commits and the changelog. Recovery of an unpublished candidate uses that version's changelog section, whose predecessor is the last published release.

## How a release happens

1. **Commits** on `main` follow [Conventional Commits](https://www.conventionalcommits.org/) with the issue footer of `AGENTS.md`:

   ```text
   feat: add the group scope to a batched request

   Refs #56
   ```

   `feat` and `fix` appear in the changelog and decide the next version; `chore`, `docs`, `test` and `refactor` do not. `!` or a `BREAKING CHANGE:` footer marks a break.

   A pull request's **title** must be such a subject too (the `pr-title` check). Squash merge uses the pull request title and body, which become the commit Release Please reads.
2. **Release Please** keeps one release PR open (`chore: release <version>`), which changes `version.txt`, `.release-please-manifest.json` and `CHANGELOG.md`. The `jvm` and `dist` jobs of that PR build with `-Pkestrel.release`, and `dist` verifies the proposed version, that its tag does not exist, and that the changelog names the last published release, before it packages the distribution. Nothing else is declared or approved per release.
3. **Merging the release PR is the authorization of the first candidate commit.** On that push, Release Please creates the **draft** GitHub Release (no tag, nothing public) and `release.yml` continues:
   - `release-please` first refuses to run past a waiting draft, then refuses inconsistent bookkeeping. If the release PR has just reserved an unpublished version, Release Please may create the initial draft only. If that unpublished version is still reserved after a later commit, that is pending recovery and Release Please does not run. Only a published-ok state may propose the next version: first only the release (`skip-github-pull-request`), then, only if that created no release, only the PR (`skip-github-release`). One invocation does both and would propose the next PR before the draft it just made has a tag;
   - `resolve` reads the draft and its target commit (the merge commit, or the recovered commit);
   - `build` checks out exactly that commit and checks that the draft's tag is `v<version.txt>` and that the version is not a snapshot (a shell step, before anything is compiled), then runs `./gradlew build` and `:kestrel-dist:releaseAssets` (which runs `verifyDistribution` first) with `-Pkestrel.release`: the build and tests, the version coherence, the distribution, the pinned archive, the executables and `SHA256SUMS`. Ordinary pull requests package `releaseAssets` at the development version; a Release Please pull request packages it at the reserved release version. The release workflow rebuilds the exact commit rather than trusting an earlier run of a different version, and is read-only and holds no secret;
   - `publish` builds nothing: `release-publish.sh` checks that the draft targets the commit that was built and that the commit is on `main`, checks that the tag does not exist yet (GitHub ignores a draft's target when it does; only a genuine *not found* counts as absent), uploads the assets (a retry uploads over them) and checks that the draft holds exactly those assets, accepting GitHub's successful upload as the transfer of each file (consumers verify the archive by `SHA256SUMS` and its pinned SHA-256), checks the tag again, and **only then publishes the draft**, which creates the tag at that commit. It reads the tag back to confirm the commit.
4. A pre-release (`-alpha`, `-beta`, `-rc`) is published as a GitHub *pre-release*; a stable version is not.

### Versions

`release-please-config.json` uses the `simple` strategy (one version for the whole distribution, Java, Go and the rest) and the `prerelease` versioning. The proposals below were checked against Release Please **17.3.0**, the version the pinned `release-please-action` v4.4.1 bundles: the first release by `release-please release-pr --dry-run` against the real repository and configuration, the others by running the configured versioning strategy over the commits. Nothing here is assumed:

| Current version | Next release | How |
| --- | --- | --- |
| none (`0.0.0`) | `0.1.0-alpha.1` | the first release. Without help Release Please proposes `0.1.0-alpha` (no number), so the commit that introduced it carries `Release-As: 0.1.0-alpha.1` |
| `0.1.0-alpha.N` | `0.1.0-alpha.N+1` | nothing to do, whatever the commits are (`feat`, `fix` or a break) |
| `0.1.0-alpha.N` | `0.1.0-beta.1` | a commit with a `Release-As: 0.1.0-beta.1` footer. Changing `prerelease-type` does not do it: it applies only when a stable version starts a new prerelease, and `alpha.N` would go to `alpha.N+1` |
| `0.1.0-beta.N` | `0.1.0-beta.N+1` | nothing to do |
| `0.1.0-beta.N` | `0.1.0` | **one commit** with a `Release-As: 0.1.0` footer that also sets `"versioning": "default"` and `"prerelease": false` in `release-please-config.json`. The footer alone leaves the prerelease strategy, which would then propose `0.1.1-alpha` after the next fix; the config alone would propose `0.2.0-beta.N` |
| `0.1.0` | normal semantic versioning | `fix` is a patch, `feat` and a break are a minor (`bump-minor-pre-major` is set, so a break is not a 1.0.0 before its time) |

The first release, rehearsed against this repository: the PR is `chore: release 0.1.0-alpha.1` on the branch `release-please--branches--main--components--kestrel`, it updates `version.txt`, `.release-please-manifest.json` and `CHANGELOG.md`, and its changelog heading is `## 0.1.0-alpha.1 (<date>)` *without* brackets (a release with no predecessor has nothing to link a comparison to). Later headings are `## [<version>](<compare link>) (<date>)`. The history before Conventional Commits is ignored by Release Please (unparseable commits are skipped), so the first changelog lists only what follows it.

The footer must reach `main`: with a merge commit it is in the commit body; with a squash merge it must be in the squashed message. A `Release-As` is consumed by the next release PR, so it is never repeated.

A development build is `<version.txt>-SNAPSHOT` (for example `0.1.0-alpha.1-SNAPSHOT` while `0.1.0-alpha.1` is reserved or after it is published, which Maven orders below the release); there are no bump or reset commits. `-Pkestrel.release` (a flag: `-Pkestrel.release=false` is a development build) builds exactly `version.txt`, and `-Pkestrel.version=<version>` overrides both (a pin uses `0.1.0-pin.1`). After a release PR merge, `version.txt` names the reserved candidate until that version is published.

## What a release verifies

A release is eligible when the executable checks pass, and for no other reason. Each fact has one home, and nothing here repeats it:

| Fact | Where it lives |
| --- | --- |
| What is planned and done | GitHub issues |
| The architectural and behavioural contracts | the accepted ADRs |
| What has been compared with real Kafka, and the known divergences | the fidelity catalogue, `docs/conformance/fidelity-catalogue.tsv` |
| What works | the tests |
| What changed and what is limited | the release notes |
| Whether to release | the project owner, by merging the release PR, or by recovering an unpublished candidate at a named commit on `main` |

The checks are the same for a pre-release and a stable version:

| Check | How |
| --- | --- |
| JVM compilation and tests, ArchUnit rules, backend contract tests, Go build, vet and the race detector | `./gradlew build`, run by the `build` job; a Release Please pull request runs the same build with `-Pkestrel.release` |
| Packaging, POMs, artifact contents, checksums, version coherence between the Java artifacts, the sidecar and the pin, independent Java and Go consumer acceptance from the pinned artifacts | `:kestrel-dist:verifyDistribution` |
| The draft's tag is `v<version.txt>` at the commit it targets, and the version is not a snapshot | a shell step of the release `build` job |
| The release files are packaged: five executables, the pinned archive, a `SHA256SUMS` that matches them | `:kestrel-dist:releaseAssets`, run by the `dist` job on every pull request and by the release `build` job |
| A Release Please pull request proposes the reserved version, that tag is absent, and the changelog names the last published release | `release-pr-check.sh`, run by the `dist` job of that pull request |
| Release Please creates the initial draft after a release PR merge, and proposes the next version only when publication is complete | `release-bookkeeping.sh`, run by the release workflow before Release Please |
| The draft targets the built commit, which is on `main`; the draft holds exactly the assets built; the tag is absent before and is the release commit after | `release-publish.sh`, `release-state.sh` |
| Credentials isolated from pull requests, the build read-only, the draft published only after verification, the inputs verified before the build | `WorkflowSecurityTest` (part of `build`) reads the workflow files |

**Real-Kafka conformance is not a release check.** The `real-kafka-conformance` workflow is opt-in: it runs on a pull request carrying the label of that name, or by hand, and nothing requires it. Incomplete coverage does not make the project unreleasable; a scenario the catalogue does not list as verified is unverified; the catalogue, not the release body, is where that is stated. Run it, and update the catalogue, when a change to a backend's fidelity is what the pull request is about.

### What is verified on which platform

One sidecar is built for each of the five platforms, and every executable is checksummed and shipped, but **only `linux-amd64` is exercised by CI**. The others are built, packaged and checksummed, and are experimental: no support is claimed for them. The pin manifest records the platforms CI exercises (`platforms.exercised-by-ci`).

## Rehearse it

```text
./gradlew :kestrel-dist:verifyDistribution        # publish to build/staging-repo and verify everything
./gradlew :kestrel-dist:releaseAssets             # build/release/assets, as a development build
./gradlew :kestrel-dist:verifyReleasePinnedAsset  # the archive asset: listed in SHA256SUMS, consumed by the pin script
bash .github/scripts/test-release-flow.sh         # the release scripts against a fake gh
```

`verifyDistribution` needs Go (it cross-compiles the sidecar). On Windows the pin tasks may need `-Pkestrel.pin.bash=C:/Progra~1/Git/usr/bin/bash.exe`.

## Acceptance scenarios

Each is a test; the table names it.

| # | Scenario | Test |
| --- | --- | --- |
| 1 | A release is published from its draft: assets verified, tag at the release commit, Release Please's notes untouched | `test-release-flow.sh` |
| 2 | `-alpha`, `-beta` and `-rc` are published as pre-releases, a stable release is not | `test-release-flow.sh` |
| 3 | A draft holding an asset that was not built is left unpublished, with no tag | `test-release-flow.sh` |
| 4 | The publication script takes no waiver and reads no conformance state: pre-releases and stable releases are published on the same terms | `test-release-flow.sh` (scenario 2) |
| 5 | A failed upload leaves the draft unpublished, and a retry uploads again and publishes | `test-release-flow.sh` |
| 6 | A failed publication is retried at the draft's own commit; another commit, or one off `main`, is refused | `test-release-flow.sh` |
| 7 | The jars, the POMs and the executable report one version; the assets are read from where the build's artifact is downloaded | `verifyVersionCoherence`, `WorkflowSecurityTest` |
| 8 | A published release is never started over, uploaded to or changed; a retry of a tag with no draft is refused | `test-release-flow.sh` |
| 9 | While a draft waits, or just after one was made, Release Please does not open a PR | `test-release-flow.sh`, `WorkflowSecurityTest` |
| 10 | A draft whose tag already exists is never published; a failed tag lookup is not taken for absence | `test-release-flow.sh` |
| 11 | Published bookkeeping lets Release Please propose the next version | `test-release-flow.sh` |
| 12 | An unpublished manifest after a later commit is pending recovery; the release PR merge commit may still create the initial draft | `test-release-flow.sh`, `WorkflowSecurityTest` |
| 13 | Inconsistent bookkeeping refuses Release Please | `test-release-flow.sh` |
| 14 | A Release Please pull request is checked against the reserved version, the absent tag and the last published predecessor | `test-release-flow.sh`, `WorkflowSecurityTest` |
| 15 | A missing unpublished draft is recreated at an authorized commit on `main`, with no tag | `test-release-flow.sh` |
| 16 | An existing unpublished draft is retargeted after a source correction | `test-release-flow.sh` |
| 17 | Recovery refuses a published release, a missing predecessor, a moving branch reference, a commit off `main`, and a version that is not `version.txt` | `test-release-flow.sh` |

## Failure handling and retry

A failed release leaves a **draft** and **no tag**. Nothing public changes until `publish` succeeds, and a published release is never modified.

| What happened | What to do |
| --- | --- |
| The release PR's checks fail (a test or a distribution check) | Fix it on `main`; Release Please updates the PR. Nothing was released. |
| `resolve` says the release is already published, or has no draft | Nothing was changed. A published release and its tag are immutable: release a new version. |
| `build` fails for a cause outside the code (a flaky test, the runner) | The draft stays, unpublished. Re-run the failed jobs. |
| `build` fails and the source must change | The unpublished version stays reserved. Merge the fix on `main`, then recover that version at the corrected commit (below). Do not abandon the version and do not ask Release Please to propose the next one. |
| `publish` fails (upload, the asset check, the checksums) | The draft stays, unpublished, with no tag. Re-run the failed job, or run the workflow by hand with the tag. It uploads over the draft's assets and publishes. |
| `publish` failed, and the release turns out to be published (the request succeeded and the answer was lost), so a retry says it is already published | Do not retry; check the release: it is published, it holds every asset (`gh release view <tag>`), and its tag is at the release commit (`gh api repos/<owner>/<repo>/git/ref/tags/<tag>`). If so it is complete. If the tag is elsewhere it is immutable: release the next version and say so in its changelog. |
| `publish` says the draft targets another commit, or the commit is not on `main` | Do not publish. Recover the unpublished candidate at the intended commit on `main`. |
| A draft is waiting and a push says Release Please did not run | Retry it, recover it, or leave it waiting. Release Please does not run past a draft, because a draft has no tag and the next run could not tell which release came first. |
| Bookkeeping names an unpublished version and Release Please did not run | Recover that version. Do not reset `version.txt` and do not use `Release-As` to skip it. |
| The tag exists but the release is wrong | The tag and the release are immutable by policy. Publish the next version with the fix, and say in its changelog what was wrong. |

**Retry by hand:** *Actions* → *release* → *Run workflow* from `main` with the tag (`v0.1.0-alpha.1`). Leave recover unset. Release Please does not run; the workflow builds the draft's own commit again.

**Recover an unpublished candidate:** merge the correction on `main`, then *Run workflow* from `main` with the tag, the exact 40-character commit SHA, and recover. Recovery retargets an existing draft or recreates a missing one, writes the changelog section as the notes, and then runs the same verify-and-publish jobs. It refuses a published release, a moving branch reference, a commit off `main`, and a version that does not match `version.txt`.

## Setup the repository cannot do for itself

- **`RELEASE_PLEASE_TOKEN`**: a repository secret holding a dedicated **fine-grained personal access token**, scoped to this repository only, with *Contents: read and write* and *Pull requests: read and write* (and the metadata read that every token has). It is used only by the Release Please job. A release PR opened with the default `GITHUB_TOKEN` starts no workflow, so its checks would never run. Rotate it before it expires.
- A **tag ruleset** protecting `v*` (no update, no deletion) so a release tag is immutable.
- **Immutable releases** (*Settings → General → Releases*, if the plan offers it), so that a published release's assets cannot be replaced either. The workflow never edits a published release, but only this setting prevents it.
- *Settings → Actions → General*: allow GitHub Actions to create and approve pull requests is **not** needed; the token above opens the PR.
- Squash merge uses the pull request title and body (`PR_TITLE` / `PR_BODY`), so the commit Release Please reads is the checked title, not an earlier commit subject.

## What is not covered yet

The first run is the end-to-end test of the token, of Release Please's draft and tag behaviour with the `v*` ruleset, and of the publication; rehearse the draft's timing (a draft has no tag, and publishing it creates the tag at the draft's target commit) with the first alpha and read the result. **Patch releases from a branch other than `main` (a hotfix) are not supported**: the workflow runs for pushes to `main`, and `release-publish.sh` refuses a commit that is not on `main`. Supporting them would need per-branch Release Please configuration, a release-branch trigger and a decision on how a patch interacts with a newer pre-release. Snapshots are not published anywhere. Signing, an SBOM and a binary-compatibility check for the public API (ADR-0008, E) are not implemented. Maven Central publication was removed (#268): the previous implementation is in the history if it is wanted again.
