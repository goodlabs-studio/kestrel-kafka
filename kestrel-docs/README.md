# kestrel-docs

Builds the documentation site: the repository's own Markdown (`docs/`) plus references **generated from source**. Nothing generated is checked in. Authored API maps teach responsibilities and link to generated signatures and message definitions. Policy: [`docs/development/ai-workflow.md`](../docs/development/ai-workflow.md).

## Build

```text
./gradlew docs                        # THE build: everything below, into kestrel-docs/build/docs/
./gradlew docsPreview                 # serve kestrel-docs/build/docs/site on http://127.0.0.1:8000 (Ctrl+C to stop)
./gradlew :kestrel-docs:javadocGaps   # only the report of public Java elements with no Javadoc comment
```

Needed: a JDK (the build toolchain), **Go** (the same Go as the sidecar) and **Python 3.9 or later**. Nothing is installed globally: Buf and protoc-gen-doc are built from `tools/go.mod` and `go.sum`, and MkDocs Material is installed into `kestrel-docs/build/docs/venv` from the hash-pinned `requirements.txt`. The first run downloads those modules and wheels; later runs are incremental. The build looks for a usable interpreter itself (`py -3`, `python3`, `python`, then the one `uv` manages) and skips any that is not CPython 3.9 or later with binary wheels: on Windows the first `python` in Git Bash is often the MSYS2 one, which is not. If none is found it says what it tried; install one (python.org, or `uv python install 3.11`) or name one with `-Pkestrel.docs.python=<path to python>`, which can live in `~/.gradle/gradle.properties`.

`docs` fails on:

| Check | Where |
| --- | --- |
| a broken `{@link}`, a malformed Javadoc comment, any other Javadoc warning except a missing comment | `javadoc-*` tasks |
| a public package that is assigned to no documentation surface, or to two | `build.gradle.kts` |
| `buf lint` of the schemas | `protoLint` (rules in `kestrel-protocol/buf.yaml`) |
| a wire-incompatible schema change against `main` | `protoBreaking` (`buf breaking`, `WIRE_JSON`; needs `origin/main`, or `-Pkestrel.docs.breakingAgainst=<buf input>`) |
| a broken link, anchor or navigation entry | `docsSite` (`mkdocs build --strict`) |
| a missing entry point, broken local link/resource, leaked staged snippet input, or invalid hosted sitemap/canonical metadata | `docsVerify` |
| a missing, duplicated or malformed snippet region, an include that resolves to nothing, a snippet source CI does not run, or code written in a guide page | `docsSnippets` (`scripts/check_snippets.py`) |
| the generated scenario catalogue's index, anchors and statement of what a listing does not establish | `docsCatalogueIndex` (`scripts/check_catalogue_index.py`) |
| a regression in any of those checks | `docsTest` (`scripts/tests/`, run on every `docs`) |

A deliberate, owner-approved break of an Experimental, pre-1.0 message is recorded as a reviewed `breaking.ignore_only` entry in `kestrel-protocol/buf.yaml`, in the same PR, with its reference.

## System verification documentation

The [system verification guide](../docs/development/system-verification.md) distinguishes ordinary verification, distribution, real-Kafka conformance and repeated-run acceptance. The consolidated campaign includes `docs`, not just the ordinary build, and must retain strict snippet, link, Javadoc and schema checks. Review any deliberate pre-1.0 compatibility break against the actual baseline; do not waive unrelated schema checks or commit generated site output.

Documentation must distinguish KESTREL verification, scoped real-Kafka conformance, and consumers testing a real SUT. Explain fast scenario execution as a [durable product objective](../docs/policy/PROJECT_VISION.md); report measured performance and current practices in the [efficiency guide](../docs/guide/using/efficient-hosts.md), and label candidate virtual-time or client modifications as design work, not available API features. Never advertise acceleration or fidelity without qualification.

## Code samples in the guide

No code is written in a guide page. A sample is a named region of a canonical source file that CI compiles and runs,
delimited by `--8<-- [start:name]` and `--8<-- [end:name]` in a comment, and included with
`--8<-- "<repo-relative path>:name"` in a fenced block (MkDocs `pymdownx.snippets`). `snippet-sources.txt` lists the
sources; `docsStage` copies them verbatim into the staged tree, `check_snippets.py` validates the regions and every
include, and `mkdocs build --strict` fails on a missing file. To show new code, mark a region in a test that CI already
runs, add the file to `snippet-sources.txt` and include it; never paste code into a page. A documentation-only change
cannot skip the tests that run the examples: the CI job `docs-examples-gate` requires the jobs that run them.

## Output

| Path under `kestrel-docs/build/docs/` | What |
| --- | --- |
| `site/` | the static site; open `site/index.html`, no server or hosting needed (the search also works from a file system) |
| `generated/java/{java-api,backend-spi,remote-host}/` | the three Javadoc trees, one per surface, never merged |
| `generated/proto/{remote-v1,control-v1}/` | Markdown, JSON and the `.proto` of each versioned schema |
| `generated/inventory/` | capability matrix and scenario catalogue, executed from canonical Go and Java declarations without starting a broker. The catalogue page (`catalogue.md`, a stable entry point) opens with a notice that it is an inventory of definitions, not a certification of their execution, then an index of every definition grouped by identifier namespace and linked to its detailed entry (parameters and defaults, required capabilities, typed actor plans, assertions), then the five distinct properties (availability, backend eligibility, workload executor eligibility, behavioral qualification, real-Kafka conformance). It shows no qualification status: revision-specific source and artifact qualification reports are generated separately for the configuration and artifacts actually tested (see [qualification](../docs/guide/using/managed-actors.md#the-qualification-report-and-the-regression-gate)). Do not turn the static inventory into a second support matrix. `docsCatalogueIndex` checks the index |
| `reports/javadoc-gaps.txt` | public Java elements without a comment: a gap in the source, reported and never invented |
| `site-manifest.txt` | SHA-256 of every file of the site |

## Content ownership

Each kind of content has one authoritative source; a page links to it rather than copying it.

| Content | Authoritative source |
|---|---|
| Consumer workflows and explanations | Authored guides |
| Java signatures | Generated Javadoc |
| Remote and backend schemas | Generated protobuf references |
| Available catalogue definitions | Runtime catalogue |
| Backend capabilities | Canonical backend declarations |
| Real-Kafka fidelity | Fidelity catalogue and retained evidence |
| Architectural contracts | Accepted ADRs |
| Distribution contents and publication | Distribution implementation and release process |

Generated output is never checked in.

## Deterministic output

Tool versions are pinned (`tools/go.mod` and `go.sum`, `requirements.txt` with hashes, the JDK toolchain). Javadoc is run with no timestamp and no link to an external JDK documentation, MkDocs shows no build date in the page UI (the hosted sitemap may contain generation dates), and no font or icon is fetched. Two clean builds are compared through `site-manifest.txt`: `.github/scripts/docs-reproducibility.sh` does that; it runs on demand after a change to the documentation toolchain, not in CI.

## Layout

| Path | What |
| --- | --- |
| `build.gradle.kts` | the tasks above |
| `mkdocs.yml`, `hooks/` | the site; the hook points links to source files and directories at the repository |
| `../docs/index.md`, `../docs/reference/` | authored introductions and task-oriented API maps |
| `inventory/` | generators for the static backend advertisements and bound catalogue definitions |
| `tools/` | the Go module that pins Buf and protoc-gen-doc |
| `requirements.in`, `requirements.txt` | the Python toolchain; `requirements.txt` is `uv pip compile --generate-hashes --universal --python-version 3.11 requirements.in` |
| `scripts/` | the site verification, the snippet check, the manifest, and the tests of the checks (`scripts/tests/`) |
| `snippet-sources.txt` | the canonical sources the guide shows code from |

## Publishing and search indexing

The default `./gradlew docs` remains an offline-capable artifact. For a hosted build, use the exact public base URL (including any repository path and trailing slash):

```sh
./gradlew docs -Pkestrel.docs.siteUrl=https://goodlabs-studio.github.io/kestrel-kafka/
```

This sets canonical URLs, generates a populated sitemap and uses ordinary web search assets rather than offline search. `docsVerify` checks that sitemap URLs resolve to HTML, that canonical tags agree, that key entry points have descriptions, and that listed pages are not marked `noindex`. The read-only CI job checks both modes. Staged snippet inputs are not shipped; snippets still render in the guide.

The site is published automatically (#503). **Publish documentation** (`docs-pages.yml`) runs after a `build` run of a push to `main` completes, and publishes only when that run succeeded, `docs-examples-gate` included. Its `verify` job (`.github/scripts/docs-publish-verify.sh`) re-checks through the API that the run belongs to this repository, was a push (not a fork's pull request) to `main`, built the exact commit being published and passed the gate. The site is then built from that commit, not from the moving tip of `main`, with a read-only token; only the separate deployment job can publish. A commit that is no longer the tip of `main` is skipped, not an error, so a late or retried run never overwrites a newer site; the newer commit publishes its own. The tip is checked before the build, again before the upload, and a last time inside the deployment job, because a job re-run on its own keeps the outputs of the jobs it needs. The workflow has no workflow-level concurrency: only the deployment job is serialized (`docs-pages`), so a skipped or ineligible run, such as the build of a fork's pull request, never displaces a pending publication. The authorization script has behavioural tests (`.github/scripts/test-docs-publish-verify.sh`) that the architecture tests run with the ordinary build. Each page's banner states the development version and, in a published build, the commit it was built from (`-Pkestrel.docs.revision=<sha>`).

To recover (for example after a Pages outage), run **Publish documentation** by hand on `main`. It publishes the tip of `main` after the same verification, so it fails when that commit has no successful build; it is never a way around CI.

One-time setup, once the repository is public:

1. In repository **Settings → Pages**, select **GitHub Actions** as the source. The workflow is restricted to the public upstream repository.
2. Prefer one stable documentation URL. The default is `https://goodlabs-studio.github.io/kestrel-kafka/`; if using a custom domain, configure DNS and Pages HTTPS first, and set the repository Actions variable `KESTREL_DOCS_SITE_URL` to the matching absolute HTTPS URL ending in `/`. Do not publish with canonical URLs for a different host or path.
3. Check that the deployed home page, Java/remote quickstarts and `sitemap.xml` return HTTP 200 without authentication. Inspect canonical tags and try navigation/search from a deep link, including on mobile. Add a public link from the repository README and from [GoodLabs Studio](https://goodlabs.studio) after deployment is live.
4. Verify the site in Google Search Console and Bing Webmaster Tools; submit the deployed `sitemap.xml`. Check indexing reports and URL inspection. A sitemap is a discovery hint, not a guarantee of indexing. For a custom root domain, a root `/robots.txt` may advertise the sitemap; a project-path robots file does not govern the GitHub Pages origin.

The hosted site is a snapshot of `main`, not a release-specific manual. Do not claim that a documented feature is available in an older pinned distribution. Keep one canonical public URL rather than publishing identical sites under several names. Maintain release-specific docs separately if the compatibility burden warrants it (the hook `hooks/repo_links.py` links source files to `main`, which would change then).


## Developer learning path and review criteria

The guide teaches the consumer workflows first: install a matching pin, reuse a managed catalogue experiment, bind an actual implementation, compose at declared insertion slots and author portable experiments. Native Java workloads, external sequencing and imperative cluster control are advanced alternatives. Distinguish executor preflight, backend negotiation, source verification and actual artifact qualification. The current distribution contains the optional Kafka executor, runnable host, Go bindings and binding-session modules; documentation of a development pin must not imply publication of a release or availability in older releases. Explain semantic distinctions (before/after apply, observation vs witness, imperative vs runner ownership) in conceptual pages; put complete experiments in recipes and signatures in generated references.

Before treating a new guide as complete, a reader unfamiliar with the project should be able to choose an execution mode, run the first example, express a new behavioral requirement, establish a fault boundary without sleeps, choose evidence for the claim, find the relevant API and understand the result's scope. Have someone follow the guide without reading ADRs or source implementations. Record API ergonomics friction as a GitHub issue, rather than inventing a convenience API in a snippet. Clearly label fixture-based conformance walkthroughs; prefer standalone consumer examples for entry points. Maintain the explicit distinction between contract acceptance, capability support and real-Kafka fidelity.

When changing the inventory generators, run `./gradlew docs` and the existing clean-build reproducibility check. The inventory reflects static backend advertisements and default catalogue bindings, not per-session capability negotiation or qualification of every scenario.
