# kestrel-docs

Builds the documentation site: the repository's own Markdown (`docs/`) plus references **generated from source**. Nothing generated is checked in, and no API signature, RPC or message field is written by hand. Policy: [`docs/development/ai-workflow.md`](../docs/development/ai-workflow.md).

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
| a missing entry point, or a local link, fragment (authored pages) or resource of the built site that does not resolve | `docsVerify` |
| a missing, duplicated or malformed snippet region, an include that resolves to nothing, a snippet source CI does not run, or code written in a guide page | `docsSnippets` (`scripts/check_snippets.py`) |
| a regression in any of those checks | `docsTest` (`scripts/tests/`, run on every `docs`) |

A deliberate, owner-approved break of an Experimental, pre-1.0 message is recorded as a reviewed `breaking.ignore_only` entry in `kestrel-protocol/buf.yaml`, in the same PR, with its reference.

## Stabilization documentation

The [stabilization and acceptance page](../docs/development/stabilization.md) is part of the site navigation. It links to the authoritative repository ledger and distinguishes ordinary verification, distribution, real-Kafka conformance and repeated-run acceptance. The consolidated campaign includes `docs`, not just the ordinary build, and must retain strict snippet, link, Javadoc and schema checks. Review any deliberate pre-1.0 compatibility break against the actual baseline; do not waive unrelated schema checks or commit generated site output.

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
| `reports/javadoc-gaps.txt` | public Java elements without a comment: a gap in the source, reported and never invented |
| `site-manifest.txt` | SHA-256 of every file of the site |

## Deterministic output

Tool versions are pinned (`tools/go.mod` and `go.sum`, `requirements.txt` with hashes, the JDK toolchain). Javadoc is run with no timestamp and no link to an external JDK documentation, MkDocs shows no build date, and no font or icon is fetched. Two clean builds are compared through `site-manifest.txt`: `.github/scripts/docs-reproducibility.sh` does that; it runs on demand after a change to the documentation toolchain, not in CI.

## Layout

| Path | What |
| --- | --- |
| `build.gradle.kts` | the tasks above |
| `mkdocs.yml`, `hooks/` | the site; the hook points links to source files and directories at the repository |
| `../docs/index.md`, `../docs/reference/` | the few authored pages that introduce the surfaces; they describe scope and point at the ADRs, and list no API element |
| `tools/` | the Go module that pins Buf and protoc-gen-doc |
| `requirements.in`, `requirements.txt` | the Python toolchain; `requirements.txt` is `uv pip compile --generate-hashes --universal --python-version 3.11 requirements.in` |
| `scripts/` | the site verification, the snippet check, the manifest, and the tests of the checks (`scripts/tests/`) |
| `snippet-sources.txt` | the canonical sources the guide shows code from |

Publication is not configured here: the site is built and uploaded as a CI artifact only.
