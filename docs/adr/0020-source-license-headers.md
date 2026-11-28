# ADR-0020: Source license headers

**Status:** Accepted (#293). It records an engineering policy and changes no API, schema or other ADR. The copyright holder is taken from `README.md` and the published POM; the maintainer confirms it (see Not decided).

**Implementation:** Implemented (#293). `./gradlew spotlessCheck`, part of `./gradlew build` and so of the `jvm` CI job, fails when a covered first-party file has no header or an altered one.

## Context

KESTREL is licensed under Apache-2.0 (`LICENSE`). No source file carried a notice, so a file taken out of the repository did not say which license applies to it, and licence scanners had nothing to read in the source.

## Decision

1. **Every first-party source file carries two lines, and nothing else:** `SPDX-FileCopyrightText: 2026 GoodLabs Studio` and `SPDX-License-Identifier: Apache-2.0`, in the file's comment syntax. The licence text stays in the root `LICENSE`. In a script the header follows the shebang; in Go it is followed by a blank line so it never becomes part of a package comment. The year is the fixed `2026` for every file and is not updated; a different policy for files created later is not decided (see Not decided).
2. **Covered:** Java, Go, Protocol Buffers, Gradle Kotlin scripts, shell, YAML and Python files that git tracks, in every module and in the separate `kestrel-consumer-acceptance` build and the spikes. The canonical text is `gradle/license-header/header.txt`; the rules are in the root `build.gradle.kts`.
3. **Enforced by Spotless, used for headers only.** It does no other formatting. `./gradlew spotlessApply` writes a missing header; `./gradlew spotlessCheck` verifies it. Only tracked files are seen, so a new file is staged before either task sees it. The header is placed above any existing leading comment, documentation or directive, which are kept, except that a shebang and a Python encoding declaration stay first, as the interpreter requires, and a script gets no shebang it did not have. Another SPDX or copyright notice is content, never replaced: only KESTREL's own two lines are managed. A file with a header and nothing after it fails `spotlessApply` explicitly instead of being edited. So does a Python file whose line-2 encoding declaration follows an ordinary comment (the `refuseDisplacedPythonEncoding` task), since a header would move the declaration where Python ignores it; the declaration goes on line 1, or on line 2 behind a shebang. Exclusions are decided on the path inside the repository.
4. **Not given a header, deliberately:**
    - `kestrel-backends/kfake/third_party/kfake` is upstream BSD-3-Clause code of Travis Bischel (franz-go) and keeps its own `LICENSE` and the patch record `PATCHES.md`. Its notices are never edited.
    - Generated code. The `.pb.go` bindings are regenerated from `remote.proto`, which carries the header, so they carry it through; `checkRemoteBindings` verifies they match. Generated sources that are never committed are not covered.
    - `gradlew`, `gradlew.bat`, lockfiles and checksum files, zero-length files, Markdown, JSON, certificates, property files, tables and images.
5. **First-party material that cannot carry a header** (the Markdown documentation, ADRs, JSON, test certificates, property files, tables and images) is licensed under Apache-2.0 by the repository's root `LICENSE`, as the project's own work. This does not extend to third-party content, which keeps its own terms.
6. **A header edit changes no behaviour.** The mechanical insertion was verified by removing only the inserted lines and comparing every file byte for byte with its original.

## Consequences

- A contributor or an agent adds nothing by hand: `spotlessApply` does it, and the build refuses a file without it.
- Spotless replaces what precedes its delimiter, so a change to a delimiter in `build.gradle.kts` is checked by comparing the result with the original file, not by reading the diff.
- Regenerating the remote Go bindings after a header change moves the `Code generated` marker by the header's three lines.

## Not decided

Whether GoodLabs Studio is the copyright holder of contributions from outside the organisation (there is no CLA or DCO), the year for files created after 2026, a year range for files changed later, and REUSE metadata for files that cannot carry a header.

## Verified by

`./gradlew spotlessCheck`, run again after `spotlessApply` to show it changes nothing; the byte-for-byte comparison of the insertion; deleting a header from one file of each language, and adding a staged file without one, each of which fails the check; and `:kestrel-tests:remote-go:checkRemoteBindings`.
