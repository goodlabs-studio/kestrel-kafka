# ADR-0020: Source license headers

**Status:** Accepted (#293). It records an engineering policy and changes no API, schema or other ADR. The copyright holder is taken from `README.md` and the published POM; the maintainer confirms it (see Not decided).

**Implementation:** Implemented (#293). `./gradlew spotlessCheck`, part of `./gradlew build` and so of the `jvm` CI job, fails when a covered first-party file has no license block or an altered one.

## Context

KESTREL is licensed under Apache-2.0 (`LICENSE`). No source file carried a notice, so a file taken out of the repository did not say which license applies to it, and licence scanners had nothing to read in the source.

## Decision

1. **Every first-party source file carries one managed license header block, and nothing else of the notice:** an opening marker line, the content lines, and a closing marker line, in the file's comment syntax, both markers padded with dashes to one width (63 characters, more only if a content line is longer):

    ```
    // -- LICENSE HEADER ------------------------------------------
    // SPDX-FileCopyrightText: 2026 GoodLabs Studio
    // SPDX-License-Identifier: Apache-2.0
    // -- END LICENSE HEADER --------------------------------------
    ```

    A script or Python file uses `#`. The licence text stays in the root `LICENSE`. The content lines are the lines of `gradle/license-header/header.txt`, the one place to change them. In a script the block follows the shebang; in Go a blank line follows it so it never becomes part of a package comment. The year is the fixed `2026` for every file and is not updated; a different policy for files created later is not decided (see Not decided).
2. **Covered:** Java, Go, Protocol Buffers, Gradle Kotlin scripts, shell, YAML and Python files that git tracks, in every module and in the separate `kestrel-consumer-acceptance` build and the spikes. The canonical text is `gradle/license-header/header.txt`; the rules are in the root `build.gradle.kts`.
3. **Enforced by Spotless, used for the block only.** One Spotless step per language does no other formatting. `./gradlew spotlessApply` inserts a missing block or replaces an existing one in its entirety with the current template, and leaves everything outside the block as it is; `./gradlew spotlessCheck` verifies it. Only tracked files are seen, so a new file is staged before either task sees it.
    - The markers are recognized by anchored patterns, whatever the number of trailing dashes and whatever lies between them. A file with two blocks, an unpaired marker, a closing marker before the opening one, a block anywhere but the top (below a shebang or encoding line), or a line inside the block without the comment prefix is refused with a message, never repaired. A text block or fixture that merely contains the marker lines is therefore never rewritten. Only the block is managed: another SPDX or copyright notice outside it is content and is kept.
    - A new block goes at the top. A shebang, and a Python encoding declaration on line 1 or on line 2 behind a shebang, stay first, as the interpreter requires, and a script gets no shebang it did not have. The guard and the skip share one pattern for an encoding declaration, leading blanks included. A Python file whose line-2 encoding declaration follows an ordinary comment is refused (the `refuseDisplacedPythonEncoding` task), since a block would move the declaration where Python ignores it; the declaration goes on line 1, or on line 2 behind a shebang.
    - Only the current form is known. Files with the earlier two-line header, and then with a differently titled block, were migrated by scripts that are not kept, and neither form is recognized any more.
    - Exclusions are decided on the path inside the repository.
4. **Not given a header, deliberately:**
    - `kestrel-backends/kfake/third_party/kfake` is upstream BSD-3-Clause code of Travis Bischel (franz-go) and keeps its own `LICENSE` and the patch record `PATCHES.md`. Its notices are never edited.
    - Generated code. The `.pb.go` bindings are regenerated from `remote.proto`, which carries the header, so they carry it through; `checkRemoteBindings` verifies they match. Generated sources that are never committed are not covered.
    - `gradlew`, `gradlew.bat`, lockfiles and checksum files, zero-length files, Markdown, JSON, certificates, property files, tables and images.
5. **First-party material that cannot carry a header** (the Markdown documentation, ADRs, JSON, test certificates, property files, tables and images) is licensed under Apache-2.0 by the repository's root `LICENSE`, as the project's own work. This does not extend to third-party content, which keeps its own terms.
6. **A header edit changes no behaviour.** The mechanical migration was verified by comparing every file byte for byte with its original outside the header.

## Consequences

- A contributor or an agent adds nothing by hand: `spotlessApply` does it, and the build refuses a file without it.
- Changing `header.txt` and running `spotlessApply` rewrites the block in every covered file in one mechanical commit, which `.git-blame-ignore-revs` can list.
- A change to the block logic in `build.gradle.kts` is checked by comparing the result with the original files, not by reading the diff.
- Regenerating the remote Go bindings after a template change moves the `Code generated` marker by the number of lines the block gains.

## Not decided

Whether GoodLabs Studio is the copyright holder of contributions from outside the organisation (there is no CLA or DCO), the year for files created after 2026, a year range for files changed later, and REUSE metadata for files that cannot carry a header.

## Verified by

`./gradlew spotlessCheck`, run again after `spotlessApply` to show it changes nothing; the byte-for-byte comparison of the migration (removing the block from each new file and the old two lines from each original leaves identical bytes); a changed template line reaching every covered file in each language; a block with other dash counts and content replaced in place with the text around it kept; duplicate, unpaired and reversed markers each refused with the file left unchanged; deleting the block from one file of each language, and adding a staged file without one, each of which fails the check; and `:kestrel-tests:remote-go:checkRemoteBindings`.

## Amendment (proposed, #463): outside contributions and additional copyright holders

**Status of this amendment:** Proposed (the header enforcement of item 3 is implemented in the same change; the policy of items 1 and 2 awaits a maintainer). The accepted text above is unchanged; where the two differ, the amendment states the intended policy once a maintainer accepts it. It does not change the project licence (Apache-2.0), the header mechanism or the header template.

1. **Inbound equals outbound.** A contribution from outside the organisation is accepted under the same licence as the project, Apache-2.0 (the inbound licence is the outbound licence, as Section 5 of the Apache License already provides for a contribution submitted for inclusion). There is no contributor licence agreement and no copyright assignment.
2. **Contributors keep their copyright.** GoodLabs Studio is the default copyright holder of the files it creates, and it does not become the holder of what others write. This resolves the first question left under "Not decided" above.
3. **The header allows additional holders.** The managed block keeps its two required parts: the `SPDX-License-Identifier: Apache-2.0` line is mandatory (a file with another or no identifier is corrected to it), and the `SPDX-FileCopyrightText: 2026 GoodLabs Studio` line stays as the default holder. A block may also carry further `SPDX-FileCopyrightText: <year or years> <holder>` lines of contributors; `spotlessApply` keeps them, in order, directly after the GoodLabs Studio line, and `spotlessCheck` accepts them. A copyright line that does not have that shape (no year, no holder) is not treated as a holder and is replaced like any other unmanaged line in the block.
4. **Still excluded.** Vendored third-party files (`third_party/`), generated bindings and the other files of decision 4 above keep their own notices, which are never edited.
5. **Verified by** `verifyLicenseHeaderPolicy` (part of `spotlessCheck`): a file with additional contributor lines is accepted and not rewritten, the mandatory lines are restored with the contributor's lines kept, a wrong licence identifier is corrected, and a malformed line is not mistaken for a holder.

Where contributors are asked to add their line (a contribution guide) is outside this ADR; the year policy and REUSE metadata remain undecided.
