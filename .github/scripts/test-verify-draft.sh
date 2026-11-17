#!/usr/bin/env bash
# Exercises verify-record.sh and verify-draft.sh on made-up records and drafts: the ones they must accept,
# and each way a record or a draft can differ from what the release workflow prepared. It proves the
# scripts' decisions, not GitHub's behaviour (draft and tag timing is checked by hand, see
# docs/RELEASING.md).
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

version=0.1.0-alpha.1
commit=0123456789abcdef0123456789abcdef01234567

# A good fixture: the preparation record (manifest, checksums, notes), the draft with its assets (the same
# three files and two executables), the draft's API object, and the artifact and run objects of the record.
good() { # dir
  local d="$1"; rm -rf "$d"; mkdir -p "$d/assets" "$d/record"
  printf 'linux binary' > "$d/assets/kestrel-kfake-linux-amd64"
  printf 'windows binary' > "$d/assets/kestrel-kfake-windows-amd64.exe"
  (cd "$d/assets" && sha256sum kestrel-kfake-linux-amd64 kestrel-kfake-windows-amd64.exe > SHA256SUMS)
  printf '## notes\n\nFirst alpha.\n' > "$d/assets/RELEASE_NOTES.md"
  write_manifest "$d/assets"
  cp "$d/assets/SHA256SUMS" "$d/assets/RELEASE_NOTES.md" "$d/assets/release-manifest.properties" "$d/record/"
  write_draft "$d"
  write_record_json "$d"
}
write_manifest() { # assets dir: a manifest that is consistent with the files next to it
  {
    echo "version=$version"
    echo "commit=$commit"
    echo "deployment=d1"
    echo "sha256sums=$(sha256sum "$1/SHA256SUMS" | cut -d' ' -f1)"
    echo "notes=$(sha256sum "$1/RELEASE_NOTES.md" | cut -d' ' -f1)"
  } > "$1/release-manifest.properties"
}
write_draft() { # dir
  local d="$1"
  (cd "$d/assets" && ls -1) | jq -R . | jq -s --arg tag "v$version" --arg commit "${TARGET:-$commit}" --argjson draft "${DRAFT:-true}" \
    --rawfile body "${BODY_FILE:-$d/record/RELEASE_NOTES.md}" \
    '{draft: $draft, tag_name: $tag, target_commitish: $commit, body: $body, assets: map({name: .})}' > "$d/draft.json"
}
write_record_json() { # dir
  jq -n --arg name "preparation-$version" --arg sha "$commit" \
    '{id: 7, name: $name, expired: false, workflow_run: {id: 99, head_sha: $sha}}' > "$1/artifact.json"
  jq -n --arg sha "$commit" \
    '{id: 99, path: ".github/workflows/release.yml", event: "workflow_dispatch", conclusion: "success", head_sha: $sha}' > "$1/run.json"
}

fail=0
verdict() { # name expected-exit expected-text exit output
  if [ "$4" -ne "$2" ] || ! grep -qF -- "$3" <<<"$5"; then
    echo "FAIL $1: exit $4 (expected $2), wanted '$3' in:"; echo "$5" | sed 's/^/    /'; fail=1
  else
    echo "ok   $1"
  fi
}
draft() { # name expected-exit expected-text mutation
  local name="$1" expected="$2" text="$3" mutation="$4" d="$tmp/$1"
  TARGET="" DRAFT="" BODY_FILE="" good "$d"
  "$mutation" "$d"
  local out code
  out="$(bash "$here/verify-draft.sh" "$d/draft.json" "$d/assets" "$d/record" "${VERSION_ASKED:-$version}" 2>&1)"; code=$?
  verdict "draft $name" "$expected" "$text" "$code" "$out"
}
record() { # name expected-exit expected-text mutation
  local name="$1" expected="$2" text="$3" mutation="$4" d="$tmp/r-$1"
  TARGET="" DRAFT="" BODY_FILE="" good "$d"
  "$mutation" "$d"
  local out code
  out="$(bash "$here/verify-record.sh" "$d/artifact.json" "$d/run.json" "$d/record" "$version" 2>&1)"; code=$?
  verdict "record $name" "$expected" "$text" "$code" "$out"
}

unchanged() { :; }
rewrite() { # file jq-filter: edit a JSON fixture in place
  jq "$2" "$1" > "$1.new" && mv "$1.new" "$1"
}
# --- the draft, compared with the record
published_already() { DRAFT=false write_draft "$1"; }
other_commit() { TARGET=ffffffffffffffffffffffffffffffffffffffff write_draft "$1"; }
branch_target() { TARGET=main write_draft "$1"; }
other_tag() { rewrite "$1/draft.json" '.tag_name = "v0.1.0-alpha.2"'; }
changed_executable() { printf 'tampered' > "$1/assets/kestrel-kfake-linux-amd64"; }
changed_sums() { echo "0000  extra" >> "$1/assets/SHA256SUMS"; }
changed_notes_asset() { printf '## other notes' > "$1/assets/RELEASE_NOTES.md"; }
# The regression (review of #115): only what GitHub shows is edited.
edited_body() { rewrite "$1/draft.json" '.body = "## notes\n\nFirst alpha, now with a surprise.\n"'; }
crlf_body() { rewrite "$1/draft.json" '.body |= gsub("\n"; "\r\n")'; }
no_body() { rewrite "$1/draft.json" 'del(.body)'; }
# The regression (review of #115): the executable, the checksums, the notes and the manifest are replaced
# together, so the draft is consistent with itself and only the record can tell.
replaced_everything() {
  local a="$1/assets"
  printf 'malicious binary' > "$a/kestrel-kfake-linux-amd64"
  (cd "$a" && sha256sum kestrel-kfake-linux-amd64 kestrel-kfake-windows-amd64.exe > SHA256SUMS)
  printf '## notes\n\nNothing to see.\n' > "$a/RELEASE_NOTES.md"
  write_manifest "$a"
}
replaced_everything_and_body() {
  replaced_everything "$1"
  BODY_FILE="$1/assets/RELEASE_NOTES.md" write_draft "$1"
}
extra_asset() { printf 'x' > "$1/assets/surprise.txt"; write_draft "$1"; }
asset_not_in_draft() { printf 'x' > "$1/assets/surprise.txt"; }
missing_manifest() { rm "$1/assets/release-manifest.properties"; }
manifest_other_deployment() { sed -i 's/^deployment=.*/deployment=d2/' "$1/assets/release-manifest.properties"; }

draft accepted 0 "is the one prepared for commit $commit (Central deployment d1)" unchanged
draft crlf-body 0 "is the one prepared" crlf_body
draft already-published 1 "was already published" published_already
draft other-commit 1 "not the verified commit" other_commit
draft branch-target 1 "not the verified commit" branch_target
draft other-tag 1 "is for tag v0.1.0-alpha.2" other_tag
draft changed-executable 1 "does not match the recorded SHA256SUMS" changed_executable
draft changed-sums 1 "SHA256SUMS of the draft differs from the preparation record" changed_sums
draft changed-notes-asset 1 "RELEASE_NOTES.md of the draft differs from the preparation record" changed_notes_asset
draft edited-body 1 "the body of the draft is not the recorded release notes" edited_body
draft no-body 1 "the body of the draft is not the recorded release notes" no_body
draft replaced-everything 1 "differs from the preparation record" replaced_everything
draft replaced-everything-and-body 1 "the body of the draft is not the recorded release notes" replaced_everything_and_body
draft extra-asset 1 "does not list exactly the executables" extra_asset
draft asset-not-in-draft 1 "are not the assets of the draft" asset_not_in_draft
draft missing-manifest 1 "the draft has no release-manifest.properties" missing_manifest
draft manifest-other-deployment 1 "release-manifest.properties of the draft differs from the preparation record" manifest_other_deployment
VERSION_ASKED=0.1.0-alpha.2 draft asked-for-another-version 1 "is for tag v0.1.0-alpha.1, not v0.1.0-alpha.2" unchanged

# --- the record itself
expired() { rewrite "$1/artifact.json" '.expired = true'; }
other_artifact() { rewrite "$1/artifact.json" '.name = "preparation-0.1.0-alpha.2"'; }
other_run() { rewrite "$1/run.json" '.id = 100'; }
other_workflow() { rewrite "$1/run.json" '.path = ".github/workflows/build.yml"'; }
pushed_run() { rewrite "$1/run.json" '.event = "push"'; }
failed_run() { rewrite "$1/run.json" '.conclusion = "failure"'; }
run_other_commit() { rewrite "$1/run.json" '.head_sha = "ffffffffffffffffffffffffffffffffffffffff"'; }
artifact_other_commit() { rewrite "$1/artifact.json" '.workflow_run.head_sha = "ffffffffffffffffffffffffffffffffffffffff"'; }
record_missing_notes() { rm "$1/record/RELEASE_NOTES.md"; }
record_other_version() { sed -i 's/^version=.*/version=0.1.0-alpha.2/' "$1/record/release-manifest.properties"; }
record_sums_changed() { echo "0000  extra" >> "$1/record/SHA256SUMS"; }

record accepted 0 "is from run 99 of release.yml at $commit" unchanged
record expired 1 "has expired" expired
record other-artifact 1 "not preparation-$version" other_artifact
record other-run 1 "does not belong to the run" other_run
record other-workflow 1 "not from the release workflow" other_workflow
record pushed-run 1 "not by hand" pushed_run
record failed-run 1 "not success" failed_run
record run-other-commit 1 "the record says $commit" run_other_commit
record artifact-other-commit 1 "the record says $commit" artifact_other_commit
record missing-notes 1 "has no RELEASE_NOTES.md" record_missing_notes
record other-version 1 "is for version" record_other_version
record sums-changed 1 "does not match its manifest" record_sums_changed
exit "$fail"
