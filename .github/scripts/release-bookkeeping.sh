# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# Classifies the release bookkeeping of the checked-out commit against GitHub Releases.
#
#   release-bookkeeping.sh         prints state=published-ok|awaiting-draft|pending-recovery|inconsistent, version= and published=
#   release-bookkeeping.sh please  the same, and succeeds when Release Please may create a draft or propose the next version
#
# published-ok: version.txt, the manifest, the last published release and its tag all name the same version.
#   Release Please may create a draft if needed and may propose the next version.
# awaiting-draft: version.txt and the manifest name the same unpublished version after the last published release,
#   and HEAD is the squash commit that reserved that version. Release Please may create the initial draft only.
# pending-recovery: the same unpublished reservation, but HEAD is a later commit. Release Please must not run.
# inconsistent: any other combination. Release Please must not run.
#
# Environment: GITHUB_REPOSITORY, GH_TOKEN (for gh); GITHUB_OUTPUT (optional).
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=release-lib.sh
source "$here/release-lib.sh"

: "${GITHUB_REPOSITORY:?GITHUB_REPOSITORY is not set}"

version="$(trim "$(cat version.txt)")"
manifest="$(trim "$(manifest_version "$(cat .release-please-manifest.json)")")"
published="$(last_published)"
state=inconsistent

if [ "$version" = "$manifest" ]; then
  if [ -z "$published" ]; then
    if [ "$version" = "0.0.0" ]; then state=published-ok; fi
  elif [ "$version" = "$published" ] && tag_present "v$published"; then
    state=published-ok
  elif version_gt "$version" "$published" && tag_present "v$published" \
      && ! tag_present "v$version" \
      && ! gh api "repos/${GITHUB_REPOSITORY}/releases" --paginate \
            --jq ".[] | select(.draft == false and .tag_name == \"v$version\") | .tag_name" | grep -q .; then
    subject="$(git log -1 --pretty=%s)"
    if [[ "$subject" =~ ^chore:\ release\ ${version//./\\.}(\ \(#[0-9]+\))?$ ]]; then
      state=awaiting-draft
    else
      state=pending-recovery
    fi
  fi
fi

emit "state=$state"
emit "version=$version"
emit "published=$published"

if [ "${1:-}" = please ]; then
  case "$state" in
    published-ok|awaiting-draft) exit 0 ;;
    pending-recovery)
      fail "unpublished $version is waiting for recovery against published ${published:-none}; Release Please did not run"
      ;;
    *)
      fail "release bookkeeping is inconsistent (version.txt=$version manifest=$manifest published=${published:-none}); Release Please did not run"
      ;;
  esac
fi
