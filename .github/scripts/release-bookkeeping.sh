# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# Classifies the release bookkeeping of the checked-out commit against GitHub Releases.
#
#   release-bookkeeping.sh         prints state=published-ok|pending-recovery|inconsistent, version= and published=
#   release-bookkeeping.sh please  the same, and succeeds only when Release Please may run (published-ok)
#
# published-ok: version.txt, the manifest, the last published release and its tag all name the same version.
# pending-recovery: version.txt and the manifest name the same unpublished version after the last published release,
#   and that version has neither a tag nor a published release. Release Please must not run.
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
    state=pending-recovery
  fi
fi

emit "state=$state"
emit "version=$version"
emit "published=$published"

if [ "${1:-}" = please ]; then
  case "$state" in
    published-ok) exit 0 ;;
    pending-recovery)
      fail "unpublished $version is waiting for recovery against published ${published:-none}; Release Please did not run"
      ;;
    *)
      fail "release bookkeeping is inconsistent (version.txt=$version manifest=$manifest published=${published:-none}); Release Please did not run"
      ;;
  esac
fi
