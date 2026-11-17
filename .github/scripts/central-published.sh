#!/usr/bin/env bash
# Requires that ONE named Central deployment, the one the release workflow recorded when it handed the
# release over (central-handoff.sh), is PUBLISHED and holds exactly this version of the four artifacts. It
# never searches for a deployment by version: a deployment that was dropped and uploaded again, or someone
# else's, has another id and is refused.
#
# It is read only. It uploads nothing and releases nothing, so running the finalization again after Central
# published can never put the version up a second time.
#
# VALIDATED means the deployment still waits for a person; PUBLISHING means Central is working on it and is
# waited for, within bounds; anything else (FAILED, an unknown or dropped id) is refused.
#
# Environment: CENTRAL_USERNAME, CENTRAL_PASSWORD (a Central Portal user token), DEPLOYMENT_ID, VERSION.
# Optional, for tests: PORTAL_API (base URL), WAIT_SECONDS, POLL_SECONDS.
set -euo pipefail

: "${CENTRAL_USERNAME:?CENTRAL_USERNAME is not set}"
: "${CENTRAL_PASSWORD:?CENTRAL_PASSWORD is not set}"
: "${DEPLOYMENT_ID:?DEPLOYMENT_ID is not set}"
: "${VERSION:?VERSION is not set}"
portal_api="${PORTAL_API:-https://central.sonatype.com}"
wait_seconds="${WAIT_SECONDS:-900}"
poll_seconds="${POLL_SECONDS:-10}"
group="studio.goodlabs.kafka.kestrel"
artifacts=(kestrel-core kestrel-backend-kfake kestrel-backend-kfake-sidecar kestrel-junit5)

token="$(printf '%s:%s' "$CENTRAL_USERNAME" "$CENTRAL_PASSWORD" | base64 | tr -d '\n')"
echo "::add-mask::$token"
# jq may end lines with CR on Windows; values are never meant to contain one.
jqr() { jq -r "$@" | tr -d "\015"; }

deadline=$((SECONDS + wait_seconds))
while true; do
  if ! status="$(curl --fail-with-body --silent --show-error -H "Authorization: Bearer $token" \
    -X POST "$portal_api/api/v1/publisher/status?id=$DEPLOYMENT_ID" 2>&1)"; then
    echo "::error::Central does not know deployment $DEPLOYMENT_ID (dropped, or not ours): $status"
    exit 1
  fi
  reported="$(printf '%s' "$status" | jqr '.deploymentId')"
  if [ "$reported" != "$DEPLOYMENT_ID" ]; then
    echo "::error::asked about deployment $DEPLOYMENT_ID, Central answered about '$reported'"
    exit 1
  fi
  state="$(printf '%s' "$status" | jqr '.deploymentState')"
  echo "deployment $DEPLOYMENT_ID state: $state"
  case "$state" in
    PUBLISHED) break ;;
    PUBLISHING) ;;
    VALIDATED)
      echo "::error::deployment $DEPLOYMENT_ID is only VALIDATED: publish it in the Central Portal first (or drop it, and nothing was released)"
      exit 1
      ;;
    *)
      echo "::error::deployment $DEPLOYMENT_ID is $state, not PUBLISHED: do not publish the GitHub Release"
      exit 1
      ;;
  esac
  if [ "$SECONDS" -ge "$deadline" ]; then
    echo "::error::deployment $DEPLOYMENT_ID is still PUBLISHING after ${wait_seconds}s: run the finalization again once Central reports PUBLISHED"
    exit 1
  fi
  sleep "$poll_seconds"
done

mapfile -t purls < <(printf '%s' "$status" | jqr '.purls[]?')
for artifact in "${artifacts[@]}"; do
  want="pkg:maven/$group/$artifact@$VERSION"
  found=0
  for purl in "${purls[@]}"; do [ "$purl" = "$want" ] && found=1; done
  if [ "$found" -ne 1 ]; then
    echo "::error::the published deployment does not contain $want (it contains: ${purls[*]:-nothing}), so it is not this release"
    exit 1
  fi
done
if [ "${#purls[@]}" -ne "${#artifacts[@]}" ]; then
  echo "::error::the published deployment contains ${#purls[@]} components, expected exactly ${#artifacts[@]}: ${purls[*]}"
  exit 1
fi
echo "Central deployment $DEPLOYMENT_ID is PUBLISHED and holds exactly $VERSION of the ${#artifacts[@]} artifacts"
