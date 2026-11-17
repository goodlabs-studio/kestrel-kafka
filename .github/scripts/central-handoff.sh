#!/usr/bin/env bash
# Hands the repository uploaded through the OSSRH Staging API over to the Central Portal and waits
# until the Portal has VALIDATED it. Nothing is released: the deployment is user managed, so a person
# checks it in the Central Portal and releases it, or drops it.
#
# It fails closed. It refuses to guess which deployment is ours (more than one candidate, or one that
# does not hold exactly this version of the four artifacts), and a deployment that does not reach
# VALIDATED makes it fail, so the release workflow never reaches the step that creates the draft
# GitHub Release for a version Central would not accept. It also records the deployment id (the step
# output `deployment`), which the finalization checks for PUBLISHED: it never searches by version.
#
# Run from the publish job, in the same job (and so from the same IP) as the upload: the handoff of a
# default repository must come from the address that uploaded the files.
#
# Environment: CENTRAL_USERNAME, CENTRAL_PASSWORD (a Central Portal user token), CENTRAL_NAMESPACE (the
# verified namespace, such as studio.goodlabs), VERSION (the release version).
# Optional, for tests: STAGING_API and PORTAL_API (base URLs), WAIT_SECONDS, POLL_SECONDS.
set -euo pipefail

: "${CENTRAL_USERNAME:?CENTRAL_USERNAME is not set}"
: "${CENTRAL_PASSWORD:?CENTRAL_PASSWORD is not set}"
: "${CENTRAL_NAMESPACE:?CENTRAL_NAMESPACE is not set}"
: "${VERSION:?VERSION is not set}"
staging_api="${STAGING_API:-https://ossrh-staging-api.central.sonatype.com}"
portal_api="${PORTAL_API:-https://central.sonatype.com}"
wait_seconds="${WAIT_SECONDS:-1800}"
poll_seconds="${POLL_SECONDS:-10}"
group="studio.goodlabs.kafka.kestrel"
artifacts=(kestrel-core kestrel-backend-kfake kestrel-backend-kfake-sidecar kestrel-junit5)

token="$(printf '%s:%s' "$CENTRAL_USERNAME" "$CENTRAL_PASSWORD" | base64 | tr -d '\n')"
echo "::add-mask::$token"
auth=(-H "Authorization: Bearer $token")
curl_json() { curl --fail-with-body --silent --show-error "${auth[@]}" "$@"; }
# jq may end lines with CR on Windows; values are never meant to contain one.
jqr() { jq -r "$@" | tr -d "\015"; }

# 1. The handoff. user_managed: the deployment waits in the Portal for a person.
echo "Handing the staging repository of $CENTRAL_NAMESPACE over to the Central Portal (user managed)"
curl_json -X POST "$staging_api/manual/upload/defaultRepository/$CENTRAL_NAMESPACE?publishing_type=user_managed" >/dev/null

# 2. Which deployment is it? The repositories of this namespace that have a Portal deployment. More than
# one candidate is ambiguous and is refused: guessing could validate, and then release, someone else's.
repositories="$(curl_json "$staging_api/manual/search/repositories?ip=any&profile_id=$CENTRAL_NAMESPACE")"
mapfile -t ids < <(printf '%s' "$repositories" | jqr '[.repositories[]? | .portal_deployment_id | select(. != null and . != "")] | unique | .[]')
if [ "${#ids[@]}" -ne 1 ]; then
  echo "::error::expected exactly one Portal deployment for $CENTRAL_NAMESPACE after the handoff, found ${#ids[@]}: ${ids[*]:-none}. Check the Central Portal and drop stale deployments."
  exit 1
fi
deployment="${ids[0]}"
echo "Portal deployment: $deployment"
if [ -n "${GITHUB_OUTPUT:-}" ]; then echo "deployment=$deployment" >> "$GITHUB_OUTPUT"; fi

# 3. Wait for validation, and require that the deployment holds exactly this release.
deadline=$((SECONDS + wait_seconds))
while true; do
  status="$(curl_json -X POST "$portal_api/api/v1/publisher/status?id=$deployment")"
  state="$(printf '%s' "$status" | jqr '.deploymentState')"
  echo "deployment state: $state"
  case "$state" in
    VALIDATED) break ;;
    PENDING | VALIDATING) ;;
    FAILED)
      echo "::error::Central rejected the deployment: $(printf '%s' "$status" | jq -c '.errors // .')"
      exit 1
      ;;
    *)
      echo "::error::unexpected deployment state $state: the deployment was not left for a person to release"
      exit 1
      ;;
  esac
  if [ "$SECONDS" -ge "$deadline" ]; then
    echo "::error::the deployment was not validated within ${wait_seconds}s (state $state)"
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
    echo "::error::the validated deployment does not contain $want (it contains: ${purls[*]:-nothing}), so it is not this release"
    exit 1
  fi
done
if [ "${#purls[@]}" -ne "${#artifacts[@]}" ]; then
  echo "::error::the validated deployment contains ${#purls[@]} components, expected exactly ${#artifacts[@]}: ${purls[*]}"
  exit 1
fi

summary="Central deployment $deployment is VALIDATED and waits in the Portal: check it, then publish it or drop it at https://central.sonatype.com/publishing/deployments, then run the release-finalize workflow"
echo "$summary"
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then echo "$summary" >> "$GITHUB_STEP_SUMMARY"; fi
