#!/usr/bin/env bash
# Exercises central-handoff.sh against a local mock of the Central endpoints, because the real ones need
# credentials the dry run does not have. The mock only records what the script sends and answers a
# scenario; it proves the script's decisions (what it sends, what it refuses), not Central's behaviour.
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
tmp="$(mktemp -d)"
trap 'kill "${server:-}" 2>/dev/null; rm -rf "$tmp"' EXIT

cat > "$tmp/mock.py" <<'PY'
import json, os, sys
from http.server import BaseHTTPRequestHandler, HTTPServer

scenario = os.environ["SCENARIO"]
version = os.environ["VERSION"]
log = open(os.environ["REQUEST_LOG"], "a")
group = "studio.goodlabs.kafka.kestrel"
all_purls = ["pkg:maven/%s/%s@%s" % (group, a, version) for a in ("kestrel-core", "kestrel-backend-kfake", "kestrel-backend-kfake-sidecar", "kestrel-junit5")]

class H(BaseHTTPRequestHandler):
    polls = 0
    def log_message(self, *a): pass
    def reply(self, code, body=None):
        data = json.dumps(body).encode() if body is not None else b""
        self.send_response(code); self.send_header("Content-Type", "application/json"); self.send_header("Content-Length", str(len(data))); self.end_headers(); self.wfile.write(data)
    def do_POST(self):
        log.write("POST %s auth=%s\n" % (self.path, self.headers.get("Authorization", "")[:7])); log.flush()
        if self.path.startswith("/manual/upload/defaultRepository/"):
            return self.reply(200)
        if self.path.startswith("/api/v1/publisher/status"):
            H.polls += 1
            asked = self.path.split("id=")[-1]
            if scenario == "dropped" or asked != "d1":
                return self.reply(404, {"error": {"message": "deployment not found"}})
            if scenario == "publishing":
                return self.reply(200, {"deploymentId": "d1", "deploymentState": "PUBLISHING", "purls": []})
            if scenario == "publishing-then-published":
                if H.polls < 3:
                    return self.reply(200, {"deploymentId": "d1", "deploymentState": "PUBLISHING", "purls": []})
                return self.reply(200, {"deploymentId": "d1", "deploymentState": "PUBLISHED", "purls": all_purls})
            if scenario == "other-id-in-body":
                return self.reply(200, {"deploymentId": "d9", "deploymentState": "PUBLISHED", "purls": all_purls})
            if scenario == "published-wrong-version":
                return self.reply(200, {"deploymentId": "d1", "deploymentState": "PUBLISHED", "purls": [p.replace("@" + version, "@9.9.9") for p in all_purls]})
            if scenario == "published-extra-component":
                return self.reply(200, {"deploymentId": "d1", "deploymentState": "PUBLISHED", "purls": all_purls + ["pkg:maven/other/thing@1"]})
            if scenario == "failed":
                return self.reply(200, {"deploymentId": "d1", "deploymentState": "FAILED", "errors": {"pom": ["no licence"]}})
            if scenario == "slow" and H.polls < 3:
                return self.reply(200, {"deploymentId": "d1", "deploymentState": "VALIDATING", "purls": []})
            if scenario == "never":
                return self.reply(200, {"deploymentId": "d1", "deploymentState": "VALIDATING", "purls": []})
            if scenario == "published":
                return self.reply(200, {"deploymentId": "d1", "deploymentState": "PUBLISHED", "purls": all_purls})
            purls = all_purls
            if scenario == "wrong-version":
                purls = [p.replace("@" + version, "@9.9.9") for p in all_purls]
            if scenario == "missing-artifact":
                purls = all_purls[:2]
            if scenario == "extra-component":
                purls = all_purls + ["pkg:maven/other/thing@1"]
            return self.reply(200, {"deploymentId": "d1", "deploymentState": "VALIDATED", "purls": purls})
        self.reply(404)
    def do_GET(self):
        log.write("GET %s auth=%s\n" % (self.path, self.headers.get("Authorization", "")[:7])); log.flush()
        if self.path.startswith("/manual/search/repositories"):
            if scenario == "no-deployment":
                return self.reply(200, {"repositories": []})
            repos = [{"key": "k1", "portal_deployment_id": "d1"}]
            if scenario == "ambiguous":
                repos.append({"key": "k2", "portal_deployment_id": "d2"})
            return self.reply(200, {"repositories": repos})
        self.reply(404)

server = HTTPServer(("127.0.0.1", 0), H)
open(os.environ["PORT_FILE"], "w").write(str(server.server_port))
server.serve_forever()
PY

fail=0
run() { # scenario expected-exit expected-text [script] [deployment id]
  local scenario="$1" expected="$2" text="$3" script="${4:-central-handoff.sh}" deployment="${5:-d1}"
  : > "$tmp/requests"; rm -f "$tmp/port"
  SCENARIO="$scenario" VERSION=0.1.0-alpha.1 REQUEST_LOG="$tmp/requests" PORT_FILE="$tmp/port" python3 "$tmp/mock.py" &
  server=$!
  for _ in $(seq 50); do [ -s "$tmp/port" ] && break; sleep 0.1; done
  local port; port="$(cat "$tmp/port")"
  : > "$tmp/output"
  out="$(CENTRAL_USERNAME=user CENTRAL_PASSWORD=secret CENTRAL_NAMESPACE=studio.goodlabs VERSION=0.1.0-alpha.1 \
    DEPLOYMENT_ID="$deployment" GITHUB_OUTPUT="$tmp/output" \
    STAGING_API="http://127.0.0.1:$port" PORTAL_API="http://127.0.0.1:$port" WAIT_SECONDS=3 POLL_SECONDS=1 \
    bash "$here/$script" 2>&1)"
  local code=$?
  kill "$server" 2>/dev/null; wait "$server" 2>/dev/null
  if [ "$code" -ne "$expected" ] || ! grep -qF -- "$text" <<<"$out"; then
    echo "FAIL $scenario: exit $code (expected $expected), wanted '$text' in:"; echo "$out" | sed 's/^/    /'; fail=1
  else
    echo "ok   $scenario"
  fi
  last_requests="$(cat "$tmp/requests")"
  last_output="$(cat "$tmp/output")"
}

run validated 0 "is VALIDATED and waits in the Portal"
grep -qF "POST /manual/upload/defaultRepository/studio.goodlabs?publishing_type=user_managed auth=Bearer " <<<"$last_requests" \
  || { echo "FAIL the handoff must be a user-managed POST with a bearer token:"; echo "$last_requests"; fail=1; }
grep -q "publishing_type=automatic" <<<"$last_requests" && { echo "FAIL nothing may be released automatically"; fail=1; }
grep -qx "deployment=d1" <<<"$last_output" || { echo "FAIL the handoff must record the deployment id as a step output:"; echo "$last_output"; fail=1; }
run slow 0 "is VALIDATED"
run failed 1 "Central rejected the deployment"
run never 1 "was not validated within"
run published 1 "unexpected deployment state PUBLISHED"
run no-deployment 1 "expected exactly one Portal deployment"
run ambiguous 1 "expected exactly one Portal deployment"
run wrong-version 1 "is not this release"
run missing-artifact 1 "is not this release"
run extra-component 1 "expected exactly 4"

# The finalization check: one named deployment, PUBLISHED, exactly this release; read only.
published=central-published.sh
run published 0 "is PUBLISHED and holds exactly 0.1.0-alpha.1 of the 4 artifacts" "$published"
grep -q "upload" <<<"$last_requests" && { echo "FAIL the finalization may never upload again:"; echo "$last_requests"; fail=1; }
grep -qv "^POST /api/v1/publisher/status" <<<"$last_requests" && { echo "FAIL the finalization sends nothing but status requests:"; echo "$last_requests"; fail=1; }
run publishing-then-published 0 "is PUBLISHED" "$published"
run publishing 1 "is still PUBLISHING" "$published"
run validated 1 "is only VALIDATED" "$published"
run failed 1 "is FAILED, not PUBLISHED" "$published"
run dropped 1 "does not know deployment" "$published"
run published 1 "does not know deployment" "$published" d2
run other-id-in-body 1 "Central answered about 'd9'" "$published"
run published-wrong-version 1 "is not this release" "$published"
run published-extra-component 1 "expected exactly 4" "$published"
exit "$fail"
