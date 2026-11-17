#!/usr/bin/env bash
# Exercises tag-absent.sh and tag-commit.sh with a fake gh that answers what the GitHub API answers for a
# missing tag, an existing one, an annotated one and a failure. It proves the scripts' decisions, not
# GitHub's behaviour.
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
mkdir "$tmp/bin"
cat > "$tmp/bin/gh" <<'SH'
#!/usr/bin/env bash
# usage: gh api <path>
case "$FAKE" in
  missing) echo "gh: Not Found (HTTP 404)" >&2; exit 1 ;;
  forbidden) echo "gh: Resource not accessible by integration (HTTP 403)" >&2; exit 1 ;;
  network) echo "error connecting to api.github.com" >&2; exit 1 ;;
  lightweight) echo '{"object":{"type":"commit","sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}}' ;;
  annotated)
    case "$2" in
      *git/ref/tags/*) echo '{"object":{"type":"tag","sha":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}}' ;;
      *git/tags/bbbb*) echo '{"object":{"type":"commit","sha":"cccccccccccccccccccccccccccccccccccccccc"}}' ;;
    esac ;;
esac
SH
chmod +x "$tmp/bin/gh"

fail=0
run() { # fake script expected-exit expected-text
  local out code
  out="$(FAKE="$1" PATH="$tmp/bin:$PATH" VERSION=0.1.0-alpha.1 GITHUB_REPOSITORY=o/r bash "$here/$2" 2>&1)"; code=$?
  if [ "$code" -ne "$3" ] || ! grep -qF -- "$4" <<<"$out"; then
    echo "FAIL $1 $2: exit $code (expected $3), wanted '$4' in:"; echo "$out" | sed 's/^/    /'; fail=1
  else
    echo "ok   $1 $2"
  fi
}

run missing tag-absent.sh 0 "does not exist"
run lightweight tag-absent.sh 1 "already exists"
run annotated tag-absent.sh 1 "already exists"
# The regression: a lookup that failed used to be read as "the tag is free".
run forbidden tag-absent.sh 1 "could not find out"
run network tag-absent.sh 1 "could not find out"

run lightweight tag-commit.sh 0 "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
run annotated tag-commit.sh 0 "cccccccccccccccccccccccccccccccccccccccc"
run missing tag-commit.sh 1 "Not Found"
run network tag-commit.sh 1 "error connecting"
exit "$fail"
