#!/usr/bin/env bash
# End-to-end smoke test: start `wrangler dev`, then talk real HTTP/3 to it over
# UDP with the bundled client and check what comes back.
set -euo pipefail
cd "$(dirname "$0")/.."

[ -f .dev.vars ] || ./scripts/dev-cert.sh >/dev/null
cargo build -q -p h3-client

log=$(mktemp)
WRANGLER_SEND_METRICS=false setsid npx wrangler dev >"$log" 2>&1 &
server=$!
cleanup() {
  kill -- "-$server" 2>/dev/null || true
  rm -f "$log"
}
trap cleanup EXIT

for _ in $(seq 120); do
  curl -sf -o /dev/null http://localhost:8787/ && break
  if ! kill -0 "$server" 2>/dev/null; then
    cat "$log"
    echo "wrangler dev exited before becoming ready" >&2
    exit 1
  fi
  sleep 1
done

base=https://localhost:4433
h3() { timeout 60 target/debug/h3-client -k --connect 127.0.0.1:4433 "$@"; }

failures=0
check() { # name, expected, actual
  if [ "$2" = "$3" ]; then
    echo "ok   $1"
  else
    echo "FAIL $1: expected '$2', got '$3'"
    failures=$((failures + 1))
  fi
}
contains() { # name, needle, haystack
  case "$3" in
    *"$2"*) echo "ok   $1" ;;
    *)
      echo "FAIL $1: '$2' not in '$3'"
      failures=$((failures + 1))
      ;;
  esac
}

root=$(h3 "$base/" 2>/dev/null || true)
contains "GET / is served over HTTP/3 in the Worker" '"transport":"h3-in-worker"' "$root"
contains "client address reaches the app" '"clientIp":"127.0.0.1"' "$root"

check "small POST is echoed" "hello quic" "$(h3 -d 'hello quic' "$base/echo" 2>/dev/null || true)"
check "5 MB upload is streamed to the app" '{"bytes":5000000}' "$(h3 --upload 5000000 "$base/upload" 2>/dev/null || true)"
check "5 MB echo flows both ways at once" 5000000 "$(h3 --upload 5000000 "$base/echo" 2>/dev/null | wc -c)"
check "streamed response arrives in full" 5 "$(h3 "$base/stream" 2>/dev/null | grep -c '^chunk' || true)"
check "10 MB download" 10000000 "$(h3 "$base/bytes/10000000" 2>/dev/null | wc -c)"
contains "unknown path is a 404" "HTTP/3 404" "$(h3 "$base/nope" 2>&1 || true)"
contains "early response ends the upload" "upload ended early" "$(h3 --upload 20000000 "$base/nope" 2>&1 || true)"

if grep -q "panicked" "$log"; then
  echo "FAIL the QUIC core panicked:"
  grep -A3 "panicked" "$log"
  failures=$((failures + 1))
fi

if [ "$failures" -gt 0 ]; then
  echo "$failures check(s) failed"
  exit 1
fi
echo "all checks passed"
