#!/usr/bin/env bash
# Generate a fixed self-signed certificate for local development, write it to
# .dev.vars, and print the Chrome flags that make Chrome trust it and use QUIC.
set -euo pipefail
cd "$(dirname "$0")/.."

dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
  -keyout "$dir/key.pem" -out "$dir/cert.pem" -days 10 -subj "/CN=localhost" \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" 2>/dev/null

{
  printf 'TLS_CERT="%s"\n' "$(cat "$dir/cert.pem")"
  printf 'TLS_KEY="%s"\n' "$(cat "$dir/key.pem")"
} > .dev.vars

spki=$(openssl x509 -in "$dir/cert.pem" -pubkey -noout | openssl pkey -pubin -outform der |
  openssl dgst -sha256 -binary | base64)

echo "Wrote .dev.vars. Restart 'npm run dev', then start Chrome with:"
echo
echo "  --origin-to-force-quic-on=localhost:4433 \\"
echo "  --ignore-certificate-errors-spki-list=$spki \\"
echo "  --host-resolver-rules='MAP localhost 127.0.0.1'"
echo
echo "and open https://localhost:4433/"
