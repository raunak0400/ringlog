#!/usr/bin/env bash
# Builds the demo site on Vercel (see vercel.json). The build image has Node but
# not this project's Go, so the official toolchain is fetched and checked first.
# A change of Go version in go.mod needs the new checksum here.
set -euo pipefail
cd "$(dirname "$0")/.."

want="go$(sed -n 's/^go //p' go.mod)"
sha256=174b28eaedab04ef98bf14ee72d24122d14f66fcde618c76028b61d9f88fff91 # go1.27.5.linux-amd64.tar.gz
if [ "$(command -v go >/dev/null && go env GOVERSION || true)" != "$want" ]; then
  tmp="$(mktemp -d)"
  curl -fsSL "https://go.dev/dl/$want.linux-amd64.tar.gz" -o "$tmp/go.tgz"
  echo "$sha256  $tmp/go.tgz" | sha256sum --check --quiet
  tar -C "$tmp" -xzf "$tmp/go.tgz"
  export PATH="$tmp/go/bin:$PATH" GOTOOLCHAIN=local
fi

mkdir -p web/dist
GOOS=js GOARCH=wasm go build -trimpath -ldflags "-s -w" -o web/dist/sim.wasm ./cmd/simwasm
cp "$(go env GOROOT)/lib/wasm/wasm_exec.js" web/dist/
bash web/tools/assemble.sh _site

# While the repository is private, links into it would be 404s for visitors.
# Set SOURCE_PUBLIC=1 in the Vercel project once it is public.
if [ "${SOURCE_PUBLIC:-0}" != 1 ]; then
  sed -i '/href="https:\/\/github\.com\/raunak0400\/ringlog/d' _site/index.html
fi
