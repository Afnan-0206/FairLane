#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
out="${1:-dist-web}"
mkdir -p "$out"
cp cmd/workbench/web/{app.js,styles.css,worker.js} "$out/"
sed -e 's#<html lang="en">#<html lang="en" data-runtime="wasm">#' \
    -e 's#href="/styles.css"#href="./styles.css"#' \
    -e 's#src="/app.js"#src="./app.js"#' \
    -e 's#href="/" class="brand"#href="./" class="brand"#' \
    -e 's#LOCAL SIMULATOR#BROWSER SIMULATOR#' \
    -e "s#simulator on your computer#simulator in a Web Worker on your device#" \
    -e 's#One bounded local experiment#One bounded browser experiment#' \
    -e 's#Local workbench /#Browser workbench /#' \
    cmd/workbench/web/index.html > "$out/index.html"
cp "$(go env GOROOT)/lib/wasm/wasm_exec.js" "$out/wasm_exec.js"
GOOS=js GOARCH=wasm go build -trimpath -ldflags="-s -w" -o "$out/fairlane.wasm" ./cmd/workbench
touch "$out/.nojekyll"
