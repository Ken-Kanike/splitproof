#!/usr/bin/env bash
# Copies the finished folder web/ and gives every script, style sheet and the
# simulation an address that changes with their content. Browsers keep files for
# a while, and a new page with an old style sheet looks broken.
#
#   scripts/build-web.sh && scripts/stamp-web.sh OUTPUT_FOLDER
set -euo pipefail
cd "$(dirname "$0")/.."
out=${1:?usage: scripts/stamp-web.sh OUTPUT_FOLDER}
[ ! -e "$out" ] || { echo "$out exists already" >&2; exit 1; }

cp -r web "$out"
version=$(cd web && find . -type f -print0 | sort -z | xargs -0 sha256sum | sha256sum | cut -c1-10)

# In pages: href="style.css", src="app.js" and src="js/….js".
sed -i -E "s#((href|src)=\"(style\.css|app\.js|js/[a-z]+\.js))\"#\1?v=$version\"#g" "$out"/*.html
# In modules: from './….js' and new URL('../….wasm', …). All of them get the
# same version, or a module would be loaded twice under two addresses.
sed -i -E "s#(from '\./[a-z/]+\.js)'#\1?v=$version'#g; s#(new URL\('\.\./[a-z_]+\.(wasm|js))'#\1?v=$version'#g" "$out"/app.js "$out"/js/*.js

# Nothing may be left without a version.
if grep -nE "(href|src)=\"[a-z/]*\.(css|js)\"|from '\./[a-z/]+\.js'|new URL\('\.\./[a-z_]+\.(wasm|js)'" "$out"/*.html "$out"/app.js "$out"/js/*.js; then
  echo "the lines above still name a file without a version" >&2
  exit 1
fi
echo "$out: version $version"
