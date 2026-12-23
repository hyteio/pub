#!/usr/bin/env bash
# Put the documentation site together from built books:
#
#   docs/site/assemble.sh MAIN_BOOK RELEASES_DIR OUT_DIR
#
# MAIN_BOOK is the book built from main; RELEASES_DIR holds one built book per release, in folders
# named after their tags (v1.0.3, v1.2.0, ...). The site gets:
#
#   OUT_DIR/            the latest release (main, if there are no releases yet)
#   OUT_DIR/vX.Y.Z/     each release
#   OUT_DIR/main/       main
#   OUT_DIR/versions.json, OUT_DIR/version-picker.js
#
# and every page loads the version picker from SITE_PATH (default /pub/, the GitHub Pages path).
set -euo pipefail

main="$1" releases="$2" out="$3"
site="${SITE_PATH:-/pub/}"
here="$(cd "$(dirname "$0")" && pwd)"

versions="$(find "$releases" -mindepth 1 -maxdepth 1 -type d -name 'v[0-9]*' -exec basename {} \; 2>/dev/null | sort -rV || true)"
latest="$(printf '%s\n' "$versions" | head -n 1)"

rm -rf "$out"
mkdir -p "$out/main"
if [ -n "$latest" ]; then
  cp -R "$releases/$latest/." "$out/"
else
  cp -R "$main/." "$out/"
fi
"$here/remove-development.py" "$out"
cp -R "$main/." "$out/main/"
for v in $versions; do
  mkdir -p "$out/$v"
  cp -R "$releases/$v/." "$out/$v/"
  "$here/remove-development.py" "$out/$v"
done

{
  printf '{"latest": %s, "versions": [' "$( [ -n "$latest" ] && printf '"%s"' "$latest" || printf null )"
  sep=""
  for v in $versions; do printf '%s"%s"' "$sep" "$v"; sep=", "; done
  printf ']}\n'
} > "$out/versions.json"

cp "$here/version-picker.js" "$out/version-picker.js"
tag="<script defer src=\"${site}version-picker.js\"></script>"
find "$out" -name '*.html' -print0 | xargs -0 perl -0pi -e "s#</head>#${tag}\n</head>#"

echo "site: latest=${latest:-main}, releases: $(printf '%s ' $versions)"
