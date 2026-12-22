#!/bin/sh
# Writes one version's section of docs/src/release-notes.md to stdout, for its GitHub release:
#   release-notes.sh 1.2.0
# Fails if the section is missing or empty. GitHub keeps line breaks in release notes, so wrapped
# lines are joined, and links to other pages point to this version's documentation.
set -eu
version=$1
file=$(dirname "$0")/../../docs/src/release-notes.md

notes=$(awk -v heading="## $version" -v site="https://hyteio.github.io/pub/v$version/" '
    function flush() { if (text != "") print text; text = "" }
    # [text](page.md#part) -> [text](https://.../page.html#part)
    function links(s,    out, target) {
        out = ""
        while (match(s, /\]\([^):]*\.md[^)]*\)/)) {
            target = substr(s, RSTART + 2, RLENGTH - 3)
            sub(/\.md/, ".html", target)
            out = out substr(s, 1, RSTART + 1) site target ")"
            s = substr(s, RSTART + RLENGTH)
        }
        return out s
    }
    /^## / { flush(); on = ($0 == heading); next }
    !on { next }
    /^```/ { flush(); code = !code; print; next }
    code { print; next }
    /^$/ { flush(); print; next }
    /^(#|- )/ { flush(); text = links($0); next }
    { sub(/^ +/, ""); text = (text == "" ? "" : text " ") links($0) }
    END { flush() }
' "$file")

[ -n "$notes" ] || { echo "no notes for $version in docs/src/release-notes.md" >&2; exit 1; }
printf '%s\n' "$notes"
