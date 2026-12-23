#!/usr/bin/env python3
"""Take the Development section out of a built book: docs/site/remove-development.py BOOK

The books of 1.0.4 and 1.2.1 were released with it and can't be changed, so assemble.sh does this to
its copies. The pages, their menu and search entries and their part of the print page go. Links to
them go to docs/development on GitHub instead, as in later books. A book without the section is left
alone. Stops with an error when something isn't where mdbook put it in those two releases.
"""

import json
import re
import shutil
import sys
from pathlib import Path

GITHUB = "https://github.com/hyteio/pub"
# Where a link to a page goes now, by its path and by its place on the print page.
MOVED = {
    "development/architecture.html": f"{GITHUB}/blob/main/docs/development/architecture.md",
    "development/testing.html": f"{GITHUB}/blob/main/docs/development/testing.md",
    "development/openwire/README.html": f"{GITHUB}/tree/main/docs/development/openwire",
    "#many-connections-1": f"{GITHUB}/blob/main/docs/development/architecture.md#many-connections",
    "#testing-and-ci": f"{GITHUB}/blob/main/docs/development/testing.md",
}


def one(pattern):
    """The only file of the book with a name like this (they have a hash in them)."""
    [path] = book.glob(pattern)
    return path


def cut(text, pattern, what):
    text, n = re.subn(pattern, "", text, flags=re.S)
    if n != 1:
        sys.exit(f"{book}: found {what} {n} times, not once")
    return text


def menu(path):
    start = r'<li class="chapter-item expanded "><li class="part-title">Development</li></li>'
    item = r'<li class="chapter-item expanded "><span class="chapter-link-wrapper"><a href="development/[^<]*</a></span></li>'
    path.write_text(cut(path.read_text(), f"{start}(?:{item})+", f"the menu section in {path.name}"))


def links(path):
    text = path.read_text()
    if path.name == "print.html":
        page_break = r'<div style="break-before: page; page-break-before: always;"></div>\s*'
        text = cut(text, page_break + r'<h1 id="architecture">.*(?=</main>)', "the printed section")
    # The release notes' last page link, and "See the backlog", which has nowhere to go.
    text = re.sub(r'<a rel="next prefetch" href="development/.*?</a>', "", text, flags=re.S)
    text = re.sub(r'\s+See the\s+<a href="(development/backlog\.html|#backlog)">backlog</a>\.', "", text)
    for old, new in MOVED.items():
        text = re.sub(rf'href="(?:\.\./)*{re.escape(old)}(?=["#])', f'href="{new}', text)
    if left := re.findall(r'href="(?:\.\./)*development/[^"]*"', text):
        sys.exit(f"{path}: still links to {left}")
    path.write_text(text)


def search(path):
    """The index is JSON in a JavaScript string: every word leads to the documents that have it."""
    text = path.read_text()
    begin = text.index("JSON.parse('") + len("JSON.parse('")
    end = text.rindex("')")
    data = json.loads(re.sub(r"\\(.)", r"\1", text[begin:end]))
    gone = {str(i) for i, url in enumerate(data["doc_urls"]) if url.startswith("development/")}
    if not gone:
        sys.exit(f"{path}: no search entries for the section")

    def prune(node):
        """Forget the documents; true when the word and all longer ones have none left."""
        for key in [k for k, v in node.items() if k not in ("docs", "df") and prune(v)]:
            del node[key]
        for i in gone & node["docs"].keys():
            del node["docs"][i]
        node["df"] = len(node["docs"])
        return not node["docs"] and node.keys() <= {"docs", "df"}

    for field in data["index"]["index"].values():
        prune(field["root"])
    store = data["index"]["documentStore"]
    for i in gone:
        del store["docs"][i]
        del store["docInfo"][i]
    store["length"] = len(store["docs"])
    # Documents are found by their position in this list, so the others keep theirs.
    data["doc_urls"] = ["" if str(i) in gone else url for i, url in enumerate(data["doc_urls"])]
    packed = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    path.write_text(text[:begin] + re.sub(r"(['\\])", r"\\\1", packed) + text[end:])


book = Path(sys.argv[1])
if (book / "development").is_dir():
    menu(book / "toc.html")
    menu(one("toc-*.js"))
    search(one("searchindex-*.js"))
    shutil.rmtree(book / "development")
    for page in book.rglob("*.html"):
        if page.name != "toc.html":
            links(page)
