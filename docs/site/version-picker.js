// The documentation version picker. docs/site/assemble.sh adds this script to every page of every
// version when the site is put together, so released docs stay exactly as they were built.
//
// Site layout (relative to this script): the latest release at the root, each release in vX.Y.Z/,
// main in main/, and versions.json listing the releases.
(() => {
    const base = new URL(".", document.currentScript.src).pathname;
    const path = location.pathname;
    const rest = path.startsWith(base) ? path.slice(base.length) : "";

    fetch(base + "versions.json")
        .then((r) => r.json())
        .then(({ latest, versions }) => {
            const first = rest.split("/")[0];
            const inFolder = first === "main" || versions.includes(first);
            const page = inFolder ? rest.slice(first.length + 1) : rest;
            // The latest release's own folder is the same docs as the root.
            const current = !inFolder || first === latest ? "latest" : first;
            const rootOf = (v) => base + (v === "latest" ? "" : v + "/");

            const select = document.createElement("select");
            select.className = "pub-version";
            select.setAttribute("aria-label", "Documentation version");
            const options = [["latest", latest ? `${latest} (latest)` : "latest"]];
            options.push(["main", "main (unreleased)"]);
            for (const v of versions) if (v !== latest) options.push([v, v]);
            for (const [value, label] of options) {
                select.add(new Option(label, value, false, value === current));
            }
            // Stay on the same page in the other version, or go to its front page if it has none.
            select.addEventListener("change", async () => {
                const root = rootOf(select.value);
                const target = root + page;
                try {
                    const r = await fetch(target, { method: "HEAD" });
                    location.href = r.ok ? target + location.hash : root;
                } catch {
                    location.href = root;
                }
            });
            const bar = document.querySelector(".menu-bar .right-buttons, .right-buttons");
            if (bar) bar.prepend(select);

            if (current !== "latest") {
                const note = document.createElement("p");
                note.className = "pub-version-note";
                const link = `<a href="${rootOf("latest")}">${latest ?? "latest"}</a>`;
                note.innerHTML =
                    current === "main"
                        ? `You're reading the docs for <strong>main</strong>, which can include unreleased changes. The latest release is ${link}.`
                        : `You're reading the docs for <strong>${current}</strong>. The latest release is ${link}.`;
                document.querySelector("main")?.prepend(note);
            }

            const style = document.createElement("style");
            style.textContent = `
                .pub-version { margin: 0 0.5em; padding: 0.2em 0.4em; font: inherit; font-size: 0.85em;
                    color: var(--fg); background: var(--bg); border: 1px solid var(--searchbar-border-color);
                    border-radius: 6px; vertical-align: middle; }
                .pub-version-note { margin: 0 0 1.5em; padding: 0.6em 1em; background: var(--quote-bg);
                    border-left: 4px solid var(--quote-border); border-radius: 0 6px 6px 0; }`;
            document.head.append(style);
        })
        .catch(() => {});
})();
