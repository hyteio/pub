# Testing and CI

```bash
cargo test            # unit tests, and end-to-end tests against in-process mock brokers
cargo build --release # target/release/pub
cargo deny check      # RustSec advisories, licenses, banned crates (deny.toml)
interop/run.sh        # real brokers (needs Docker, a JDK and openssl)
docs/generate.sh      # regenerate the generated reference pages of this book
```

## Mock brokers

Each protocol crate has an in-process mock broker behind its `mock` feature. The CLI's end-to-end
tests (`cli/tests/cli.rs`) start the real `pub` binary against them, so they need every module; a
build with fewer features skips them.

## The interop suite

`interop/run.sh` starts real brokers in Docker, generates certificates for the run, compiles the
Java helpers in `interop/java` against ActiveMQ's own client jars, and runs the ignored
tests in `cli/tests/brokers.rs`:

| Protocol | Brokers | Covers |
|---|---|---|
| OpenWire | ActiveMQ | TLS 1.3/1.2 and trust, mutual TLS, Java producer → pub and pub → Java consumer (all property types, compression), prefetch and redelivery, selectors, pulls, topics, scheduled delivery, replay strategies, browse, durable subscriptions, transactions, `move`, destinations, XML |
| STOMP | ActiveMQ | headers, properties and binary bodies, selectors, topics, text vs bytes as Java sees them, TLS, refused logins, heart-beats, durable subscriptions, browse, transactions, `move` |
| AMQP 1.0 | ActiveMQ (with `transport.transformer=jms`), RabbitMQ 4 | typed properties and multi-frame messages, selectors, pub ⇄ Java through ActiveMQ's JMS transformer, topics, durable subscriptions, browse, scheduled delivery, transactions and `move` (refused on RabbitMQ), AMQP over TLS |
| MQTT | Mosquitto, HiveMQ CE, ActiveMQ (3.1.1) | 5 and 3.1.1 publish/subscribe, MQTT 5 properties, retained messages, persistent sessions and `--durable`, will messages, shared subscriptions, topic aliases, TLS and passwords, MQTT ⇄ OpenWire |
| AMQP 0-9-1 | RabbitMQ 4 | logins and vhosts, queues, exchanges and topics, unroutable messages, durable subscriptions, transactions, `move`, declaring and deleting, 0-9-1 ⇄ 1.0 |
| Azure Service Bus | Microsoft's emulator (opt-in) | typed properties and multi-frame messages, subscription rules, peek-based browse, transactions, scheduled delivery, the refusals |

- `interop/run.sh mqtt` runs only the tests whose names contain `mqtt`; extra arguments go to the
  test runner.
- `KEEP=1` leaves the brokers running afterwards.
- ActiveMQ is pinned to `apache/activemq:6.3.2`. `ACTIVEMQ_IMAGE`, `MOSQUITTO_IMAGE`,
  `HIVEMQ_IMAGE`, `RABBITMQ_IMAGE`, `AZURE_SERVICEBUS_IMAGE` and `AZURE_MSSQL_IMAGE` pick other images.
- **Azure Service Bus** is opt-in: `AZURE_SERVICEBUS=1 interop/run.sh`. That accepts the emulator's
  and SQL Server's license terms. SQL Server is amd64-only, so on arm64 it runs emulated and the
  first start takes a few minutes. The emulator accepts any key, so logins aren't tested there.

## Coverage

With `cargo-llvm-cov` installed:

```bash
cargo llvm-cov --workspace --all-features --html \
    --ignore-filename-regex '(mock\.rs|/tests/|tests\.rs)'
```

To include the real-broker suite, run it under the coverage environment:

```bash
eval "$(cargo llvm-cov show-env --sh)"
cargo llvm-cov clean --workspace
cargo test --workspace --all-features
interop/run.sh
cargo llvm-cov report --html --ignore-filename-regex '(mock\.rs|/tests/|tests\.rs)'
```

## CI

`.github/workflows/ci.yml` runs on pushes to `main`, on pull requests, and weekly:

| Job | Does |
|---|---|
| lint | rustfmt, and clippy with warnings as errors |
| test, test-macos | the tests on Linux and macOS |
| features | `pub` with no modules, then each module and format alone, warnings as errors |
| deny | `cargo deny check`: RustSec advisories, licenses, the ban on aws-lc and OpenSSL |
| interop | the real-broker suite in Docker, once the Linux tests pass |
| docs | regenerates the reference pages, checks they're committed, and builds this book |

The weekly run catches new advisories even when the code hasn't changed. Run the workflow by hand
with *azure_servicebus* ticked to include the Service Bus emulator.

## Releases

Before tagging, set the version in `Cargo.toml` and add it to the
[release notes](../src/release-notes.md) as `## X.Y.Z`.
`.github/workflows/release.yml` runs when a version tag is pushed:

```bash
git tag -m "pub 1.0.0" v1.0.0 && git push origin v1.0.0
```

1. It checks the tag matches the workspace version in `Cargo.toml` and the version has release
   notes, and runs the tests. It also checks that the Homebrew token of step 5 works
   (`.github/scripts/check-tap-token.sh`), and warns when it expires within 14 days. Nothing is
   built or published until all of this passes. With a bad token, save a new one and run the failed
   job again.
2. It builds `pub` with the `dist` profile (link-time optimisation, stripped) for Linux x86_64 and
   arm64 (statically linked with musl, so it runs on any distribution) and for macOS Intel and Apple
   Silicon, and signs build provenance for each archive and binary
   ([`gh attestation verify`](../src/installation.md#verifying-a-download)).
3. It creates the GitHub release, with a `pub-<tag>-<target>.tar.gz` per platform (the binary,
   `LICENSE` and `README.md`), its SHA-256 checksum, and the version's release notes
   (`.github/scripts/release-notes.sh`).
4. It builds this release's documentation from the tag and publishes it with the release as
   `pub-docs-<tag>.tar.gz`, then republishes the site. Releases are immutable once published (a
   repository setting), so the docs bundle has to go out with the binaries; nothing can be added
   to a release afterwards.
5. It writes `Formula/pub.rb` to the [hyteio/homebrew-tap](https://github.com/hyteio/homebrew-tap)
   repository, from `.github/scripts/homebrew-formula.sh` and the release's checksums. This needs
   the `HOMEBREW_TAP_TOKEN` secret in the `homebrew` environment (limited to `v*` tags): a
   fine-grained token with Contents read and write on that repository only.

## The documentation site

`.github/workflows/docs.yml` publishes the site to GitHub Pages:

| Path | Contents |
|---|---|
| `/pub/` | the latest release |
| `/pub/vX.Y.Z/` | each release, as it shipped (from its `pub-docs-vX.Y.Z.tar.gz`) |
| `/pub/main/` | `main`, which can include unreleased changes |

`docs/site/assemble.sh` puts them together and adds `docs/site/version-picker.js` to every page:
a version menu in the top bar, and a note on older and `main` pages pointing to the latest release.
Released books aren't rebuilt, so their content stays as it was; the picker comes from `main`. The one
exception is the Development section that 1.0.4 and 1.2.1 were released with:
`docs/site/remove-development.py` takes it out of the site's copies.

The site is republished on every push to `main` that changes `docs/`, by each release, and by hand
from the Actions tab (Docs → Run workflow). Releases before 1.0.4 have no docs bundle, so they
aren't on the site.

A release starts this workflow on `main` as a run of its own, so look for it under Docs in the Actions
tab. It isn't part of the release run because GitHub ignored a publish from a tag when `main` had
already published the same commit, and still reported success. If the workflow fails at "the latest
release is on the site", that happened again: merge a change to `docs/` into `main`, and the site is
published from the new commit.

To try the site locally (served at `http://localhost:8000/pub/`):

```bash
MDBOOK_OUTPUT__HTML__SITE_URL=/pub/main/ mdbook build docs -d /tmp/pub-docs/main
mkdir -p /tmp/pub-docs/releases && docs/site/assemble.sh /tmp/pub-docs/main /tmp/pub-docs/releases /tmp/pub-docs/www/pub
python3 -m http.server --directory /tmp/pub-docs/www
```

The install script, `docs/src/install.sh`, is served from the latest release's documentation
(`https://hyteio.github.io/pub/install.sh`), so changes to it go live with the next release.
