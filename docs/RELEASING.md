# Releasing the workspace

The seven crates use one version in `[workspace.package]`; update the matching
versions in `[workspace.dependencies]` together when preparing a release. Library
consumers require Rust 1.100 or newer. Use the current stable Cargo for workspace
packaging and publishing.

Application-to-collector requests and ACKs use the defined MessagePack wire
version 1 layout, with `/v1/batches` for HTTP and the `MXS1` TCP handshake.
Verify that deployed sender and collector builds use matching protocol definitions.

Start from the reviewed commit with a clean working tree. `Cargo.lock` is not
tracked; generate it locally, then keep that same resolution for all checks and
the publish command. Retain a copy with the release artifacts so dependency
versions can be reproduced later.

The tag workflow generates its own lockfile and uses it for the workspace tests,
publication dry run and publication. Download the `workspace-lock-<tag>-<attempt>`
artifact from the release workflow run and keep it with the release records.
To reproduce that dependency set, put the archived `Cargo.lock` in the workspace
root at the tagged commit and skip the generation command below. A fresh CI or
Docker build may resolve different versions.

```sh
cargo +1.100.0 generate-lockfile
cargo fmt --all -- --check
cargo test --workspace --all-features --locked
cargo +1.100.0 test --workspace --all-features --locked
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
RUSTDOCFLAGS="-Dwarnings -Dmissing_docs" cargo doc --workspace --all-features --no-deps --locked
cargo test --workspace --all-features --doc --locked
cargo +stable package --workspace --all-features --locked --registry crates-io
cargo +stable publish --workspace --all-features --locked --registry crates-io --dry-run
```

Run the collector and remote sink tests from `.github/workflows/ci.yml` with
and without default features. Verify that both builds accept HTTP and framed
TCP on the same port. For storage or dashboard changes, run the disposable
ClickHouse and Grafana checks described in their deployment guides. CI verifies
the workspace archives by unpacking and building each crate.

All seven packages configure docs.rs to build every feature. The collector
annotates optional APIs using `doc(cfg)`. CI reproduces the docs.rs build on
nightly. To run it locally, use the lockfile generated above.

```sh
RUSTDOCFLAGS="--cfg docsrs -Dwarnings -Dmissing_docs" cargo +nightly doc --workspace --all-features --no-deps --locked
```

The examples compile as doctests. In-memory examples run without external
services, while network examples use `no_run`. Before publishing, check the
`self-metrics` badge on `Collector::sample_self_metrics`. The remote sink's
`Endpoint::Http` and `Endpoint::Tcp`, along with `Collector::serve`, are
available without optional features. The docs.rs service builds the uploaded
crate versions.

Inspect the generated `target/package/*.crate` files for licenses, README,
configuration metadata and the expected VCS revision. A local registry mirror
can interfere with resolving workspace packages that have not been published
yet; use the official registry without source replacement for release checks.

After review and an explicit decision to publish, authenticate with crates.io
and use the same workspace command without `--dry-run`:

```sh
cargo +stable publish --workspace --all-features --locked --registry crates-io
```

Cargo handles the dependency ordering. Record the release version and commit,
and verify the published versions and their documentation before announcing
the release. See the official [package command](https://doc.rust-lang.org/cargo/commands/cargo-package.html)
and [publish command](https://doc.rust-lang.org/cargo/commands/cargo-publish.html)
for the archive checks and dry-run behavior.
