# Contributing to NotifyKit

Thanks for helping. This guide covers building, testing and what a change
needs before it can be merged.

## Before you start

* For a bug, open an issue with what you did, what you expected and what
  happened; a failing test is the best report.
* For a feature or a behaviour change, open an issue first. NotifyKit makes
  promises about ordering and delivery, and changes near them are easier to
  agree on before the code is written.
* Security issues go through [SECURITY.md](SECURITY.md), not public issues.

## Building

You need Rust 1.94 or later (`rust-toolchain.toml` pins the toolchain the
project is tested with) and Docker for the integration tests.

```sh
cargo build --workspace
cargo run -p notifykit-server     # a dev node on 127.0.0.1:8080
```

The gRPC proto is compiled with `protox`, so no `protoc` is needed.

## Testing

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace
```

The PostgreSQL, Redis, NATS and Kafka tests start their servers with
Testcontainers and need a running Docker daemon. Testcontainers ignores
Docker contexts, so with Colima, OrbStack or Rancher Desktop point it at the
socket first:

```sh
export DOCKER_HOST=$(docker context inspect -f '{{.Endpoints.docker.Host}}')
```

The JWT HTTP tests need the `jwt` feature; `cargo test --workspace` enables
it through the server, and on its own it is
`cargo test -p notifykit-axum --features jwt`.

### SDKs

Each SDK tests against real servers through
[`sdks/harness/run.py`](sdks/harness/run.py), which builds
`notifykit-server`, starts a dev and a JWT instance and fault-injecting
proxies, then runs the command:

```sh
cd sdks/typescript && npm install && npm test && npm run test:conformance
cd sdks/go         && python3 ../harness/run.py -- go test -race ./...
cd sdks/python     && python3 -m venv .venv && .venv/bin/pip install -e '.[dev]' \
                   && python3 ../harness/run.py -- .venv/bin/pytest -q
cd sdks/java       && python3 ../harness/run.py -- mvn test
cd sdks/dart       && dart pub get && python3 ../harness/run.py -- dart test
```

With `CHROME=/path/to/chromium`, the TypeScript (`npm run test:browser`)
and Dart (`test/browser_test.dart`) SDKs also run in a real browser, from
another origin than the servers. A change to the HTTP API or the stream
protocol updates every SDK and the shared contract in
[`sdks/README.md`](sdks/README.md).

### Other checks

* `deploy/prometheus/check.sh`: the alerts, with `promtool` unit tests.
* `deploy/loadtest/run.sh up && deploy/loadtest/run.sh scenario all`: the
  multi-node load test, for changes to the relay, the store, brokers or
  connections.
* `UPDATE_OPENAPI=1 cargo test -p notifykit-axum --all-features --test openapi`
  regenerates [`docs/openapi.json`](docs/openapi.json) after an API change;
  the test fails while the committed document is stale.

## Conventions

* **No panics in production code.** `unwrap` and `expect` are denied by the
  workspace lints outside tests; return errors instead. A justified
  exception is an `#[expect(…, reason = "…")]`.
* **Tests prove the claim.** A fix comes with a test that fails without it.
  For anything about ordering, loss or duplication, also check that the test
  fails when the fix is reverted.
* **New store or broker:** it must pass the contract tests in
  `notifykit-testkit`.
* **Metrics** have no tenant or user labels, and `_seconds` histograms use
  the shared buckets (`notifykit::metrics::LATENCY_BUCKETS`).
* **Documentation** lives next to the change: the README, an alert in the
  [runbook](docs/runbook.md), and a line in [CHANGELOG.md](CHANGELOG.md).
  Docs are written in plain English, in short sentences.

## Pull requests

* Keep a pull request to one change, with a description of why.
* fmt, clippy and the tests pass, and the SDK suites when the API changed.
* Commits explain the reason for the change, not only what changed.

By contributing, you agree that your contributions are licensed under the
project's dual MIT OR Apache-2.0 license.
