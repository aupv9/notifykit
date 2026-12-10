# syntax=docker/dockerfile:1.7
#
# The load generator, to run next to the nodes it loads (./run.sh builds it):
# docker build -f deploy/loadtest/bench.Dockerfile -t notifykit/bench:loadtest .
#
# Same builder and caches as deploy/docker/Dockerfile.

FROM rust:1.98.1-slim-bookworm AS build
ENV RUSTUP_TOOLCHAIN=1.98.1
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p notifykit-bench \
 && cp target/release/notifykit-bench /notifykit-bench

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /notifykit-bench /usr/local/bin/notifykit-bench
USER nonroot
ENTRYPOINT ["/usr/local/bin/notifykit-bench"]
