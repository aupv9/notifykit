# syntax=docker/dockerfile:1.7
#
# docker build -f deploy/docker/Dockerfile -t notifykit/server:0.1.0 .
#
# Builder and runtime share Debian 12 (glibc 2.36): a binary linked on a
# newer glibc would not start on the runtime image.

FROM rust:1.98.1-slim-bookworm AS build
# Use the image's toolchain as-is; rust-toolchain.toml would otherwise make
# rustup download rustfmt/clippy, which a release build doesn't need.
ENV RUSTUP_TOOLCHAIN=1.98.1
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p notifykit-server \
 && cp target/release/notifykit-server /notifykit-server

# No shell, no package manager, uid 65532.
FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /notifykit-server /usr/local/bin/notifykit-server
# Listen on all interfaces inside the container. Auth still defaults to
# `dev`, which refuses non-loopback addresses: set NOTIFYKIT_AUTH__MODE=jwt
# (or, for a throwaway setup, NOTIFYKIT_AUTH__ALLOW_INSECURE_DEV=true).
ENV NOTIFYKIT_LISTEN=0.0.0.0:8080 \
    NOTIFYKIT_GRPC__LISTEN=0.0.0.0:9090 \
    NOTIFYKIT_METRICS__LISTEN=0.0.0.0:9464
# HTTP (REST, SSE, WebSocket), gRPC, Prometheus.
EXPOSE 8080 9090 9464
USER nonroot
ENTRYPOINT ["/usr/local/bin/notifykit-server"]
