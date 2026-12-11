# syntax=docker/dockerfile:1.7
#
# docker build -f deploy/docker/Dockerfile -t notifykit/server:0.1.0 .
# docker buildx build --platform linux/amd64,linux/arm64 -f deploy/docker/Dockerfile .
#
# The builder runs on the build machine's platform and cross-compiles for
# the target's, so a multi-platform build runs at native speed instead of
# under emulation. Builder and runtime share Debian 12 (glibc 2.36): a binary
# linked on a newer glibc would not start on the runtime image.

FROM --platform=$BUILDPLATFORM rust:1.98.1-slim-bookworm AS build
ARG BUILDARCH
ARG TARGETARCH
# Use the image's toolchain as-is; rust-toolchain.toml would otherwise make
# rustup download rustfmt/clippy, which a release build doesn't need.
ENV RUSTUP_TOOLCHAIN=1.98.1
# The C parts (aws-lc, ring) and the final link use the target's compiler.
ENV CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=x86_64-linux-gnu-gcc \
    CC_x86_64_unknown_linux_gnu=x86_64-linux-gnu-gcc \
    AR_x86_64_unknown_linux_gnu=x86_64-linux-gnu-ar \
    CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc \
    CC_aarch64_unknown_linux_gnu=aarch64-linux-gnu-gcc \
    AR_aarch64_unknown_linux_gnu=aarch64-linux-gnu-ar
RUN set -eu; \
    case "$TARGETARCH" in \
      amd64) triple=x86_64-unknown-linux-gnu; gnu=x86-64-linux-gnu ;; \
      arm64) triple=aarch64-unknown-linux-gnu; gnu=aarch64-linux-gnu ;; \
      *) echo "unsupported platform: $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    if [ "$TARGETARCH" != "$BUILDARCH" ]; then \
      apt-get update; \
      apt-get install -y --no-install-recommends "gcc-$gnu" "libc6-dev-$TARGETARCH-cross"; \
      rm -rf /var/lib/apt/lists/*; \
      rustup target add "$triple"; \
    fi; \
    echo "$triple" > /target
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,id=target-$TARGETARCH,target=/src/target \
    cargo build --release --locked -p notifykit-server --target "$(cat /target)" \
 && cp "target/$(cat /target)/release/notifykit-server" /notifykit-server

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
