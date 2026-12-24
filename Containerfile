# BrainyRouter Multi-Stage Minimal Containerfile (Docker / Podman)
# Targets ~40-85 MB total container RAM (Raspberry Pi & Cloud VPS ready, PQC TLS 1.3 via aws-lc-rs)

FROM rust:1.89-slim-bookworm AS builder
WORKDIR /build

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential cmake pkg-config ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates
COPY migrations ./migrations
COPY config ./config
COPY xtask ./xtask

RUN cargo build --release --workspace --exclude xtask

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates procps \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home brainy \
    && mkdir -p /var/lib/brainyrouter /run/brainyrouter /etc/brainyrouter/providers \
    && chown -R brainy:brainy /var/lib/brainyrouter /run/brainyrouter /etc/brainyrouter

COPY --from=builder /build/target/release/brainy-init /usr/local/bin/
COPY --from=builder /build/target/release/brainy-secrets /usr/local/bin/
COPY --from=builder /build/target/release/brainy-ledger /usr/local/bin/
COPY --from=builder /build/target/release/brainy-router /usr/local/bin/
COPY --from=builder /build/target/release/brainy-notify /usr/local/bin/
COPY --from=builder /build/target/release/brainy-meter /usr/local/bin/
COPY --from=builder /build/target/release/brainy-gateway /usr/local/bin/
COPY config/providers /etc/brainyrouter/providers

USER brainy
ENV BRAINY_BIN_DIR=/usr/local/bin \
    BRAINY_DATA_DIR=/var/lib/brainyrouter \
    BRAINY_RUN_DIR=/run/brainyrouter \
    BRAINY_PROVIDERS_DIR=/etc/brainyrouter/providers \
    BRAINY_GATEWAY_BIND=0.0.0.0:8080

VOLUME ["/var/lib/brainyrouter"]
EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/brainy-init"]
