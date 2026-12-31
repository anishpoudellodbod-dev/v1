# syntax=docker/dockerfile:1

FROM rust:1-bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config \
    libssl-dev \
    clang \
    lld \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY Cargo.toml Cargo.lock ./
COPY .cargo ./.cargo
COPY benches ./benches
COPY crates ./crates
COPY src ./src

ARG CARGO_BUILD_JOBS=""

RUN --mount=type=cache,id=cargo-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=cargo-git,target=/usr/local/cargo/git \
    --mount=type=cache,id=cargo-target-v1,target=/app/target \
    JOBS="${CARGO_BUILD_JOBS:-$(nproc)}" \
    && RUSTFLAGS="-C symbol-mangling-version=v0 -C linker=clang -C link-arg=-fuse-ld=lld" \
       cargo build --release --locked --bin v1 -j "${JOBS}" \
    && cp /app/target/release/v1 /app/v1 \
    && strip /app/v1

FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    libssl3 \
    openssl \
    curl \
    haproxy \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home --home-dir /home/appuser appuser

WORKDIR /app

RUN mkdir -p /app/keys /app/uploads /app/logs \
    && chown -R appuser:appuser /app

COPY --from=builder --chown=appuser:appuser /app/v1 /app/v1
COPY --chown=appuser:appuser date_range.json /app/date_range.json
COPY --chown=appuser:appuser docker/entrypoint.sh /app/entrypoint.sh
COPY --chown=appuser:appuser docker/haproxy.cfg /app/haproxy.cfg
COPY --chown=appuser:appuser .env /app/.env

RUN chmod +x /app/entrypoint.sh && chmod 600 /app/.env

ENV PROXY_PORT=5001 \
    BACKEND_PORT=5002 \
    APP_HOST=127.0.0.1 \
    APP_PORT=5002 \
    ACTIX_WORKERS=16 \
    DB_POOL_MAX_SIZE=100 \
    PDF_WORKER_THREADS=3 \
    UPLOAD_DIR=/app/uploads \
    ACTION_LOG_FILE=/app/logs/action_logs.ndjson \
    RUST_BACKTRACE=0

RUN haproxy -c -f /app/haproxy.cfg

USER appuser

EXPOSE 5001

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD curl -fsS "http://127.0.0.1:${PROXY_PORT:-5001}/" >/dev/null || exit 1

ENTRYPOINT ["/app/entrypoint.sh"]
CMD ["/app/v1"]
