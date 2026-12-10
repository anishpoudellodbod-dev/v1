# syntax=docker/dockerfile:1

FROM rust:1-bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config \
    libssl-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY src ./src

RUN cargo build --release --locked --bin v1 \
    && strip /app/target/release/v1

FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    libssl3 \
    openssl \
    curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home --home-dir /home/appuser appuser

WORKDIR /app

RUN mkdir -p /app/keys /app/uploads /app/logs \
    && chown -R appuser:appuser /app

COPY --from=builder --chown=appuser:appuser /app/target/release/v1 /app/v1
COPY --chown=appuser:appuser date_range.json /app/date_range.json
COPY --chown=appuser:appuser docker/entrypoint.sh /app/entrypoint.sh

RUN chmod +x /app/entrypoint.sh

ENV APP_HOST=0.0.0.0 \
    APP_PORT=5001 \
    ACTIX_WORKERS=2 \
    DB_POOL_MAX_SIZE=8 \
    PDF_WORKER_THREADS=2 \
    UPLOAD_DIR=/app/uploads \
    ACTION_LOG_FILE=/app/logs/action_logs.ndjson \
    RUST_BACKTRACE=0

USER appuser

EXPOSE 5001

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD curl -fsS "http://127.0.0.1:${APP_PORT:-5001}/" >/dev/null || exit 1

ENTRYPOINT ["/app/entrypoint.sh"]
CMD ["/app/v1"]
