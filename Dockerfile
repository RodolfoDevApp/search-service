# =========================
# Stage 1: Build (Rust)
# =========================
FROM rust:1.80 AS build

WORKDIR /app
COPY . .

RUN apt-get update \
 && apt-get install -y --no-install-recommends pkg-config clang \
 && rm -rf /var/lib/apt/lists/* \
 && cargo build -p search-api --release --locked

# =========================
# Stage 2: Runtime mínimo
# =========================
FROM debian:stable-slim

RUN useradd -m appuser
WORKDIR /app

COPY --from=build /app/target/release/search-api /usr/local/bin/search-api

RUN mkdir -p /data/index /app/data \
 && chown -R appuser:appuser /data /app

ENV RUST_LOG=info
EXPOSE 8090

USER appuser
ENTRYPOINT ["/usr/local/bin/search-api"]