# syntax=docker/dockerfile:1.7

# =============================================================================
# Stage 1: Build release binary (100% Rust, cached dependency layer)
# =============================================================================
FROM rust:1-slim-bookworm AS builder

WORKDIR /app

# Build dependencies first for fast incremental Docker rebuilds
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src examples \
    && echo "fn main() {}" > src/main.rs \
    && echo "" > src/lib.rs \
    && echo "fn main() {}" > examples/mock_acp.rs \
    && cargo build --release --bin agy-bridge \
    && rm -rf src examples target/release/agy-bridge* target/release/deps/agy_bridge*

# Build actual source
COPY src ./src
RUN touch src/main.rs src/lib.rs && cargo build --release --locked --bin agy-bridge

# =============================================================================
# Stage 2: Minimal hardened runtime image with Antigravity CLI (`agy`)
# =============================================================================
FROM debian:bookworm-slim AS runtime

ARG INSTALL_AGY=true

RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
        tini \
    && rm -rf /var/lib/apt/lists/*

# Non-root user for safe daily-driver operation
RUN groupadd --system agy \
    && useradd --system --gid agy --home-dir /home/agy --create-home --shell /bin/bash agy \
    && mkdir -p /data /home/agy/.gemini /home/agy/.local/bin \
    && chown -R agy:agy /data /home/agy

COPY --from=builder /app/target/release/agy-bridge /usr/local/bin/agy-bridge

ENV PATH="/home/agy/.local/bin:/usr/local/bin:${PATH}" \
    AGY_BRIDGE_HOST=0.0.0.0 \
    AGY_BRIDGE_PORT=8080 \
    AGY_BRIDGE_DATA_DIR=/data \
    RUST_LOG=info,agy_bridge=info

USER agy
WORKDIR /data

# Install official Antigravity CLI (`agy`) into /home/agy/.local/bin/agy
RUN if [ "$INSTALL_AGY" = "true" ]; then \
        curl -fsSL https://antigravity.google/cli/install.sh | bash; \
    fi

EXPOSE 8080
VOLUME ["/data", "/home/agy/.gemini"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8080/health || exit 1

ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["agy-bridge"]
