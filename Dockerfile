# ── Stage 1: build ────────────────────────────────────────────────────────────
# Use the official Rust image (Debian-based) so we have apt for build deps.
FROM rust:1.85-slim AS builder

# Build dependencies:
#  - cmake + make: required by rdkafka cmake-build feature (compiles librdkafka)
#  - libssl-dev: TLS support for rdkafka and reqwest
#  - libsasl2-dev: SASL support for rdkafka
#  - ca-certificates, tzdata: runtime assets copied to final image
#  - pkg-config: used by Rust build scripts to locate system libraries
RUN apt-get update && apt-get install -y --no-install-recommends \
        cmake \
        make \
        pkg-config \
        libssl-dev \
        libsasl2-dev \
        ca-certificates \
        tzdata \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build

# Cache dependencies separately from source for faster rebuilds.
COPY Cargo.toml ./
# Create a dummy main so `cargo fetch` / initial build can resolve deps.
RUN mkdir src && echo 'fn main() {}' > src/main.rs
RUN cargo fetch

# Now copy the real source and build.
COPY src ./src
RUN cargo build --release

# ── Stage 2: minimal runtime image ────────────────────────────────────────────
# debian:bookworm-slim provides libc, libssl, and libsasl2 that rdkafka links
# against dynamically.  Using a distroless or scratch variant requires static
# linking of those libraries which complicates the rdkafka cmake build.
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates \
        libssl3 \
        libsasl2-2 \
    && rm -rf /var/lib/apt/lists/*

# Copy timezone data.
COPY --from=builder /usr/share/zoneinfo /usr/share/zoneinfo

# Binary
COPY --from=builder /build/target/release/kafka-avro-filter /kafka-avro-filter

# Run as non-root (UID 65534 = nobody).
USER 65534:65534

EXPOSE 8080

ENTRYPOINT ["/kafka-avro-filter"]
