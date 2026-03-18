# ── Stage 1: build ────────────────────────────────────────────────────────────
FROM golang:1.26-alpine AS builder

# ca-certificates are needed so the binary can validate TLS connections
# (Kafka with TLS, Schema Registry over HTTPS).
RUN apk add --no-cache ca-certificates tzdata git

WORKDIR /build

# Copy source first so go mod tidy can inspect imports and generate go.sum.
# Layer-cache note: when only source files change after the first successful
# build, Docker will still skip the expensive `go mod tidy` layer because the
# go.mod hash matches.  Add a separate "go.sum present" COPY target once you
# commit go.sum to source control and Docker cache efficiency will improve.
COPY go.mod ./
COPY . .

# tidy generates go.sum and fetches all declared + indirect deps.
RUN go mod tidy

# Build a fully static binary.
# -w -s       strip DWARF + symbol table  → ~30 % smaller
# -trimpath   remove host paths           → reproducible, no path leakage
# CGO_ENABLED=0 + GOOS=linux             → pure Go, no libc → runs in scratch
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build \
      -ldflags="-w -s -extldflags=-static" \
      -trimpath \
      -o /kafka-avro-filter \
      ./cmd

# ── Stage 2: minimal runtime image ────────────────────────────────────────────
# scratch has zero OS overhead: no shell, no package manager, no libc.
# Final image size is typically 10–15 MB (the binary + CA bundle).
FROM scratch

# TLS root CAs so the service can connect to Kafka/Schema Registry via TLS.
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/

# Copy timezone data so time.LoadLocation works if needed.
COPY --from=builder /usr/share/zoneinfo /usr/share/zoneinfo

# Binary
COPY --from=builder /kafka-avro-filter /kafka-avro-filter

# Run as non-root (UID 65534 = nobody).  scratch has no /etc/passwd so we use
# the numeric form which the Linux kernel accepts directly.
USER 65534:65534

EXPOSE 8080

ENTRYPOINT ["/kafka-avro-filter"]
