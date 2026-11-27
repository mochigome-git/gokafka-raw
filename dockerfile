# --- Stage 1: Build ---
FROM golang:1.26.5-alpine AS builder

# Accept platform args from buildx
ARG TARGETOS
ARG TARGETARCH

# Configure Go environment for static build
ENV CGO_ENABLED=0 \
    GOOS=$TARGETOS \
    GOARCH=$TARGETARCH

WORKDIR /app

# Cache dependencies first
COPY go.mod go.sum ./
RUN go mod download

# Copy source code
COPY . .

# Build the binary (adjust the main package path if needed)
RUN go build -o main ./cmd/

# --- Stage 2: Runtime ---
# static-debian12 (supported) instead of base-debian11 (end of life). The
# binary is fully static (CGO_ENABLED=0), so glibc isn't needed; CA
# certificates are included. :nonroot runs as UID 65532 instead of root —
# fine, the app only listens on 8080 and writes no files.
FROM gcr.io/distroless/static-debian12:nonroot

# Copy built binary
COPY --from=builder /app/main /app/main

# Working directory and port
WORKDIR /app
EXPOSE 8080
USER nonroot:nonroot

# No curl in distroless: the binary probes its own /health.
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD ["/app/main", "--healthcheck"]

# Run the app
ENTRYPOINT ["/app/main"]
