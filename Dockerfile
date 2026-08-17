# syntax=docker/dockerfile:1
#
# Multi-stage Dockerfile for batchctl. The builder stage compiles with the
# official Go 1.26 image (pinned, never "latest") and cross-compiles for the
# requested target platform so that a single build host can produce both amd64
# and arm64 images via buildx. The final runtime image contains only the static
# binary and a working directory for mounted config and data.

# ---------- builder ----------
FROM --platform=$BUILDPLATFORM golang:1.26 AS builder
ARG TARGETOS=linux
ARG TARGETARCH=amd64
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .
RUN go test -timeout=120s ./...
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/batchctl ./cmd/batchctl

# ---------- runtime ----------
FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata
WORKDIR /work
COPY --from=builder /out/batchctl /usr/local/bin/batchctl
ENTRYPOINT ["/usr/local/bin/batchctl"]
CMD ["help"]
