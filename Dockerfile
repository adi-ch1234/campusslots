# --- Stage 1: Build ---
FROM golang:1.27-alpine AS builder

WORKDIR /src

# Download dependencies first so Docker caches this layer when only Go source changes
COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG SERVICE=api
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags="-s -w" -o /out/service ./cmd/${SERVICE}

# --- Stage 2: Minimal Non-Root Runtime ---
FROM alpine:3.21

RUN apk add --no-cache ca-certificates tzdata wget \
    && addgroup -S appgroup \
    && adduser -S appuser -G appgroup

WORKDIR /app
COPY --from=builder /out/service /app/service

USER appuser

ENTRYPOINT ["/app/service"]