# syntax=docker/dockerfile:1

FROM golang:1.27-alpine AS builder

WORKDIR /src
COPY go.mod ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/meeatwork-worspace-agent-golang ./cmd/meeatwork-worspace-agent-golang

FROM alpine:3.21

RUN apk add --no-cache \
	bash \
	tar \
	gzip \
	ca-certificates \
	tzdata \
	postgresql-client \
	mariadb-client \
	docker-cli

COPY --from=builder /out/meeatwork-worspace-agent-golang /usr/local/bin/meeatwork-worspace-agent-golang

EXPOSE 9090

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
	CMD wget -qO- http://127.0.0.1:9090/healthz >/dev/null || exit 1

ENTRYPOINT ["/usr/local/bin/meeatwork-worspace-agent-golang"]
CMD ["serve"]
