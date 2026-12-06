# syntax=docker/dockerfile:1
FROM golang:1.26-alpine@sha256:ecb67f987aa1a57794c91d19ade7ae0209f2f0f5496aaef9e6ae85ddf92d02ab AS builder
WORKDIR /workspace

COPY go.work go.work.sum ./
COPY gen ./gen
COPY tokenbucket ./tokenbucket
COPY gossip ./gossip
COPY sidecar ./sidecar
COPY gateway ./gateway
COPY testserver ./testserver

RUN mkdir -p /out && \
    cd /workspace/gateway && CGO_ENABLED=0 go build -o /out/tollgate-gateway ./cmd/gateway && \
    cd /workspace/sidecar && CGO_ENABLED=0 go build -o /out/tollgate-sidecar ./cmd/sidecar && \
    cd /workspace/testserver && CGO_ENABLED=0 go build -o /out/sentinel-upstream .

FROM alpine:3.20@sha256:d9e853e87e55526f6b2917df91a2115c36dd7c696a35be12163d44e6e2a4b6bc AS gateway
RUN addgroup -g 10001 -S sentinel && adduser -u 10001 -S sentinel -G sentinel
WORKDIR /app
COPY --from=builder /out/tollgate-gateway /usr/local/bin/tollgate-gateway
RUN mkdir -p /app/data/spool && chown -R 10001:10001 /app
USER 10001:10001
EXPOSE 8081 7946 7946/udp 9092 9100
HEALTHCHECK --interval=5s --timeout=3s --start-period=8s --retries=8 \
  CMD ["/usr/local/bin/tollgate-gateway", "-healthcheck"]
ENTRYPOINT ["/usr/local/bin/tollgate-gateway"]

FROM alpine:3.20@sha256:d9e853e87e55526f6b2917df91a2115c36dd7c696a35be12163d44e6e2a4b6bc AS sidecar
RUN addgroup -g 10001 -S sentinel && adduser -u 10001 -S sentinel -G sentinel
WORKDIR /app
COPY --from=builder /out/tollgate-sidecar /usr/local/bin/tollgate-sidecar
RUN mkdir -p /app/data/spool && chown -R 10001:10001 /app
USER 10001:10001
EXPOSE 8082
HEALTHCHECK --interval=5s --timeout=3s --start-period=8s --retries=8 \
  CMD ["/usr/local/bin/tollgate-sidecar", "-healthcheck"]
ENTRYPOINT ["/usr/local/bin/tollgate-sidecar"]

FROM alpine:3.20@sha256:d9e853e87e55526f6b2917df91a2115c36dd7c696a35be12163d44e6e2a4b6bc AS testserver
RUN addgroup -g 10001 -S sentinel && adduser -u 10001 -S sentinel -G sentinel
WORKDIR /app
COPY --from=builder /out/sentinel-upstream /usr/local/bin/sentinel-upstream
USER 10001:10001
EXPOSE 8085
HEALTHCHECK --interval=5s --timeout=3s --start-period=3s --retries=5 \
  CMD wget -qO- http://127.0.0.1:8085/healthz || exit 1
ENTRYPOINT ["/usr/local/bin/sentinel-upstream"]
