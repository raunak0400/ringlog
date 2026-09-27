# Ringlog container images. Two targets:
#   docker build -t ringlog:dev .                      the broker (the default, last stage)
#   docker build -t rl-smoke:dev --target smoke .        the franz-go test client of the CI jobs
#
# The broker is one static binary on a distroless base: no shell, no package
# manager, running as the unprivileged user 65532. Health checks therefore use the
# binary itself (ringlog probe).

FROM golang:1.27.4-bookworm AS build
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
COPY kmsg ./kmsg
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/ringlog ./cmd/ringlog \
 && mkdir -p /out/data && chown 65532:65532 /out/data

FROM golang:1.27.4-bookworm AS smoke-build
WORKDIR /src/matrix
COPY matrix/go.mod matrix/go.sum ./
RUN go mod download
COPY matrix/smoke ./smoke
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/rl-smoke ./smoke

FROM gcr.io/distroless/static-debian13:nonroot AS smoke
COPY --from=smoke-build /out/rl-smoke /rl-smoke
ENTRYPOINT ["/rl-smoke"]

FROM gcr.io/distroless/static-debian13:nonroot AS broker
COPY --from=build /out/ringlog /ringlog
COPY --from=build --chown=65532:65532 /out/data /var/lib/ringlog
# Every option is also an environment variable (ringlog start --help). These
# defaults make `docker run -p 9092:9092 -p 9644:9644 ringlog:dev` a working
# single-node broker for clients on the host. A cluster member sets
# RINGLOG_ADVERTISE to "" and lets its entry in RINGLOG_CLUSTER say it.
ENV RINGLOG_LISTEN=0.0.0.0:9092 \
    RINGLOG_ADVERTISE=localhost:9092 \
    RINGLOG_ADMIN=0.0.0.0:9644 \
    RINGLOG_DATA=/var/lib/ringlog \
    RINGLOG_LOG_FORMAT=json
VOLUME /var/lib/ringlog
EXPOSE 9092 9192 9644
USER 65532:65532
HEALTHCHECK --interval=5s --timeout=3s --start-period=30s --retries=3 CMD ["/ringlog", "probe", "http://127.0.0.1:9644/readyz"]
ENTRYPOINT ["/ringlog"]
CMD ["start"]
