# MinIO archived its GitHub repositories and stopped publishing community
# container images in 2025, so `minio/minio` can no longer be pulled from
# Docker Hub. We build the last community releases from source instead, which
# keeps the setup free, pinned and working on both arm64 and amd64.
ARG GO_IMAGE=golang:1.24.13-bookworm
ARG RUNTIME_IMAGE=alpine:3.22.8

FROM ${GO_IMAGE} AS build
ARG MINIO_RELEASE=RELEASE.2025-10-15T17-29-55Z
ARG MC_RELEASE=RELEASE.2025-08-13T08-35-41Z
ENV CGO_ENABLED=0
WORKDIR /src
RUN git clone --depth 1 --branch "${MINIO_RELEASE}" https://github.com/minio/minio.git minio \
    && cd minio && go build -trimpath -ldflags "-s -w" -o /out/minio . \
    && cd /src && git clone --depth 1 --branch "${MC_RELEASE}" https://github.com/minio/mc.git mc \
    && cd mc && go build -trimpath -ldflags "-s -w" -o /out/mc . \
    && rm -rf /src /root/go/pkg /root/.cache

FROM ${RUNTIME_IMAGE}
# ca-certificates for TLS, curl for the container health check.
RUN apk add --no-cache ca-certificates curl \
    && addgroup -S minio && adduser -S -G minio minio \
    && mkdir -p /data && chown minio:minio /data
COPY --from=build /out/minio /out/mc /usr/local/bin/
USER minio
EXPOSE 9000 9001
ENTRYPOINT ["minio"]
CMD ["server", "/data", "--console-address", ":9001"]
