# syntax=docker/dockerfile:1.7
# Package the published MinIO binary for the local machine's architecture.
FROM scratch AS binary-amd64
ADD --checksum=sha256:7c5bd8512c6e966455b1d198209358b2d191c77a83ab377c4073281065fb855f https://github.com/minio/minio/releases/download/RELEASE.2025-09-07T16-13-09Z/minio.linux-amd64.RELEASE.2025-09-07T16-13-09Z /minio

FROM scratch AS binary-arm64
ADD --checksum=sha256:5c83cd2cf151717ba0243f73e1c7802ff36e272b67144bdd7f1f7d684fd6f03d https://github.com/minio/minio/releases/download/RELEASE.2025-09-07T16-13-09Z/minio.linux-arm64.RELEASE.2025-09-07T16-13-09Z /minio

FROM binary-${TARGETARCH} AS binary
FROM debian:bookworm-slim
COPY --from=binary --chmod=0755 /minio /usr/local/bin/minio
RUN useradd --create-home --uid 10001 minio && install -d -o minio -g minio /data
USER minio
ENTRYPOINT ["minio"]
