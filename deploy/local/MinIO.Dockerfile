# Package and verify the upstream MinIO binary using the bundled Dockerfile frontend.
FROM debian:bookworm-slim
ARG TARGETARCH
ARG RELEASE=RELEASE.2025-09-07T16-13-09Z
ADD https://github.com/minio/minio/releases/download/${RELEASE}/minio.linux-${TARGETARCH}.${RELEASE} /usr/local/bin/minio
RUN case "$TARGETARCH" in \
      amd64) digest=7c5bd8512c6e966455b1d198209358b2d191c77a83ab377c4073281065fb855f ;; \
      arm64) digest=5c83cd2cf151717ba0243f73e1c7802ff36e272b67144bdd7f1f7d684fd6f03d ;; \
      *) exit 1 ;; \
    esac && \
    echo "$digest  /usr/local/bin/minio" | sha256sum -c - && \
    chmod 0755 /usr/local/bin/minio && \
    useradd --create-home --uid 10001 minio && install -d -o minio -g minio /data
USER minio
ENTRYPOINT ["minio"]
