# Build the coordinator with the Git client needed by its read-only watcher.
FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends git ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY pyproject.toml ./
COPY coordinator ./coordinator
COPY migrations ./migrations
RUN pip install --no-cache-dir ".[spark]" && useradd --create-home --uid 10001 coordinator
USER 10001
EXPOSE 8080
ENTRYPOINT ["catalog-coordinator", "serve"]
