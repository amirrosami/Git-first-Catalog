"""Prepare the local MinIO bucket before the coordinator starts."""

import time
from pathlib import Path
from urllib.parse import urlparse

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, EndpointConnectionError

from coordinator.activity import ActivityLog, configure_logging
from coordinator.config import CoordinatorConfig

log = ActivityLog("coordinator.local_init")


class LocalStack:
    def __init__(self, config: CoordinatorConfig):
        self.config = config

    def ensure_bucket(self):
        bucket = urlparse(self.config.table_root).netloc
        client = boto3.client(
            "s3",
            endpoint_url=self.config.s3.endpoint_url,
            region_name=self.config.s3.region,
            config=Config(connect_timeout=2, read_timeout=3, retries={"total_max_attempts": 1}),
        )
        for attempt in range(60):
            try:
                log.info("bucket.checking", bucket=bucket, attempt=attempt + 1)
                buckets = client.list_buckets()["Buckets"]
                if not any(existing["Name"] == bucket for existing in buckets):
                    client.create_bucket(Bucket=bucket)
                    log.info("bucket.created", bucket=bucket)
                else:
                    log.info("bucket.exists", bucket=bucket)
                return
            except EndpointConnectionError:
                log.warning("bucket.unreachable", attempt=attempt + 1)
                if attempt == 59:
                    raise
            except ClientError as error:
                log.warning(
                    "bucket.request_failed",
                    attempt=attempt + 1,
                    status=error.response["ResponseMetadata"]["HTTPStatusCode"],
                )
                if error.response["ResponseMetadata"]["HTTPStatusCode"] < 500 or attempt == 59:
                    raise
            time.sleep(1)


if __name__ == "__main__":
    config = CoordinatorConfig.load(Path(__file__).with_name("config.json"))
    configure_logging(config.log_level)
    LocalStack(config).ensure_bucket()
