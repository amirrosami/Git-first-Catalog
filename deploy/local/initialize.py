"""Prepare the local MinIO bucket before the coordinator starts."""

import time
from pathlib import Path
from urllib.parse import urlparse

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, EndpointConnectionError

from coordinator.config import CoordinatorConfig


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
                buckets = client.list_buckets()["Buckets"]
                if not any(existing["Name"] == bucket for existing in buckets):
                    client.create_bucket(Bucket=bucket)
                return
            except EndpointConnectionError:
                if attempt == 59:
                    raise
            except ClientError as error:
                if error.response["ResponseMetadata"]["HTTPStatusCode"] < 500 or attempt == 59:
                    raise
            time.sleep(1)


if __name__ == "__main__":
    stack = LocalStack(CoordinatorConfig.load(Path(__file__).with_name("config.json")))
    stack.ensure_bucket()
