"""Produce a random CSV record to Kafka and store the same record in S3.

Configuration is read from environment variables so credentials and deployment
settings are not hard-coded in source control. AWS credentials are intentionally
not accepted here; boto3 will resolve them with the default AWS credential
provider chain (environment variables, shared config files, IAM roles, etc.).
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from json import dumps
from typing import Iterable

import boto3
import pandas as pd
from kafka import KafkaProducer


REQUIRED_ENV_VARS = (
    "KAFKA_BOOTSTRAP_SERVERS",
    "KAFKA_TOPIC",
    "INPUT_CSV_PATH",
    "S3_BUCKET_NAME",
)


def get_required_env(name: str) -> str:
    """Return a required environment variable or raise a clear error."""
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def parse_bootstrap_servers(raw_servers: str) -> list[str]:
    """Parse a comma-separated Kafka bootstrap server list."""
    servers = [server.strip() for server in raw_servers.split(",") if server.strip()]
    if not servers:
        raise RuntimeError("KAFKA_BOOTSTRAP_SERVERS must include at least one server")
    return servers


def build_s3_client(region_name: str | None):
    """Create an S3 client using boto3's default AWS credential provider chain."""
    client_kwargs = {"region_name": region_name} if region_name else {}
    return boto3.client("s3", **client_kwargs)


def sample_csv_record(csv_path: str) -> dict:
    """Read a CSV file and return one random row as a dictionary."""
    dataframe = pd.read_csv(csv_path)
    if dataframe.empty:
        raise RuntimeError(f"Input CSV has no rows: {csv_path}")
    return dataframe.sample(1).to_dict(orient="records")[0]


def json_serializer(value: object) -> bytes:
    """Serialize values to UTF-8 JSON bytes for Kafka."""
    return dumps(value, default=str).encode("utf-8")


def produce_record(bootstrap_servers: Iterable[str], topic: str, record: dict) -> None:
    """Send a record to Kafka and wait for the send to complete."""
    producer = KafkaProducer(
        bootstrap_servers=list(bootstrap_servers),
        value_serializer=json_serializer,
    )
    try:
        future = producer.send(topic, value=record)
        future.get(timeout=10)
        producer.flush()
    finally:
        producer.close()


def upload_record_to_s3(bucket_name: str, record: dict, region_name: str | None) -> str:
    """Upload a record to S3 and return the object key."""
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    object_key = f"kafkaproducer1_{timestamp}.json"
    s3_client = build_s3_client(region_name)
    s3_client.put_object(
        Bucket=bucket_name,
        Key=object_key,
        Body=dumps(record, default=str),
        ContentType="application/json",
    )
    return object_key


def main() -> None:
    """Load configuration, produce one record to Kafka, and upload it to S3."""
    for env_var in REQUIRED_ENV_VARS:
        get_required_env(env_var)

    bootstrap_servers = parse_bootstrap_servers(get_required_env("KAFKA_BOOTSTRAP_SERVERS"))
    topic = get_required_env("KAFKA_TOPIC")
    csv_path = get_required_env("INPUT_CSV_PATH")
    bucket_name = get_required_env("S3_BUCKET_NAME")
    region_name = os.getenv("AWS_REGION")

    record = sample_csv_record(csv_path)
    produce_record(bootstrap_servers, topic, record)
    object_key = upload_record_to_s3(bucket_name, record, region_name)

    print(f"Record sent to Kafka topic '{topic}'")
    print(f"Record saved to Amazon S3 bucket '{bucket_name}' with object key '{object_key}'")


if __name__ == "__main__":
    main()
