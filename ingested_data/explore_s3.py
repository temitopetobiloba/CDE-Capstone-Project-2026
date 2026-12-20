"""Read-only exploration of the CDEBite S3 event and telemetry parquet files.

Streams one daily partition into memory; nothing is written to disk.
Usage: uv run python ingested_data/explore_s3.py <dataset> [YYYY-MM-DD]
"""

import io
import os
import sys

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

AWS_PROFILE = os.getenv("SOURCE_AWS_PROFILE", "cdebite")
AWS_REGION = os.getenv("AWS_REGION", "eu-central-1")
SOURCE_BUCKET = "cde-capstone-project"
SOURCE_PREFIX = "cdebite"
PRIMARY_KEYS = {"app_events": "event_id", "driver_gps_pings": "ping_id"}


def read_partition(s3, dataset: str, day: str) -> pa.Table:
    year, month, dom = day.split("-")
    prefix = f"{SOURCE_PREFIX}/{dataset}/year={year}/month={month}/day={dom}/"
    tables = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=SOURCE_BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                print(f"Reading s3://{SOURCE_BUCKET}/{obj['Key']}")
                body = s3.get_object(Bucket=SOURCE_BUCKET, Key=obj["Key"])["Body"]
                tables.append(pq.read_table(io.BytesIO(body.read())))
    if not tables:
        sys.exit(f"No parquet files found under s3://{SOURCE_BUCKET}/{prefix}")
    return pa.concat_tables(tables, promote_options="default")


def main() -> None:
    if len(sys.argv) < 2 or sys.argv[1] not in PRIMARY_KEYS:
        sys.exit(f"Usage: explore_s3.py <{'|'.join(PRIMARY_KEYS)}> [YYYY-MM-DD]")
    dataset = sys.argv[1]
    day = sys.argv[2] if len(sys.argv) > 2 else "2026-10-01"

    session = boto3.Session(profile_name=AWS_PROFILE, region_name=AWS_REGION)
    table = read_partition(session.client("s3"), dataset, day)
    df = table.to_pandas()
    key = PRIMARY_KEYS[dataset]

    print(f"\n=== {dataset} for {day}: {table.num_rows:,} rows ===")
    print("\nSchema:")
    print(table.schema)
    print("\nNull counts:")
    print(df.isna().sum().to_string())
    print(f"\nDuplicate {key} values: {df[key].duplicated().sum():,}")
    print("\nSample rows:")
    print(df.head(5).to_string(index=False))


if __name__ == "__main__":
    main()
