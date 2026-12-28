"""Incrementally copy CDEBite event/telemetry parquet partitions to the raw lake.

Source: s3://<SOURCE_BUCKET>/cdebite/<dataset>/year=YYYY/month=MM/day=DD/*.parquet
Target: s3://<RAW_BUCKET>/s3_events/<dataset>/year=YYYY/month=MM/day=DD/<file>

- Incremental: a file is copied only if it is new or its source ETag changed,
  which also picks up late-arriving or re-delivered partitions.
- Idempotent: target keys mirror source keys, so a re-run overwrites in place.
- Adds load metadata: _ingested_at, _batch_id, _source_file, _source_etag.

Usage: RAW_BUCKET=<bucket> uv run python -m ingested_data.s3_events
"""

import argparse
import io
import logging
import os
import re
import uuid
from datetime import UTC, datetime

import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError

from ingested_data.aws_clients import BOTO_CONFIG, pipeline_session, source_session

logger = logging.getLogger(__name__)

SOURCE_BUCKET = os.getenv("SOURCE_BUCKET", "cde-capstone-project")
SOURCE_PREFIX = os.getenv("SOURCE_PREFIX", "cdebite")
RAW_PREFIX = "s3_events"
DATASETS = ("app_events", "driver_gps_pings")
PARTITION_PATTERN = re.compile(r"year=\d{4}/month=\d{1,2}/day=\d{1,2}/")
NOT_FOUND_CODES = {"404", "NoSuchKey", "NotFound"}


def list_source_files(s3, dataset: str):
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(
        Bucket=SOURCE_BUCKET, Prefix=f"{SOURCE_PREFIX}/{dataset}/"
    ):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith(".parquet") and PARTITION_PATTERN.search(key):
                yield obj


def target_key(source_key: str) -> str:
    return f"{RAW_PREFIX}/{source_key.removeprefix(f'{SOURCE_PREFIX}/')}"


def already_loaded(raw_s3, raw_bucket: str, key: str, source_etag: str) -> bool:
    try:
        head = raw_s3.head_object(Bucket=raw_bucket, Key=key)
    except ClientError as error:
        if error.response["Error"]["Code"] in NOT_FOUND_CODES:
            return False
        raise
    return head["Metadata"].get("source-etag") == source_etag


def add_metadata(
    table: pa.Table,
    *,
    source_uri: str,
    source_etag: str,
    batch_id: str,
    ingested_at: datetime,
) -> pa.Table:
    rows = table.num_rows
    return (
        table.append_column(
            "_ingested_at",
            pa.array([ingested_at] * rows, pa.timestamp("us", tz="UTC")),
        )
        .append_column("_batch_id", pa.array([batch_id] * rows, pa.string()))
        .append_column("_source_file", pa.array([source_uri] * rows, pa.string()))
        .append_column("_source_etag", pa.array([source_etag] * rows, pa.string()))
    )


def copy_file(
    src_s3, raw_s3, raw_bucket: str, obj: dict, *, batch_id: str, ingested_at: datetime
) -> int:
    source_key = obj["Key"]
    source_etag = obj["ETag"].strip('"')
    body = src_s3.get_object(Bucket=SOURCE_BUCKET, Key=source_key)["Body"].read()
    table = add_metadata(
        pq.read_table(io.BytesIO(body)),
        source_uri=f"s3://{SOURCE_BUCKET}/{source_key}",
        source_etag=source_etag,
        batch_id=batch_id,
        ingested_at=ingested_at,
    )
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    raw_s3.put_object(
        Bucket=raw_bucket,
        Key=target_key(source_key),
        Body=buffer.getvalue(),
        Metadata={"source-etag": source_etag, "batch-id": batch_id},
    )
    return table.num_rows


def run(datasets=DATASETS, raw_bucket: str | None = None) -> dict:
    raw_bucket = raw_bucket or os.environ["RAW_BUCKET"]
    src_s3 = source_session().client("s3", config=BOTO_CONFIG)
    raw_s3 = pipeline_session().client("s3", config=BOTO_CONFIG)
    batch_id = uuid.uuid4().hex
    ingested_at = datetime.now(UTC)
    summary = {}

    for dataset in datasets:
        copied = skipped = rows = 0
        for obj in list_source_files(src_s3, dataset):
            source_etag = obj["ETag"].strip('"')
            key = target_key(obj["Key"])
            if already_loaded(raw_s3, raw_bucket, key, source_etag):
                skipped += 1
                continue
            rows += copy_file(
                src_s3,
                raw_s3,
                raw_bucket,
                obj,
                batch_id=batch_id,
                ingested_at=ingested_at,
            )
            copied += 1
            logger.info("Copied %s -> s3://%s/%s", obj["Key"], raw_bucket, key)
        summary[dataset] = {
            "files_copied": copied,
            "files_skipped": skipped,
            "rows_copied": rows,
        }
        logger.info("%s: %s", dataset, summary[dataset])

    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--datasets", nargs="+", choices=DATASETS, default=DATASETS)
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )
    print(run(datasets=args.datasets))


if __name__ == "__main__":
    main()
