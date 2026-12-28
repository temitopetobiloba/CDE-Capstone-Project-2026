"""Incrementally extract CDEBite Supabase tables to the raw lake as Parquet.

Usage: RAW_BUCKET=<bucket> uv run python -m ingested_data.supabase [--tables ...] [--until ISO]
"""

import argparse
import io
import json
import logging
import os
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError
from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import URL

from ingested_data.aws_clients import BOTO_CONFIG, pipeline_session, source_session

logger = logging.getLogger(__name__)

SUPABASE_SSM_PARAMETER = os.getenv(
    "SUPABASE_SSM_PARAMETER", "/production/supabase/database/credentials"
)
SUPABASE_PORT = int(os.getenv("SUPABASE_PORT", "5432"))
SOURCE_SCHEMA = os.getenv("SUPABASE_SCHEMA", "cde_capstone_project")
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
LOOKBACK = timedelta(minutes=int(os.getenv("SUPABASE_LOOKBACK_MINUTES", "60")))
NOT_FOUND_CODES = {"404", "NoSuchKey", "NotFound"}


@dataclass(frozen=True)
class TableSpec:
    name: str
    primary_key: str
    watermark_column: str


TABLES = {
    spec.name: spec
    for spec in (
        TableSpec("users", "user_id", "updated_at"),
        TableSpec("restaurants", "restaurant_id", "updated_at"),
        TableSpec("couriers", "courier_id", "created_at"),
        TableSpec("orders", "order_id", "updated_at"),
        TableSpec("order_items", "order_item_id", "created_at"),
        TableSpec("payments", "payment_id", "updated_at"),
    )
}


def get_engine():
    ssm = source_session().client("ssm", config=BOTO_CONFIG)
    response = ssm.get_parameter(Name=SUPABASE_SSM_PARAMETER, WithDecryption=True)
    creds = json.loads(response["Parameter"]["Value"])
    url = URL.create(
        drivername="postgresql+psycopg2",
        username=creds["username"],
        password=creds["password"],
        host=creds["host"],
        port=SUPABASE_PORT,
        database=creds["database_name"],
    )
    engine = create_engine(
        url,
        pool_pre_ping=True,
        connect_args={"sslmode": "require", "connect_timeout": 30},
    )

    @event.listens_for(engine, "connect")
    def _make_read_only(dbapi_connection, _connection_record):
        # Every transaction on this connection is READ ONLY: the source
        # database rejects any INSERT/UPDATE/DELETE from this pipeline.
        dbapi_connection.set_session(readonly=True)

    return engine


def read_window(
    conn, spec: TableSpec, window_start: datetime, window_end: datetime
) -> pd.DataFrame:
    """Rows whose watermark column is in (window_start, window_end]."""
    # Table and column names come from the fixed TABLES config above (never
    # from user input); the time window is passed as bind parameters.
    query = text(
        f'SELECT * FROM "{SOURCE_SCHEMA}"."{spec.name}" '
        f'WHERE "{spec.watermark_column}" > :window_start '
        f'AND "{spec.watermark_column}" <= :window_end '
        f'ORDER BY "{spec.watermark_column}", "{spec.primary_key}"'
    )
    return pd.read_sql(
        query,
        conn,
        params={"window_start": window_start, "window_end": window_end},
        coerce_float=False,  # keep NUMERIC money columns as exact Decimals
    )


def to_arrow(df: pd.DataFrame) -> pa.Table:
    """Convert to Arrow, turning UUID objects into strings Parquet can store."""
    for column in df.columns:
        if df[column].map(lambda value: isinstance(value, uuid.UUID)).any():
            df[column] = df[column].map(
                lambda value: None if value is None else str(value)
            )
    return pa.Table.from_pandas(df, preserve_index=False)


def add_metadata(table: pa.Table, metadata: dict) -> pa.Table:
    rows = table.num_rows
    for name, (value, arrow_type) in metadata.items():
        table = table.append_column(name, pa.array([value] * rows, arrow_type))
    return table


def write_parquet(
    raw_s3,
    bucket: str,
    spec: TableSpec,
    df: pd.DataFrame,
    *,
    window_start: datetime,
    window_end: datetime,
    batch_id: str,
    ingested_at: datetime,
) -> str:
    """Write one extraction window to the raw lake; returns the S3 key."""
    timestamp = pa.timestamp("us", tz="UTC")
    table = add_metadata(
        to_arrow(df),
        {
            "_ingested_at": (ingested_at, timestamp),
            "_batch_id": (batch_id, pa.string()),
            "_source_system": ("supabase", pa.string()),
            "_source_table": (f"{SOURCE_SCHEMA}.{spec.name}", pa.string()),
            "_window_start": (window_start, timestamp),
            "_window_end": (window_end, timestamp),
        },
    )
    # The key is derived from the window, so re-running a window overwrites it.
    key = (
        f"supabase/{spec.name}/extract_date={window_end:%Y-%m-%d}/"
        f"{spec.name}__{window_start:%Y%m%dT%H%M%S}__{window_end:%Y%m%dT%H%M%S}"
        ".parquet"
    )
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    raw_s3.put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())
    return key


def state_key(table: str) -> str:
    return f"_state/supabase/{table}.json"


def read_watermark(raw_s3, bucket: str, table: str) -> datetime | None:
    """Last successfully loaded timestamp, or None if never loaded."""
    try:
        body = raw_s3.get_object(Bucket=bucket, Key=state_key(table))["Body"].read()
    except ClientError as error:
        if error.response["Error"]["Code"] in NOT_FOUND_CODES:
            return None
        raise
    return datetime.fromisoformat(json.loads(body)["watermark"])


def write_watermark(
    raw_s3, bucket: str, table: str, watermark: datetime, batch_id: str
) -> None:
    state = {
        "table": table,
        "watermark": watermark.isoformat(),
        "batch_id": batch_id,
        "updated_at": datetime.now(UTC).isoformat(),
    }
    raw_s3.put_object(
        Bucket=bucket,
        Key=state_key(table),
        Body=json.dumps(state).encode(),
        ContentType="application/json",
    )


def extract_table(
    conn,
    raw_s3,
    bucket: str,
    spec: TableSpec,
    *,
    until: datetime,
    batch_id: str,
    ingested_at: datetime,
) -> dict:
    last_watermark = read_watermark(raw_s3, bucket, spec.name)
    window_start = last_watermark - LOOKBACK if last_watermark else EPOCH
    df = read_window(conn, spec, window_start, until)

    key = None
    if not df.empty:
        key = write_parquet(
            raw_s3,
            bucket,
            spec,
            df,
            window_start=window_start,
            window_end=until,
            batch_id=batch_id,
            ingested_at=ingested_at,
        )

    # Advance the watermark only after the data is safely written.
    write_watermark(raw_s3, bucket, spec.name, until, batch_id)
    return {"rows": len(df), "key": key, "window_start": window_start.isoformat()}


def run(
    tables=tuple(TABLES),
    raw_bucket: str | None = None,
    until: datetime | None = None,
) -> dict:
    """Extract the given tables up to `until` (default: now). Called by Airflow."""
    raw_bucket = raw_bucket or os.environ["RAW_BUCKET"]
    until = until or datetime.now(UTC)
    raw_s3 = pipeline_session().client("s3", config=BOTO_CONFIG)
    batch_id = uuid.uuid4().hex
    ingested_at = datetime.now(UTC)
    engine = get_engine()
    summary = {}
    try:
        with engine.connect() as conn:
            for name in tables:
                summary[name] = extract_table(
                    conn,
                    raw_s3,
                    raw_bucket,
                    TABLES[name],
                    until=until,
                    batch_id=batch_id,
                    ingested_at=ingested_at,
                )
                logger.info("%s: %s", name, summary[name])
    finally:
        engine.dispose()
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--tables", nargs="+", choices=TABLES, default=list(TABLES))
    parser.add_argument(
        "--until",
        type=datetime.fromisoformat,
        help="Upper bound of the extraction window (ISO 8601, UTC). Default: now.",
    )
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )
    print(json.dumps(run(tables=args.tables, until=args.until), indent=2))


if __name__ == "__main__":
    main()
