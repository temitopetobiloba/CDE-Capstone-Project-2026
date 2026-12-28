"""Snapshot the CDEBite Google Sheets into the raw lake as Parquet."""

import argparse
import hashlib
import io
import json
import logging
import os
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError
from google.oauth2 import service_account
from googleapiclient.discovery import build

from ingested_data.aws_clients import BOTO_CONFIG, get_secret, pipeline_session

SCOPES = ["https://www.googleapis.com/auth/spreadsheets.readonly"]
NOT_FOUND_CODES = {"404", "NoSuchKey", "NotFound"}

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class SheetSpec:
    name: str  # our clean name, used in S3 keys and later in dbt
    spreadsheet_id: str
    tab: str = "Sheet1"


SHEETS = {
    spec.name: spec
    for spec in (
        SheetSpec(
            "courier_shifts_incentives", "1e2XiRVJRNc3TL6L2T6Nq8SdoJVf-j5mRwXTWDHYSIsA"
        ),
        SheetSpec(
            "marketing_campaigns_promos", "18No0kWrF8gstD1WGcb0zwTT4-CR0x8tOb6kmo3y6iL0"
        ),
        SheetSpec(
            "restaurant_commission_contracts",
            "1LopQl0XBTDrZCekXMG0141d39EEfM0m62DJ4E4hWCMI",
        ),
        SheetSpec(
            "support_refunds_disputes", "1fPVsjl3U6shaO9uOIy5Bw5h8DqiHyYd9FCV09ZLQCZQ"
        ),
    )
}


def sheets_service():
    """Sheets API client signed in as the service account (key read from SSM)."""
    info = get_secret("google/service_account")
    credentials = service_account.Credentials.from_service_account_info(
        info, scopes=SCOPES
    )
    return build("sheets", "v4", credentials=credentials, cache_discovery=False)


def read_sheet(service, spec: SheetSpec) -> pd.DataFrame:
    """Read one tab as text, exactly as shown in the sheet. Empty cells become null."""
    response = (
        service.spreadsheets()
        .values()
        .get(
            spreadsheetId=spec.spreadsheet_id,
            range=f"'{spec.tab}'",
            valueRenderOption="FORMATTED_VALUE",
            majorDimension="ROWS",
        )
        .execute()
    )
    values = response.get("values", [])
    if not values:
        raise ValueError(f"{spec.name}: sheet is empty, expected a header row")

    header = [column.strip() for column in values[0]]
    rows = values[1:]
    if "" in header or len(set(header)) != len(header):
        raise ValueError(f"{spec.name}: blank or duplicate column names: {header}")

    width = len(header)
    if any(len(row) > width for row in rows):
        raise ValueError(f"{spec.name}: some rows have more cells than the header")

    # The API leaves out empty cells at the END of a row, so pad rows back to full width.
    padded = [row + [""] * (width - len(row)) for row in rows]
    df = pd.DataFrame(padded, columns=header, dtype="string")
    return df.replace("", pd.NA)


def fingerprint(df: pd.DataFrame) -> str:
    """SHA-256 of header + cell values. Changes only when the sheet content changes."""
    payload = {
        "columns": list(df.columns),
        "rows": df.astype(object).where(df.notna(), None).values.tolist(),
    }
    canonical = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode()).hexdigest()


def state_key(name: str) -> str:
    return f"_state/google_sheets/{name}.json"


def read_state(raw_s3, bucket: str, name: str) -> dict | None:
    try:
        body = raw_s3.get_object(Bucket=bucket, Key=state_key(name))["Body"].read()
    except ClientError as error:
        if error.response["Error"]["Code"] in NOT_FOUND_CODES:
            return None
        raise
    return json.loads(body)


def write_state(raw_s3, bucket: str, name: str, state: dict) -> None:
    raw_s3.put_object(
        Bucket=bucket,
        Key=state_key(name),
        Body=json.dumps(state).encode(),
        ContentType="application/json",
    )


def write_parquet(
    raw_s3,
    bucket: str,
    spec: SheetSpec,
    df: pd.DataFrame,
    *,
    content_sha256: str,
    batch_id: str,
    ingested_at: datetime,
) -> str:
    table = pa.Table.from_pandas(df, preserve_index=False)
    extra = {
        "_ingested_at": (ingested_at, pa.timestamp("us", tz="UTC")),
        "_batch_id": (batch_id, pa.string()),
        "_source_system": ("google_sheets", pa.string()),
        "_source_sheet": (spec.name, pa.string()),
        "_spreadsheet_id": (spec.spreadsheet_id, pa.string()),
        "_content_sha256": (content_sha256, pa.string()),
    }
    for column, (value, arrow_type) in extra.items():
        table = table.append_column(
            column, pa.array([value] * table.num_rows, type=arrow_type)
        )

    prefix = f"google_sheets/{spec.name}/snapshot_date={ingested_at:%Y-%m-%d}"
    key = f"{prefix}/{spec.name}__{ingested_at:%Y%m%dT%H%M%S}.parquet"
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    raw_s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=buffer.getvalue(),
        Metadata={"content-sha256": content_sha256, "batch-id": batch_id},
    )
    return key


def snapshot_sheet(
    service,
    raw_s3,
    bucket: str,
    spec: SheetSpec,
    *,
    batch_id: str,
    ingested_at: datetime,
) -> dict:
    df = read_sheet(service, spec)
    content_sha256 = fingerprint(df)
    previous = read_state(raw_s3, bucket, spec.name)
    if previous and previous["content_sha256"] == content_sha256:
        return {"rows": len(df), "key": None, "status": "unchanged"}

    key = write_parquet(
        raw_s3,
        bucket,
        spec,
        df,
        content_sha256=content_sha256,
        batch_id=batch_id,
        ingested_at=ingested_at,
    )
    # Save the new fingerprint only after the snapshot is safely written.
    write_state(
        raw_s3,
        bucket,
        spec.name,
        {
            "sheet": spec.name,
            "content_sha256": content_sha256,
            "key": key,
            "rows": len(df),
            "batch_id": batch_id,
            "updated_at": ingested_at.isoformat(),
        },
    )
    return {"rows": len(df), "key": key, "status": "written"}


def run(sheets=tuple(SHEETS), raw_bucket: str | None = None) -> dict:
    """Snapshot the given sheets to the raw lake. Called by Airflow."""
    raw_bucket = raw_bucket or os.environ["RAW_BUCKET"]
    service = sheets_service()
    raw_s3 = pipeline_session().client("s3", config=BOTO_CONFIG)
    batch_id = uuid.uuid4().hex
    ingested_at = datetime.now(UTC)
    summary = {}
    for name in sheets:
        summary[name] = snapshot_sheet(
            service,
            raw_s3,
            raw_bucket,
            SHEETS[name],
            batch_id=batch_id,
            ingested_at=ingested_at,
        )
        logger.info("%s: %s", name, summary[name])
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--sheets", nargs="+", choices=SHEETS, default=list(SHEETS))
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )
    print(json.dumps(run(sheets=args.sheets), indent=2))


if __name__ == "__main__":
    main()
