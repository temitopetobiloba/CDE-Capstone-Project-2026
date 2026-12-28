"""Read-only exploration of the CDEBite Supabase source database.

Credentials are fetched from AWS SSM at runtime and never written to disk.
Usage: uv run python ingested_data/explore_supabase.py [table_name]
"""

import json
import os
import sys

import boto3
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

SSM_PARAMETER = "/production/supabase/database/credentials"
AWS_PROFILE = os.getenv("SOURCE_AWS_PROFILE", "cdebite")
AWS_REGION = os.getenv("AWS_REGION", "eu-central-1")
DB_PORT = int(os.getenv("SUPABASE_PORT", "5432"))
SYSTEM_SCHEMAS = [
    "pg_catalog",
    "information_schema",
    "auth",
    "storage",
    "realtime",
    "extensions",
    "graphql",
    "graphql_public",
    "pgsodium",
    "vault",
    "net",
    "cron",
    "pgbouncer",
    "supabase_functions",
    "supabase_migrations",
]

LIST_TABLES_SQL = text(
    "SELECT table_schema, table_name FROM information_schema.tables "
    "WHERE table_type = 'BASE TABLE' "
    "AND NOT (table_schema = ANY(:system_schemas)) "
    "ORDER BY table_schema, table_name"
)
LIST_COLUMNS_SQL = text(
    "SELECT column_name, data_type, is_nullable "
    "FROM information_schema.columns "
    "WHERE table_schema = :schema AND table_name = :table "
    "ORDER BY ordinal_position"
)


def get_credentials() -> dict:
    session = boto3.Session(profile_name=AWS_PROFILE, region_name=AWS_REGION)
    response = session.client("ssm").get_parameter(
        Name=SSM_PARAMETER, WithDecryption=True
    )
    return json.loads(response["Parameter"]["Value"])


def get_engine():
    creds = get_credentials()
    url = URL.create(
        drivername="postgresql+psycopg2",
        username=creds["username"],
        password=creds["password"],
        host=creds["host"],
        port=DB_PORT,
        database=creds["database_name"],
    )
    return create_engine(
        url,
        connect_args={
            "sslmode": "require",
            "options": "-c default_transaction_read_only=on",
        },
    )


def main() -> None:
    pd.set_option("display.max_columns", None)
    pd.set_option("display.width", 250)
    wanted = sys.argv[1].lower() if len(sys.argv) > 1 else None

    engine = get_engine()
    with engine.connect() as conn:
        tables = pd.read_sql(
            LIST_TABLES_SQL, conn, params={"system_schemas": SYSTEM_SCHEMAS}
        )
        print(f"Found {len(tables)} tables:\n{tables.to_string(index=False)}")

        for schema, table in tables.itertuples(index=False):
            if wanted and table.lower() != wanted:
                continue
            full_name = f'"{schema}"."{table}"'
            row_count = conn.execute(
                text(f"SELECT count(*) FROM {full_name}")
            ).scalar_one()
            columns = pd.read_sql(
                LIST_COLUMNS_SQL, conn, params={"schema": schema, "table": table}
            )
            sample = pd.read_sql(text(f"SELECT * FROM {full_name} LIMIT 5"), conn)
            print(f"\n=== {schema}.{table}  ({row_count:,} rows) ===")
            print(columns.to_string(index=False))
            print("\nSample rows:")
            print(sample.to_string(index=False))
    engine.dispose()


if __name__ == "__main__":
    main()
