"""
Neosoft MySQL -> BigQuery: room_outlets

Reads the `room_outlets` table from every Neosoft brand database and loads
them into one table: euromedica-495509.neosoft.room_outlets

- Creates the BigQuery table on the first run (the table does not exist
  yet); its schema is taken from the extracted data.
- Full refresh: every run reloads the whole table with one WRITE_TRUNCATE
  job, which is atomic: if it fails the previous table stays as it was.
- Columns added: source_database, etl_loaded_at. No brand column.
- Unique key: (source_database + the MySQL primary key of room_outlets),
  read from information_schema, because IDs repeat across databases.
- Neosoft DATETIME values have no time zone. They are read as Jakarta
  time and stored as UTC TIMESTAMP (BigQuery shows them in UTC; use
  DATETIME(col, 'Asia/Jakarta') to see local time).
- If a database has a column the others don't, it is kept and left NULL
  for the other databases.

Usage:
    python neosoft_room_outlets_etl.py               # load all databases
    python neosoft_room_outlets_etl.py --dry-run     # extract and check only
    python neosoft_room_outlets_etl.py --databases neosoft_esc
"""

import argparse
import json
import os
import re
import sys
import time
from datetime import date, datetime
from datetime import time as dt_time
from datetime import timedelta, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

import pandas as pd
from google.api_core.exceptions import NotFound
from google.cloud import bigquery
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

NEOSOFT_HOST = os.getenv("NEOSOFT_MYSQL_HOST", "")
NEOSOFT_PORT = int(os.getenv("NEOSOFT_MYSQL_PORT", "3306"))
NEOSOFT_USER = os.getenv("NEOSOFT_MYSQL_USER", "")
NEOSOFT_PASSWORD = os.getenv("NEOSOFT_MYSQL_PASSWORD", "")

PROJECT = "euromedica-495509"
DATASET = "neosoft"
DATASET_ID = f"{PROJECT}.{DATASET}"
DATASET_LOCATION = "asia-southeast1"  # location of the existing dataset
TABLE_EXPIRATION = "2099-01-01 00:00:00+00"

JAKARTA_TZ = ZoneInfo("Asia/Jakarta")
UTC_TZ = timezone.utc

SOURCE_DATABASES = [
    "neosoft_esc",
    "neosoft_skin_plus",
    "neosoft_eurohairlab",
    "neosoft_euroskinlab",
]

SOURCE_TABLE = "room_outlets"
TARGET_TABLE = f"{DATASET_ID}.room_outlets"

DB_COL = "source_database"
LOADED_AT_COL = "etl_loaded_at"
PROTECTED = {DB_COL, LOADED_AT_COL}

MYSQL_MAX_RETRIES = 3


# ============================================================
# 1. HELPERS
# ============================================================

def log(message):

    print(f"[{datetime.now(JAKARTA_TZ):%Y-%m-%d %H:%M:%S}] {message}",
          flush=True)


def validate_environment():

    missing = [
        name for name, value in {
            "NEOSOFT_MYSQL_HOST": NEOSOFT_HOST,
            "NEOSOFT_MYSQL_USER": NEOSOFT_USER,
            "NEOSOFT_MYSQL_PASSWORD": NEOSOFT_PASSWORD,
        }.items()
        if not value
    ]

    if missing:
        raise RuntimeError(f"Missing environment variables: {missing}")


def bq_column_name(name):
    """BigQuery column names: letters, digits, underscores only."""

    clean = re.sub(r"[^0-9a-zA-Z_]", "_", str(name).strip()).lower()

    if not clean or clean[0].isdigit():
        clean = f"_{clean}"

    return clean


# ============================================================
# 2. EXTRACT FROM MYSQL
# ============================================================

def make_engine():

    url = URL.create(
        "mysql+pymysql",
        username=NEOSOFT_USER,
        password=NEOSOFT_PASSWORD,
        host=NEOSOFT_HOST,
        port=NEOSOFT_PORT,
    )

    return create_engine(
        url,
        pool_pre_ping=True,
        connect_args={"connect_timeout": 30, "charset": "utf8mb4"},
    )


def with_retries(what, func):

    for attempt in range(1, MYSQL_MAX_RETRIES + 1):

        try:
            return func()

        except Exception as exc:

            if attempt >= MYSQL_MAX_RETRIES:
                raise RuntimeError(f"Failed {what}: {exc}") from exc

            wait = 5 * attempt
            log(f"  retry {attempt}/{MYSQL_MAX_RETRIES} for {what} "
                f"in {wait}s: {exc}")
            time.sleep(wait)


def read_table(engine, database):

    sql = text(f"SELECT * FROM `{database}`.`{SOURCE_TABLE}`")

    def run():
        with engine.connect() as conn:
            return pd.read_sql(sql, conn)

    return with_retries(f"reading {database}.{SOURCE_TABLE}", run)


def read_primary_key(engine, database):
    """Primary-key columns of room_outlets in this database, in order."""

    sql = text(
        "SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE "
        "WHERE TABLE_SCHEMA = :db AND TABLE_NAME = :tbl "
        "AND CONSTRAINT_NAME = 'PRIMARY' ORDER BY ORDINAL_POSITION"
    )

    def run():
        with engine.connect() as conn:
            rows = conn.execute(sql, {"db": database, "tbl": SOURCE_TABLE})
            return [bq_column_name(r[0]) for r in rows]

    return with_retries(f"reading primary key of {database}", run)


def extract_all(databases, run_ts):

    engine = make_engine()
    frames = []
    keys = {}

    try:
        for database in databases:

            log(f"Extracting {database}.{SOURCE_TABLE}")

            df = read_table(engine, database)
            df.columns = [bq_column_name(c) for c in df.columns]

            clash = PROTECTED & set(df.columns)
            if clash:
                raise RuntimeError(
                    f"{database}.{SOURCE_TABLE} already has columns "
                    f"{sorted(clash)}, which the ETL adds itself"
                )

            keys[database] = read_primary_key(engine, database)

            df.insert(0, DB_COL, database)
            df[LOADED_AT_COL] = run_ts

            log(f"  {database}: {len(df)} rows, {len(df.columns)} columns, "
                f"primary key={keys[database] or 'none'}")
            frames.append(df)

    finally:
        engine.dispose()

    return pd.concat(frames, ignore_index=True, sort=False), keys


# ============================================================
# 3. TRANSFORM (make MySQL values BigQuery-safe)
# ============================================================

def to_time(value):
    """MySQL TIME arrives as timedelta; turn it into a time of day."""

    if value is None or pd.isna(value):
        return None

    seconds = int(value.total_seconds())

    if not 0 <= seconds < 86400:  # TIME can exceed 24h; keep as text
        return str(value)

    return dt_time(seconds // 3600, (seconds % 3600) // 60, seconds % 60)


def to_text(value):

    if value is None or value is pd.NA or value is pd.NaT:
        return None

    if isinstance(value, float) and pd.isna(value):
        return None

    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8", errors="replace")

    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, default=str)

    return str(value)


def localize_jakarta_to_utc(series):

    parsed = pd.to_datetime(series, errors="coerce")  # zero dates -> NaT

    if getattr(parsed.dt, "tz", None) is None:
        parsed = parsed.dt.tz_localize(
            JAKARTA_TZ, ambiguous="NaT", nonexistent="NaT"
        )

    return parsed.dt.tz_convert(UTC_TZ)


ZERO_DATE = re.compile(r"^0000-00-00( 00:00:00(\.0+)?)?$")


def clean_raw(value):
    """
    PyMySQL quirks: invalid/zero dates come back as the raw string
    '0000-00-00 00:00:00', and BIT(1) flags as b'\\x00' / b'\\x01'.
    """

    if isinstance(value, str) and ZERO_DATE.match(value):
        return None

    if isinstance(value, (bytes, bytearray)) and len(value) == 1:
        return int(value[0])

    return value


def column_kind(series):
    """Look at the actual Python values to decide the BigQuery type."""

    values = series.dropna()

    if values.empty:
        return "text"

    kinds = set()

    for v in values:
        if isinstance(v, bool):
            kinds.add("bool")
        elif isinstance(v, (int, float, Decimal)):
            kinds.add("number")
        elif isinstance(v, (datetime, pd.Timestamp)):
            kinds.add("datetime")
        elif isinstance(v, date):
            kinds.add("date")
        elif isinstance(v, timedelta):
            kinds.add("time")
        else:
            kinds.add("text")

    return kinds.pop() if len(kinds) == 1 else "text"


def whole_numbers_as_int(series):
    """Integer columns with NULLs become float in pandas; undo that."""

    if not pd.api.types.is_float_dtype(series):
        return series

    values = series.dropna()

    if not values.empty and (values % 1 == 0).all():
        return series.astype("Int64")

    return series


def transform(df):

    for col in df.columns:

        if col in PROTECTED:
            continue

        series = df[col]

        if series.dtype == object:
            series = series.map(clean_raw)

        if pd.api.types.is_datetime64_any_dtype(series):
            df[col] = localize_jakarta_to_utc(series)
            continue

        if pd.api.types.is_bool_dtype(series):
            continue

        if pd.api.types.is_numeric_dtype(series):
            df[col] = whole_numbers_as_int(series)
            continue

        kind = column_kind(series)

        if kind == "number":
            df[col] = whole_numbers_as_int(
                pd.to_numeric(series, errors="coerce")
            )
        elif kind == "bool":
            df[col] = series.astype("boolean")
        elif kind == "datetime":
            df[col] = localize_jakarta_to_utc(series)
        elif kind == "date":
            df[col] = pd.to_datetime(series, errors="coerce").dt.date
        elif kind == "time":
            converted = series.map(to_time)
            if converted.dropna().map(lambda v: isinstance(v, str)).any():
                converted = converted.map(to_text)
            df[col] = converted
        else:
            df[col] = series.map(to_text).astype("string")

    df[LOADED_AT_COL] = pd.to_datetime(df[LOADED_AT_COL], utc=True)

    # Metadata columns first and last
    ordered = [DB_COL] + [
        c for c in df.columns if c not in PROTECTED
    ] + [LOADED_AT_COL]

    return df[ordered]


def validate(df, databases, keys):

    if df.empty:
        raise RuntimeError("No room_outlets rows extracted")

    log(f"Validation | rows={len(df)}")

    for database in databases:

        part = df[df[DB_COL] == database]

        if part.empty:
            log(f"  WARNING: {database} returned 0 rows")
            continue

        key = keys.get(database) or []

        if not key:
            log(f"  WARNING: {database}.{SOURCE_TABLE} has no primary key; "
                f"duplicate check skipped")
            continue

        null_keys = int(part[key].isna().any(axis=1).sum())
        dupes = int(part.duplicated(subset=key).sum())

        log(f"  {database} | key={key} | null_keys={null_keys} | "
            f"duplicate_keys={dupes}")

        if null_keys or dupes:
            raise RuntimeError(
                f"{database}.{SOURCE_TABLE}: null or duplicate key {key}"
            )


# ============================================================
# 4. LOAD TO BIGQUERY
# ============================================================

def ensure_dataset(client):

    try:
        client.get_dataset(DATASET_ID)
    except NotFound:
        log(f"Creating dataset {DATASET_ID}")
        dataset = bigquery.Dataset(DATASET_ID)
        dataset.location = DATASET_LOCATION
        client.create_dataset(dataset, exists_ok=True)


def table_exists(client):

    try:
        client.get_table(TARGET_TABLE)
        return True
    except NotFound:
        return False


def load(client, df, keys):

    if table_exists(client):
        log(f"Loading {len(df)} rows into {TARGET_TABLE} (replacing)")
    else:
        log(f"{TARGET_TABLE} does not exist yet; creating it with "
            f"{len(df)} rows")

    job = client.load_table_from_dataframe(
        df,
        TARGET_TABLE,
        job_config=bigquery.LoadJobConfig(
            create_disposition=bigquery.CreateDisposition.CREATE_IF_NEEDED,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        ),
    )
    job.result()

    table = client.get_table(TARGET_TABLE)

    if table.num_rows != len(df):
        raise RuntimeError(
            f"Row count mismatch: expected={len(df)}, "
            f"actual={table.num_rows}"
        )

    key_cols = sorted({c for k in keys.values() for c in k})
    key_text = f"(source_database, {', '.join(key_cols)})" if key_cols \
        else "source_database + row"

    # Override any default table expiration set on the dataset
    table.expires = pd.Timestamp(TABLE_EXPIRATION).to_pydatetime()
    table.description = (
        "Neosoft room_outlets from neosoft_esc, neosoft_skin_plus, "
        "neosoft_eurohairlab, neosoft_euroskinlab. "
        f"Key: {key_text}. Full refresh each run."
    )
    client.update_table(table, ["expires", "description"])

    log(f"Load PASS | {TARGET_TABLE} | rows={table.num_rows} | "
        f"columns={len(table.schema)}")


# ============================================================
# 5. MAIN
# ============================================================

def parse_args():

    parser = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    parser.add_argument(
        "--databases", nargs="+", choices=SOURCE_DATABASES,
        help="Load only these databases (default: all). Note: the target "
             "table is fully replaced, so other databases are removed.",
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Extract and validate, print a preview, do not load.",
    )
    return parser.parse_args()


def main():

    args = parse_args()
    databases = [d for d in SOURCE_DATABASES
                 if not args.databases or d in args.databases]

    run_ts = datetime.now(UTC_TZ)
    log(f"NEOSOFT ROOM_OUTLETS ETL START | UTC {run_ts.isoformat()} | "
        f"databases={databases}")

    validate_environment()

    df, keys = extract_all(databases, run_ts)
    df = transform(df)
    validate(df, databases, keys)

    log("Rows per database: " + json.dumps(
        df[DB_COL].value_counts().to_dict()
    ))

    if args.dry_run:
        print(df.dtypes.to_string())
        print(df.head(10).to_string())
        log("DRY RUN: nothing loaded")
        return

    client = bigquery.Client(project=PROJECT)
    ensure_dataset(client)
    load(client, df, keys)

    log("NEOSOFT ROOM_OUTLETS ETL COMPLETED")


if __name__ == "__main__":

    try:
        main()
    except Exception as exc:
        log(f"NEOSOFT ROOM_OUTLETS ETL FAILED: {exc}")
        sys.exit(1)
