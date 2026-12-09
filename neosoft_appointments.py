"""
Neosoft MySQL -> BigQuery: appointments

Reads the `appointments` table from every Neosoft brand database and
loads them into one table: euromedica-495509.neosoft.appointments

Two modes:
- Incremental (default, daily): for each brand, only rows created or
  updated since the last load (minus a safety lookback, default 3 days)
  are read, then MERGEd into the table on (source_database, <key>).
  New appointments are added, changed ones are updated.
- Full refresh (--full, or automatically every Sunday WIB): every row is reloaded and the table is
  replaced in one atomic load. This also removes appointments that were
  deleted in Neosoft, which incremental runs cannot see.
  The first run is always a full refresh (no table yet).

- Matches the existing neosoft.appointments table (same schema as the
  etl_neosoft.py loader): source_database, source_brand, <Neosoft
  columns>, _extracted_at. Column types are taken from the existing
  table, so IDs stay INTEGER and start_time/end_time stay STRING.
- Key column: the first of KEY_CANDIDATES found (id_appointments,
  id_appointment, appointment_id, id). Appointment IDs repeat across brands.
- Change tracking uses updated_at / created_at, whichever exist. A brand
  with neither is fully re-read on every run.
- Neosoft DATETIME values have no time zone. They are read as Jakarta
  time and stored as UTC TIMESTAMP (use DATETIME(col, 'Asia/Jakarta')
  to see local time).
- Incremental rows are cast to the existing BigQuery column types, so a
  small daily batch can't change the table schema. New source columns
  are added to the table automatically.

Usage:
    python neosoft_appointments_etl.py               # incremental (full on Sunday)
    python neosoft_appointments_etl.py --full        # full refresh
    python neosoft_appointments_etl.py --dry-run     # extract + check only
    python neosoft_appointments_etl.py --lookback-days 7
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
TABLE_EXPIRATION = "2099-01-01 00:00:00+00"

JAKARTA_TZ = ZoneInfo("Asia/Jakarta")
UTC_TZ = timezone.utc

SOURCE_DATABASES = [
    {"database": "neosoft_esc", "brand": "ESC"},
    {"database": "neosoft_eurohairlab", "brand": "EHL"},
    {"database": "neosoft_euroskinlab", "brand": "ESL"},
    {"database": "neosoft_skin_plus", "brand": "SKIN+"},
]

SOURCE_TABLE = "appointments"
TARGET_TABLE = f"{DATASET_ID}.appointments"
STAGING_TABLE = f"{DATASET_ID}._staging_appointments"

KEY_CANDIDATES = ["id_appointments", "id_appointment", "appointment_id", "id"]
WATERMARK_CANDIDATES = ["updated_at", "created_at"]

DEFAULT_LOOKBACK_DAYS = int(os.getenv("NEOSOFT_LOOKBACK_DAYS", "3"))

# Weekly full refresh on this Jakarta weekday (Monday=0 ... Sunday=6).
# Set NEOSOFT_FULL_REFRESH_WEEKDAY=-1 to turn it off.
FULL_REFRESH_WEEKDAY = int(os.getenv("NEOSOFT_FULL_REFRESH_WEEKDAY", "6"))
READ_CHUNK_SIZE = 50_000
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
# 2. BIGQUERY STATE (existing table, last loaded timestamps)
# ============================================================

def get_target_table(client):

    try:
        return client.get_table(TARGET_TABLE)
    except NotFound:
        return None


def get_watermarks(client, target):
    """
    Latest change time already loaded, per source database, as a naive
    Jakarta datetime (what Neosoft stores). Empty dict = nothing loaded.
    """

    if target is None:
        return {}

    columns = {f.name for f in target.schema}
    marks = [c for c in WATERMARK_CANDIDATES if c in columns]

    if not marks:
        return {}

    if len(marks) == 1:
        expr = marks[0]
    else:
        parts = [f"IFNULL({c}, TIMESTAMP '1970-01-01')" for c in marks]
        expr = f"GREATEST({', '.join(parts)})"

    rows = client.query(f"""
        SELECT source_database, MAX({expr}) AS last_change
        FROM `{TARGET_TABLE}`
        GROUP BY source_database
    """).result()

    output = {}

    for row in rows:
        if row["last_change"] is not None:
            output[row["source_database"]] = (
                row["last_change"].astimezone(JAKARTA_TZ).replace(tzinfo=None)
            )

    return output


# ============================================================
# 3. EXTRACT FROM MYSQL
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


def with_retries(label, func):

    for attempt in range(1, MYSQL_MAX_RETRIES + 1):

        try:
            return func()

        except Exception as exc:

            if attempt >= MYSQL_MAX_RETRIES:
                raise RuntimeError(f"Failed {label}: {exc}") from exc

            wait = 10 * attempt
            log(f"  retry {attempt}/{MYSQL_MAX_RETRIES} for {label} "
                f"in {wait}s: {exc}")
            time.sleep(wait)


def source_columns(engine, database):

    sql = text("""
        SELECT COLUMN_NAME
        FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA = :db AND TABLE_NAME = :tbl
        ORDER BY ORDINAL_POSITION
    """)

    def run():
        with engine.connect() as conn:
            return [
                r[0] for r in conn.execute(
                    sql, {"db": database, "tbl": SOURCE_TABLE}
                )
            ]

    columns = with_retries(f"reading columns of {database}", run)

    if not columns:
        raise RuntimeError(
            f"{database}.{SOURCE_TABLE} not found or not readable"
        )

    return columns


def read_appointments(engine, database, columns, since):

    marks = [c for c in WATERMARK_CANDIDATES if c in columns]
    sql = f"SELECT * FROM `{database}`.`{SOURCE_TABLE}`"
    params = {}

    if since is not None and marks:
        sql += " WHERE " + " OR ".join(f"`{c}` >= :since" for c in marks)
        params["since"] = since.strftime("%Y-%m-%d %H:%M:%S")

    def run():
        frames = []
        with engine.connect().execution_options(stream_results=True) as conn:
            for chunk in pd.read_sql(
                text(sql), conn, params=params, chunksize=READ_CHUNK_SIZE
            ):
                frames.append(chunk)
                log(f"    read {sum(len(f) for f in frames):,} rows")
        return (
            pd.concat(frames, ignore_index=True) if frames
            else pd.DataFrame(columns=columns)
        )

    return with_retries(f"reading {database}.{SOURCE_TABLE}", run)


def detect_key(columns, database):

    for candidate in KEY_CANDIDATES:
        if candidate in columns:
            return candidate

    raise RuntimeError(
        f"{database}.{SOURCE_TABLE}: none of the key columns "
        f"{KEY_CANDIDATES} found. Columns: {columns}. "
        f"Add the right one to KEY_CANDIDATES."
    )


def extract_all(sources, run_ts, watermarks, full, lookback_days):

    engine = make_engine()
    frames = []
    key = None

    try:
        for source in sources:

            database, brand = source["database"], source["brand"]

            columns = [bq_column_name(c)
                       for c in source_columns(engine, database)]
            db_key = detect_key(columns, database)

            if key is None:
                key = db_key
            elif db_key != key:
                raise RuntimeError(
                    f"Key column differs: {database} uses {db_key}, "
                    f"others use {key}"
                )

            last = None if full else watermarks.get(database)
            since = last - timedelta(days=lookback_days) if last else None

            if since:
                log(f"Extracting {database} ({brand}) | changed since "
                    f"{since:%Y-%m-%d %H:%M} WIB")
            else:
                log(f"Extracting {database} ({brand}) | all rows")

            df = read_appointments(engine, database, columns, since)
            df.columns = [bq_column_name(c) for c in df.columns]

            df.insert(0, "source_brand", brand)
            df.insert(0, "source_database", database)
            df["_extracted_at"] = run_ts

            log(f"  {brand}: {len(df):,} rows, {len(df.columns)} columns")

            if not df.empty:
                frames.append(df)

    finally:
        engine.dispose()

    if not frames:
        return pd.DataFrame(), key

    return pd.concat(frames, ignore_index=True, sort=False), key


# ============================================================
# 4. TRANSFORM (make MySQL values BigQuery-safe)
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

    if value is None:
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


def transform(df, key):

    protected = {"source_brand", "source_database", "_extracted_at"}

    for col in df.columns:

        if col in protected:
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

    df["_extracted_at"] = pd.to_datetime(df["_extracted_at"], utc=True)

    return df


def coerce_to_schema(df, schema):
    """
    Cast an incremental batch to the types the BigQuery table already
    has. Without this, a column that happens to be all NULL in today's
    batch would be loaded as STRING and the MERGE would fail.
    """

    types = {f.name: f.field_type for f in schema}

    for col in df.columns:

        bq_type = types.get(col)
        series = df[col]

        if bq_type is None:
            continue

        if bq_type == "TIMESTAMP":
            if not isinstance(series.dtype, pd.DatetimeTZDtype):
                series = pd.to_datetime(series, errors="coerce", utc=True)
            df[col] = series.dt.tz_convert(UTC_TZ)

        elif bq_type in ("INTEGER", "INT64"):
            numbers = pd.to_numeric(series, errors="coerce")
            if not (numbers.dropna() % 1 == 0).all():
                raise RuntimeError(
                    f"Column {col} is INTEGER in BigQuery but now has "
                    f"decimals. Run with --full to rebuild the table."
                )
            df[col] = numbers.astype("Int64")

        elif bq_type in ("FLOAT", "FLOAT64", "NUMERIC", "BIGNUMERIC"):
            df[col] = pd.to_numeric(series, errors="coerce").astype("float64")

        elif bq_type in ("BOOLEAN", "BOOL"):
            df[col] = series.astype("boolean")

        elif bq_type == "DATE":
            df[col] = pd.to_datetime(series, errors="coerce").dt.date

        elif bq_type == "TIME":
            if series.dropna().empty:
                df[col] = pd.Series([None] * len(series), dtype=object)

        elif bq_type == "STRING":
            df[col] = series.map(to_text).astype("string")

    return df


def validate(df, key):

    key_columns = ["source_database", key]

    null_keys = int(df[key_columns].isna().any(axis=1).sum())
    dupes = int(df.duplicated(subset=key_columns).sum())

    log(f"Validation | rows={len(df):,} | null_keys={null_keys} | "
        f"duplicate_keys={dupes}")

    if null_keys or dupes:
        raise RuntimeError(
            f"appointments: null or duplicate {tuple(key_columns)}"
        )


# ============================================================
# 5. LOAD TO BIGQUERY
# ============================================================

def ensure_dataset(client):

    try:
        client.get_dataset(DATASET_ID)
    except NotFound:
        log(f"Creating dataset {DATASET_ID}")
        dataset = bigquery.Dataset(DATASET_ID)
        dataset.location = "asia-southeast2"  # Jakarta region
        client.create_dataset(dataset, exists_ok=True)


def keep_table_alive(client, table_id):
    """Override any default table expiration set on the dataset."""

    table = client.get_table(table_id)
    table.expires = pd.Timestamp(TABLE_EXPIRATION).to_pydatetime()
    client.update_table(table, ["expires"])

    return client.get_table(table_id)


def load_full(client, df, key, target):
    """
    Replace the whole table in one atomic load job. When the table
    already exists, its schema (types and REQUIRED modes) is kept.
    """

    schema = None

    if target is not None:
        df = coerce_to_schema(df, target.schema)

        # Columns the table has but this extract doesn't: keep, as NULL
        for field in target.schema:
            if field.name not in df.columns:
                df[field.name] = None

        schema = [f for f in target.schema if f.name in df.columns]
        order = [f.name for f in target.schema]
        df = df[order + [c for c in df.columns if c not in order]]

    log(f"FULL REFRESH | loading {len(df):,} rows into {TARGET_TABLE}")

    client.load_table_from_dataframe(
        df,
        TARGET_TABLE,
        job_config=bigquery.LoadJobConfig(
            schema=schema,  # None on the very first load: detected
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        ),
    ).result()

    table = keep_table_alive(client, TARGET_TABLE)

    if table.num_rows != len(df):
        raise RuntimeError(
            f"Row count mismatch: expected={len(df)}, "
            f"actual={table.num_rows}"
        )

    log(f"Load PASS | {TARGET_TABLE} | rows={table.num_rows:,}")


def load_incremental(client, df, key, target):
    """Load the batch to staging, then MERGE it into the table."""

    df = coerce_to_schema(df, target.schema)

    existing = {f.name for f in target.schema}
    known_schema = [f for f in target.schema if f.name in df.columns]
    order = [f.name for f in known_schema]
    df = df[order + [c for c in df.columns if c not in existing]]

    log(f"INCREMENTAL | loading {len(df):,} rows into {STAGING_TABLE}")

    client.load_table_from_dataframe(
        df,
        STAGING_TABLE,
        job_config=bigquery.LoadJobConfig(
            schema=known_schema,  # new columns are detected
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        ),
    ).result()

    staging = keep_table_alive(client, STAGING_TABLE)

    if staging.num_rows != len(df):
        raise RuntimeError(
            f"Staging mismatch: expected={len(df)}, "
            f"actual={staging.num_rows}"
        )

    # Columns that appeared in Neosoft since the last full load
    for field in staging.schema:
        if field.name not in existing:
            log(f"  adding new column {field.name} {field.field_type}")
            client.query(
                f"ALTER TABLE `{TARGET_TABLE}` ADD COLUMN IF NOT EXISTS "
                f"`{field.name}` {field.field_type}"
            ).result()

    columns = [f.name for f in staging.schema]
    key_columns = ["source_database", key]
    updates = ",\n            ".join(
        f"T.`{c}` = S.`{c}`" for c in columns if c not in key_columns
    )
    join = " AND ".join(f"T.`{c}` = S.`{c}`" for c in key_columns)
    insert_cols = ", ".join(f"`{c}`" for c in columns)
    insert_vals = ", ".join(f"S.`{c}`" for c in columns)

    job = client.query(f"""
        MERGE `{TARGET_TABLE}` AS T
        USING `{STAGING_TABLE}` AS S
        ON {join}
        WHEN MATCHED THEN
            UPDATE SET
            {updates}
        WHEN NOT MATCHED THEN
            INSERT ({insert_cols})
            VALUES ({insert_vals})
    """)
    job.result()

    log(f"MERGE PASS | {TARGET_TABLE} | "
        f"affected_rows={job.num_dml_affected_rows:,}")


# ============================================================
# 6. MAIN
# ============================================================

def parse_args():

    parser = argparse.ArgumentParser(
        description="Neosoft appointments -> BigQuery"
    )
    parser.add_argument(
        "--full", action="store_true",
        help="Reload every row and replace the table (removes rows "
             "deleted in Neosoft).",
    )
    parser.add_argument(
        "--incremental", action="store_true",
        help="Skip the weekly full refresh, even on Sunday.",
    )
    parser.add_argument(
        "--lookback-days", type=int, default=DEFAULT_LOOKBACK_DAYS,
        help="Incremental safety window before the last loaded change "
             f"(default {DEFAULT_LOOKBACK_DAYS}).",
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Extract and validate, print a preview, do not load.",
    )
    return parser.parse_args()


def main():

    args = parse_args()
    run_ts = datetime.now(UTC_TZ)

    validate_environment()

    client = bigquery.Client(project=PROJECT)
    target = get_target_table(client)

    weekly = (
        datetime.now(JAKARTA_TZ).weekday() == FULL_REFRESH_WEEKDAY
        and not args.incremental
    )

    full = args.full or target is None or weekly

    if target is None:
        log(f"{TARGET_TABLE} does not exist yet: running a full load")
    elif weekly and not args.full:
        log("Weekly full refresh day: running a full load")

    watermarks = {} if full else get_watermarks(client, target)

    log(f"NEOSOFT APPOINTMENTS ETL START | UTC {run_ts.isoformat()} | "
        f"mode={'FULL' if full else 'INCREMENTAL'} | "
        f"lookback_days={args.lookback_days}")

    for database, mark in watermarks.items():
        log(f"  last loaded change {database}: {mark:%Y-%m-%d %H:%M} WIB")

    df, key = extract_all(
        SOURCE_DATABASES, run_ts, watermarks, full, args.lookback_days
    )

    if df.empty:
        if full:
            raise RuntimeError("Full refresh extracted zero rows")
        log("No new or changed appointments. Nothing to load.")
        return

    df = transform(df, key)
    validate(df, key)

    log("Rows per brand: " + json.dumps(
        df["source_brand"].value_counts().to_dict()
    ))

    if args.dry_run:
        if target is not None:
            df = coerce_to_schema(df, target.schema)
        print(df.dtypes.to_string())
        print(df.head(10).to_string())
        log("DRY RUN: nothing loaded")
        return

    ensure_dataset(client)

    if full:
        load_full(client, df, key, target)
    else:
        load_incremental(client, df, key, target)

    log("NEOSOFT APPOINTMENTS ETL COMPLETED")


if __name__ == "__main__":

    try:
        main()
    except Exception as exc:
        log(f"NEOSOFT APPOINTMENTS ETL FAILED: {exc}")
        sys.exit(1)
