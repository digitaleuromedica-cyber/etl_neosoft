"""
Neosoft MySQL -> BigQuery: rooms

Reads the `rooms` table from every Neosoft brand database and loads them
into one table: euromedica-495509.neosoft.rooms

- Full refresh: rooms is a small master table, so every run reloads all
  of it. The load is one WRITE_TRUNCATE job, which is atomic: if it fails
  the previous table stays as it was.
- Columns added: brand, source_database, etl_loaded_at.
- Unique key: (source_database, id_room). Room IDs repeat across brands.
- neosoft_skin_plus holds both SKIN+ and SLIM+ rooms, so its brand comes
  from room_name: a name with "SLIM" -> SLIM+, with "SKIN" -> SKIN+.
  Names with neither (e.g. "CONSULTATION ROOM 2", "Training Room 1")
  get an empty (NULL) brand and are logged.
- Neosoft DATETIME values have no time zone. They are read as Jakarta
  time and stored as UTC TIMESTAMP (BigQuery shows them in UTC; use
  DATETIME(col, 'Asia/Jakarta') to see local time).
- If a brand database has a column the others don't, it is kept and
  left NULL for the other brands.

Usage:
    python neosoft_rooms_etl.py              # load all brands
    python neosoft_rooms_etl.py --dry-run    # extract and check only
    python neosoft_rooms_etl.py --brands ESC EHL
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

SOURCE_TABLE = "rooms"
TARGET_TABLE = f"{DATASET_ID}.rooms"
SOURCE_KEY = "id_room"
KEY_COLUMNS = ["source_database", SOURCE_KEY]

MYSQL_MAX_RETRIES = 3

# Databases whose brand is decided per row from room_name.
# Rules are checked in order; the first keyword found in the name wins.
# A name matching no rule gets an empty (NULL) brand.
ROOM_NAME_COLUMN = "room_name"
BRAND_BY_ROOM_NAME = {
    "neosoft_skin_plus": [
        (re.compile(r"\bSLIM\b", re.IGNORECASE), "SLIM+"),
        (re.compile(r"\bSKIN\b", re.IGNORECASE), "SKIN+"),
    ],
}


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


def read_rooms(engine, database):

    sql = text(f"SELECT * FROM `{database}`.`{SOURCE_TABLE}`")

    for attempt in range(1, MYSQL_MAX_RETRIES + 1):

        try:
            with engine.connect() as conn:
                return pd.read_sql(sql, conn)

        except Exception as exc:

            if attempt >= MYSQL_MAX_RETRIES:
                raise RuntimeError(
                    f"Failed reading {database}.{SOURCE_TABLE}: {exc}"
                ) from exc

            wait = 5 * attempt
            log(f"  retry {attempt}/{MYSQL_MAX_RETRIES} for {database} "
                f"in {wait}s: {exc}")
            time.sleep(wait)


def brand_from_room_name(df, database, default_brand):
    """Brand per row from room_name, for databases listed in
    BRAND_BY_ROOM_NAME; every other database gets its default brand."""

    rules = BRAND_BY_ROOM_NAME.get(database)

    if not rules:
        return pd.Series(default_brand, index=df.index, dtype="object")

    if ROOM_NAME_COLUMN not in df.columns:
        raise RuntimeError(
            f"{database}.{SOURCE_TABLE} has no `{ROOM_NAME_COLUMN}` column, "
            f"needed to set the brand. Columns: {list(df.columns)}"
        )

    def pick(name):
        if isinstance(name, (bytes, bytearray)):
            name = name.decode("utf-8", errors="replace")
        if isinstance(name, str):
            for pattern, brand in rules:
                if pattern.search(name):
                    return brand
        return None

    brands = df[ROOM_NAME_COLUMN].map(pick)
    unmatched = brands.isna()

    if unmatched.any():
        names = sorted({str(n).strip() for n in df.loc[unmatched,
                                                       ROOM_NAME_COLUMN]})
        log(f"  {database}: {int(unmatched.sum())} rooms match no brand "
            f"keyword, brand left empty: {names}")

    return brands  # unmatched rooms stay None -> NULL in BigQuery


def extract_all(sources, run_ts):

    engine = make_engine()
    frames = []

    try:
        for source in sources:

            database, brand = source["database"], source["brand"]
            log(f"Extracting {database}.{SOURCE_TABLE} ({brand})")

            df = read_rooms(engine, database)
            df.columns = [bq_column_name(c) for c in df.columns]

            if SOURCE_KEY not in df.columns:
                raise RuntimeError(
                    f"{database}.{SOURCE_TABLE} has no `{SOURCE_KEY}` column. "
                    f"Columns: {list(df.columns)}"
                )

            df.insert(0, "source_database", database)
            df.insert(0, "brand", brand_from_room_name(df, database, brand))
            df["etl_loaded_at"] = run_ts

            log(f"  {database}: {len(df)} rows, {len(df.columns)} columns, "
                f"brands={df['brand'].fillna('(empty)').value_counts().to_dict()}")
            frames.append(df)

    finally:
        engine.dispose()

    return pd.concat(frames, ignore_index=True, sort=False)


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


def transform(df):

    protected = {"brand", "source_database", "etl_loaded_at"}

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

    # IDs as strings so the key is consistent across brands
    df[SOURCE_KEY] = df[SOURCE_KEY].map(
        lambda v: None if pd.isna(v) else str(int(v))
        if isinstance(v, float) and float(v).is_integer() else str(v)
    ).astype("string")

    df["etl_loaded_at"] = pd.to_datetime(df["etl_loaded_at"], utc=True)

    return df


def validate(df, sources):

    if df.empty:
        raise RuntimeError("No rooms rows extracted")

    null_keys = int(df[KEY_COLUMNS].isna().any(axis=1).sum())
    dupes = int(df.duplicated(subset=KEY_COLUMNS).sum())

    log(f"Validation | rows={len(df)} | null_keys={null_keys} | "
        f"duplicate_keys={dupes}")

    if null_keys or dupes:
        raise RuntimeError(f"rooms: null or duplicate {tuple(KEY_COLUMNS)}")

    for source in sources:
        if not (df["source_database"] == source["database"]).any():
            log(f"  WARNING: {source['database']} returned 0 rooms")


# ============================================================
# 4. LOAD TO BIGQUERY
# ============================================================

def ensure_dataset(client):

    try:
        client.get_dataset(DATASET_ID)
    except NotFound:
        log(f"Creating dataset {DATASET_ID}")
        dataset = bigquery.Dataset(DATASET_ID)
        dataset.location = "asia-southeast2"  # Jakarta region
        client.create_dataset(dataset, exists_ok=True)


def load(client, df):

    log(f"Loading {len(df)} rows into {TARGET_TABLE}")

    job = client.load_table_from_dataframe(
        df,
        TARGET_TABLE,
        job_config=bigquery.LoadJobConfig(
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

    # Override any default table expiration set on the dataset
    table.expires = pd.Timestamp(TABLE_EXPIRATION).to_pydatetime()
    table.description = (
        "Neosoft rooms from all brand databases "
        "(ESC, EHL, ESL, SKIN+, SLIM+). Key: (source_database, id_room). "
        "SKIN+/SLIM+ brand set from room_name. Full refresh each run."
    )
    client.update_table(table, ["expires", "description"])

    log(f"Load PASS | {TARGET_TABLE} | rows={table.num_rows}")


# ============================================================
# 5. MAIN
# ============================================================

def parse_args():

    parser = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    parser.add_argument(
        "--brands", nargs="+",
        choices=[s["brand"] for s in SOURCE_DATABASES],
        help="Load only these source brands (default: all). SKIN+ loads "
             "the neosoft_skin_plus database, i.e. both SKIN+ and SLIM+ "
             "rooms. Note: the target table is fully replaced, so other "
             "brands are removed.",
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Extract and validate, print a preview, do not load.",
    )
    return parser.parse_args()


def main():

    args = parse_args()

    sources = [
        s for s in SOURCE_DATABASES
        if not args.brands or s["brand"] in args.brands
    ]

    run_ts = datetime.now(UTC_TZ)
    log(f"NEOSOFT ROOMS ETL START | UTC {run_ts.isoformat()} | "
        f"brands={[s['brand'] for s in sources]}")

    validate_environment()

    df = extract_all(sources, run_ts)
    df = transform(df)
    validate(df, sources)

    log("Rows per brand: " + json.dumps(
        df["brand"].fillna("(empty)").value_counts().to_dict()
    ))

    if args.dry_run:
        print(df.dtypes.to_string())
        print(df.head(10).to_string())
        log("DRY RUN: nothing loaded")
        return

    client = bigquery.Client(project=PROJECT)
    ensure_dataset(client)
    load(client, df)

    log("NEOSOFT ROOMS ETL COMPLETED")


if __name__ == "__main__":

    try:
        main()
    except Exception as exc:
        log(f"NEOSOFT ROOMS ETL FAILED: {exc}")
        sys.exit(1)
