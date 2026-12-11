"""
Neosoft MySQL -> BigQuery: outlets

Reads the `outlets` table from every Neosoft brand database and loads them
into one table: euromedica-495509.neosoft.outlets

- Full refresh: outlets is a small master table, so every run reloads all
  of it. The load is one WRITE_TRUNCATE job, which is atomic: if it fails
  the previous table stays as it was.
- Columns added: source_brand, source_database, _extracted_at
  (same names as the existing BigQuery table).
- Unique key: (source_database, id_outlet). Outlet IDs repeat across brands.
- neosoft_skin_plus holds SKIN+ and SLIM+ outlets, so its source_brand
  comes from outlet_name: "SKIN+" and "SLIM+" both -> "SKIN+ SLIM+",
  only "SKIN+" -> "SKIN+", only "SLIM+" -> "SLIM+" (case-insensitive).
  Names with neither (e.g. "Training HO") get an empty (NULL) brand and
  are logged.
- Schema is kept stable: before loading, the script reads the live table's
  schema and casts every known column to its current BigQuery type
  (e.g. id_outlet INTEGER, opening_hours STRING). New source columns are
  appended at the end; source columns that disappeared are logged.
  A REQUIRED column that now has empty values (source_brand, see below)
  is loaded as NULLABLE.
- Neosoft DATETIME values have no time zone. They are read as Jakarta
  time and stored as UTC TIMESTAMP (BigQuery shows them in UTC; use
  DATETIME(col, 'Asia/Jakarta') to see local time).

Usage:
    python neosoft_outlets_etl.py              # load all brands
    python neosoft_outlets_etl.py --dry-run    # extract and check only
    python neosoft_outlets_etl.py --brands ESC EHL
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

SOURCE_TABLE = "outlets"
TARGET_TABLE = f"{DATASET_ID}.outlets"
SOURCE_KEY = "id_outlet"
KEY_COLUMNS = ["source_database", SOURCE_KEY]

BRAND_COL = "source_brand"
DB_COL = "source_database"
LOADED_AT_COL = "_extracted_at"
META_COLUMNS = [DB_COL, BRAND_COL]          # first columns, in this order
PROTECTED = {DB_COL, BRAND_COL, LOADED_AT_COL}

MYSQL_MAX_RETRIES = 3

# Databases whose brand is decided per row from outlet_name.
# Every keyword found in the name counts; together they give the brand
# (both found -> "SKIN+ SLIM+"). No keyword found -> empty (NULL) brand.
OUTLET_NAME_COLUMN = "outlet_name"
BRAND_BY_OUTLET_NAME = {
    "neosoft_skin_plus": ["SKIN+", "SLIM+"],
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


def read_outlets(engine, database):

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


def brand_from_outlet_name(df, database, default_brand):
    """Brand per row from outlet_name, for databases listed in
    BRAND_BY_OUTLET_NAME; every other database gets its default brand."""

    keywords = BRAND_BY_OUTLET_NAME.get(database)

    if not keywords:
        return pd.Series(default_brand, index=df.index, dtype="object")

    if OUTLET_NAME_COLUMN not in df.columns:
        raise RuntimeError(
            f"{database}.{SOURCE_TABLE} has no `{OUTLET_NAME_COLUMN}` "
            f"column, needed to set the brand. Columns: {list(df.columns)}"
        )

    def pick(name):
        if isinstance(name, (bytes, bytearray)):
            name = name.decode("utf-8", errors="replace")
        if not isinstance(name, str):
            return None
        found = [k for k in keywords if k.upper() in name.upper()]
        return " ".join(found) if found else None

    brands = df[OUTLET_NAME_COLUMN].map(pick)
    unmatched = brands.isna()

    if unmatched.any():
        names = sorted({str(n).strip() for n in df.loc[unmatched,
                                                       OUTLET_NAME_COLUMN]})
        log(f"  {database}: {int(unmatched.sum())} outlets match no brand "
            f"keyword, brand left empty: {names}")

    return brands  # unmatched outlets stay None -> NULL in BigQuery


def extract_all(sources, run_ts):

    engine = make_engine()
    frames = []

    try:
        for source in sources:

            database, brand = source["database"], source["brand"]
            log(f"Extracting {database}.{SOURCE_TABLE} ({brand})")

            df = read_outlets(engine, database)
            df.columns = [bq_column_name(c) for c in df.columns]

            if SOURCE_KEY not in df.columns:
                raise RuntimeError(
                    f"{database}.{SOURCE_TABLE} has no `{SOURCE_KEY}` column. "
                    f"Columns: {list(df.columns)}"
                )

            clash = PROTECTED & set(df.columns)
            if clash:
                raise RuntimeError(
                    f"{database}.{SOURCE_TABLE} already has columns "
                    f"{sorted(clash)}, which the ETL adds itself"
                )

            df.insert(0, BRAND_COL,
                      brand_from_outlet_name(df, database, brand))
            df.insert(0, DB_COL, database)
            df[LOADED_AT_COL] = run_ts

            counts = df[BRAND_COL].fillna("(empty)").value_counts().to_dict()
            log(f"  {database}: {len(df)} rows, {len(df.columns)} columns, "
                f"brands={counts}")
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

    if value is pd.NA or value is pd.NaT:
        return None

    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8", errors="replace")

    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, default=str)

    if isinstance(value, timedelta):
        value = to_time(value)

    if isinstance(value, dt_time):
        return value.strftime("%H:%M:%S")

    if isinstance(value, float) and value.is_integer():
        return str(int(value))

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
    """Generic cleanup, used for columns the target table doesn't have yet."""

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
            # Existing table stores hours as STRING "HH:MM:SS"
            df[col] = series.map(to_text).astype("string")
        else:
            df[col] = series.map(to_text).astype("string")

    df[LOADED_AT_COL] = pd.to_datetime(df[LOADED_AT_COL], utc=True)

    return df


# ============================================================
# 4. ALIGN TO THE EXISTING BIGQUERY SCHEMA
# ============================================================

def get_existing_schema(client):

    try:
        return list(client.get_table(TARGET_TABLE).schema)
    except NotFound:
        log(f"{TARGET_TABLE} does not exist yet; schema will be inferred")
        return []


def cast_to_bq_type(series, bq_type):

    bq_type = bq_type.upper()

    if bq_type in ("INTEGER", "INT64"):
        if series.dtype == object or pd.api.types.is_string_dtype(series):
            series = series.map(
                lambda v: v if not isinstance(v, (bytes, bytearray))
                else to_text(v)
            )
        numeric = pd.to_numeric(series, errors="coerce")
        bad = numeric.dropna()
        if not bad.empty and not (bad % 1 == 0).all():
            raise RuntimeError(
                f"Column {series.name} has decimals but target is INTEGER"
            )
        return numeric.round().astype("Int64")

    if bq_type in ("FLOAT", "FLOAT64"):
        return pd.to_numeric(series, errors="coerce").astype("float64")

    if bq_type in ("NUMERIC", "BIGNUMERIC"):
        return series.map(
            lambda v: None if v is None or pd.isna(v) else Decimal(str(v))
        )

    if bq_type in ("BOOLEAN", "BOOL"):
        return series.map(
            lambda v: None if v is None or pd.isna(v) else bool(int(v))
            if not isinstance(v, str) else v.strip().lower() in ("1", "true")
        ).astype("boolean")

    if bq_type == "TIMESTAMP":
        if pd.api.types.is_datetime64_any_dtype(series) and \
                getattr(series.dt, "tz", None) is not None:
            return series.dt.tz_convert(UTC_TZ)
        return localize_jakarta_to_utc(series)

    if bq_type == "DATETIME":
        return pd.to_datetime(series, errors="coerce")

    if bq_type == "DATE":
        return pd.to_datetime(series, errors="coerce").dt.date

    # STRING and anything else
    return series.map(to_text).astype("string")


def align_to_schema(df, existing_schema):
    """
    Cast known columns to their current BigQuery type and order them like
    the live table, so WRITE_TRUNCATE keeps the same schema.
    Returns (df, schema_for_load_job).
    """

    if not existing_schema:
        ordered = META_COLUMNS + [
            c for c in df.columns if c not in META_COLUMNS + [LOADED_AT_COL]
        ] + [LOADED_AT_COL]
        df[SOURCE_KEY] = cast_to_bq_type(df[SOURCE_KEY], "INTEGER")
        return df[ordered], []

    existing_names = [f.name for f in existing_schema]

    missing = [n for n in existing_names if n not in df.columns]
    new = [c for c in df.columns if c not in existing_names]

    if missing:
        log(f"  WARNING: columns no longer in source, will be dropped "
            f"from {TARGET_TABLE}: {missing}")
    if new:
        log(f"  New source columns, added at the end: {new}")

    for field in existing_schema:
        if field.name in df.columns:
            df[field.name] = cast_to_bq_type(df[field.name], field.field_type)

    ordered = [n for n in existing_names if n in df.columns] + new
    # Partial schema: the client infers the types of the new columns
    schema = []
    for field in existing_schema:
        if field.name not in df.columns:
            continue
        if field.mode == "REQUIRED" and df[field.name].isna().any():
            # e.g. source_brand is NULL for SKIN+ outlets with an unclear
            # name. WRITE_TRUNCATE replaces the schema, so relaxing is safe.
            log(f"  {field.name} is REQUIRED in {TARGET_TABLE} but has "
                f"{int(df[field.name].isna().sum())} empty values; "
                f"loading it as NULLABLE")
            api = field.to_api_repr()
            api["mode"] = "NULLABLE"
            field = bigquery.SchemaField.from_api_repr(api)
        schema.append(field)

    return df[ordered], schema


def validate(df, sources):

    if df.empty:
        raise RuntimeError("No outlets rows extracted")

    null_keys = int(df[KEY_COLUMNS].isna().any(axis=1).sum())
    dupes = int(df.duplicated(subset=KEY_COLUMNS).sum())

    log(f"Validation | rows={len(df)} | null_keys={null_keys} | "
        f"duplicate_keys={dupes}")

    if null_keys or dupes:
        raise RuntimeError(f"outlets: null or duplicate {tuple(KEY_COLUMNS)}")

    for source in sources:
        if not (df[DB_COL] == source["database"]).any():
            log(f"  WARNING: {source['database']} returned 0 outlets")


# ============================================================
# 5. LOAD TO BIGQUERY
# ============================================================

def ensure_dataset(client):

    try:
        client.get_dataset(DATASET_ID)
    except NotFound:
        log(f"Creating dataset {DATASET_ID}")
        dataset = bigquery.Dataset(DATASET_ID)
        dataset.location = "asia-southeast1"  # same region as current table
        client.create_dataset(dataset, exists_ok=True)


def load(client, df, schema):

    log(f"Loading {len(df)} rows into {TARGET_TABLE}")

    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    if schema:
        job_config.schema = schema

    job = client.load_table_from_dataframe(
        df, TARGET_TABLE, job_config=job_config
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
        "Neosoft outlets from all brand databases "
        "(ESC, EHL, ESL, SKIN+, SLIM+). Key: (source_database, id_outlet). "
        "SKIN+/SLIM+ brand set from outlet_name. Full refresh each run."
    )
    client.update_table(table, ["expires", "description"])

    log(f"Load PASS | {TARGET_TABLE} | rows={table.num_rows}")


# ============================================================
# 6. MAIN
# ============================================================

def parse_args():

    parser = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    parser.add_argument(
        "--brands", nargs="+",
        choices=[s["brand"] for s in SOURCE_DATABASES],
        help="Load only these source brands (default: all). SKIN+ loads "
             "the neosoft_skin_plus database, i.e. both SKIN+ and SLIM+ "
             "outlets. Note: the target table is fully replaced, so other "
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
    log(f"NEOSOFT OUTLETS ETL START | UTC {run_ts.isoformat()} | "
        f"brands={[s['brand'] for s in sources]}")

    validate_environment()

    df = extract_all(sources, run_ts)
    df = transform(df)

    client = bigquery.Client(project=PROJECT)
    df, schema = align_to_schema(df, get_existing_schema(client))

    validate(df, sources)

    log("Rows per brand: " + json.dumps(
        df[BRAND_COL].fillna("(empty)").value_counts().to_dict()
    ))

    if args.dry_run:
        print(df.dtypes.to_string())
        print(df.head(10).to_string())
        log("DRY RUN: nothing loaded")
        return

    ensure_dataset(client)
    load(client, df, schema)

    log("NEOSOFT OUTLETS ETL COMPLETED")


if __name__ == "__main__":

    try:
        main()
    except Exception as exc:
        log(f"NEOSOFT OUTLETS ETL FAILED: {exc}")
        sys.exit(1)
