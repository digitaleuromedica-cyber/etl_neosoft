"""
Neosoft MySQL -> BigQuery: appointments (by come_date range)

Reads appointments from every Neosoft brand database, joined to their
treatments, and reloads one come_date range in
euromedica-495509.neosoft.appointments.

Each run:
1. Reads, from every brand database, the appointments whose come_date is
   between --start-date and --end-date (both included), one row per
   appointment treatment, with product_treatment_name.
2. In one transaction, deletes the BigQuery rows with come_date in that
   range, plus any older rows of the same appointments (for example an
   appointment moved into the range from another date), then inserts the
   new rows.
Rows outside the range are not touched. Default range: the last 3 days
(today and the 2 days before it, Jakarta time).

- source_brand: ESC, ESL and EHL take it from their database.
  neosoft_skin_plus holds both SKIN+ and SLIM+ clinics, so its rows get
  SKIN+ or SLIM+ from SKIN_PLUS_TREATMENT_BRAND (SKIN+ when the treatment
  is missing or not in the mapping).
- An appointment has one row per treatment (product_treatment_name is
  NULL when it has none), so count appointments with
  COUNT(DISTINCT id_appointments).
- Column types are taken from the existing BigQuery table. New source
  columns are added to the table automatically.
- Neosoft DATETIME values have no time zone. They are read as Jakarta
  time and stored as UTC TIMESTAMP (use DATETIME(col, 'Asia/Jakarta')
  to see local time). come_date is a DATE and is stored as is.

Usage:
    python neosoft_appointments_etl.py                       # last 3 days
    python neosoft_appointments_etl.py --start-date 2026-12-01 --end-date 2026-12-10
    python neosoft_appointments_etl.py --start-date 2026-12-01 --end-date 2026-12-10 --dry-run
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

KEY = "id_appointments"
DATE_COLUMN = "come_date"
TREATMENT_COLUMN = "product_treatment_name"

# Default range when no dates are given: today and the days before it,
# DEFAULT_DAYS days in all (Jakarta time).
DEFAULT_DAYS = 2000

# Databases whose source_brand comes from the treatment (via
# SKIN_PLUS_TREATMENT_BRAND) instead of from the database.
BRAND_BY_TREATMENT_DATABASES = {"neosoft_skin_plus"}
SKIN_PLUS_DEFAULT_BRAND = "SKIN+"

READ_CHUNK_SIZE = 50_000
MYSQL_MAX_RETRIES = 3

# Treatment -> brand for neosoft_skin_plus, from item-wise sales (the brand
# that sells each treatment most often, SKIN+/SLIM+ preferred over Premium).
# Treatments not listed here, or appointments without a treatment, get
# SKIN_PLUS_DEFAULT_BRAND. Matching ignores case, spacing and dash style.
SKIN_PLUS_TREATMENT_BRAND = {
    "DNA Matrix": "SKIN+",
    "Diamond Facial": "SKIN+",
    "Salmon DNA Vital": "SKIN+",
    "Skin+ Facial Treatment - All Skin Type": "SKIN+",
    "Lipo Sculpt": "SLIM+",
    "Control Lipo Sculpt": "SLIM+",
    "Power Slim - Doing 1 (0,25 mg)": "SLIM+",
    "Powercontour Belly": "SLIM+",
    "ULTRACAV": "SLIM+",
    "Power Slim - Doing 4 (0,5 mg)": "SLIM+",
    "LHALA Peel": "SKIN+",
    "Medical Trilogy All Skin Type": "SKIN+",
    "DNA Hydro+": "SKIN+",
    "Acne Clear Booster": "SKIN+",
    "Derma Detox Facial": "SKIN+",
    "Control Lipo Max Belly": "SLIM+",
    "Recovery Trilogy All Skin Type": "SKIN+",
    "Power Slim - Doing 3 (0,5 mg)": "SLIM+",
    "Hydra Glow Facial": "SKIN+",
    "BOTOX - Doing 1": "SKIN+",
    "Fat Freeze (SLIM+)": "SLIM+",
    "Power Slim - Doing 2 (0,25 mg)": "SLIM+",
    "Hollywood Peel Laser": "SKIN+",
    "Lip Laser": "SKIN+",
    "PRP Wajah": "SKIN+",
    "Ruby Facial": "SKIN+",
    "Lip Mesopeel": "SKIN+",
    "Hydrawhite": "SKIN+",
    "Pro Whitening Therapy 2.0": "SKIN+",
    "Cell Booster Premium 2.0 Face": "SKIN+",
    "Derma Acne Solution": "SKIN+",
    "Botox 20": "SKIN+",
    "Hyalu 5": "SKIN+",
    "BOTOX - Doing 2": "SKIN+",
    "Infusion - Whitening & brightening": "SKIN+",
    "Laser": "SKIN+",
    "Aqua Clear": "SKIN+",
    "Maintenance Trilogy All Skin Type": "SKIN+",
    "Powercontour Arm": "SLIM+",
    "Lipo Slim Thigh": "SLIM+",
    "Lipo Slim Belly": "SLIM+",
    "Lipo Slim Arm": "SLIM+",
    "Control Lipo Slim Thigh": "SLIM+",
    "Control Lipo Slim Belly": "SLIM+",
    "Cell Booster Regular - Brightening": "SKIN+",
    "Cell Booster Regular - Anti Aging": "SKIN+",
    "Control Lipo Slim Arm": "SLIM+",
    "Inject Acne Large": "SKIN+",
    "Cauter Large": "SKIN+",
    "Powercontour Thigh (Front/Back)": "SLIM+",
    "Maxsculpt Belly": "SLIM+",
    "Power Slim - Doing 5 (0,5 mg)": "SLIM+",
    "Fat Freeze": "SKIN+",
    "Lipo Max Belly": "SLIM+",
    "Proxilis RF": "SKIN+",
    "Control Lipo Max Arm": "SLIM+",
    "Face Lite": "SKIN+",
    "Anti Acne Peel": "SKIN+",
    "BOTOX - Doing 3": "SKIN+",
    "Skintox 36": "SKIN+",
    "Rejuran": "SKIN+",
    "Brightening Peel": "SKIN+",
    "Radiant Eye Therapy": "SKIN+",
    "Ageless Therapy": "SKIN+",
    "Emerald Facial": "SKIN+",
    "Sapphire Facial": "SKIN+",
    "Acne Clear Therapy 2.0": "SKIN+",
    "Control Lipo Max Thigh": "SLIM+",
    "Inject Acne Medium": "SKIN+",
    "Maxsculpt Arm": "SLIM+",
    "ExoCell 22": "SKIN+",
    "Diamond Peel": "SKIN+",
    "HAIR ACTIVE - Doing 1": "SKIN+",
    "RF Face+Neck": "SKIN+",
    "Clear Back Peel": "SKIN+",
    "PRP Rambut": "SKIN+",
    "Lipo Max Thigh": "SLIM+",
    "Body Glow Peel - L": "SKIN+",
    "Lipo Max Arm": "SLIM+",
    "Cauter Small": "SKIN+",
    "Cauter Medium": "SKIN+",
    "Oil Clarifying Facial": "SKIN+",
    "Inject Acne Small": "SKIN+",
    "HAIR ACTIVE - Doing 2": "SKIN+",
    "Kiloburn": "SLIM+",
    "Luminous Salmon DNA": "SKIN+",
    "DNA Matrix Lite": "SKIN+",
    "Body Glow Peel - S": "SKIN+",
    "Cell Booster - Premium": "SKIN+",
    "Lymphalift Facial": "SKIN+",
    "Oxy Clear Treatment+ PDT": "SKIN+",
    "FILLER": "SKIN+",
    "Power Slim - Doing 2 (0,25 mg) (SKIN+)": "SKIN+",
    "Power Slim - Doing 1 (0,25 mg) (SKIN+)": "SKIN+",
    "Maxsculpt Calf": "SLIM+",
    "Maxsculpt Thigh (Back)": "SLIM+",
    "RF Face": "SKIN+",
    "Body Glow Peel - M": "SKIN+",
    "Maxsculpt Buttocks": "SLIM+",
    "Derma Snow White Solution": "SKIN+",
    "Power Slim - Doing 3 (0,5 mg) (SKIN+)": "SKIN+",
    "Power Slim - Doing 5 (0,5 mg) (SKIN+)": "SKIN+",
    "IPL Hair Removal - Half Legs": "SKIN+",
    "Hydrawhite Knee": "SKIN+",
    "Cell Booster Premium Neck": "SKIN+",
    "Power Slim - Doing 4 (0,5 mg) (SKIN+)": "SKIN+",
    "Powercontour Bust": "SLIM+",
    "Cell Booster Premium 2.0 Back of Hand": "SKIN+",
    "Radiance Light Therapy - Underarms": "SKIN+",
    "IPL Hair Removal - Underarms": "SKIN+",
    "Maxsculpt Back": "SLIM+",
    "Cell Booster Premium 2.0 Chest": "SKIN+",
    "Lipo Cell Thigh": "SLIM+",
    "Control Lipo Cell Arm": "SLIM+",
    "Control Lipo Cell Thigh": "SLIM+",
    "Radiance Light Therapy - Anti Acne": "SKIN+",
    "Cell Booster Premium 2.0 Neck": "SKIN+",
    "Growth Factor Therapy": "SKIN+",
    "Mesogun Injector": "SKIN+",
    "Infusion Facials (Anti Acne)": "SKIN+",
    "Ultrahifu Full Face": "SKIN+",
    "NAD+ Complex Skinbooster": "SKIN+",
    "Ultrahifu Thight": "SLIM+",
    "Ultrahifu Arm": "SLIM+",
    "Exoprime": "SKIN+",
    "Salmon DNA Facial": "SKIN+",
    "Wegovy – Doing 1 (0,25 mg)": "SLIM+",
    "Ultrahifu Belly": "SLIM+",
    "Ultrahifu Double Chin": "SKIN+",
    "Power Slim Max – Doing 2 (0,25 mg)": "SLIM+",
    "Power Slim Max – Doing 1 (0,25 mg)": "SLIM+",
    "Botox usa": "SKIN+",
    "chewy glow facial": "SKIN+",
    "Botox 100IU by Allergan - Doing 2": "SKIN+",
    "Botox 100IU by Allergan - Doing 1": "SKIN+",
    "Ultrahifu Neck": "SKIN+",
    "Powercontour Buttocks": "SLIM+",
    "Purple Bright Facial": "SKIN+",
    "Matcha calm facial": "SKIN+",
    "PRP Stretchmark": "SKIN+",
    "Power Slim Max – Doing 4 (0,25 mg)": "SLIM+",
    "Power Slim Max – Doing 3 (0,25 mg)": "SLIM+",
    "Exocell-22 Neck": "SKIN+",
    "Radiance Light Therapy - Bikini": "SKIN+",
    "Combo IPL Hair Removal - Underarms + Brazilian": "SKIN+",
    "Radiance Light Therapy - Face": "SKIN+",
    "IPL Hair Removal - Brazilian": "SKIN+",
    "IPL Hair Removal - Full Legs": "SKIN+",
    "Infusion Facials (Anti Aging)": "SKIN+",
    "Acne Body Peel": "SKIN+",
    "Lipo Cell Belly": "SLIM+",
    "Control Lipo Cell Belly": "SLIM+",
    "IPL Hair Removal - Chin": "SKIN+",
    "IPL Hair Removal - Side Burn": "SKIN+",
    "Combo IPL Hair Removal - Upper Lip + Chin": "SKIN+",
    "IPL Hair Removal - Upper Lip": "SKIN+",
    "Hydrawhite Elbow": "SKIN+",
    "Mini Laser": "SKIN+",
    "IPL Hair Removal - Bikini Line": "SKIN+",
    "IPL Hair Removal - Snail Trail": "SKIN+",
    "IPL Hair Removal - Chest": "SKIN+",
    "Combo IPL Hair Removal - Underarms + Brazilian + Lower Legs": "SKIN+",
    "Combo IPL Hair Removal - Underarms + Brazilian + Full Legs": "SKIN+",
    "Radiance Light Therapy - Chest": "SKIN+",
    "IPL Hair Removal - Nipple": "SKIN+",
    "Radiance Light Therapy - Neck": "SKIN+",
    "IPL Hair Removal - Half Arms": "SKIN+",
    "IPL Hair Removal - Full Arms": "SKIN+",
    "IPL Hair Removal - Buttocks": "SKIN+",
    "IPL Hair Removal - Back": "SKIN+",
    "Combo IPL Hair Removal - Hands + Fingers": "SKIN+",
    "Combo IPL Hair Removal - Feet + Toes": "SKIN+",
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


def normalize_treatment(name):

    if name is None or (isinstance(name, float) and pd.isna(name)):
        return ""

    text_value = str(name).replace("\u2013", "-").replace("\u2014", "-")

    return re.sub(r"\s+", " ", text_value).strip().lower()


TREATMENT_BRAND_LOOKUP = {
    normalize_treatment(k): v for k, v in SKIN_PLUS_TREATMENT_BRAND.items()
}


def skin_plus_brands(treatments):
    """SKIN+ or SLIM+ per row, from the treatment name."""

    keys = treatments.map(normalize_treatment)
    brands = keys.map(TREATMENT_BRAND_LOOKUP).fillna(SKIN_PLUS_DEFAULT_BRAND)

    unmapped = sorted(
        {str(t) for t, k in zip(treatments, keys)
         if k and k not in TREATMENT_BRAND_LOOKUP}
    )

    if unmapped:
        log(f"  {len(unmapped)} treatment(s) not in the brand mapping, "
            f"set to {SKIN_PLUS_DEFAULT_BRAND}: {unmapped}")

    return brands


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


def read_appointments(engine, database, start_date, end_date):
    """One row per appointment treatment, come_date in [start, end]."""

    sql = f"""
        SELECT a.*, c.`{TREATMENT_COLUMN}`
        FROM `{database}`.`{SOURCE_TABLE}` a
        LEFT JOIN `{database}`.`appointment_treatments` b
            ON a.`id_appointments` = b.`appointment_id`
        LEFT JOIN `{database}`.`product_treatments` c
            ON b.`treatment_id` = c.`id_product_treatment`
        WHERE a.`{DATE_COLUMN}` >= :start_date
          AND a.`{DATE_COLUMN}` < :end_exclusive
    """
    params = {
        "start_date": start_date.isoformat(),
        "end_exclusive": (end_date + timedelta(days=1)).isoformat(),
    }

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
            else pd.DataFrame()
        )

    return with_retries(f"reading {database}.{SOURCE_TABLE}", run)


def extract_all(sources, run_ts, start_date, end_date):

    engine = make_engine()
    frames = []

    try:
        for source in sources:

            database, brand = source["database"], source["brand"]
            log(f"Extracting {database} ({brand}) | {DATE_COLUMN} "
                f"{start_date} to {end_date}")

            df = read_appointments(engine, database, start_date, end_date)
            df.columns = [bq_column_name(c) for c in df.columns]

            if df.empty:
                log(f"  {brand}: 0 rows")
                continue

            if KEY not in df.columns:
                raise RuntimeError(
                    f"{database}.{SOURCE_TABLE} has no {KEY} column"
                )

            if database in BRAND_BY_TREATMENT_DATABASES:
                brands = skin_plus_brands(df[TREATMENT_COLUMN])
                df.insert(0, "source_brand", brands.to_numpy())
                log(f"  brands: {brands.value_counts().to_dict()}")
            else:
                df.insert(0, "source_brand", brand)

            df.insert(0, "source_database", database)
            df["_extracted_at"] = run_ts

            log(f"  {brand}: {len(df):,} rows, "
                f"{df[KEY].nunique():,} appointments")

            frames.append(df)

    finally:
        engine.dispose()

    if not frames:
        return pd.DataFrame()

    return pd.concat(frames, ignore_index=True, sort=False)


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
    batch would be loaded as STRING and the INSERT would fail.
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
                    f"decimals. Change the column type in BigQuery first."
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


def validate(df):

    key_columns = ["source_database", KEY]
    null_keys = int(df[key_columns].isna().any(axis=1).sum())

    # An appointment repeats once per treatment, so the key is not unique.
    per_appointment = df.groupby(key_columns).size()
    multi = int((per_appointment > 1).sum())

    log(f"Validation | rows={len(df):,} | "
        f"appointments={len(per_appointment):,} | null_keys={null_keys} | "
        f"appointments_with_several_treatments={multi:,}")

    if null_keys:
        raise RuntimeError(f"appointments: null {tuple(key_columns)}")


# ============================================================
# 5. LOAD TO BIGQUERY
# ============================================================

def keep_table_alive(client, table_id):
    """Override any default table expiration set on the dataset."""

    table = client.get_table(table_id)
    table.expires = pd.Timestamp(TABLE_EXPIRATION).to_pydatetime()
    client.update_table(table, ["expires"])

    return client.get_table(table_id)


def range_filter(start_date, end_date):

    return (f"`{DATE_COLUMN}` BETWEEN DATE '{start_date.isoformat()}' "
            f"AND DATE '{end_date.isoformat()}'")


def create_table(client, df):
    """First run only: create the table from this batch."""

    log(f"{TARGET_TABLE} does not exist yet: creating it with "
        f"{len(df):,} rows")

    client.load_table_from_dataframe(
        df,
        TARGET_TABLE,
        job_config=bigquery.LoadJobConfig(
            write_disposition=bigquery.WriteDisposition.WRITE_EMPTY,
        ),
    ).result()

    keep_table_alive(client, TARGET_TABLE)


def replace_range(client, df, target, start_date, end_date):
    """
    Delete the range (and older rows of the same appointments) and insert
    the new rows, in one transaction.
    """

    sources = ", ".join(f"'{s['database']}'" for s in SOURCE_DATABASES)
    delete_range = f"""
        DELETE FROM `{TARGET_TABLE}`
        WHERE source_database IN ({sources})
          AND {range_filter(start_date, end_date)}
    """

    if df.empty:
        log("No appointments in the range: deleting the range only")
        job = client.query(delete_range)
        job.result()
        log(f"DELETE PASS | rows_deleted={job.num_dml_affected_rows or 0:,}")
        return

    df = coerce_to_schema(df, target.schema)

    existing = {f.name for f in target.schema}
    known_schema = [f for f in target.schema if f.name in df.columns]
    order = [f.name for f in known_schema]
    df = df[order + [c for c in df.columns if c not in existing]]

    log(f"Loading {len(df):,} rows into {STAGING_TABLE}")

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

    # Columns that appeared in Neosoft since the table was created
    for field in staging.schema:
        if field.name not in existing:
            log(f"  adding new column {field.name} {field.field_type}")
            client.query(
                f"ALTER TABLE `{TARGET_TABLE}` ADD COLUMN IF NOT EXISTS "
                f"`{field.name}` {field.field_type}"
            ).result()

    cols = ", ".join(f"`{f.name}`" for f in staging.schema)

    client.query(f"""
        BEGIN TRANSACTION;

        -- 1. the whole range
        {delete_range};

        -- 2. rows of the same appointments outside the range
        --    (appointment moved into the range from another date)
        DELETE FROM `{TARGET_TABLE}` AS T
        WHERE EXISTS (
            SELECT 1 FROM `{STAGING_TABLE}` AS S
            WHERE T.source_database = S.source_database
              AND T.`{KEY}` = S.`{KEY}`
        );

        -- 3. the new rows
        INSERT INTO `{TARGET_TABLE}` ({cols})
        SELECT {cols} FROM `{STAGING_TABLE}`;

        COMMIT TRANSACTION;
    """).result()

    appointments = len(df[["source_database", KEY]].drop_duplicates())

    log(f"REPLACE PASS | {TARGET_TABLE} | {start_date} to {end_date} | "
        f"appointments={appointments:,} | rows_inserted={len(df):,}")


# ============================================================
# 6. MAIN
# ============================================================

def parse_date(value):

    try:
        return date.fromisoformat(value)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"{value!r} is not a date like 2026-12-01"
        )


def parse_args():

    parser = argparse.ArgumentParser(
        description="Neosoft appointments -> BigQuery, by come_date range"
    )
    parser.add_argument(
        "--start-date", type=parse_date,
        help=f"First come_date to reload, YYYY-MM-DD "
             f"(default: {DEFAULT_DAYS - 1} days before today).",
    )
    parser.add_argument(
        "--end-date", type=parse_date,
        help="Last come_date to reload, YYYY-MM-DD (default: today).",
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Extract and validate, print a preview, do not load.",
    )
    return parser.parse_args()


def main():

    args = parse_args()
    run_ts = datetime.now(UTC_TZ)
    today = datetime.now(JAKARTA_TZ).date()

    end_date = args.end_date or today
    start_date = args.start_date or end_date - timedelta(days=DEFAULT_DAYS - 1)

    if start_date > end_date:
        raise RuntimeError(
            f"start date {start_date} is after end date {end_date}"
        )

    validate_environment()

    log(f"NEOSOFT APPOINTMENTS ETL START | UTC {run_ts.isoformat()} | "
        f"{DATE_COLUMN} {start_date} to {end_date}")

    client = bigquery.Client(project=PROJECT)

    try:
        target = client.get_table(TARGET_TABLE)
    except NotFound:
        target = None

    df = extract_all(SOURCE_DATABASES, run_ts, start_date, end_date)

    if not df.empty:
        df = transform(df, KEY)
        validate(df)

        log("Rows per brand: " + json.dumps(
            df["source_brand"].value_counts().to_dict()
        ))

    if args.dry_run:
        if not df.empty:
            if target is not None:
                df = coerce_to_schema(df, target.schema)
            print(df.dtypes.to_string())
            print(df.head(10).to_string())
        log("DRY RUN: nothing loaded")
        return

    if target is None:
        if df.empty:
            log("No appointments in the range and no table yet: nothing to do")
            return
        create_table(client, df)
    else:
        replace_range(client, df, target, start_date, end_date)

    log("NEOSOFT APPOINTMENTS ETL COMPLETED")


if __name__ == "__main__":

    try:
        main()
    except Exception as exc:
        log(f"NEOSOFT APPOINTMENTS ETL FAILED: {exc}")
        sys.exit(1)
