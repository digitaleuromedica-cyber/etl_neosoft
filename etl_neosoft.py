import argparse
import json
import os
import sys
import time
from datetime import time as dt_time
from datetime import timedelta, timezone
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

SKIN_PLUS_DB = "neosoft_skin_plus"
SKIN_PLUS_DEFAULT_BRAND = "SKIN+"
SKIN_PLUS_SLIM_ONLY_BRAND = "SKIN+ SLIM+"
OUTLET_COLUMN_BY_TABLE = {
    "outlets": "id_outlet",
    "customer_outlets": "outlet_id",
    "customers": "origin_outlet_id",
    "appointments": "outlet_id",
    "anamnesas": "outlet_id",
}
_outlet_brand_cache = None

GROUPS = {
    "anamnesa": [
        ("intentions", "id"),
        ("anamnesa_diagnosas", "id"),
        ("packages", "id_package"),
        ("product_treatments", "id_product_treatment"),
        ("items", "id"),
        ("anamnesas", "id_anamnesa"),
        ("anamnesa_details", "id_anamnesa_detail"),
        ("anamnesa_boms", "id"),
    ],
    "customer": [
        ("religions", "id"),
        ("greetings", "id"),
        ("occupations", "id"),
        ("marketing_sources", "id_marketing_source"),
        ("new_provinces", "id"),
        ("cities", "id"),
        ("districts", "id"),
        ("villages", "id"),
        ("users", "id"),
        ("outlets", "id_outlet"),
        ("customers", "id_customer"),
        ("customer_outlets", "id_customer_outlet"),
        ("customer_relationships", "id"),
    ],
    "appointment": [
        ("appointment_color", "id"),
        ("rooms", "id_room"),
        ("appointment_purpose", "id"),
        ("therapists", "id_therapist"),
        ("appointments", "id_appointments"),
        ("appointment_therapists", "id_appointment_therapists"),
        ("log_appointments", "id_log_appointment"),
        ("log_appointment_therapists", "id"),
    ],
}

SENSITIVE_COLUMNS = {
    ("users", "password"),
    ("users", "api_token"),
    ("users", "remember_token"),
    ("users", "pin"),
    ("customers", "password"),
}

INT_TYPES = {"int", "bigint", "smallint", "mediumint", "tinyint"}
FLOAT_TYPES = {"float", "double"}
STRING_TYPES = {
    "char", "varchar", "tinytext", "text", "mediumtext", "longtext",
    "enum", "set", "json",
}
DATE_TYPES = {"date"}
DATETIME_TYPES = {"datetime", "timestamp"}
TIME_TYPES = {"time"}


BQ_TYPE_ALIASES = {
    "INT64": "INTEGER",
    "FLOAT64": "FLOAT",
    "BOOL": "BOOLEAN",
}


def normalize_bq_type(field_type):
    field_type = field_type.upper()
    return BQ_TYPE_ALIASES.get(field_type, field_type)


def log(message):
    print(message, flush=True)


def build_engine(database):
    url = URL.create(
        "mysql+pymysql",
        username=NEOSOFT_USER,
        password=NEOSOFT_PASSWORD,
        host=NEOSOFT_HOST,
        port=NEOSOFT_PORT,
        database=database,
    )
    return create_engine(url, pool_pre_ping=True, pool_recycle=1800)


def get_skin_plus_outlet_brand_map(engines):
    global _outlet_brand_cache
    if _outlet_brand_cache is not None:
        return _outlet_brand_cache

    engine = engines[SKIN_PLUS_DB]
    df = pd.read_sql_query(
        "SELECT id_outlet, outlet_name FROM outlets", engine
    )
    mapping = {}
    for row in df.itertuples(index=False):
        outlet_name = str(row.outlet_name).lower()
        is_slim_only = "slim+" in outlet_name and "skin+" not in outlet_name
        mapping[row.id_outlet] = (
            SKIN_PLUS_SLIM_ONLY_BRAND
            if is_slim_only
            else SKIN_PLUS_DEFAULT_BRAND
        )
    _outlet_brand_cache = mapping
    return mapping


def resolve_skin_plus_brand(df, table, outlet_brand_map):
    outlet_column = OUTLET_COLUMN_BY_TABLE.get(table)
    if not outlet_column or outlet_column not in df.columns:
        return pd.Series(SKIN_PLUS_DEFAULT_BRAND, index=df.index)

    brands = df[outlet_column].map(outlet_brand_map)
    return brands.fillna(SKIN_PLUS_DEFAULT_BRAND)


def map_type(data_type):
    data_type = data_type.lower()
    if data_type in INT_TYPES:
        return "INT64"
    if data_type in FLOAT_TYPES:
        return "FLOAT64"
    if data_type in DATE_TYPES:
        return "DATE"
    if data_type in DATETIME_TYPES:
        return "TIMESTAMP"
    if data_type in TIME_TYPES:
        return "STRING"
    if data_type in STRING_TYPES:
        return "STRING"
    if data_type in {"blob", "tinyblob", "mediumblob", "longblob", "binary", "varbinary"}:
        return "BYTES"
    raise RuntimeError(f"Tipe data belum didukung: {data_type}")


def get_columns(engine, database, table):
    query = text("""
        SELECT column_name, data_type
        FROM information_schema.columns
        WHERE table_schema = :database
          AND table_name = :table
        ORDER BY ordinal_position
    """)
    with engine.connect() as conn:
        rows = conn.execute(
            query, {"database": database, "table": table}
        ).all()

    columns = [
        (row[0], row[1])
        for row in rows
        if (table, row[0]) not in SENSITIVE_COLUMNS
    ]
    if not columns:
        raise RuntimeError(f"Tabel {database}.{table} tidak ditemukan atau tanpa kolom.")
    return columns


def get_columns_all_databases(engines, table):
    reference = get_columns(
        engines[SOURCE_DATABASES[0]["database"]],
        SOURCE_DATABASES[0]["database"],
        table,
    )
    reference_names = [name for name, _ in reference]

    for source in SOURCE_DATABASES[1:]:
        current = get_columns(engines[source["database"]], source["database"], table)
        current_names = [name for name, _ in current]
        if current_names != reference_names:
            raise RuntimeError(
                f"Struktur kolom {table} berbeda di {source['database']}. "
                "Samakan schema sebelum load."
            )
    return reference


def build_bq_schema(columns):
    fields = [
        bigquery.SchemaField("source_database", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("source_brand", "STRING", mode="REQUIRED"),
    ]
    fields.extend(
        bigquery.SchemaField(name, map_type(data_type))
        for name, data_type in columns
    )
    fields.append(bigquery.SchemaField("_extracted_at", "TIMESTAMP", mode="REQUIRED"))
    return fields


def get_target_schema(client, table_id):
    try:
        table = client.get_table(table_id)
    except NotFound as exc:
        raise RuntimeError(
            f"Tabel target {table_id} belum ada. Jalankan DDL Neosoft terlebih dahulu."
        ) from exc
    return [(field.name, field.field_type) for field in table.schema]


def sanitize_date(value):
    if value is None or pd.isna(value):
        return None
    if hasattr(value, "year") and value.year < 1:
        return None
    if isinstance(value, str) and value.startswith("0000"):
        return None
    return value


def format_time(value):
    if value is None or pd.isna(value):
        return None
    if isinstance(value, timedelta):
        total_seconds = int(value.total_seconds())
        sign = "-" if total_seconds < 0 else ""
        total_seconds = abs(total_seconds)
        hours, remainder = divmod(total_seconds, 3600)
        minutes, seconds = divmod(remainder, 60)
        return f"{sign}{hours:02d}:{minutes:02d}:{seconds:02d}"
    if isinstance(value, dt_time):
        return value.strftime("%H:%M:%S")
    return str(value)


def normalize_json(value):
    if value is None or pd.isna(value):
        return None
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False)
    return str(value)


def normalize_string(value):
    if value is None or pd.isna(value):
        return None
    return str(value)


def normalize_dataframe(df, columns):
    for name, data_type in columns:
        data_type = data_type.lower()

        if data_type in DATETIME_TYPES:
            series = pd.to_datetime(
                df[name].apply(sanitize_date), errors="coerce"
            )
            if getattr(series.dt, "tz", None) is None:
                series = series.dt.tz_localize(JAKARTA_TZ)
            df[name] = series.dt.tz_convert(UTC_TZ)
        elif data_type in DATE_TYPES:
            series = pd.to_datetime(
                df[name].apply(sanitize_date), errors="coerce"
            )
            df[name] = series.dt.date
        elif data_type in TIME_TYPES:
            df[name] = df[name].apply(format_time)
        elif data_type in INT_TYPES:
            df[name] = pd.to_numeric(df[name], errors="coerce").astype("Int64")
        elif data_type in FLOAT_TYPES:
            df[name] = pd.to_numeric(df[name], errors="coerce").astype("float64")
        elif data_type == "json":
            df[name] = df[name].apply(normalize_json)
        else:
            df[name] = df[name].apply(normalize_string)

    df = df.replace({pd.NA: None, pd.NaT: None})
    df = df.where(pd.notnull(df), None)
    return df


def load_table(engines, table, pk, client, no_load=False):
    columns = get_columns_all_databases(engines, table)
    column_names = [name for name, _ in columns]
    select_columns = ", ".join(f"`{name}`" for name in column_names)

    frames = []
    source_counts = {}
    for source in SOURCE_DATABASES:
        database = source["database"]
        log(f"  Extract {database}.{table}...")
        df_source = pd.read_sql_query(
            f"SELECT {select_columns} FROM `{database}`.`{table}`",
            engines[database],
        )
        source_counts[database] = len(df_source)
        df_source["source_database"] = database

        if database == SKIN_PLUS_DB:
            outlet_brand_map = get_skin_plus_outlet_brand_map(engines)
            df_source["source_brand"] = resolve_skin_plus_brand(
                df_source, table, outlet_brand_map
            )
        else:
            df_source["source_brand"] = source["brand"]

        frames.append(df_source)

    df = pd.concat(frames, ignore_index=True, sort=False)
    df["_extracted_at"] = pd.Timestamp.now(tz="UTC")
    df = df[
        ["source_database", "source_brand"]
        + column_names
        + ["_extracted_at"]
    ]
    df = normalize_dataframe(df, columns)

    total_source = sum(source_counts.values())
    log(f"  {table}: source={source_counts} total={total_source}")

    if not df.empty:
        duplicate_count = int(
            df.duplicated(subset=["source_database", pk], keep=False).sum()
        )
        if duplicate_count:
            raise RuntimeError(
                f"{table}: ada {duplicate_count} baris dengan primary key duplikat "
                f"(source_database, {pk})."
            )

    if no_load:
        return total_source

    target_id = f"{DATASET_ID}.{table}"
    expected_schema = [
        (f.name, normalize_bq_type(f.field_type))
        for f in build_bq_schema(columns)
    ]
    actual_schema = [
        (name, normalize_bq_type(field_type))
        for name, field_type in get_target_schema(client, target_id)
    ]
    if actual_schema != expected_schema:
        raise RuntimeError(
            f"Schema target {target_id} berbeda dengan schema ETL. "
            f"Expected={expected_schema} Actual={actual_schema}"
        )

    if df.empty:
        client.query(f"TRUNCATE TABLE `{target_id}`").result()
        log(f"  {table}: source kosong, target dikosongkan.")
    else:
        job_config = bigquery.LoadJobConfig(
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            schema=build_bq_schema(columns),
        )
        load_job = client.load_table_from_dataframe(
            df, target_id, job_config=job_config
        )
        load_job.result()
        log(f"  {table}: loaded {load_job.output_rows} rows ke {target_id}.")

    client.query(
        f"ALTER TABLE `{target_id}` SET OPTIONS "
        f"(expiration_timestamp = TIMESTAMP '{TABLE_EXPIRATION}')"
    ).result()

    target_count = list(
        client.query(f"SELECT COUNT(*) AS c FROM `{target_id}`").result()
    )[0][0]
    if target_count != total_source:
        raise RuntimeError(
            f"{table}: count target ({target_count}) != source ({total_source})."
        )

    return total_source


def run_group(group, engines, client, no_load=False):
    tables = GROUPS[group]
    log(f"\n=== Group: {group} ({len(tables)} tables) ===")
    failures = []
    total_rows = 0

    for table, pk in tables:
        try:
            total_rows += load_table(
                engines, table, pk, client, no_load=no_load
            )
        except Exception as exc:
            failures.append((table, str(exc)))
            log(f"  ERROR {table}: {exc}")

    log(f"Group {group}: total source rows={total_rows}, failures={len(failures)}")
    if failures:
        for table, error in failures:
            log(f"  - {table}: {error}")
        raise SystemExit(1)


def main():
    parser = argparse.ArgumentParser(
        description="Neosoft MariaDB -> BigQuery ETL (full refresh)"
    )
    parser.add_argument(
        "--group",
        choices=["anamnesa", "customer", "appointment", "all"],
        default="all",
    )
    parser.add_argument("--no-load", action="store_true")
    args = parser.parse_args()

    if not (NEOSOFT_HOST and NEOSOFT_USER and NEOSOFT_PASSWORD):
        raise SystemExit(
            "Set env NEOSOFT_MYSQL_HOST, NEOSOFT_MYSQL_USER, NEOSOFT_MYSQL_PASSWORD"
        )

    t0 = time.time()
    engines = {
        source["database"]: build_engine(source["database"])
        for source in SOURCE_DATABASES
    }
    client = None if args.no_load else bigquery.Client()

    groups = (
        ["anamnesa", "customer", "appointment"]
        if args.group == "all"
        else [args.group]
    )

    try:
        for group in groups:
            run_group(group, engines, client, no_load=args.no_load)
    finally:
        for engine in engines.values():
            engine.dispose()

    log(f"\nSelesai dalam {(time.time() - t0) / 60:.1f} menit.")


if __name__ == "__main__":
    main()
