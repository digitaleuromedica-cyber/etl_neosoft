import logging
import pendulum
import pandas as pd
import numpy as np
from airflow.sdk import Variable, dag, task
from airflow.sdk.bases.hook import BaseHook
from airflow.providers.mysql.hooks.mysql import MySqlHook
from clickhouse_driver import Client
from airflow.utils.task_group import TaskGroup

logger = logging.getLogger(__name__)

# Daftar database MariaDB looping
SOURCE_DATABASES = ['neosoft_esc_mariadb', 'neosoft_hairlab_mariadb', 'neosoft_skinlab_mariadb']

# --- HELPER FUNCTIONS ---
def get_clickhouse_client() -> Client:
    conn = BaseHook.get_connection("dw_clickhouse_dev_neosoft")
    return Client(
        host=conn.host,
        port=conn.port or 9000,
        user=conn.login or "default",
        password=conn.password or "",
        database=conn.schema or "default",
    )

def clean_df_for_clickhouse(df: pd.DataFrame) -> pd.DataFrame:
    for col in df.select_dtypes(include=['timedelta64[ns]']).columns:
        df[col] = df[col].astype(str).replace(['NaT', 'nan', '<NA>'], None)
        
    for col in df.select_dtypes(include=['float64', 'float32']).columns:
        if (df[col].dropna() % 1 == 0).all():
            df[col] = df[col].astype('Int64')

    df = df.replace({np.nan: None, pd.NaT: None})
    df = df.replace({'nan': None})
    return df

def extract_and_load(table_name: str, db_name: str, pk_col: str = "id"):
    """
    Ekstrak data dari MySQL, terapkan housekeeping (deduplikasi), dan load ke ClickHouse.
    """
    logger.info(f"Memulai proses sinkronisasi untuk tabel: {table_name} dari database {db_name}")    
    mysql_hook = MySqlHook(mysql_conn_id=f'{db_name}')
    ch_client = get_clickhouse_client()

    # 1. Extract data dari MySQL
    sql_extract = f"SELECT * FROM {table_name}"
    df_mysql = mysql_hook.get_pandas_df(sql_extract)

    if df_mysql.empty:
        logger.info(f"Tidak ada data ditemukan di tabel {table_name}")
        return

    # 2. Housekeeping (Mencegah Duplikasi)
    try:
        query_existing = f"SELECT {pk_col} FROM dev_neosoft.{table_name}"
        existing_data = ch_client.execute(query_existing)
        existing_ids = [row[0] for row in existing_data]
    except Exception as e:
        logger.warning(f"Tabel {table_name} mungkin belum ada atau gagal ditarik dari ClickHouse. Error: {e}")
        existing_ids = []

    if existing_ids:
        initial_row_count = len(df_mysql)
        df_new_records = df_mysql[~df_mysql[pk_col].isin(existing_ids)].copy()
        filtered_count = initial_row_count - len(df_new_records)
        logger.info(f"Housekeeping: {filtered_count} record duplikat dibuang. {len(df_new_records)} record baru akan diload.")
    else:
        df_new_records = df_mysql.copy()
        logger.info(f"Tidak ada record existing. Full load sebanyak {len(df_new_records)} baris.")

    df_new_records = clean_df_for_clickhouse(df_new_records)    
    if not df_new_records.empty:
        df_new_records = df_new_records.where(pd.notnull(df_new_records), None)
        records_to_insert = df_new_records.to_dict('records')
        columns_str = ", ".join(df_new_records.columns)
        
        insert_query = f"INSERT INTO dev_neosoft.{table_name} ({columns_str}) VALUES"
        ch_client.execute(insert_query, records_to_insert)
        logger.info(f"Berhasil meload {len(df_new_records)} baris ke tabel {table_name} dari {db_name}")
    else:
        logger.info(f"Tidak ada record baru untuk diload ke tabel {table_name} ({db_name}) setelah proses housekeeping.")


# --- TASK DEFINITION ---
@task
def process_table(table_name: str, db_name: str, pk_col: str):
    extract_and_load(table_name=table_name, db_name=db_name, pk_col=pk_col)


# --- DAG DEFINITION ---
@dag(
    dag_id="neosoft_anamnesas",
    description="DAG penarikan data dari MySQL Neosoft (Multi-Schema) Tentang Anamnesas (Rekam Medis) menuju ClickHouse dengan Housekeeping",
    start_date=pendulum.datetime(2026, 7, 22, tz="Asia/Jakarta"),
    schedule="30 1 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["NEOSOFT", "ANAMNESAS", "MULTI-SCHEMA"],
    default_args={"owner": "tm-fadel"},
)
def load_data_neosoft_anamnesas():

    for db_name in SOURCE_DATABASES:
        with TaskGroup(group_id=f"process_{db_name}") as db_group:
            
            # 1. Master Data (Katalog/Referensi Dasar)
            t_intentions = process_table.override(task_id="sync_intentions")(table_name="intentions", db_name=db_name, pk_col="id")
            t_diagnosas = process_table.override(task_id="sync_anamnesa_diagnosas")(table_name="anamnesa_diagnosas", db_name=db_name, pk_col="id")
            t_packages = process_table.override(task_id="sync_packages")(table_name="packages", db_name=db_name, pk_col="id_package")
            t_products = process_table.override(task_id="sync_product_treatments")(table_name="product_treatments", db_name=db_name, pk_col="id_product_treatment")
            t_items = process_table.override(task_id="sync_items")(table_name="items", db_name=db_name, pk_col="id")

            # 2. Core Entity Data (Data Transaksi Utama)
            t_anamnesas = process_table.override(task_id="sync_anamnesas")(table_name="anamnesas", db_name=db_name, pk_col="id_anamnesa")

            # 3. Detail Data (Item per Transaksi)
            t_details = process_table.override(task_id="sync_anamnesa_details")(table_name="anamnesa_details", db_name=db_name, pk_col="id_anamnesa_detail")

            # 4. Bill of Materials / Logs Detail
            t_boms = process_table.override(task_id="sync_anamnesa_boms")(table_name="anamnesa_boms", db_name=db_name, pk_col="id")

            # --- SETTING DEPENDENCIES DI DALAM TASKGROUP ---            
            master_tasks = [t_intentions, t_diagnosas, t_packages, t_products, t_items]
            
            master_tasks >> t_anamnesas >> t_details >> t_boms

# Inisialisasi DAG
load_data_neosoft_anamnesas()