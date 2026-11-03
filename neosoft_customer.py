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
    """Menginisialisasi koneksi ke ClickHouse."""
    conn = BaseHook.get_connection("dw_clickhouse_dev_neosoft")
    return Client(
        host=conn.host,
        port=conn.port or 9000,
        user=conn.login or "default",
        password=conn.password or "",
        database=conn.schema or "default",
    )

def clean_df_for_clickhouse(df: pd.DataFrame) -> pd.DataFrame:
    # 1. Konversi tipe waktu murni (Timedelta) menjadi String
    for col in df.select_dtypes(include=['timedelta64[ns]']).columns:
        df[col] = df[col].astype(str).replace(['NaT', 'nan', '<NA>'], None)
        
    # 2. Deteksi Cerdas untuk Integer yang berubah jadi Float
    for col in df.select_dtypes(include=['float64', 'float32']).columns:
        if (df[col].dropna() % 1 == 0).all():
            df[col] = df[col].astype('Int64')

    # 3. Ubah semua format kosong bawaan Numpy/Pandas menjadi None standar Python
    df = df.replace({np.nan: None, pd.NaT: None})
    
    # 4. (Opsional) Jika masih ada string 'nan' yang lolos
    df = df.replace({'nan': None})
    
    return df

def extract_and_load(table_name: str, db_name: str, pk_col: str = "id"):
    """
    Ekstrak data dari MySQL, terapkan housekeeping (deduplikasi), dan load ke ClickHouse.
    """
    logger.info(f"Memulai proses sinkronisasi untuk tabel: {table_name}")

    mysql_hook = MySqlHook(mysql_conn_id=f'{db_name}')
    ch_client = get_clickhouse_client()

    # 1. Extract data dari MySQL
    sql_extract = f"SELECT * FROM {table_name}"
    df_mysql = mysql_hook.get_pandas_df(sql_extract)

    if df_mysql.empty:
        logger.info(f"Tidak ada data ditemukan di tabel MySQL: {table_name}")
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

    # 3. Load ke ClickHouse
    df_new_records = clean_df_for_clickhouse(df_new_records)
    if not df_new_records.empty:
        df_new_records = df_new_records.drop(columns=['is_married'], errors='ignore')
        df_new_records = df_new_records.where(pd.notnull(df_new_records), None)
        
        records_to_insert = df_new_records.to_dict('records')
        columns_str = ", ".join(df_new_records.columns)
        
        insert_query = f"INSERT INTO dev_neosoft.{table_name} ({columns_str}) VALUES"
        ch_client.execute(insert_query, records_to_insert)
        
        logger.info(f"Berhasil meload {len(df_new_records)} baris ke tabel {table_name}")
    else:
        logger.info(f"Tidak ada record baru untuk diload ke tabel {table_name} setelah proses housekeeping.")


# --- TASK DEFINITION (Dynamic untuk Looping) ---
@task
def process_table(table_name: str, db_name: str, pk_col: str):
    extract_and_load(table_name=table_name, db_name=db_name, pk_col=pk_col)


# --- DAG DEFINITION ---
@dag(
    dag_id="neosoft_customers",
    description="DAG penarikan data dari MySQL Neosoft (Multi-Schema) Tentang Customers menuju ClickHouse dengan Housekeeping",
    start_date=pendulum.datetime(2026, 7, 22, tz="Asia/Jakarta"),
    schedule="40 1 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["NEOSOFT", "CUSTOMERS", "MULTI-SCHEMA"],
    default_args={"owner": "tm-fadel"},
)
def load_data_neosoft_customer():

    # Looping untuk setiap database menggunakan TaskGroup
    for db_name in SOURCE_DATABASES:
        with TaskGroup(group_id=f"process_{db_name}") as db_group:
            
            # 1. Master & Lookup Tables
            t_religions = process_table.override(task_id="sync_religions")(table_name="religions", db_name=db_name, pk_col="id")
            t_greetings = process_table.override(task_id="sync_greetings")(table_name="greetings", db_name=db_name, pk_col="id")
            t_occupations = process_table.override(task_id="sync_occupations")(table_name="occupations", db_name=db_name, pk_col="id")
            t_marketing = process_table.override(task_id="sync_marketing_sources")(table_name="marketing_sources", db_name=db_name, pk_col="id_marketing_source")

            # 2. Location Tables
            t_provinces = process_table.override(task_id="sync_new_provinces")(table_name="new_provinces", db_name=db_name, pk_col="id")
            t_cities = process_table.override(task_id="sync_cities")(table_name="cities", db_name=db_name, pk_col="id")
            t_districts = process_table.override(task_id="sync_districts")(table_name="districts", db_name=db_name, pk_col="id")
            t_villages = process_table.override(task_id="sync_villages")(table_name="villages", db_name=db_name, pk_col="id")

            # 3. Core Entity Tables
            t_users = process_table.override(task_id="sync_users")(table_name="users", db_name=db_name, pk_col="id")
            t_outlets = process_table.override(task_id="sync_outlets")(table_name="outlets", db_name=db_name, pk_col="id_outlet")
            t_customers = process_table.override(task_id="sync_customers")(table_name="customers", db_name=db_name, pk_col="id_customer")

            # 4. Relational/Mapping Tables
            t_cust_outlets = process_table.override(task_id="sync_customer_outlets")(table_name="customer_outlets", db_name=db_name, pk_col="id_customer_outlet")
            t_cust_relations = process_table.override(task_id="sync_customer_relationships")(table_name="customer_relationships", db_name=db_name, pk_col="id")

            # --- SETTING DEPENDENCIES DI DALAM TASKGROUP ---
            master_tasks = [t_religions, t_greetings, t_occupations, t_marketing, t_users, t_outlets]
            location_flow = t_provinces >> t_cities >> t_districts >> t_villages
            mapping_tasks = [t_cust_outlets, t_cust_relations]

            master_tasks >> t_customers
            location_flow >> t_customers
            t_customers >> mapping_tasks


# Inisialisasi DAG
load_data_neosoft_customer()