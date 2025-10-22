from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from minio import Minio
import pandas as pd
import psycopg2
from io import BytesIO

# =========================
# CONFIGURATIONS
# =========================
MINIO_CONF = {
    "endpoint": "minio:9000",
    "access_key": "minio",
    "secret_key": "minio123",
    "bucket": "stock-data",          # change to your actual bucket name
    "object_name": "stock_info.csv", # name of your CSV file in MinIO
    "secure": False
}

POSTGRES_CONF = {
    "host": "postgres",
    "database": "airflow",
    "user": "airflow",
    "password": "airflow",
    "port": 5432
}

TABLE_NAME = "stock_info"


# =========================
# TASK: Download CSV from MinIO and Load into PostgreSQL
# =========================
def load_csv_to_postgres():
    # Step 1: Connect to MinIO
    client = Minio(
    "minio:9000",
    access_key="minio",
    secret_key="minio123",
    secure=False                       
    )

    # Step 2: Download file from MinIO
    source_bucket = "transformed-data"
    source_object = "stock_prices_transformed.csv"

    response = client.get_object(source_bucket, source_object)
    df = pd.read_csv(response)
    print(df)

    # Step 3: Connect to PostgreSQL
    conn = psycopg2.connect(**POSTGRES_CONF)
    cur = conn.cursor()

    # Step 4: Create table if not exists
    create_table_sql = f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
        Ticker TEXT,
        Company_Name TEXT,
        Sector TEXT,
        PE_Ratio FLOAT,
        Beta FLOAT,
        Website TEXT,
        Industry TEXT,
        Exchange TEXT,
        Market_Cap FLOAT,
        Last_Price FLOAT,
        High_52_Week FLOAT,
        Low_52_Week FLOAT,
        Volume BIGINT,
        Average_Volume BIGINT,
        Open FLOAT,
        Bid FLOAT,
        Ask FLOAT,
        Change FLOAT,
        Price_Updated FLOAT
    );
    """
    cur.execute(create_table_sql)
    conn.commit()
    print("✅ Table created or verified")

    # Step 5: Insert data into PostgreSQL
    for _, row in df.iterrows():
        cur.execute(f"""
            INSERT INTO {TABLE_NAME} (
                Ticker, Company_Name, Sector, PE_Ratio, Beta, Website, Industry,
                Exchange, Market_Cap, Last_Price, High_52_Week, Low_52_Week,
                Volume, Average_Volume, Open, Bid, Ask, Change, Price_Updated
            )
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, tuple(row))
    conn.commit()
    cur.close()
    conn.close()
    print("Data inserted into PostgreSQL successfully")



with DAG(
    dag_id="minio_to_postgres_loader",
    start_date=datetime(2025, 10, 20),
    schedule_interval="@daily",
    catchup=False,
    tags=["minio", "postgres"]
) as dag:

    load_task = PythonOperator(
        task_id="load_csv_to_postgres",
        python_callable=load_csv_to_postgres
    )

    load_task
