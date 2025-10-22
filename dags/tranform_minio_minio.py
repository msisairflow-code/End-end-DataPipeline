from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime, timedelta
from minio import Minio
import pandas as pd
import psycopg2
from io import BytesIO
import os



default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def transform_minio(**context):
    client = Minio(
    "minio:9000",
    access_key="minio",
    secret_key="minio123",
    secure=False                        # Set True if using HTTPS
    )


    source_bucket = "raw-data"
    source_object = "stock_prices.csv"

    response = client.get_object(source_bucket, source_object)
    df = pd.read_csv(response)


    df["Price_Updated"] = df["Last Price"] * 1.10


    target_bucket = "transformed-data"
    target_object = "stock_prices_transformed.csv"

    # Create bucket if not exists
    if not client.bucket_exists(target_bucket):
        client.make_bucket(target_bucket)

    # Convert dataframe to CSV in memory
    csv_buffer = BytesIO()
    df.to_csv(csv_buffer, index=False)
    csv_buffer.seek(0)

    # Upload to MinIO
    client.put_object(
        target_bucket,
        target_object,
        data=csv_buffer,
        length=csv_buffer.getbuffer().nbytes,
        content_type="text/csv"
    )
    
with DAG(
    "TRansform_minio_",
    default_args=default_args,
    description="TRansform and load back into minio",
    schedule_interval="@daily",
    start_date=datetime(2025, 6, 6),
    catchup=False,
    tags=["ETL", "minio", "minio"],
) as dag:

    task_transform = PythonOperator(
        task_id="Transform_minio",
        python_callable=transform_minio,
    )
    
    Transfer_postgres = TriggerDagRunOperator(
        task_id="trigger_dag_b",
        trigger_dag_id="minio_to_postgres_loader"  # <-- DAG ID of DAG B
    )

    
    task_transform >>Transfer_postgres



