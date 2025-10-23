from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from minio import Minio
import pandas as pd
import psycopg2
from io import BytesIO
import os
import yfinance as yf


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

def extract_load(**context):
    
    

    # List of tickers
    tickers = [
        "AAPL"
        , "MSFT"
        #, "GOOGL", "AMZN"
        #, "META", "TSLA", "NVDA", "BRK-B", "JPM", "JNJ",
        # "V", "UNH", "PG", "MA", "HD", "XOM", "LLY", "ABBV", "MRK", "PEP"
        # "AVGO", "COST", "KO", "ADBE", "CSCO", "TMO", "WMT", "ACN", "CVX", "MCD",
        # "DHR", "NKE", "AMD", "CRM", "TXN", "AMGN", "QCOM", "UNP", "LIN", "INTC",
        # "NEE", "LOW", "MS", "GS", "PM", "UPS", "BMY", "HON", "IBM", "SBUX",
        # "RTX", "BLK", "CAT", "GE", "DE", "ISRG", "AMAT", "SPGI", "PLD", "SYK",
        # "NOW", "CB", "MDT", "TGT", "LRCX", "ELV", "ADI", "MO", "MU", "PGR",
        # "C", "ZTS", "USB", "REGN", "ADP", "MDLZ", "VRTX", "T", "BKNG", "GM",
        # "F", "APD", "GILD", "FDX", "KLAC", "PANW", "CSX", "GD", "ATVI", "MNST",
        # "EA", "AON", "MAR", "ROST", "AEP", "KMB", "ORLY", "IDXX", "ROK", "AZO",
        # "ECL", "MET", "HCA", "PSA", "EXC", "KMI", "PCAR", "CTAS", "PAYX", "HPQ"
    ]

    data = []

    for ticker in tickers:
        try:
            info = yf.Ticker(ticker).info
            data.append({
                "Ticker": ticker,
                "Company Name": info.get("shortName"),
                "Sector": info.get("sector"),
                "P/E Ratio": info.get("trailingPE"),
                "Beta": info.get("beta"),
                "Website": info.get("website"),
                "Industry": info.get("industry"),
                "Exchange": info.get("exchange"),
                "Market Cap": info.get("marketCap"),
                "Last Price": info.get("regularMarketPreviousClose"),
                "52-Week High": info.get("fiftyTwoWeekHigh"),
                "52-Week Low": info.get("fiftyTwoWeekLow"),
                "Volume": info.get("regularMarketVolume"),
                "Average Volume": info.get("averageVolume"),
                "Open": info.get("regularMarketOpen"),
                "Bid": info.get("bid"),
                "Ask": info.get("ask"),
                "Change": info.get("regularMarketChange")
            })
        except Exception:
            data.append({
                "Ticker": ticker,
                "Company Name": None,
                "Sector": None,
                "P/E Ratio": None,
                "Beta": None
            })

    # Convert to DataFrame
    df = pd.DataFrame(data)
    
    csv_buffer = BytesIO()
    df.to_csv(csv_buffer, index=False)
    csv_buffer.seek(0)

    # ✅ 3. Connect to MinIO
    client = Minio(
    "minio:9000",
    access_key="minio",
    secret_key="minio123",
    secure=False                        # Set True if using HTTPS
    )
    

   
    bucket_name = "raw-data"
    if not client.bucket_exists(bucket_name):
        client.make_bucket(bucket_name)

    
    file_name = "stock_prices.csv"
    client.put_object(
        bucket_name,
        file_name,
        data=csv_buffer,
        length=csv_buffer.getbuffer().nbytes,
        content_type="text/csv"
    )
    


with DAG(
    "extarc_API_Minio",
    default_args=default_args,
    description="Ingest data from API and load to Minio",
    schedule_interval="@daily",
    start_date=datetime(2025, 6, 6),
    catchup=False,
    tags=["ETL", "minio", "yfinance"],
) as dag:

    task_ingest = PythonOperator(
        task_id="ingest_to_minio",
        python_callable=extract_load,
    )
    
    Tranform_minio = TriggerDagRunOperator(
        task_id="trigger_dag_b",
        trigger_dag_id="TRansform_minio_"  # <-- DAG ID of DAG B
    )

    
    task_ingest >> Tranform_minio

