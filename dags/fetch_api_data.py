from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import psycopg2
import os

def fetch_and_store():
    # Example API
    url = "https://api.polygon.io/v3/reference/tickers?market=stocks&active=true&order=asc&limit=100&sort=ticker&apiKey=S60kk1r2pgg7lO33RzCq4K7206TTbZco"
    response = requests.get(url)
    data = response.json()

    # Handle the API response structure correctly
    if "results" in data:
        records = data["results"]
    elif isinstance(data, list):
        records = data
    else:
        records = [data]

    print(f"Fetched {len(records)} records && connecting to database")

    conn = psycopg2.connect(
        host="postgresDBAir",
        database="postgres",
        user="postgres",
        password="postgres",
        port="5432"
    )
    cur = conn.cursor()

    print("Connected to database and fetching data")
    cur.execute("""
        CREATE TABLE IF NOT EXISTS stock_tickers (
            id SERIAL PRIMARY KEY,
            ticker VARCHAR(20),
            name TEXT,
            market VARCHAR(50),
            locale VARCHAR(10),
            primary_exchange VARCHAR(50),
            type VARCHAR(10),
            active BOOLEAN,
            currency_name VARCHAR(20),
            cik VARCHAR(20),
            composite_figi VARCHAR(30),
            share_class_figi VARCHAR(30),
            last_updated_utc TIMESTAMP
        );
    """)

    print("Table created successfully.... inserting into table stock_tickers")
    for record in records:
        cur.execute("""
                    INSERT INTO stock_tickers (ticker, name, market, locale, primary_exchange, type, active,
                                               currency_name, cik, composite_figi, share_class_figi, last_updated_utc)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
                    """, (
                        record.get("ticker"),
                        record.get("name"),
                        record.get("market"),
                        record.get("locale"),
                        record.get("primary_exchange"),
                        record.get("type"),
                        record.get("active"),
                        record.get("currency_name"),
                        record.get("cik"),
                        record.get("composite_figi"),
                        record.get("share_class_figi"),
                        record.get("last_updated_utc"),
                    )
                    )
    conn.commit()
    cur.close()
    conn.close()
    print(f"Successfully inserted {len(records)} records")


default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
}

with DAG(
    dag_id='fetch_data_for_airflow',
    default_args=default_args,
    schedule_interval='*/1 * * * *',  # every 1 minute
    start_date=datetime(2025, 1, 1),
    catchup=False,
) as dag:
    fetch_task = PythonOperator(
        task_id='fetch_and_store',
        python_callable=fetch_and_store
    )
