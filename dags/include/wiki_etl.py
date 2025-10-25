from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator
import pendulum
from datetime import timedelta
# from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import Variable

import requests
import os
import gzip
import shutil

URL = "https://dumps.wikimedia.org/other/pageviews/2025/2025-10/pageviews-20251023-160000.gz"
DATA_DIR = "/opt/airflow/data"
os.makedirs(DATA_DIR, exist_ok=True)


def download_file():
    local_gz = os.path.join(DATA_DIR, "pageviews-20251023-160000.gz")
    response = requests.get(URL, stream=True)
    response.raise_for_status()

    with open(local_gz, "wb") as f:
        shutil.copyfileobj(response.raw, f)

    print(f"Downloaded file saved to: {local_gz}")
    return local_gz


def extract_gzip_file():
    gz_path = os.path.join(DATA_DIR, "pageviews-20251023-160000.gz")
    extracted_file = os.path.join(DATA_DIR, "pageviews-20251023-160000.txt")

    with gzip.open(gz_path, "rb") as f_in:
        with open(extracted_file, "wb") as f_out:
            shutil.copyfileobj(f_in, f_out)

    print(f"Extracted file saved to: {extracted_file}")
    return extracted_file




def insert_into_postgres():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    pg_hook = PostgresHook(postgres_conn_id="postgres_default")
    file_path = os.path.join(DATA_DIR, "company_mentions.txt")

    if not os.path.exists(file_path):
        raise FileNotFoundError(f"{file_path} not found. Ensure previous tasks ran successfully.")

    rows_to_insert = []
    with open(file_path, "r") as f:
        for line in f:
            parts = line.strip().split()
            if len(parts) != 4:
                continue
            project, article, requests, bytes_sent = parts
            rows_to_insert.append((project, article, int(requests), int(bytes_sent)))

    if not rows_to_insert:
        print("No valid company mentions found.")
        return

    create_table_sql = """
    CREATE TABLE IF NOT EXISTS wikimedia_company_mentions (
        id SERIAL PRIMARY KEY,
        project TEXT,
        article TEXT,
        requests INTEGER,
        bytes_sent BIGINT,
        inserted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    pg_hook.run(create_table_sql)

    pg_hook.insert_rows(
        table="wikimedia_company_mentions",
        rows=rows_to_insert,
        target_fields=["project", "article", "requests", "bytes_sent"]
    )

    print(f"Inserted {len(rows_to_insert)} rows into wikimedia_company_mentions table.")

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="wikimedia_pageviews_to_postgres",
    default_args=default_args,
    description="Fetch, extract, analyze Wikimedia pageviews data, and store in Postgres",
    schedule=None,
    start_date=pendulum.datetime(2025, 10, 23, 0, 0, 0),
    catchup=False,
    tags=["wikimedia", "postgres", "pipeline"],
) as dag:

    download_task = PythonOperator(
        task_id="download_wikimedia_data",
        python_callable=download_file,
    )

    extract_task = PythonOperator(
        task_id="extract_gzip_file",
        python_callable=extract_gzip_file,
    )

    extract_occurrences = BashOperator(
        task_id="extract_company_mentions",
        bash_command=(
            f"grep -Ei 'Amazon|Apple|Google|Facebook|Microsoft' {DATA_DIR}/pageviews-20251023-160000.txt "
            f"> {DATA_DIR}/company_mentions.txt && "
            f"echo 'Extracted mentions saved to {DATA_DIR}/company_mentions.txt'"
        ),
    )

    insert_task = PythonOperator(
        task_id="insert_into_postgres",
        python_callable=insert_into_postgres,
    )

    download_task >> extract_task >> extract_occurrences >> insert_task
