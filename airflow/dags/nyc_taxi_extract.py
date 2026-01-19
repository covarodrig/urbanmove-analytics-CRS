from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="nyc_taxi_extract",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["extract", "nyc", "taxi"]
) as dag:

    download_parquet = BashOperator(
        task_id="download_parquet",
        bash_command=(
            "mkdir -p /data/raw && "
            "curl -L "
            "-o /data/raw/yellow_tripdata_2021-01.parquet "
            "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2021-01.parquet"
        ),
    )
