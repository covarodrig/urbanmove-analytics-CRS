from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

default_args = {
    "owner": "urbanmove",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="nyc_taxi_transform",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
) as dag:

    local_staging = "/data/curated/_staging/nyc_taxi_daily/{{ ts_nodash }}"
    final_path = "/data/curated/nyc_taxi_daily"

    prepare_local = BashOperator(
        task_id="prepare_local",
        bash_command=f"""
        set -e
        rm -rf "{local_staging}"
        mkdir -p "{local_staging}"
        """,
    )

    spark_transform = SparkSubmitOperator(
        task_id="spark_transform",
        conn_id="spark_default",
        application="/opt/spark/jobs/nyc_taxi_etl.py",
        name="nyc-taxi-etl",
        verbose=False,
        env_vars={"OUTPUT_PATH": local_staging},
        conf={
            "spark.speculation": "false",
            "spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version": "2",
        },
    )

    publish = BashOperator(
        task_id="publish",
        bash_command=f"""
        set -euo pipefail

        STG="{local_staging}"
        FINAL="{final_path}"
        BACKUP="/data/curated/_staging/_backup/nyc_taxi_daily__$(date +%Y%m%d%H%M%S)"

        # 1) valida staging
        test -f "$STG/_SUCCESS"
        test -n "$(find "$STG" -maxdepth 2 -type f -name "*.parquet" -print -quit)"

        # 2) backup final
        if [ -d "$FINAL" ]; then
          mkdir -p "$(dirname "$BACKUP")"
          mv "$FINAL" "$BACKUP"
        fi

        # 3) publica (mv dentro del mismo FS => atómico)
        mv "$STG" "$FINAL"

        # 4) valida final
        test -f "$FINAL/_SUCCESS"
        test -n "$(find "$FINAL" -maxdepth 2 -type f -name "*.parquet" -print -quit)"

        # 5) si todo ok, limpia backup
        if [ -d "$BACKUP" ]; then
          rm -rf "$BACKUP"
        fi

        echo "OK: publicado en $FINAL"
        """,
    )

    load_to_postgres_stg = SparkSubmitOperator(
        task_id="load_to_postgres_stg",
        conn_id="spark_default",
        application="/opt/spark/jobs/load_kpis_to_postgres.py",
        name="load-nyc-taxi-kpis-staging",
        verbose=False,
        env_vars={
            "PG_HOST": "postgres",
            "PG_PORT": "5432",
            "PG_DB": "airflow",
            "PG_USER": "airflow",
            "PG_PASS": "airflow",
            "SRC_PATH": final_path,
            "STG_TBL": "nyc_taxi_daily_kpis_stg",
        },
        packages="org.postgresql:postgresql:42.7.3",
    )

    upsert_postgres = BashOperator(
        task_id="upsert_postgres",
        bash_command=r"""
        set -euo pipefail
        export PGPASSWORD="airflow"
        psql -h postgres -U airflow -d airflow -v ON_ERROR_STOP=1 -f /opt/airflow/sql/upsert_kpis.sql
        echo "OK: upsert en public.nyc_taxi_daily_kpis"
        """,
    )

    prepare_local >> spark_transform >> publish >> load_to_postgres_stg >> upsert_postgres
