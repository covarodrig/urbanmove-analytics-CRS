# UrbanMove Analytics NYC Taxi ETL - January 2021 only (Airflow + Spark + Postgres)

Pipeline ETL con Airflow (orquestación), Spark (transformaciones) y Postgres (almacenamiento de KPIs) ejecutándose en Docker.

## Arquitectura

- **Postgres**: base de datos destino (tabla de KPIs).
- **Spark Standalone (master/worker)**: computación y escritura de Parquet.
- **Airflow**: DAGs para ejecutar transformaciones y publicar resultados.

## Estructura del repositorio

```text
.
├─ airflow/
│  ├─ dags/
│  │  ├─ nyc_taxi_extract.py
│  │  └─ nyc_taxi_transform.py
│  └─ logs/
├─ spark/
│  └─ jobs/
│     ├─ nyc_taxi_etl.py
│     └─ load_kpis_to_postgres.py
├─ sql/
│  └─ upsert_kpis.sql
├─ data/
│  ├─ raw/
│  └─ curated/
├─ docker-compose.yml
├─ Dockerfile
└─ .env (no)
