import os
from pyspark.sql import SparkSession

def main():
    PG_HOST = os.environ.get("PG_HOST", "postgres")
    PG_PORT = os.environ.get("PG_PORT", "5432")
    PG_DB   = os.environ.get("PG_DB", "airflow")
    PG_USER = os.environ.get("PG_USER", "airflow")
    PG_PASS = os.environ.get("PG_PASS", "airflow")

    SRC_PATH = os.environ.get("SRC_PATH", "/data/curated/nyc_taxi_daily")
    STG_TBL  = os.environ.get("STG_TBL", "nyc_taxi_daily_kpis_stg")

    jdbc_url = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
    props = {"user": PG_USER, "password": PG_PASS, "driver": "org.postgresql.Driver"}

    spark = SparkSession.builder.appName("load-nyc-taxi-kpis-staging").getOrCreate()

    df = spark.read.parquet(SRC_PATH)

    df = df.selectExpr(
        "cast(pickup_date as date) as pickup_date",
        "cast(total_trips as bigint) as total_trips",
        "cast(total_revenue as decimal(18,2)) as total_revenue",
        "cast(avg_trip_distance as decimal(10,2)) as avg_trip_distance",
        "cast(avg_fare as decimal(10,2)) as avg_fare"
    )

    df.write.mode("overwrite").jdbc(jdbc_url, STG_TBL, properties=props)

    spark.stop()
    print(f"OK: staging escrito en public.{STG_TBL}")

if __name__ == "__main__":
    main()
