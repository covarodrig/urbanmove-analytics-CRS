import os
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, count, sum as ssum, avg, round as sround


def main():
    spark = SparkSession.builder.appName("NYC Taxi ETL").getOrCreate()

    input_path = "/data/raw/yellow_tripdata_2021-01.parquet"
    output_path = os.environ["OUTPUT_PATH"]  # OJO: ahora es LOCAL (ej. /tmp/...)

    df = spark.read.parquet(input_path)

    date_col = "tpep_pickup_datetime" if "tpep_pickup_datetime" in df.columns else "pickup_datetime"

    start_ts = datetime(2021, 1, 1)
    end_ts = datetime(2021, 2, 1)

    df = (
        df.filter(col(date_col).isNotNull() & (col(date_col) >= start_ts) & (col(date_col) < end_ts))
          .filter(
              col("trip_distance").isNotNull()
              & col("fare_amount").isNotNull()
              & (col("trip_distance") > 0)
              & (col("trip_distance") < 100)
              & (col("fare_amount") > 0)
              & (col("fare_amount") < 500)
          )
    )

    agg = (
        df.groupBy(to_date(col(date_col)).alias("pickup_date"))
          .agg(
              count("*").alias("total_trips"),
              sround(ssum("fare_amount"), 2).alias("total_revenue"),
              sround(avg("trip_distance"), 2).alias("avg_trip_distance"),
              sround(avg("fare_amount"), 2).alias("avg_fare"),
          )
          .orderBy("pickup_date")
    )

    agg.write.mode("overwrite").parquet(output_path)

    spark.stop()


if __name__ == "__main__":
    main()

