import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object NycTaxiETL {

  def main(args: Array[String]): Unit = {

    if (args.length != 2) {
      System.err.println("Usage: NycTaxiETL <input_path> <output_path>")
      System.exit(1)
    }

    val spark = SparkSession.builder()
      .appName("NYC Taxi ETL")
      .getOrCreate()

    val inputPath = args(0)
    val outputPath = args(1)

    val rawDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(inputPath)

    val cleanedDF = rawDF
      .filter(col("trip_distance") > 0)
      .filter(col("fare_amount") > 0)
      .withColumn("pickup_date", to_date(col("pickup_datetime")))

    val aggDF = cleanedDF
      .groupBy(col("pickup_date"))
      .agg(
        count("*").alias("total_trips"),
        round(sum("fare_amount"), 2).alias("total_revenue"),
        round(avg("trip_distance"), 2).alias("avg_trip_distance")
      )
      .orderBy(col("pickup_date"))

    aggDF.write
      .mode("overwrite")
      .parquet(outputPath)

    spark.stop()
  }
}
