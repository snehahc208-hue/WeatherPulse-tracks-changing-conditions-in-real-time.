from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, when
from pyspark.sql.types import IntegerType, StringType, StructField, StructType


TOPIC_NAME = "weather"
BOOTSTRAP_SERVERS = "localhost:9092"


def main():
    """Read weather records from Kafka and print alerts to the console."""
    print("[DEBUG] Creating SparkSession for structured streaming")
    spark = (
        SparkSession.builder.appName("WeatherSystem")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5",
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print("[DEBUG] SparkSession created successfully")

    weather_schema = StructType(
        [
            StructField("temperature", IntegerType(), True),
            StructField("humidity", IntegerType(), True),
            StructField("rainfall", IntegerType(), True),
            StructField("city", StringType(), True),
        ]
    )
    print(f"[DEBUG] Using schema: {weather_schema.simpleString()}")

    print(
        f"[INFO] Starting Kafka stream read from {BOOTSTRAP_SERVERS} "
        f"on topic '{TOPIC_NAME}'"
    )
    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC_NAME)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed_df = kafka_df.selectExpr("CAST(value AS STRING) AS json_data").select(
        from_json(col("json_data"), weather_schema).alias("weather")
    )

    weather_df = parsed_df.select("weather.*").withColumn(
        "alert",
        when(col("temperature") > 40, "Heat Alert")
        .when(col("rainfall") > 10, "Heavy Rain Alert")
        .when(col("humidity") > 80, "High Humidity Alert")
        .otherwise("Normal"),
    )

    print("[DEBUG] Streaming query configured, writing output to console")
    query = (
        weather_df.writeStream.outputMode("append")
        .format("console")
        .option("truncate", False)
        .start()
    )

    print("[INFO] Waiting for streaming query to terminate")
    query.awaitTermination()


if __name__ == "__main__":
    main()
