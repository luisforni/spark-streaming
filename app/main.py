import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    DoubleType,
    TimestampType,
)

KAFKA_BOOTSTRAP = "kafka:9092"
KAFKA_TOPIC = "iot.sensors"

SPARK_MASTER_URL = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077")
APP_NAME = os.getenv("APP_NAME", "spark-iot-streaming")

DATA_PATH = os.getenv("DATA_PATH", "/data/iot/processed.parquet")
CHECKPOINT_PATH = os.getenv("CHECKPOINT_PATH", "/data/checkpoints/iot")


def create_spark_session() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName(APP_NAME)
        .master(SPARK_MASTER_URL)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def main():
    spark = create_spark_session()

    schema = StructType(
        [
            StructField("sensor_id", IntegerType(), True),
            StructField("temperature", DoubleType(), True),
            StructField("humidity", DoubleType(), True),
            # timestamp viene como epoch (float) desde sensor-service
            StructField("timestamp", DoubleType(), True),
        ]
    )

    # Leer de Kafka
    raw_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    # value es binario → string → JSON
    json_df = raw_df.selectExpr("CAST(value AS STRING) as json_str")

    parsed_df = (
        json_df.select(from_json(col("json_str"), schema).alias("data"))
        .select("data.*")
    )

    # Convertir timestamp epoch → timestamp real
    from pyspark.sql.functions import from_unixtime

    processed_df = parsed_df.withColumn(
        "timestamp", from_unixtime(col("timestamp")).cast(TimestampType())
    )

    # Aquí podrías añadir agregaciones, ventanas, etc.
    # Por ahora, solo persistimos el stream tal cual.

    query = (
        processed_df.writeStream.outputMode("append")
        .format("parquet")
        .option("path", DATA_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
