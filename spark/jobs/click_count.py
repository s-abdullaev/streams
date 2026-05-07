"""
Spark Structured Streaming job: count clicks from Kafka in 1-minute
windows.

Pipeline (DataFrame API, micro-batch):

    readStream(kafka 'clicks-spark')
        |
        v
    add a processing-time timestamp column
        |
        v
    groupBy(window(ts, "1 minute", "10 seconds")).count()
        |
        v
    writeStream -> console (visible via spark-worker logs)

Concepts illustrated:
  * Kafka source for Spark (same topic abstraction Flink uses, but
    a different engine consumes it - Kafka is engine-agnostic)
  * Structured Streaming = DataFrame API + incremental micro-batch
    execution. The same code shape works for batch and streaming.
  * Sliding window over processing time: the "current count over
    the last 1 minute, refreshed every 10 seconds".

Why Spark for this? In practice teams use Spark Structured Streaming
when they already use Spark for batch ETL and want one engine for
both. For sub-second-latency event-by-event work, Flink is usually
the better fit because it is a native streaming engine; Spark is
fundamentally micro-batch.

Run with (from the host):
    docker compose exec spark-master spark-submit \
        --master spark://spark-master:7077 \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
        /opt/spark-jobs/click_count.py
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, current_timestamp, window


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("click-count-1min")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # SOURCE: Kafka topic 'clicks-spark'. 'startingOffsets=latest'
    # means we only see clicks published after the job starts -
    # convenient for live demos.
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "clicks-spark")
        .option("startingOffsets", "latest")
        .load()
    )

    # PIPELINE: tag each record with the time we read it, then bucket
    # into sliding windows. We don't need the click payload itself -
    # just a row count per window.
    counts = (
        raw
        .withColumn("ts", current_timestamp())
        .groupBy(window(col("ts"), "1 minute", "10 seconds"))
        .agg(count("*").alias("clicks"))
    )

    # SINK: console output. Each micro-batch prints a fresh table
    # showing every active window and its current count.
    query = (
        counts.writeStream
        .outputMode("update")
        .format("console")
        .option("truncate", False)
        .trigger(processingTime="10 seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
