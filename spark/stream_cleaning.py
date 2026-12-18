"""Spark Structured Streaming job (runs inside the 'spark' container).

network-flows (raw JSON)  ->  clean + normalise  ->  clean-flows
                          ->  10-second window stats (flows, attacks, dropped rows) -> console
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))  # project root

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

from config import FEATURES, LOG_BOUNDS, MAX_ABS, TOPIC_CLEAN, TOPIC_RAW

BOOTSTRAP = "kafka:9092"

SCHEMA = StructType(
    [StructField("flow_id", LongType()), StructField("ts", DoubleType()),
     StructField("label", IntegerType()), StructField("attack", StringType()),
     StructField("family", StringType()), StructField("cls", IntegerType()), StructField("site", IntegerType())]
    + [StructField(c, DoubleType()) for c in FEATURES]
)


def parse(raw):
    """Kafka value (JSON text) -> typed columns. NaN/Infinity tokens are accepted, then filtered."""
    return (raw.select(F.from_json(F.col("value").cast("string"), SCHEMA,
                                   {"allowNonNumericNumbers": "true"}).alias("d"))
            .select("d.*"))


def is_valid():
    """Cleaning rule: no missing, NaN, infinite or absurd values."""
    cond = F.col("flow_id").isNotNull() & F.col("label").isNotNull() & F.col("cls").isNotNull()
    for c in FEATURES:
        cond = cond & F.col(c).isNotNull() & ~F.isnan(c) & (F.abs(F.col(c)) < MAX_ABS)
    return cond


def clean_features(parsed):
    """Drop invalid rows, then normalise: min(log1p(max(x, 0)) / LOG_BOUNDS[c], 1) (same as ml_utils.clean_transform)."""
    return parsed.where(is_valid()).select(
        "flow_id", "ts", "label", "attack", "family", "cls", "site",
        F.col("dst_port").cast("int").alias("port"),   # raw port kept for the dashboard
        *[F.least(F.log1p(F.greatest(F.col(c), F.lit(0.0))) / F.lit(LOG_BOUNDS[c]), F.lit(1.0)).alias(c)
          for c in FEATURES],
    )


def window_stats(parsed):
    """Traffic statistics per 10-second window: number of flows, dropped rows, attacks."""
    return (parsed.withColumn("event_time", F.col("ts").cast("timestamp"))
            .withWatermark("event_time", "30 seconds")
            .groupBy(F.window("event_time", "10 seconds"))
            .agg(F.count("*").alias("flows"),
                 F.sum(F.when(is_valid(), 0).otherwise(1)).alias("dropped"),
                 F.sum("label").alias("attacks"))
            .withColumn("attack_ratio", F.round(F.col("attacks") / F.col("flows"), 3)))


def main():
    spark = (SparkSession.builder.appName("ids-stream-cleaning")
             .config("spark.sql.shuffle.partitions", "3").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", BOOTSTRAP)
           .option("subscribe", TOPIC_RAW)
           .option("startingOffsets", "latest")
           .option("failOnDataLoss", "false")
           .load())
    parsed = parse(raw)
    features = clean_features(parsed)

    # each site keeps its own partition of clean-flows: partition = site (one FL client per partition)
    (features.select(F.col("flow_id").cast("string").alias("key"),
                     F.col("site").alias("partition"),
                     F.to_json(F.struct(*features.columns)).alias("value"))
     .writeStream.format("kafka")
     .option("kafka.bootstrap.servers", BOOTSTRAP)
     .option("topic", TOPIC_CLEAN)
     .option("checkpointLocation", "/tmp/checkpoints/clean")
     .outputMode("append")
     .start())

    (window_stats(parsed).writeStream.format("console")
     .outputMode("update")
     .option("truncate", "false")
     .option("checkpointLocation", "/tmp/checkpoints/stats")
     .start())

    print("Spark streaming job started: network-flows -> clean-flows")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
