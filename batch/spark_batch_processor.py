"""
Spark batch processing job for historical public transport analytics.

The job reads raw realtime records collected from the TFI feed,
extracts trip update information and produces route-level historical
delay statistics.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


INPUT_PATH = "data/batch_input"
OUTPUT_PATH = "data/batch_output"

DELAY_THRESHOLD_SECONDS = 60


def create_spark_session():
    """Create the Spark session used by the batch processing job."""

    return (
        SparkSession.builder
        .appName("PublicTransportBatchProcessor")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def load_trip_updates(spark):
    """Load raw transport records and keep Trip Update events."""

    raw_data = spark.read.json(INPUT_PATH)

    return raw_data.filter(
        F.col("event_type") == "trip_update"
    )


def prepare_stop_observations(trip_updates):
    """Expand the nested stop updates into individual observations."""

    return (
        trip_updates
        .filter(F.col("route_id").isNotNull())
        .filter(F.col("route_id") != "")
        .withColumn("stop_update", F.explode("stop_updates"))
        .select(
            "route_id",
            "trip_id",
            "start_date",
            "timestamp",
            F.col("stop_update.stop_id").alias("stop_id"),
            F.col("stop_update.stop_sequence").alias("stop_sequence"),
            F.col("stop_update.arrival_delay").alias("arrival_delay_seconds"),
            F.col("stop_update.departure_delay").alias("departure_delay_seconds"),
        )
    )


def calculate_route_analytics(stop_observations):
    """Calculate historical delay statistics for each route."""

    return (
        stop_observations
        .groupBy("route_id")
        .agg(
            F.countDistinct("trip_id").alias("trip_count"),
            F.count("*").alias("stop_observations"),
            F.round(
                F.avg("arrival_delay_seconds") / 60.0,
                2,
            ).alias("average_delay_minutes"),
            F.round(
                F.max("arrival_delay_seconds") / 60.0,
                2,
            ).alias("maximum_delay_minutes"),
            F.sum(
                F.when(
                    F.col("arrival_delay_seconds") > DELAY_THRESHOLD_SECONDS,
                    1,
                ).otherwise(0)
            ).alias("delayed_stop_observations"),
        )
        .orderBy(F.desc("average_delay_minutes"))
    )


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 75)
    print("Public Transport Historical Batch Analytics")
    print("=" * 75)
    print(f"Input directory : {INPUT_PATH}")
    print(f"Output directory: {OUTPUT_PATH}")
    print("=" * 75)

    try:
        trip_updates = load_trip_updates(spark)
        stop_observations = prepare_stop_observations(trip_updates)
        route_analytics = calculate_route_analytics(stop_observations)

        print()
        print("Historical Route Analytics")
        print("-" * 75)

        route_analytics.show(30, truncate=False)

        (
            route_analytics
            .write
            .mode("overwrite")
            .parquet(OUTPUT_PATH)
        )

        print()
        print(f"Batch analytics saved to: {OUTPUT_PATH}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()