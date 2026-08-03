import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from streaming.spark_speed_layer import create_trip_update_schema


STREAM_INPUT = "data/stream_input"
CHECKPOINT_DIR = "data/checkpoints/speed_layer"

WINDOW_DURATION = "5 minutes"
SLIDE_DURATION = "1 minute"
WATERMARK_DURATION = "2 minutes"

ON_TIME_TOLERANCE_SECONDS = 60
MAX_DELAY_SECONDS = 120 * 60


def create_spark_session():
    """Create the Spark session for the realtime speed layer."""

    spark = (
    SparkSession.builder
    .appName("PublicTransportStructuredStreaming")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


def read_trip_update_stream(spark):
    """Watch the input directory for new GTFS-Realtime JSON files."""

    schema = create_trip_update_schema()

    return (
        spark.readStream
        .schema(schema)
        .json(STREAM_INPUT)
        .filter(F.col("event_type") == "trip_update")
    )


def prepare_streaming_trip_delays(trip_updates):
    """
    Calculate one representative delay value for each incoming
    trip-update record without using a stateful aggregation.
    """

    records = trip_updates.withColumn(
        "event_time",
        F.to_timestamp(
            F.from_unixtime(F.col("timestamp"))
        )
    )

    records = records.withColumn(
        "valid_delays",
        F.filter(
            F.transform(
                F.col("stop_updates"),
                lambda stop: F.coalesce(
                    stop["arrival_delay"],
                    stop["departure_delay"]
                )
            ),
            lambda delay: (
                delay.isNotNull()
                & (delay <= MAX_DELAY_SECONDS)
                & (delay >= -MAX_DELAY_SECONDS)
            )
        )
    )

    records = records.withColumn(
        "stop_observations",
        F.size("valid_delays")
    )

    records = records.filter(
        F.col("stop_observations") > 0
    )

    records = records.withColumn(
        "trip_delay_seconds",
        F.aggregate(
            F.col("valid_delays"),
            F.lit(0.0),
            lambda total, delay:
                total + delay.cast("double")
        ) / F.col("stop_observations")
    )

    records = records.withColumn(
        "trip_max_delay_seconds",
        F.array_max("valid_delays")
    )

    return records.select(
        "event_time",
        "timestamp",
        "route_id",
        "trip_id",
        "trip_delay_seconds",
        "trip_max_delay_seconds",
        "stop_observations"
    )

def remove_duplicate_trip_updates(trip_delays):
    """
    Remove duplicate copies of the same GTFS trip observation.

    The trip ID identifies the journey while the source timestamp
    distinguishes updates received at different times.
    """

    return (
        trip_delays
        .withWatermark(
            "event_time",
            WATERMARK_DURATION
        )
        .dropDuplicatesWithinWatermark([
            "trip_id",
            "timestamp"
        ])
    )
def calculate_streaming_windows(trip_delays):
    """Aggregate trip delays using event-time sliding windows."""

    return (
        trip_delays
        
        .groupBy(
            F.window(
                F.col("event_time"),
                WINDOW_DURATION,
                SLIDE_DURATION
            ),
            F.col("route_id")
        )
        .agg(
            F.count("*").alias("trip_updates"),

            F.avg("trip_delay_seconds").alias(
                "average_delay_seconds"
            ),

            F.max("trip_max_delay_seconds").alias(
                "maximum_delay_seconds"
            ),

            F.sum(
                F.when(
                    F.col("trip_delay_seconds")
                    > ON_TIME_TOLERANCE_SECONDS,
                    1
                ).otherwise(0)
            ).alias("delayed_trips"),

            F.sum("stop_observations").alias(
                "stop_observations"
            )
        )
    )


def prepare_output(window_results):
    """Prepare readable fields for the streaming output."""

    return (
        window_results
        .withColumn(
            "window_start",
            F.col("window.start")
        )
        .withColumn(
            "window_end",
            F.col("window.end")
        )
        .withColumn(
            "average_delay_minutes",
            F.round(
                F.col("average_delay_seconds") / 60,
                2
            )
        )
        .withColumn(
            "maximum_delay_minutes",
            F.round(
                F.col("maximum_delay_seconds") / 60,
                2
            )
        )
        .select(
            "window_start",
            "window_end",
            "route_id",
            "trip_updates",
            "stop_observations",
            "average_delay_minutes",
            "maximum_delay_minutes",
            "delayed_trips"
        )
    )
def write_speed_batch(batch_df, batch_id):
    """Store each processed streaming batch as Parquet files."""

    if batch_df.isEmpty():
        print(f"Batch {batch_id}: no new route analytics.")
        return

    print(f"Batch {batch_id}: saving processed route analytics...")

    (
        batch_df
        .write
        .mode("append")
        .parquet("data/speed_output")
    )

    print(f"Batch {batch_id}: saved successfully.")

def main():
    os.makedirs(STREAM_INPUT, exist_ok=True)
    os.makedirs(CHECKPOINT_DIR, exist_ok=True)

    spark = create_spark_session()

    print("=" * 75)
    print("Public Transport Structured Streaming Speed Layer")
    print("=" * 75)
    print(f"Input directory : {STREAM_INPUT}")
    print(f"Window          : {WINDOW_DURATION}")
    print(f"Slide           : {SLIDE_DURATION}")
    print(f"Watermark       : {WATERMARK_DURATION}")
    print()
    print("Waiting for incoming Trip Update files...")
    print("Press Ctrl+C to stop.")
    print("=" * 75)

    trip_updates = read_trip_update_stream(spark)

    # One delay value is calculated directly from each incoming trip record.
    # This avoids a stateful trip-level groupBy before the window aggregation.
    trip_delays = prepare_streaming_trip_delays(
    trip_updates
    )

    unique_trip_delays = remove_duplicate_trip_updates(
        trip_delays
    )

    window_results = calculate_streaming_windows(
        unique_trip_delays
    )

    output = prepare_output(
        window_results
    )

    query = (
    output.writeStream
    .outputMode("update")
    .foreachBatch(write_speed_batch)
    .option(
        "checkpointLocation",
        CHECKPOINT_DIR
    )
    .trigger(processingTime="10 seconds")
    .start()
    )

    try:
        query.awaitTermination()

    except KeyboardInterrupt:
        print("\nStopping Structured Streaming...")

        query.stop()
        spark.stop()

        print("Streaming stopped successfully.")


if __name__ == "__main__":
    main()