from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    LongType,
    StringType,
    StructField,
    StructType,
)


INPUT_FILE = "data/trip_updates_test.json"

WINDOW_DURATION = "5 minutes"
SLIDE_DURATION = "1 minute"

MAX_DELAY_SECONDS = 120 * 60
ON_TIME_TOLERANCE_SECONDS = 60


def create_spark_session():
    """Create the local Spark session used by the speed-layer prototype."""

    spark = (
        SparkSession.builder
        .appName("PublicTransportSpeedLayer")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


def create_trip_update_schema():
    """Define the fields required from the GTFS-Realtime trip updates."""

    stop_schema = StructType([
        StructField("stop_id", StringType(), True),
        StructField("stop_sequence", LongType(), True),
        StructField("arrival_delay", LongType(), True),
        StructField("arrival_time", LongType(), True),
        StructField("departure_delay", LongType(), True),
        StructField("departure_time", LongType(), True),
    ])

    return StructType([
        StructField("event_type", StringType(), True),
        StructField("entity_id", StringType(), True),
        StructField("trip_id", StringType(), True),
        StructField("route_id", StringType(), True),
        StructField("start_time", StringType(), True),
        StructField("start_date", StringType(), True),
        StructField("timestamp", LongType(), True),
        StructField(
            "stop_updates",
            ArrayType(stop_schema),
            True
        ),
        StructField("ingested_at", StringType(), True),
    ])


def load_trip_updates(spark):
    """Load the archived newline-delimited GTFS-Realtime JSON."""

    schema = create_trip_update_schema()

    return (
        spark.read
        .schema(schema)
        .json(INPUT_FILE)
        .filter(F.col("event_type") == "trip_update")
    )


def prepare_delay_records(trip_updates):
    """Convert trip updates into validated stop-level delay records."""

    exploded = (
        trip_updates
        .withColumn(
            "event_time",
            F.to_timestamp(
                F.from_unixtime(F.col("timestamp"))
            )
        )
        .withColumn(
            "stop_update",
            F.explode("stop_updates")
        )
    )

    delay_records = (
        exploded
        .withColumn(
            "delay_seconds",
            F.coalesce(
                F.col("stop_update.arrival_delay"),
                F.col("stop_update.departure_delay")
            )
        )
        .select(
            "event_time",
            "route_id",
            "trip_id",
            F.col("stop_update.stop_id").alias("stop_id"),
            "delay_seconds"
        )
    )

    return delay_records


def apply_quality_filter(delay_records):
    """Remove missing and extreme delay observations."""

    return delay_records.filter(
        F.col("delay_seconds").isNotNull()
        & (F.col("delay_seconds") <= MAX_DELAY_SECONDS)
        & (F.col("delay_seconds") >= -MAX_DELAY_SECONDS)
    )

def calculate_trip_delays(valid_delays):
    """Calculate one representative average delay for each trip."""

    return (
        valid_delays
        .groupBy(
            "event_time",
            "route_id",
            "trip_id"
        )
        .agg(
            F.avg("delay_seconds").alias(
                "trip_delay_seconds"
            ),
            F.max("delay_seconds").alias(
                "trip_max_delay_seconds"
            ),
            F.count("*").alias(
                "stop_observations"
            )
        )
    )
def calculate_window_analytics(trip_delays):
    """Calculate route statistics over five-minute sliding windows."""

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
            F.count("*").alias(
                "trip_updates"
            ),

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
            ).alias(
                "delayed_trips"
            ),

            F.sum("stop_observations").alias(
                "stop_observations"
            )
        )
    )


def main():
    spark = create_spark_session()

    print("=" * 75)
    print("Spark Public Transport Speed Layer")
    print("=" * 75)

    trip_updates = load_trip_updates(spark)

    print(f"Trip updates loaded : {trip_updates.count()}")

    delay_records = prepare_delay_records(trip_updates)

    print(f"Stop observations   : {delay_records.count()}")

    missing_delays = delay_records.filter(
        F.col("delay_seconds").isNull()
    ).count()

    extreme_delays = delay_records.filter(
        F.col("delay_seconds").isNotNull()
        & (
            (F.col("delay_seconds") > MAX_DELAY_SECONDS)
            | (F.col("delay_seconds") < -MAX_DELAY_SECONDS)
        )
    ).count()

    valid_delays = apply_quality_filter(delay_records)
    trip_delays = calculate_trip_delays(valid_delays)

    print(f"Trip delay records  : {trip_delays.count()}")
    print(f"Missing delays      : {missing_delays}")
    print(f"Extreme delays      : {extreme_delays}")
    print(f"Valid observations  : {valid_delays.count()}")

    window_results = calculate_window_analytics(
    trip_delays
    )

    print("\nTop Delayed Route Windows")
    print("-" * 75)

    (
        window_results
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
        .orderBy(
            F.col("average_delay_seconds").desc()
        )
        .select(
            "window",
            "route_id",
            "trip_updates",
            "stop_observations",
            "average_delay_minutes",
            "maximum_delay_minutes",
            "delayed_trips"
        )
        .show(20, truncate=False)
    )

    spark.stop()


if __name__ == "__main__":
    main()