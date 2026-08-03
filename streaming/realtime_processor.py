from datetime import datetime, timezone


ON_TIME_TOLERANCE_SECONDS = 60


def classify_delay(delay_seconds):
    """Classify a stop update as early, on time, or delayed."""

    if delay_seconds is None:
        return "unknown"

    if delay_seconds > ON_TIME_TOLERANCE_SECONDS:
        return "delayed"

    if delay_seconds < -ON_TIME_TOLERANCE_SECONDS:
        return "early"

    return "on_time"


def process_vehicle_position(record):
    """Extract useful information from a vehicle-position event."""

    source_timestamp = record.get("timestamp")
    ingested_at = record.get("ingested_at")

    ingestion_latency = None

    if source_timestamp and ingested_at:
        source_time = datetime.fromtimestamp(
            source_timestamp,
            tz=timezone.utc
        )

        ingestion_time = datetime.fromisoformat(ingested_at)

        ingestion_latency = (
            ingestion_time - source_time
        ).total_seconds()

    return {
        "event_type": "vehicle_position",
        "vehicle_id": record.get("vehicle_id"),
        "route_id": record.get("route_id"),
        "trip_id": record.get("trip_id"),
        "latitude": record.get("latitude"),
        "longitude": record.get("longitude"),
        "source_timestamp": source_timestamp,
        "ingestion_latency_seconds": ingestion_latency
    }


def process_trip_update(record):
    """Summarise delay information from one trip-update event."""

    stop_updates = record.get("stop_updates", [])

    delays = []

    for stop in stop_updates:
        delay = stop.get("arrival_delay")

        if delay is None:
            delay = stop.get("departure_delay")

        if delay is not None:
            delays.append(delay)

    if delays:
        average_delay = sum(delays) / len(delays)
        maximum_delay = max(delays)
    else:
        average_delay = None
        maximum_delay = None

    return {
        "event_type": "trip_update",
        "route_id": record.get("route_id"),
        "trip_id": record.get("trip_id"),
        "stop_count": len(stop_updates),
        "average_delay_seconds": average_delay,
        "maximum_delay_seconds": maximum_delay,
        "delay_status": classify_delay(average_delay)
    }


def process_record(record):
    """Send a realtime record to the correct processor."""

    event_type = record.get("event_type")

    if event_type == "vehicle_position":
        return process_vehicle_position(record)

    if event_type == "trip_update":
        return process_trip_update(record)

    return None

if __name__ == "__main__":
    import json

    test_file = "data/trip_updates_test.json"

    processed_count = 0

    with open(test_file, "r") as file:
        for line in file:
            record = json.loads(line)

            result = process_record(record)

            if result:
                print(result)
                processed_count += 1

            if processed_count == 5:
                break

    print(f"\nProcessed {processed_count} records successfully.")