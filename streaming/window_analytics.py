import json
from collections import defaultdict
from datetime import datetime, timezone

WINDOW_MINUTES = 5
TOP_ROUTES = 5

ON_TIME_TOLERANCE_SECONDS = 60
MAX_DELAY_SECONDS = 120 * 60
def get_event_time(record):
    """Convert the GTFS timestamp into a UTC datetime."""

    timestamp = record.get("timestamp")

    if not timestamp:
        return None

    return datetime.fromtimestamp(
        timestamp,
        tz=timezone.utc
    )

def validate_delay(delay_seconds):
    """Check whether a delay value is suitable for route analytics."""

    if delay_seconds is None:
        return False, "missing"

    if delay_seconds > MAX_DELAY_SECONDS:
        return False, "extreme_positive"

    if delay_seconds < -MAX_DELAY_SECONDS:
        return False, "extreme_negative"

    return True, "valid"

def calculate_trip_delay(record):
    """Calculate the average arrival delay for one trip."""

    delays = []

    for stop in record.get("stop_updates", []):
        delay = stop.get("arrival_delay")

        if delay is None:
            delay = stop.get("departure_delay")

        if delay is not None:
            delays.append(delay)

    if not delays:
        return None

    return sum(delays) / len(delays)


def analyse_delay_window(records):
    """Calculate route delay statistics for a five-minute window."""

    trip_updates = [
        record
        for record in records
        if record.get("event_type") == "trip_update"
    ]

    quality_stats = {
        "trip_updates": len(trip_updates),
        "inside_window": 0,
        "valid_delays": 0,
        "missing_delays": 0,
        "extreme_positive": 0,
        "extreme_negative": 0
    }

    if not trip_updates:
        return [], quality_stats

    valid_records = []

    for record in trip_updates:
        event_time = get_event_time(record)

        if event_time:
            valid_records.append((record, event_time))

    if not valid_records:
        return [], quality_stats

    window_end = max(
        event_time
        for _, event_time in valid_records
    )

    window_start = window_end.timestamp() - (
        WINDOW_MINUTES * 60
    )

    route_delays = defaultdict(list)

    for record, event_time in valid_records:

        if event_time.timestamp() < window_start:
            continue

        quality_stats["inside_window"] += 1

        delay = calculate_trip_delay(record)

        is_valid, reason = validate_delay(delay)

        if not is_valid:
            if reason == "missing":
                quality_stats["missing_delays"] += 1
            elif reason == "extreme_positive":
                quality_stats["extreme_positive"] += 1
            elif reason == "extreme_negative":
                quality_stats["extreme_negative"] += 1

            continue

        quality_stats["valid_delays"] += 1

        route_id = record.get("route_id")

        if route_id:
            route_delays[route_id].append(delay)

    results = []

    for route_id, delays in route_delays.items():

        average_delay = sum(delays) / len(delays)

        delayed_trips = sum(
            1
            for delay in delays
            if delay > ON_TIME_TOLERANCE_SECONDS
        )

        results.append({
            "route_id": route_id,
            "trip_updates": len(delays),
            "average_delay_seconds": average_delay,
            "maximum_delay_seconds": max(delays),
            "delayed_trips": delayed_trips
        })

    results.sort(
        key=lambda item: item["average_delay_seconds"],
        reverse=True
    )

    return results[:TOP_ROUTES], quality_stats


def load_records(file_path):
    """Read newline-delimited JSON records."""

    records = []

    with open(file_path, "r") as file:
        for line in file:
            line = line.strip()

            if line:
                records.append(json.loads(line))

    return records


def main():
    file_path = "data/trip_updates_test.json"

    records = load_records(file_path)

    print("=" * 70)
    print("5-Minute Route Delay Analytics")
    print("=" * 70)

    print(f"Records loaded: {len(records)}")
    print(f"Window size   : {WINDOW_MINUTES} minutes")

    results, quality_stats = analyse_delay_window(records)

    print("\nData Quality Summary")
    print("-" * 70)
    print(f"Trip updates        : {quality_stats['trip_updates']}")
    print(f"Inside 5-min window : {quality_stats['inside_window']}")
    print(f"Valid delays        : {quality_stats['valid_delays']}")
    print(f"Missing delays      : {quality_stats['missing_delays']}")
    print(f"Extreme positive    : {quality_stats['extreme_positive']}")
    print(f"Extreme negative    : {quality_stats['extreme_negative']}")

    print("\nTop Delayed Routes")
    print("-" * 70)

    if not results:
        print("No valid trip updates found.")
        return

    for position, route in enumerate(results, start=1):

        average_minutes = (
            route["average_delay_seconds"] / 60
        )

        maximum_minutes = (
            route["maximum_delay_seconds"] / 60
        )

        print(
            f"{position}. Route {route['route_id']} | "
            f"Avg Delay: {average_minutes:.2f} min | "
            f"Max Delay: {maximum_minutes:.2f} min | "
            f"Updates: {route['trip_updates']} | "
            f"Delayed: {route['delayed_trips']}"
        )


if __name__ == "__main__":
    main()