from collections import defaultdict

from api.gtfs_service import load_trip_metadata
from api.realtime_service import (
    calculate_current_delay,
    delay_seconds_to_minutes,
    get_latest_trip_records,
    get_stop_update_delay,
    get_trip_id,
    load_realtime_trip_records,
)


def get_local_route_analytics(limit=20):
    historical_delays = get_historical_delays_by_route()
    realtime_delays = get_realtime_delays_by_route()
    route_ids = set(historical_delays) | set(realtime_delays)

    routes = [
        build_route_summary(route_id, historical_delays[route_id], realtime_delays[route_id])
        for route_id in route_ids
    ]
    routes.sort(key=lambda route: float(route["realtime_avg_delay_minutes"]), reverse=True)

    return routes[:limit]


def get_historical_delays_by_route():
    trip_lookup = load_trip_metadata()
    delays_by_route = defaultdict(list)

    for record in load_realtime_trip_records():
        if record.get("event_type") != "trip_update":
            continue

        route_id = get_record_route_id(record, trip_lookup)

        if not route_id:
            continue

        for stop_update in record.get("stop_updates", []) or []:
            delay_seconds = get_stop_update_delay(stop_update)

            if delay_seconds is not None:
                delays_by_route[route_id].append(delay_seconds)

    return delays_by_route


def get_realtime_delays_by_route():
    trip_lookup = load_trip_metadata()
    delays_by_route = defaultdict(list)

    for record in get_latest_trip_records().values():
        route_id = get_record_route_id(record, trip_lookup)
        delay_seconds = calculate_current_delay(record.get("stop_updates", []))

        if route_id and delay_seconds is not None:
            delays_by_route[route_id].append(delay_seconds)

    return delays_by_route


def build_route_summary(route_id, historical_delay_seconds, realtime_delay_seconds):
    return {
        "route_id": route_id,
        "historical_avg_delay_minutes": format_minutes(average(historical_delay_seconds)),
        "historical_max_delay_minutes": format_minutes(max_value(historical_delay_seconds)),
        "realtime_avg_delay_minutes": format_minutes(average(realtime_delay_seconds)),
        "realtime_max_delay_minutes": format_minutes(max_value(realtime_delay_seconds)),
        "realtime_delayed_trips": str(count_delayed_trips(realtime_delay_seconds)),
    }


def get_record_route_id(record, trip_lookup):
    trip_id = get_trip_id(record)
    static_trip = trip_lookup.get(trip_id, {})

    return static_trip.get("route_id") or record.get("route_id", "")


def average(values):
    if not values:
        return 0

    return sum(values) / len(values)


def max_value(values):
    if not values:
        return 0

    return max(values)


def count_delayed_trips(delay_seconds_values):
    return sum(1 for delay_seconds in delay_seconds_values if delay_seconds > 60)


def format_minutes(delay_seconds):
    delay_minutes = delay_seconds_to_minutes(delay_seconds)

    if delay_minutes is None:
        return "0"

    return str(delay_minutes)
