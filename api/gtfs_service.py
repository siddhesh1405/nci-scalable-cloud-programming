import csv
from functools import lru_cache
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parent.parent
ROUTES_FILE = BASE_DIR / "data" / "gtfs_static" / "GTFS_Realtime" / "routes.txt"
TRIPS_FILE = BASE_DIR / "data" / "gtfs_static" / "GTFS_Realtime" / "trips.txt"
STOP_TIMES_FILE = BASE_DIR / "data" / "gtfs_static" / "GTFS_Realtime" / "stop_times.txt"
STOPS_FILE = BASE_DIR / "data" / "gtfs_static" / "GTFS_Realtime" / "stops.txt"
SHAPES_FILE = BASE_DIR / "data" / "gtfs_static" / "GTFS_Realtime" / "shapes.txt"


@lru_cache(maxsize=1)
def load_route_metadata():
    """Load GTFS route names once and reuse them for API requests."""

    route_lookup = {}

    if not ROUTES_FILE.exists():
        return route_lookup

    with ROUTES_FILE.open("r", encoding="utf-8-sig", newline="") as routes_file:
        reader = csv.DictReader(routes_file)

        for row in reader:
            route_id = row.get("route_id", "").strip()

            if not route_id:
                continue

            route_lookup[route_id] = {
                "route_short_name": row.get("route_short_name", "").strip(),
                "route_long_name": row.get("route_long_name", "").strip(),
            }

    return route_lookup


def get_route_metadata(route_id):
    route_lookup = load_route_metadata()
    metadata = route_lookup.get(route_id)

    if metadata:
        return metadata

    return {
        "route_short_name": route_id,
        "route_long_name": "",
    }


@lru_cache(maxsize=1)
def load_trip_metadata():
    trip_lookup = {}

    if not TRIPS_FILE.exists():
        return trip_lookup

    with TRIPS_FILE.open("r", encoding="utf-8-sig", newline="") as trips_file:
        reader = csv.DictReader(trips_file)

        for row in reader:
            trip_id = row.get("trip_id", "").strip()

            if not trip_id:
                continue

            trip_lookup[trip_id] = {
                "trip_id": trip_id,
                "route_id": row.get("route_id", "").strip(),
                "trip_headsign": row.get("trip_headsign", "").strip(),
                "direction_id": row.get("direction_id", "").strip(),
                "shape_id": row.get("shape_id", "").strip(),
            }

    return trip_lookup


@lru_cache(maxsize=1)
def load_stop_metadata():
    stop_lookup = {}

    if not STOPS_FILE.exists():
        return stop_lookup

    with STOPS_FILE.open("r", encoding="utf-8-sig", newline="") as stops_file:
        reader = csv.DictReader(stops_file)

        for row in reader:
            stop_id = row.get("stop_id", "").strip()

            if not stop_id:
                continue

            stop_lookup[stop_id] = {
                "stop_id": stop_id,
                "stop_name": row.get("stop_name", "").strip(),
                "stop_lat": to_float(row.get("stop_lat")),
                "stop_lon": to_float(row.get("stop_lon")),
            }

    return stop_lookup


@lru_cache(maxsize=1)
def load_trip_stop_times():
    stop_times_lookup = {}

    if not STOP_TIMES_FILE.exists():
        return stop_times_lookup

    with STOP_TIMES_FILE.open("r", encoding="utf-8-sig", newline="") as stop_times_file:
        reader = csv.DictReader(stop_times_file)

        for row in reader:
            trip_id = row.get("trip_id", "").strip()

            if not trip_id:
                continue

            stop_time = {
                "stop_sequence": to_int(row.get("stop_sequence")),
                "stop_id": row.get("stop_id", "").strip(),
                "arrival_time": row.get("arrival_time", "").strip(),
                "departure_time": row.get("departure_time", "").strip(),
            }

            stop_times_lookup.setdefault(trip_id, []).append(stop_time)

    for stop_times in stop_times_lookup.values():
        stop_times.sort(key=lambda item: item["stop_sequence"])

    return stop_times_lookup


def get_trip_details(trip_id):
    trip = load_trip_metadata().get(trip_id)

    if not trip:
        return None

    route_id = trip["route_id"]
    route_metadata = get_route_metadata(route_id)
    stops = build_trip_stops(trip_id)

    return {
        "trip_id": trip["trip_id"],
        "route_id": route_id,
        "route_short_name": route_metadata["route_short_name"],
        "route_long_name": route_metadata["route_long_name"],
        "destination": trip["trip_headsign"],
        "direction_id": trip["direction_id"],
        "shape_id": trip["shape_id"],
        "stop_count": len(stops),
        "stops": stops,
        "shape_points": get_shape_points(trip["shape_id"]),
    }


def build_trip_stops(trip_id):
    stop_lookup = load_stop_metadata()
    stop_times = load_trip_stop_times().get(trip_id, [])
    stops = []

    for stop_time in stop_times:
        stop_id = stop_time["stop_id"]
        stop = stop_lookup.get(stop_id, {})

        stops.append({
            "stop_sequence": stop_time["stop_sequence"],
            "stop_id": stop_id,
            "stop_name": stop.get("stop_name", ""),
            "arrival_time": stop_time["arrival_time"],
            "departure_time": stop_time["departure_time"],
            "stop_lat": stop.get("stop_lat"),
            "stop_lon": stop.get("stop_lon"),
        })

    return stops


@lru_cache(maxsize=128)
def get_shape_points(shape_id):
    points = []

    if not shape_id or not SHAPES_FILE.exists():
        return points

    with SHAPES_FILE.open("r", encoding="utf-8-sig", newline="") as shapes_file:
        reader = csv.DictReader(shapes_file)

        for row in reader:
            if row.get("shape_id", "").strip() != shape_id:
                continue

            points.append({
                "lat": to_float(row.get("shape_pt_lat")),
                "lon": to_float(row.get("shape_pt_lon")),
                "sequence": to_int(row.get("shape_pt_sequence")),
            })

    points = [
        point for point in points
        if point["lat"] is not None and point["lon"] is not None
    ]
    points.sort(key=lambda point: point["sequence"])

    return points


def to_int(value):
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def to_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None
