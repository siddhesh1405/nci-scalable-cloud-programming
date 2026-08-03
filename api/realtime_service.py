import json
import time
from pathlib import Path

from api.gtfs_service import (
    get_route_metadata,
    load_stop_metadata,
    load_trip_metadata,
    to_int,
)


BASE_DIR = Path(__file__).resolve().parent.parent
TRIP_UPDATES_FILE = BASE_DIR / "data" / "trip_updates_test.json"
STREAM_INPUT_DIR = BASE_DIR / "data" / "stream_input"
DEFAULT_LIMIT = 100
MAX_LIMIT = 500

# A trip is only "Available" if we've seen data at least this recently.
# The producer polls the upstream feed roughly every 30 seconds, so this
# gives some room for pipeline lag before calling the feed stale.
FRESH_THRESHOLD_SECONDS = 120

# How far back (in file age) we look when deciding which trips currently
# count as "live". Checked against the actual data: the producer polls
# every ~30s, and one polling cycle's records often get split across a
# few consumer-written batch files a couple of seconds apart. 120s (four
# poll cycles) comfortably covers "the latest snapshot" plus some slack
# for pipeline lag, without letting hours-old batches keep inflating the
# live trip count.
#
# We deliberately use file age here rather than each record's own GTFS
# timestamp: inspecting the real captured data showed that individual
# trip entities can carry a stale internal timestamp (a service that
# hasn't reported a fresh update in a while) even though TFI is still
# reporting it as part of the current feed snapshot. Filtering by when
# the batch file arrived avoids dropping those still-current trips.
LIVE_TRIP_WINDOW_SECONDS = 120

# A vehicle position on its own can still be individually stale (e.g. one
# vehicle stopped reporting while the rest of the feed is fine), so this
# is checked per-record on top of the file window above.
VEHICLE_FRESH_THRESHOLD_SECONDS = 120

# Simple cache keyed on file mtimes/sizes so we don't re-parse the same
# JSON files on every request, but still pick up new batch files as the
# Kinesis consumer writes them.
_trip_records_cache = {"signature": None, "records": []}
_current_trip_records_cache = {"signature": None, "records": []}
_vehicle_records_cache = {"signature": None, "records": []}


def read_ndjson_file(path, encoding="utf-8-sig"):
    """Read a newline-delimited JSON file, skipping bad lines."""

    records = []

    if not path.exists():
        return records

    with path.open("r", encoding=encoding) as ndjson_file:
        for line in ndjson_file:
            line = line.strip()

            if not line:
                continue

            try:
                records.append(json.loads(line))
            except json.JSONDecodeError:
                continue

    return records


def get_files_signature(files):
    """Build a cheap signature from mtime/size so we know if files changed."""

    signature = []

    for file_path in files:
        stat = file_path.stat()
        signature.append((str(file_path), stat.st_mtime, stat.st_size))

    return tuple(signature)


def get_stream_input_files(prefix):
    if not STREAM_INPUT_DIR.exists():
        return []

    return sorted(STREAM_INPUT_DIR.glob(f"{prefix}*.json"))


def get_recent_stream_input_files(prefix, within_seconds):
    """Batch files written within the last `within_seconds`.

    The Kinesis consumer can split a single polling cycle across several
    files, so we go by file mtime (when the data arrived locally) rather
    than trying to line up batch numbers.
    """

    now = time.time()

    return [
        file_path
        for file_path in get_stream_input_files(prefix)
        if now - file_path.stat().st_mtime <= within_seconds
    ]


def load_realtime_trip_records():
    """Load trip-update records: the captured test snapshot plus whatever
    the Kinesis consumer has written to data/stream_input since it last ran.

    When the producer/consumer pipeline is running, the stream_input batch
    files contain genuinely new records, which naturally take priority for
    a given trip_id because get_latest_trip_records() keeps the newest
    timestamp per trip. When the pipeline isn't running, this just returns
    the original captured snapshot, and freshness reporting will correctly
    show that data as stale rather than pretending it's live.
    """

    batch_files = get_stream_input_files("kinesis_trip_batch_")
    signature = (str(TRIP_UPDATES_FILE),) + get_files_signature(batch_files)

    if signature != _trip_records_cache["signature"]:
        records = read_ndjson_file(TRIP_UPDATES_FILE)

        for batch_file in batch_files:
            records.extend(read_ndjson_file(batch_file, encoding="utf-8"))

        _trip_records_cache["records"] = records
        _trip_records_cache["signature"] = signature

    return _trip_records_cache["records"]


def load_current_trip_records():
    """Trip-update records from roughly the current realtime snapshot.

    Unlike load_realtime_trip_records() (everything ever captured, used
    for historical analytics), this only looks at files written in the
    last LIVE_TRIP_WINDOW_SECONDS. This is what "live" trips are built
    from, so a trip_id can't stay "live" forever just because it appeared
    in some old batch file.
    """

    recent_files = get_recent_stream_input_files("kinesis_trip_batch_", LIVE_TRIP_WINDOW_SECONDS)
    source_files = recent_files

    # If the pipeline has never run, fall back to the captured snapshot -
    # but only while it's still within the window, so an old snapshot
    # correctly stops counting as "live" rather than being shown forever.
    if not source_files and TRIP_UPDATES_FILE.exists():
        if time.time() - TRIP_UPDATES_FILE.stat().st_mtime <= LIVE_TRIP_WINDOW_SECONDS:
            source_files = [TRIP_UPDATES_FILE]

    signature = get_files_signature(source_files)

    if signature != _current_trip_records_cache["signature"]:
        records = []

        for file_path in source_files:
            encoding = "utf-8-sig" if file_path == TRIP_UPDATES_FILE else "utf-8"
            records.extend(read_ndjson_file(file_path, encoding=encoding))

        _current_trip_records_cache["records"] = records
        _current_trip_records_cache["signature"] = signature

    return _current_trip_records_cache["records"]


def load_realtime_vehicle_records():
    """Load recent vehicle-position records written by the Kinesis consumer.

    There is no captured test snapshot for vehicle positions, and no other
    part of the project reads them, so - unlike trip updates - there is no
    need to keep old vehicle batches around for this: we only look within
    the same live-trip window. If the vehicle producer and consumer
    haven't been run there simply is no vehicle data - the API reports
    that honestly instead of inventing it.
    """

    batch_files = get_recent_stream_input_files("kinesis_vehicle_batch_", LIVE_TRIP_WINDOW_SECONDS)
    signature = get_files_signature(batch_files)

    if signature != _vehicle_records_cache["signature"]:
        records = []

        for batch_file in batch_files:
            records.extend(read_ndjson_file(batch_file, encoding="utf-8"))

        _vehicle_records_cache["records"] = records
        _vehicle_records_cache["signature"] = signature

    return _vehicle_records_cache["records"]


def get_live_trips(limit=DEFAULT_LIMIT, search=None):
    safe_limit = normalise_limit(limit)
    live_trips = build_all_live_trips(search)
    live_trips.sort(key=lambda trip: safe_timestamp(trip.get("timestamp")), reverse=True)

    return live_trips[:safe_limit]


def build_all_live_trips(search=None):
    """Every current live trip (no limit applied), optionally filtered by search."""

    latest_records = get_latest_trip_records()
    vehicle_lookup = get_latest_vehicle_positions()

    live_trips = [
        build_live_trip(record, vehicle_lookup)
        for record in latest_records.values()
    ]

    if search:
        live_trips = filter_trips_by_search(live_trips, search)

    return live_trips


def filter_trips_by_search(trips, search):
    term = search.strip().lower()

    if not term:
        return trips

    return [trip for trip in trips if term in build_trip_search_text(trip)]


def build_trip_search_text(trip):
    return " ".join([
        trip.get("trip_id") or "",
        trip.get("route_short_name") or "",
        trip.get("route_long_name") or "",
        trip.get("destination") or "",
    ]).lower()


def get_live_trip_summary(search=None):
    """Aggregate stats over ALL current live trips (matching an optional
    search), independent of any display limit - this is what the
    Overview cards should use instead of whatever page of trips happens
    to be loaded in the browser."""

    live_trips = build_all_live_trips(search)

    known_delays = [
        trip["current_delay_minutes"]
        for trip in live_trips
        if trip["current_delay_minutes"] is not None
    ]
    delayed_count = sum(
        1 for trip in live_trips
        if trip["status"] in ("Minor Delay", "Delayed", "Severe Delay")
    )
    severe_count = sum(1 for trip in live_trips if trip["status"] == "Severe Delay")
    average_delay_minutes = (
        round(sum(known_delays) / len(known_delays), 2)
        if known_delays else None
    )

    return {
        "total_count": len(live_trips),
        "delayed_count": delayed_count,
        "severe_count": severe_count,
        "average_delay_minutes": average_delay_minutes,
    }


def get_feed_status():
    """Describe how fresh the realtime data actually is.

    HTTP 200 just means Flask answered - it says nothing about whether the
    underlying data is current. This looks at the newest timestamp actually
    present in the data and compares it to the current time.
    """

    latest_records = get_latest_trip_records()

    if not latest_records:
        return {
            "feed_status": "Unavailable",
            "latest_feed_timestamp": None,
            "data_age_seconds": None,
        }

    latest_timestamp = max(
        safe_timestamp(record.get("timestamp"))
        for record in latest_records.values()
    )

    if latest_timestamp <= 0:
        return {
            "feed_status": "Unavailable",
            "latest_feed_timestamp": None,
            "data_age_seconds": None,
        }

    data_age_seconds = int(time.time()) - latest_timestamp
    feed_status = "Available" if data_age_seconds <= FRESH_THRESHOLD_SECONDS else "Stale"

    return {
        "feed_status": feed_status,
        "latest_feed_timestamp": latest_timestamp,
        "data_age_seconds": data_age_seconds,
    }


def get_live_trip_realtime(trip_id):
    record = get_latest_trip_records().get(trip_id)

    if not record:
        return None

    vehicle_lookup = get_latest_vehicle_positions()
    live_trip = build_live_trip(record, vehicle_lookup)
    live_trip["stop_updates"] = build_realtime_stop_updates(record.get("stop_updates", []))

    return live_trip


def get_live_trip_stats():
    records = load_realtime_trip_records()
    trip_update_records = [
        record for record in records
        if record.get("event_type") == "trip_update"
    ]
    usable_trip_records = [
        record for record in trip_update_records
        if get_trip_id(record)
    ]
    unique_trip_ids = {
        get_trip_id(record)
        for record in usable_trip_records
    }
    trip_lookup = load_trip_metadata()
    enriched_trip_ids = [
        trip_id for trip_id in unique_trip_ids
        if trip_id in trip_lookup
    ]

    return {
        "total_realtime_records": len(records),
        "trip_update_records": len(trip_update_records),
        "records_with_usable_trip_id": len(usable_trip_records),
        "unique_live_trips": len(unique_trip_ids),
        "gtfs_enriched_trips": len(enriched_trip_ids),
    }


def get_latest_trip_records():
    """The current set of live trips: one latest record per trip_id,
    built only from data inside the live-trip window (see
    load_current_trip_records)."""

    latest_records = {}

    for record in load_current_trip_records():
        if record.get("event_type") != "trip_update":
            continue

        trip_id = get_trip_id(record)

        if not trip_id:
            continue

        current_record = latest_records.get(trip_id)

        if not current_record:
            latest_records[trip_id] = record
            continue

        if safe_timestamp(record.get("timestamp")) > safe_timestamp(current_record.get("timestamp")):
            latest_records[trip_id] = record

    return latest_records


def get_latest_vehicle_positions():
    """Latest vehicle-position record per trip_id, if any exist locally."""

    latest_positions = {}

    for record in load_realtime_vehicle_records():
        if record.get("event_type") != "vehicle_position":
            continue

        trip_id = get_trip_id(record)

        if not trip_id:
            continue

        current_record = latest_positions.get(trip_id)

        if not current_record:
            latest_positions[trip_id] = record
            continue

        if safe_timestamp(record.get("timestamp")) > safe_timestamp(current_record.get("timestamp")):
            latest_positions[trip_id] = record

    return latest_positions


def build_vehicle_info(record):
    """Turn a raw vehicle-position record into the API's vehicle block.

    Returns None when there is no genuine, sufficiently fresh vehicle
    data for the trip - the frontend must not draw a marker in that
    case, and must never fall back to a scheduled stop coordinate.
    """

    if not record:
        return None

    timestamp = safe_timestamp(record.get("timestamp"))

    if timestamp <= 0:
        return None

    age_seconds = int(time.time()) - timestamp

    if age_seconds > VEHICLE_FRESH_THRESHOLD_SECONDS:
        return None

    return {
        "vehicle_id": record.get("vehicle_id", ""),
        "latitude": record.get("latitude"),
        "longitude": record.get("longitude"),
        "timestamp": record.get("timestamp"),
    }


def build_live_trip(record, vehicle_lookup=None):
    trip_id = get_trip_id(record)
    static_trip = load_trip_metadata().get(trip_id, {})
    route_id = static_trip.get("route_id") or record.get("route_id", "")
    route_metadata = get_route_metadata(route_id)
    delay_seconds = calculate_current_delay(record.get("stop_updates", []))
    latest_stop = get_latest_stop_update(record.get("stop_updates", []))
    latest_stop_id = latest_stop.get("stop_id") if latest_stop else None
    latest_stop_sequence = to_int(latest_stop.get("stop_sequence")) if latest_stop else None
    latest_stop_name = get_stop_name(latest_stop_id)
    vehicle_record = (vehicle_lookup or {}).get(trip_id)

    return {
        "trip_id": trip_id,
        "route_id": route_id,
        "route_short_name": route_metadata["route_short_name"],
        "route_long_name": route_metadata["route_long_name"],
        "destination": static_trip.get("trip_headsign", ""),
        "direction_id": static_trip.get("direction_id", ""),
        "start_time": record.get("start_time", ""),
        "start_date": record.get("start_date", ""),
        "timestamp": record.get("timestamp"),
        "current_delay_seconds": delay_seconds,
        "current_delay_minutes": delay_seconds_to_minutes(delay_seconds),
        "status": classify_delay(delay_seconds),
        "realtime_stop_updates": count_stop_updates(record.get("stop_updates")),
        "latest_stop_id": latest_stop_id,
        "latest_stop_name": latest_stop_name,
        "latest_stop_sequence": latest_stop_sequence,
        "ingested_at": record.get("ingested_at", ""),
        "vehicle": build_vehicle_info(vehicle_record),
    }


def build_realtime_stop_updates(stop_updates):
    stop_lookup = load_stop_metadata()
    enriched_updates = []

    for stop_update in stop_updates or []:
        stop_id = stop_update.get("stop_id", "")
        stop = stop_lookup.get(stop_id, {})

        enriched_updates.append({
            "stop_sequence": to_int(stop_update.get("stop_sequence")),
            "stop_id": stop_id,
            "stop_name": stop.get("stop_name", ""),
            "arrival_delay": stop_update.get("arrival_delay"),
            "departure_delay": stop_update.get("departure_delay"),
            "arrival_time": stop_update.get("arrival_time"),
            "departure_time": stop_update.get("departure_time"),
        })

    enriched_updates.sort(key=lambda item: item["stop_sequence"])

    return enriched_updates


def get_trip_id(record):
    trip_id = record.get("trip_id")

    if isinstance(trip_id, str) and trip_id.strip():
        return trip_id.strip()

    return ""


def calculate_current_delay(stop_updates):
    latest_update = None

    for stop_update in stop_updates or []:
        delay = get_stop_update_delay(stop_update)

        if delay is None:
            continue

        if latest_update is None:
            latest_update = stop_update
            continue

        if to_int(stop_update.get("stop_sequence")) > to_int(latest_update.get("stop_sequence")):
            latest_update = stop_update

    if latest_update is None:
        return None

    return get_stop_update_delay(latest_update)


def get_stop_update_delay(stop_update):
    if is_number(stop_update.get("departure_delay")):
        return int(stop_update["departure_delay"])

    if is_number(stop_update.get("arrival_delay")):
        return int(stop_update["arrival_delay"])

    return None


def classify_delay(delay_seconds):
    delay_minutes = delay_seconds_to_minutes(delay_seconds)

    if delay_minutes is None:
        return "Unknown"

    # "On Time" already used a 1-minute tolerance on the late side; a big
    # negative delay (running well ahead of schedule) shouldn't also be
    # called "On Time", so the same tolerance is applied symmetrically
    # instead of introducing a new arbitrary threshold.
    if delay_minutes < -1:
        return "Early"

    if delay_minutes <= 1:
        return "On Time"

    if delay_minutes <= 5:
        return "Minor Delay"

    if delay_minutes <= 15:
        return "Delayed"

    return "Severe Delay"


def delay_seconds_to_minutes(delay_seconds):
    if delay_seconds is None:
        return None

    return round(delay_seconds / 60, 2)


def count_stop_updates(stop_updates):
    if isinstance(stop_updates, list):
        return len(stop_updates)

    return 0


def get_latest_stop_value(stop_updates, field_name):
    latest_update = get_latest_stop_update(stop_updates)

    if not latest_update:
        return None

    if field_name == "stop_sequence":
        return to_int(latest_update.get("stop_sequence"))

    return latest_update.get(field_name)


def get_latest_stop_update(stop_updates):
    latest_update = None

    for stop_update in stop_updates or []:
        if latest_update is None:
            latest_update = stop_update
            continue

        if to_int(stop_update.get("stop_sequence")) > to_int(latest_update.get("stop_sequence")):
            latest_update = stop_update

    return latest_update


def get_stop_name(stop_id):
    if not stop_id:
        return ""

    stop = load_stop_metadata().get(stop_id, {})
    return stop.get("stop_name", "")


def normalise_limit(limit):
    try:
        safe_limit = int(limit)
    except (TypeError, ValueError):
        return DEFAULT_LIMIT

    if safe_limit < 1:
        return DEFAULT_LIMIT

    return min(safe_limit, MAX_LIMIT)


def safe_timestamp(value):
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def is_number(value):
    if value is None:
        return False

    try:
        int(value)
        return True
    except (TypeError, ValueError):
        return False
