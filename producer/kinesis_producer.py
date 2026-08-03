import json
from datetime import datetime, timezone

import boto3
import requests
from google.transit import gtfs_realtime_pb2

from config.config import API_KEY
import time

VEHICLES_URL = "https://api.nationaltransport.ie/gtfsr/v2/Vehicles"

AWS_REGION = "us-east-1"
STREAM_NAME = "public-transport-realtime-stream"

POLL_INTERVAL_SECONDS = 30
KINESIS_BATCH_SIZE = 500

MAX_ATTEMPTS = 3
RETRY_WAIT_SECONDS = 2
RATE_LIMIT_WAIT_SECONDS = 10


def get_retry_after_seconds(response, default_seconds):
    """Read the Retry-After header if TFI sends one, otherwise back off a bit."""

    retry_after = response.headers.get("Retry-After")

    if retry_after and retry_after.isdigit():
        return int(retry_after)

    return default_seconds


def fetch_vehicle_feed():
    """Download the latest vehicle-position feed from TFI.

    The TFI connection occasionally fails with an SSL error or a timeout,
    so a couple of quick retries are attempted before giving up. Certificate
    verification is never disabled - only the transient network attempt is
    retried, not the trust check itself. A 429 (too many requests) is
    handled separately with a longer backoff instead of hammering TFI again
    straight away.
    """

    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            response = requests.get(
                VEHICLES_URL,
                params={"subscription-key": API_KEY},
                timeout=30
            )

            if response.status_code == 429:
                if attempt == MAX_ATTEMPTS:
                    response.raise_for_status()

                wait_seconds = get_retry_after_seconds(response, RATE_LIMIT_WAIT_SECONDS)
                print(f"TFI rate limit hit (429), waiting {wait_seconds}s before retry ({attempt + 1}/{MAX_ATTEMPTS})...")
                time.sleep(wait_seconds)
                continue

            response.raise_for_status()
            break
        except (requests.exceptions.SSLError, requests.exceptions.ConnectionError, requests.exceptions.Timeout):
            if attempt == MAX_ATTEMPTS:
                raise

            print(f"TFI request failed, retrying ({attempt + 1}/{MAX_ATTEMPTS})...")
            time.sleep(RETRY_WAIT_SECONDS)

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(response.content)

    return feed


def create_vehicle_record(entity):
    """Convert a GTFS vehicle entity into a JSON-ready dictionary."""

    vehicle = entity.vehicle

    return {
        "event_type": "vehicle_position",
        "entity_id": entity.id,
        "vehicle_id": vehicle.vehicle.id,
        "route_id": vehicle.trip.route_id,
        "trip_id": vehicle.trip.trip_id,
        "latitude": vehicle.position.latitude,
        "longitude": vehicle.position.longitude,
        "timestamp": vehicle.timestamp,
        "ingested_at": datetime.now(timezone.utc).isoformat()
    }


def send_batch_to_kinesis(kinesis_client, records):
    """Send a batch of vehicle records to Kinesis."""

    kinesis_records = []

    for record in records:
        partition_key = (
            record["vehicle_id"]
            or record["entity_id"]
        )

        kinesis_records.append({
            "Data": json.dumps(record).encode("utf-8"),
            "PartitionKey": partition_key
        })

    response = kinesis_client.put_records(
        StreamName=STREAM_NAME,
        Records=kinesis_records
    )

    return response





def main():
    print("=" * 65)
    print("TFI → Amazon Kinesis Continuous Vehicle Producer")
    print("=" * 65)
    print(f"Stream        : {STREAM_NAME}")
    print(f"Poll interval : {POLL_INTERVAL_SECONDS} seconds")
    print(f"Batch size    : {KINESIS_BATCH_SIZE}")
    print("Press Ctrl+C to stop.\n")

    kinesis = boto3.client(
        "kinesis",
        region_name=AWS_REGION
    )

    cycle = 1

    try:
        while True:
            print(f"\n--- Polling cycle {cycle} ---")

            cycle_start = time.perf_counter()

            try:
                feed = fetch_vehicle_feed()

                vehicle_entities = [
                    entity
                    for entity in feed.entity
                    if entity.HasField("vehicle")
                ]

                records = [
                    create_vehicle_record(entity)
                    for entity in vehicle_entities
                ]

                print(f"Vehicle positions received: {len(records)}")

                sent_count = 0
                failed_count = 0
                batch_count = 0

                for start in range(
                    0,
                    len(records),
                    KINESIS_BATCH_SIZE
                ):
                    batch = records[
                        start:start + KINESIS_BATCH_SIZE
                    ]

                    response = send_batch_to_kinesis(
                        kinesis,
                        batch
                    )

                    batch_count += 1

                    batch_failures = response.get(
                        "FailedRecordCount",
                        0
                    )

                    failed_count += batch_failures
                    sent_count += len(batch) - batch_failures

                    print(
                        f"Batch {batch_count} | "
                        f"Records: {len(batch)} | "
                        f"Failed: {batch_failures}"
                    )

                elapsed = time.perf_counter() - cycle_start

                throughput = (
                    sent_count / elapsed
                    if elapsed > 0
                    else 0
                )

                print("\nCycle Summary")
                print("-" * 45)
                print(f"Received         : {len(records)}")
                print(f"Successfully sent: {sent_count}")
                print(f"Failed           : {failed_count}")
                print(f"Kinesis batches  : {batch_count}")
                print(f"Cycle time       : {elapsed:.2f} seconds")
                print(
                    f"Throughput       : "
                    f"{throughput:.2f} records/sec"
                )

            except Exception as error:
                print(f"Cycle {cycle} failed: {error}")

            cycle += 1

            print(
                f"\nWaiting {POLL_INTERVAL_SECONDS} seconds "
                "before next poll..."
            )

            time.sleep(POLL_INTERVAL_SECONDS)

    except KeyboardInterrupt:
        print("\nVehicle producer stopped by user.")


if __name__ == "__main__":
    main()