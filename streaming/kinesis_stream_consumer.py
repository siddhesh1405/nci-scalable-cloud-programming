import base64
import json
import os
import time

import boto3


STREAM_NAME = "public-transport-realtime-stream"
AWS_REGION = "us-east-1"

STREAM_INPUT = "data/stream_input"

POLL_INTERVAL_SECONDS = 2
RECORD_LIMIT = 500


def create_kinesis_client():
    """Create the AWS Kinesis client."""

    return boto3.client(
        "kinesis",
        region_name=AWS_REGION
    )


def get_open_shards(kinesis_client):
    """Return the currently open shards for the stream."""

    response = kinesis_client.list_shards(
        StreamName=STREAM_NAME
    )

    return [
        shard["ShardId"]
        for shard in response["Shards"]
        if "EndingSequenceNumber"
        not in shard["SequenceNumberRange"]
    ]


def create_shard_iterator(kinesis_client, shard_id):
    """Start reading records that arrive after the consumer starts."""

    response = kinesis_client.get_shard_iterator(
        StreamName=STREAM_NAME,
        ShardId=shard_id,
        ShardIteratorType="LATEST"
    )

    return response["ShardIterator"]


def decode_record(record):
    """Decode one Kinesis record into a Python dictionary."""

    try:
        raw_data = record["Data"]

        if isinstance(raw_data, bytes):
            payload = raw_data.decode("utf-8")
        else:
            payload = base64.b64decode(raw_data).decode("utf-8")

        return json.loads(payload)

    except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
        return None


def save_trip_updates(records, batch_number):
    """Write Trip Update records to a file watched by Spark."""

    trip_updates = [
        record
        for record in records
        if record
        and record.get("event_type") == "trip_update"
    ]

    if not trip_updates:
        return 0

    os.makedirs(STREAM_INPUT, exist_ok=True)

    file_path = os.path.join(
        STREAM_INPUT,
        f"kinesis_trip_batch_{batch_number:06d}.json"
    )

    # Write somewhere Spark is not watching first.
    temporary_path = f"{file_path}.tmp"

    with open(temporary_path, "w", encoding="utf-8") as output_file:
        for trip_update in trip_updates:
            output_file.write(
                json.dumps(trip_update) + "\n"
            )

    # Atomic rename prevents Spark from reading a partially written file.
    os.replace(temporary_path, file_path)

    return len(trip_updates)


def save_vehicle_positions(records, batch_number):
    """Write Vehicle Position records so the Flask API can read them locally.

    These are kept separate from the trip-update batches (different file
    prefix) so Spark's trip-update watcher and the Flask API both only
    pick up the file type they care about.
    """

    vehicle_positions = [
        record
        for record in records
        if record
        and record.get("event_type") == "vehicle_position"
    ]

    if not vehicle_positions:
        return 0

    os.makedirs(STREAM_INPUT, exist_ok=True)

    file_path = os.path.join(
        STREAM_INPUT,
        f"kinesis_vehicle_batch_{batch_number:06d}.json"
    )

    temporary_path = f"{file_path}.tmp"

    with open(temporary_path, "w", encoding="utf-8") as output_file:
        for vehicle_position in vehicle_positions:
            output_file.write(
                json.dumps(vehicle_position) + "\n"
            )

    os.replace(temporary_path, file_path)

    return len(vehicle_positions)


def main():
    """Continuously move Trip Updates from Kinesis into the Spark input."""

    os.makedirs(STREAM_INPUT, exist_ok=True)

    kinesis = create_kinesis_client()

    shards = get_open_shards(kinesis)

    if not shards:
        print("No open Kinesis shards were found.")
        return

    print("=" * 70)
    print("Kinesis → Spark Trip Update Consumer")
    print("=" * 70)
    print(f"Stream       : {STREAM_NAME}")
    print(f"Region       : {AWS_REGION}")
    print(f"Open shards  : {len(shards)}")
    print(f"Spark input  : {STREAM_INPUT}")
    print("Press Ctrl+C to stop.")
    print("=" * 70)

    iterators = {
        shard_id: create_shard_iterator(
            kinesis,
            shard_id
        )
        for shard_id in shards
    }

    batch_number = 1

    try:
        while True:

            received = 0
            trip_saved = 0
            vehicle_saved = 0

            for shard_id, shard_iterator in list(
                iterators.items()
            ):
                response = kinesis.get_records(
                    ShardIterator=shard_iterator,
                    Limit=RECORD_LIMIT
                )

                iterators[shard_id] = response[
                    "NextShardIterator"
                ]

                records = [
                    decode_record(record)
                    for record in response["Records"]
                ]

                received += len(records)

                trip_saved += save_trip_updates(
                    records,
                    batch_number
                )
                vehicle_saved += save_vehicle_positions(
                    records,
                    batch_number
                )

                if records:
                    batch_number += 1

            if received:
                print(
                    f"Received: {received:4d} | "
                    f"Trip updates saved: {trip_saved:4d} | "
                    f"Vehicle positions saved: {vehicle_saved:4d}"
                )

            time.sleep(POLL_INTERVAL_SECONDS)

    except KeyboardInterrupt:
        print("\nKinesis consumer stopped by user.")


if __name__ == "__main__":
    main()