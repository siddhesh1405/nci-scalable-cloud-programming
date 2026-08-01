from google.transit import gtfs_realtime_pb2
from datetime import datetime

feed = gtfs_realtime_pb2.FeedMessage()

with open("data/live_feed.pb", "rb") as f:
    feed.ParseFromString(f.read())

print("=" * 70)
print("Feed Information")
print("=" * 70)
print("Version :", feed.header.gtfs_realtime_version)
print("Timestamp :", datetime.fromtimestamp(feed.header.timestamp))
print("Total Entities :", len(feed.entity))
print("=" * 70)

# Count entity types
vehicle_count = 0
trip_count = 0
alert_count = 0

for entity in feed.entity:
    if entity.HasField("vehicle"):
        vehicle_count += 1
    elif entity.HasField("trip_update"):
        trip_count += 1
    elif entity.HasField("alert"):
        alert_count += 1

print("\nFeed Summary")
print("-" * 70)
print(f"Vehicle Positions : {vehicle_count}")
print(f"Trip Updates      : {trip_count}")
print(f"Service Alerts    : {alert_count}")

print("\nFirst 5 Entities")
print("=" * 70)

shown = 0

for entity in feed.entity:

    if entity.HasField("vehicle"):
        vehicle = entity.vehicle

        print("\n[Vehicle Position]")
        print(f"Entity ID : {entity.id}")
        print(f"Route ID  : {vehicle.trip.route_id}")
        print(f"Trip ID   : {vehicle.trip.trip_id}")
        print(f"Vehicle ID: {vehicle.vehicle.id}")
        print(f"Latitude  : {vehicle.position.latitude}")
        print(f"Longitude : {vehicle.position.longitude}")

        if vehicle.timestamp:
            print("Timestamp :", datetime.fromtimestamp(vehicle.timestamp))

        shown += 1

    elif entity.HasField("trip_update"):
        trip = entity.trip_update

        print("\n[Trip Update]")
        print(f"Entity ID : {entity.id}")
        print(f"Route ID  : {trip.trip.route_id}")
        print(f"Trip ID   : {trip.trip.trip_id}")
        print(f"Stop Updates : {len(trip.stop_time_update)}")

        shown += 1

    elif entity.HasField("alert"):
        alert = entity.alert

        print("\n[Service Alert]")
        print(f"Entity ID : {entity.id}")
        print(f"Active Periods : {len(alert.active_period)}")

        shown += 1

    if shown == 5:
        break