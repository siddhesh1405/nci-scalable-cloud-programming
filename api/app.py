from pathlib import Path

from flask import Flask, jsonify, request, send_from_directory

from api.athena_service import get_route_analytics
from api.gtfs_service import get_route_metadata, get_trip_details
from api.local_analytics_service import get_local_route_analytics
from api.realtime_service import (
    get_feed_status,
    get_live_trip_realtime,
    get_live_trip_summary,
    get_live_trips,
)


BASE_DIR = Path(__file__).resolve().parent.parent
DASHBOARD_DIR = BASE_DIR / "dashboard"

app = Flask(__name__)


def format_athena_results(result):
    """Convert Athena result rows into JSON-friendly dictionaries."""

    rows = result["ResultSet"]["Rows"]

    if not rows:
        return []

    headers = [
        column.get("VarCharValue", "")
        for column in rows[0]["Data"]
    ]

    formatted_rows = []

    for row in rows[1:]:
        values = [
            column.get("VarCharValue", "")
            for column in row["Data"]
        ]

        formatted_rows.append(dict(zip(headers, values)))

    return formatted_rows


def add_route_metadata(routes):
    enriched_routes = []

    for route in routes:
        route_id = route.get("route_id", "")
        metadata = get_route_metadata(route_id)

        enriched_route = {
            "route_id": route_id,
            "route_short_name": metadata["route_short_name"],
            "route_long_name": metadata["route_long_name"],
        }
        enriched_route.update(route)
        enriched_routes.append(enriched_route)

    return enriched_routes


@app.route("/api/health", methods=["GET"])
def health_check():
    return jsonify({
        "status": "healthy",
        "service": "Public Transport Analytics API"
    })


@app.route("/api/routes", methods=["GET"])
def route_analytics():
    try:
        result = get_route_analytics(20)
        routes = format_athena_results(result)
        routes = add_route_metadata(routes)

        return jsonify({
            "count": len(routes),
            "routes": routes
        })

    except Exception as error:
        try:
            routes = get_local_route_analytics(20)
            routes = add_route_metadata(routes)

            return jsonify({
                "count": len(routes),
                "routes": routes,
                "source": "local_fallback",
                "warning": "Athena unavailable; using local realtime route analytics."
            })
        except Exception:
            return jsonify({
                "error": str(error)
            }), 500


@app.route("/api/trips/<trip_id>", methods=["GET"])
def trip_details(trip_id):
    trip = get_trip_details(trip_id)

    if not trip:
        return jsonify({
            "error": "Trip not found"
        }), 404

    trip["realtime"] = get_live_trip_realtime(trip_id)

    return jsonify(trip)


@app.route("/api/live-trips", methods=["GET"])
def live_trips():
    search = request.args.get("search")
    trips = get_live_trips(request.args.get("limit"), search)
    summary = get_live_trip_summary(search)
    feed_status = get_feed_status()

    return jsonify({
        "count": len(trips),
        "trips": trips,
        **summary,
        **feed_status
    })


@app.route("/", methods=["GET"])
def serve_dashboard():
    return send_from_directory(DASHBOARD_DIR, "index.html")


@app.route("/<path:filename>", methods=["GET"])
def serve_dashboard_file(filename):
    if filename in {"style.css", "app.js"}:
        return send_from_directory(DASHBOARD_DIR, filename)

    return jsonify({
        "error": "Not found"
    }), 404


if __name__ == "__main__":
    app.run(
        host="127.0.0.1",
        port=5000,
        debug=True
    )
