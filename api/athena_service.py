import time

import boto3

AWS_REGION = "us-east-1"
DATABASE_NAME = "public_transport_analytics"
ATHENA_OUTPUT = (
    "s3://scalable-public-transport-analytics-siddhesh/athena-results/"
)

athena = boto3.client("athena", region_name=AWS_REGION)


def run_query(query):
    """Run an Athena query and return the result rows."""

    response = athena.start_query_execution(
        QueryString=query,
        QueryExecutionContext={"Database": DATABASE_NAME},
        ResultConfiguration={"OutputLocation": ATHENA_OUTPUT},
    )

    query_id = response["QueryExecutionId"]

    while True:
        status = athena.get_query_execution(
            QueryExecutionId=query_id
        )

        state = status["QueryExecution"]["Status"]["State"]

        if state == "SUCCEEDED":
            break

        if state in ("FAILED", "CANCELLED"):
            reason = status["QueryExecution"]["Status"].get(
                "StateChangeReason", "Unknown error"
            )
            raise RuntimeError(f"Athena query failed: {reason}")

        time.sleep(1)

    return athena.get_query_results(QueryExecutionId=query_id)


def get_route_analytics(limit=20):
    """Return routes with the highest current average delay."""

    query = f"""
        SELECT
            route_id,
            historical_avg_delay_minutes,
            realtime_avg_delay_minutes,
            historical_max_delay_minutes,
            realtime_max_delay_minutes,
            realtime_delayed_trips
        FROM route_analytics
        ORDER BY realtime_avg_delay_minutes DESC
        LIMIT {int(limit)}
    """

    return run_query(query)