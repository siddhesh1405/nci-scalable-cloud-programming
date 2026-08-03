# Scalable Public Transport Real-Time Analytics System

This project is an MSc Cloud Computing application for processing and monitoring public transport data. It combines GTFS-Realtime trip updates with GTFS Static schedule data, Spark processing, Athena analytics, and a Flask dashboard.

## Purpose

The system demonstrates how realtime transport events can be ingested, processed, enriched, analysed, and displayed in an operational dashboard. It supports live trip monitoring, route delay analytics, journey details, stop timelines, and route map visualisation.

## Architecture

GTFS-Realtime data is collected by a Python producer and sent to Amazon Kinesis. Amazon Data Firehose stores raw data in Amazon S3. Spark Structured Streaming processes recent trip-update events for the speed layer, while Spark batch jobs process historical data. Amazon Athena serves route analytics to the Flask API, and the dashboard consumes the API.

## Main Technologies

- Python and Flask
- GTFS-Realtime and GTFS Static
- Amazon Kinesis, Firehose, S3, and Athena
- Apache Spark and Spark Structured Streaming
- HTML, CSS, vanilla JavaScript
- Chart.js
- Leaflet with OpenStreetMap tiles

## Realtime Processing

Realtime trip updates are collected from the transport feed, decoded, and written as JSON records. The speed layer calculates route-level delay metrics from recent updates. The Flask API also exposes a local live-trips endpoint using `data/trip_updates_test.json` for dashboard development and testing.

## Batch Processing

The batch Spark job reads stored trip-update records, expands stop-level observations, and calculates historical route delay metrics. These outputs are used by Athena route analytics.

## GTFS Enrichment

GTFS Static files in `data/gtfs_static/GTFS_Realtime/` provide readable route names, trip metadata, ordered stops, stop coordinates, and route shapes. The API enriches route analytics and live trips with this metadata.

## Setup

Create and activate a Python environment, then install dependencies:

```bash
pip install -r requirements.txt
```

Create a `.env` file for local configuration. Do not commit credentials.

Required values include:

```bash
API_KEY=your_transport_api_key
```

AWS credentials should be configured through your normal local AWS environment or IAM setup, not hardcoded in source files.

## Run Flask

From the project root:

```bash
python -m api.app
```

The default Flask configuration runs on:

```text
http://127.0.0.1:5000
```

In local preview environments another port such as `5001` may be used.

## Dashboard

Open the Flask URL in a browser. The dashboard includes:

- Overview
- Live Trips
- Routes
- Analytics
- Trip Details with stop timeline and map

## API Endpoints

- `GET /api/health`
- `GET /api/routes`
- `GET /api/live-trips`
- `GET /api/live-trips?limit=100`
- `GET /api/trips/<trip_id>`

Example:

```text
GET /api/trips/5733_61758
```

returns the GTFS Static journey, stops, route shape points, and available realtime stop-update information.
