# Real-Time Airport Congestion Monitoring Pipeline

A real-time data pipeline that ingests live aircraft position data, detects when aircraft are near 12 major US airports, and surfaces congestion signals in near real time, built with Kafka, Spark Structured Streaming, Postgres, dbt, and Streamlit.

## The Problem

Airport operations teams need to know when traffic near a facility is building up, not from a report after the fact, but while it's happening, so they can reroute traffic or adjust runway scheduling before congestion compounds.

Live aircraft telemetry (ADS-B data, surfaced by OpenSky Network) makes this genuinely hard to do well:

- **High volume, continuous**: thousands of aircraft report position every few seconds, with no natural batch boundary
- **Out-of-order arrival**: different ground receivers pick up each aircraft's signal at different times, so a position update can arrive up to a couple of minutes after its actual timestamp
- **No built-in notion of "near an airport"**: raw telemetry gives latitude and longitude, not proximity to any specific facility, that has to be computed

This project builds a pipeline that filters a live, high-volume stream down to aircraft actually near 12 major US airports, aggregates that into per-minute congestion counts, and flags when a specific airport is running meaningfully above its own historical average, while correctly handling data that arrives late or out of order.

## Architecture

![Architecture Diagram](architecture.svg)

**Data flow:**
1. A Python producer polls the OpenSky Network API every 15 seconds, retrieving live state vectors for thousands of aircraft globally
2. Records are published to a Kafka topic (`flight-positions`), keyed by aircraft ID (`icao24`) to preserve per-aircraft ordering
3. A Spark Structured Streaming job parses each record, then runs a broadcast join against a small static table of 12 major US airports and computes the Haversine distance from each aircraft to each airport
4. Aircraft within 50km of an airport are kept, everything else is filtered out
5. The filtered stream **fans out into two independent output sinks**:
   - A windowed aggregate (1-minute windows, 2-minute watermark) grouped by airport, upserted into Postgres so re-emitted windows update in place instead of duplicating
   - A raw, per-aircraft feed (callsign, distance, velocity), appended into a second Postgres table, preserving the detail the aggregate discards
6. Each sink has its own independent checkpoint location, so a restart resumes correctly without reprocessing or losing state
7. dbt builds a staging layer on both raw tables, a marts model (`airport_traffic_summary`) rolling up overall traffic per airport, and six data quality tests
8. A Streamlit dashboard queries the marts layer live, shows per-airport trends, and flags any airport currently running at 1.5x or more of its own historical average

## Why Kafka (not calling the API directly from Spark)

Kafka's core job here is decoupling: it sits between the producer and Spark so neither has to talk to the other directly or move at the other's pace.

- **Durability**: if Spark restarts, it resumes from its last processed offset instead of losing whatever data arrived during the downtime
- **Speed mismatch protection**: the producer writes a new batch every 15 seconds regardless of how long Spark's processing takes, Kafka absorbs the gap
- **Ordering per aircraft**: messages are keyed by `icao24`, guaranteeing all updates for one aircraft land in the same partition, in order
- **Replayability**: Kafka's retention means historical data can be reprocessed if the aggregation logic changes

## Tech Stack

| Component | Tool | Purpose |
|---|---|---|
| Data Source | OpenSky Network API | Live aircraft state vectors (OAuth2 authenticated) |
| Message Broker | Apache Kafka (KRaft mode) | Durable, decoupled event streaming |
| Stream Processing | Apache Spark 4.1 (Structured Streaming) | Geospatial filtering, windowed aggregation, dual-sink fan-out |
| Storage | PostgreSQL 16 | Two independent tables, one per sink |
| Transformation | dbt | Staging + marts models, 6 data quality tests |
| Visualization | Streamlit, pgAdmin | Live dashboard with congestion alerts, ad hoc querying |
| Orchestration | Docker Compose | Fully containerized, single-command startup |

Everything runs via a single `docker compose up -d`, no local installs beyond Docker and Python for the producer script.

## Key Engineering Decisions

**A single stream, two independent sinks**

Real streaming systems rarely serve just one consumer. This pipeline reads the same filtered stream once and writes it to two places: an aggregated view (for dashboards and trend analysis) and a raw per-aircraft view (for traceability and detail that aggregation would otherwise discard). Each sink has its own checkpoint, so one sink failing or restarting doesn't affect the other.

**Checkpointing**

Each `writeStream` query specifies its own `checkpointLocation`. Without this, a Spark restart would have no memory of which Kafka offsets were already processed or which windows were in progress, it would either reprocess everything or silently lose state. This is one of the first things a streaming interviewer checks, and it's easy to get wrong by omission.

**Upsert instead of plain append**

In `update` output mode, Spark re-emits a window's row every time new data arrives for it within the watermark period. A plain append would create a new duplicate row on every update instead of correcting the existing one. The aggregated sink writes with `ON CONFLICT (window_start, airport_code) DO UPDATE`, so re-emitted windows update in place.

**Watermarking for late data**

Aircraft position timestamps can arrive a couple of minutes after their nominal event time. The pipeline uses `.withWatermark("event_time", "2 minutes")`, keeping a window open for late records for 2 minutes past its end before finalizing it, a deliberate tradeoff between result latency and completeness.

**Haversine distance via a broadcast join**

The 12-airport reference table is small and effectively static, so it's broadcast to every Spark executor rather than read from a database on each batch. Distance is computed with the Haversine formula using native Spark SQL math functions, not a Python UDF, so the calculation runs at Spark's native speed even across thousands of aircraft per batch.

**A concrete congestion alert, not just a chart**

The dashboard doesn't only display numbers, it compares each airport's latest 1-minute window against its own historical average and flags anything running 1.5x or higher. This is the feature that actually ties the project to the stated business case: surfacing unusual buildup, not just reporting totals.

## Data Quality

Six dbt tests run against the staging layer:
- `not_null` on `airport_code`, `aircraft_count`, `window_start`, `icao24`, `distance_km`
- `accepted_values` on `airport_code`, restricted to the 12 tracked airports

All six pass on every `dbt test` run.

## Project Structure

```
flight-pipeline/
├── docker-compose.yml           # Full stack: Kafka, Postgres, Spark, pgAdmin, dbt, Streamlit
├── architecture.svg             # Architecture diagram
├── producer.py                  # OpenSky API -> Kafka producer
├── test_opensky.py              # Isolated OpenSky auth/connectivity test
├── requirements.txt
├── spark-app/
│   └── spark_streaming_job.py   # Dual-sink Structured Streaming job
├── streamlit-app/
│   ├── app.py                   # Live dashboard with congestion alerts
│   └── requirements.txt
└── dbt_project/
    ├── dbt_project.yml
    └── models/
        ├── staging/
        │   ├── sources.yml
        │   ├── schema.yml                       # dbt tests
        │   ├── stg_airport_congestion.sql
        │   └── stg_aircraft_near_airport.sql
        └── marts/
            └── airport_traffic_summary.sql
```

## Running It

**Prerequisites:** Docker Desktop, Python 3.10+, a free OpenSky Network account (for API credentials)

```powershell
# 1. Start the full stack
docker compose up -d

# 2. Install Python dependencies
pip install -r requirements.txt

# 3. Set up OpenSky credentials in a .env file
#    OPENSKY_CLIENT_ID=your_client_id
#    OPENSKY_CLIENT_SECRET=your_client_secret

# 4. Create the two Postgres tables (see dbt_project/models/staging/schema.yml
#    for the expected columns), then install the Postgres driver in Spark:
docker exec -it spark pip install psycopg2-binary

# 5. Start the producer
python producer.py

# 6. Run the Spark streaming job
docker exec -it spark /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2 /opt/spark-apps/spark_streaming_job.py

# 7. Run dbt models and tests
docker exec -it dbt dbt run --project-dir /usr/app --profiles-dir /root/.dbt
docker exec -it dbt dbt test --project-dir /usr/app --profiles-dir /root/.dbt
```

View the live dashboard at `http://localhost:8501`, or query directly via pgAdmin at `http://localhost:5050`:

```sql
SELECT * FROM airport_traffic_summary ORDER BY total_aircraft_observed DESC;
```

## Future Work

- A dead-letter Kafka topic for malformed records, with a tracked percentage of bad records
- Throughput and end-to-end latency metrics (event time vs. Postgres write time)
- A companion project exploring the same domain via Databricks and Delta Lake

## Author

Komal Pravinkumar Khairnar