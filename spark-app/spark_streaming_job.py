import os
import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, count, avg, to_timestamp,
    radians, sin, cos, atan2, sqrt, lit, broadcast, row_number
)
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType,
    BooleanType, IntegerType
)

# ---------------------------------------------------------------------------
# Step 1: Schema for the raw Kafka messages (unchanged from before)
# ---------------------------------------------------------------------------
flight_schema = StructType([
    StructField("icao24", StringType()),
    StructField("callsign", StringType()),
    StructField("origin_country", StringType()),
    StructField("time_position", LongType()),
    StructField("last_contact", LongType()),
    StructField("longitude", DoubleType()),
    StructField("latitude", DoubleType()),
    StructField("baro_altitude", DoubleType()),
    StructField("on_ground", BooleanType()),
    StructField("velocity", DoubleType()),
    StructField("true_track", DoubleType()),
    StructField("vertical_rate", DoubleType()),
    StructField("geo_altitude", DoubleType()),
    StructField("squawk", StringType()),
    StructField("spi", BooleanType()),
    StructField("position_source", IntegerType()),
])

# ---------------------------------------------------------------------------
# Step 2: Reference data, 12 major US airports with coordinates
# Why hardcoded here rather than a database table: this is small, static
# reference data that never changes mid-stream, a classic case for a
# broadcast join rather than reading it from Postgres on every batch
# ---------------------------------------------------------------------------
AIRPORTS = [
    ("JFK", 40.6413, -73.7781),
    ("LAX", 33.9416, -118.4085),
    ("ORD", 41.9742, -87.9073),
    ("ATL", 33.6407, -84.4277),
    ("DFW", 32.8998, -97.0403),
    ("DEN", 39.8561, -104.6737),
    ("SFO", 37.6213, -122.3790),
    ("SEA", 47.4502, -122.3088),
    ("MIA", 25.7959, -80.2870),
    ("BOS", 42.3656, -71.0096),
    ("LAS", 36.0840, -115.1537),
    ("PHX", 33.4352, -112.0101),
]

RADIUS_KM = 50  # how close an aircraft must be to count as "near" an airport

# ---------------------------------------------------------------------------
# Step 3: Spark session
# ---------------------------------------------------------------------------
spark = SparkSession.builder \
    .appName("AirportCongestionStreaming") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

airports_df = spark.createDataFrame(AIRPORTS, ["airport_code", "airport_lat", "airport_lon"])

# ---------------------------------------------------------------------------
# Step 4: Read from Kafka (unchanged)
# ---------------------------------------------------------------------------
raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:19092") \
    .option("subscribe", "flight-positions") \
    .option("startingOffsets", "latest") \
    .load()

parsed_stream = raw_stream.select(
    from_json(col("value").cast("string"), flight_schema).alias("data")
).select("data.*")

parsed_stream = parsed_stream.withColumn(
    "event_time", to_timestamp(col("time_position"))
).filter(
    col("longitude").isNotNull() & col("latitude").isNotNull()
)

# ---------------------------------------------------------------------------
# Step 5: Join every aircraft record against every airport (a broadcast join,
# since the airports table is tiny, 12 rows, this avoids an expensive
# shuffle), then compute the Haversine distance between the aircraft and
# each airport
# ---------------------------------------------------------------------------
joined = parsed_stream.crossJoin(broadcast(airports_df))

EARTH_RADIUS_KM = 6371.0

distance_expr = (
    EARTH_RADIUS_KM * lit(2) * atan2(
        sqrt(
            sin((radians(col("airport_lat")) - radians(col("latitude"))) / 2) ** 2
            + cos(radians(col("latitude"))) * cos(radians(col("airport_lat")))
            * sin((radians(col("airport_lon")) - radians(col("longitude"))) / 2) ** 2
        ),
        sqrt(
            lit(1) - (
                sin((radians(col("airport_lat")) - radians(col("latitude"))) / 2) ** 2
                + cos(radians(col("latitude"))) * cos(radians(col("airport_lat")))
                * sin((radians(col("airport_lon")) - radians(col("longitude"))) / 2) ** 2
            )
        )
    )
)

with_distance = joined.withColumn("distance_km", distance_expr)

# Keep only aircraft within RADIUS_KM of at least one airport.
# Simplification worth noting: since major US airports are generally well
# over 100km apart, an aircraft rarely falls within range of two at once,
# so we don't need to de-duplicate to a single "nearest" airport here
near_airport = with_distance.filter(col("distance_km") <= RADIUS_KM)

# ---------------------------------------------------------------------------
# Step 6: Windowed aggregation, now grouped by airport instead of country
# ---------------------------------------------------------------------------
aggregated = near_airport \
    .withWatermark("event_time", "2 minutes") \
    .groupBy(
        window(col("event_time"), "1 minute"),
        col("airport_code")
    ) \
    .agg(
        count("*").alias("aircraft_count"),
        avg("velocity").alias("avg_velocity")
    )

aggregated = aggregated.select(
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    col("airport_code"),
    col("aircraft_count"),
    col("avg_velocity")
)

# ---------------------------------------------------------------------------
# Step 7: Write to Postgres with an upsert (ON CONFLICT), not a plain append
# Why: in "update" mode, Spark re-emits a window's row every time new data
# arrives for it within the watermark period, a plain append would create
# a new duplicate row each time instead of correcting the existing one
# ---------------------------------------------------------------------------
PG_HOST = os.environ.get("POSTGRES_HOST", "postgres")
PG_PORT = os.environ.get("POSTGRES_PORT", "5432")
PG_DB = os.environ.get("POSTGRES_DB", "flightdb")
PG_USER = os.environ.get("POSTGRES_USER", "flightuser")
PG_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "flightpass")


def write_to_postgres(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        print(f"Batch {batch_id}: no rows, skipping")
        return

    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB,
        user=PG_USER, password=PG_PASSWORD
    )
    cur = conn.cursor()

    values = [
        (r.window_start, r.window_end, r.airport_code, r.aircraft_count, r.avg_velocity)
        for r in rows
    ]

    # ON CONFLICT requires a unique constraint on (window_start, airport_code),
    # created once up front, see the accompanying migration note
    execute_values(
        cur,
        """
        INSERT INTO airport_congestion (window_start, window_end, airport_code, aircraft_count, avg_velocity)
        VALUES %s
        ON CONFLICT (window_start, airport_code)
        DO UPDATE SET
            aircraft_count = EXCLUDED.aircraft_count,
            avg_velocity = EXCLUDED.avg_velocity,
            window_end = EXCLUDED.window_end
        """,
        values
    )

    conn.commit()
    cur.close()
    conn.close()
    print(f"Batch {batch_id}: upserted {len(rows)} rows into airport_congestion")


# ---------------------------------------------------------------------------
# Step 8: A SECOND, independent output from the same upstream data
# Why this exists: real streaming systems rarely have just one consumer of
# a stream, one pipeline often feeds both a summary view (for dashboards)
# and a raw, per-record view (for traceability, debugging, or a different
# downstream system). This writes individual aircraft-near-airport events,
# with callsign and distance, alongside the aggregated counts above, two
# independent sinks from one source stream
# ---------------------------------------------------------------------------
raw_near_airport = near_airport.select(
    col("event_time"),
    col("icao24"),
    col("callsign"),
    col("airport_code"),
    col("distance_km"),
    col("velocity")
)


def write_raw_to_postgres(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        print(f"Raw batch {batch_id}: no rows, skipping")
        return

    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB,
        user=PG_USER, password=PG_PASSWORD
    )
    cur = conn.cursor()

    values = [
        (r.event_time, r.icao24, r.callsign, r.airport_code, r.distance_km, r.velocity)
        for r in rows
    ]

    # Plain insert, not an upsert: each raw event (one aircraft, one
    # timestamp, one airport) is naturally a new fact, not a running total
    # to be corrected, so there's nothing to "conflict" with here
    execute_values(
        cur,
        """
        INSERT INTO aircraft_near_airport_raw
            (event_time, icao24, callsign, airport_code, distance_km, velocity)
        VALUES %s
        """,
        values
    )

    conn.commit()
    cur.close()
    conn.close()
    print(f"Raw batch {batch_id}: inserted {len(rows)} individual aircraft records")


# ---------------------------------------------------------------------------
# Step 9: Start BOTH streams, each with its own checkpoint location
# Why separate checkpoints matter: each writeStream query tracks its own
# progress independently, if one sink's checkpoint were shared or missing,
# a restart could corrupt or duplicate that sink's state without affecting
# the other, keeping them separate keeps the two sinks truly independent
# ---------------------------------------------------------------------------
aggregated_query = aggregated.writeStream \
    .outputMode("update") \
    .foreachBatch(write_to_postgres) \
    .option("checkpointLocation", "/opt/spark-apps/checkpoints/airport_congestion") \
    .trigger(processingTime="30 seconds") \
    .start()

raw_query = raw_near_airport.writeStream \
    .outputMode("append") \
    .foreachBatch(write_raw_to_postgres) \
    .option("checkpointLocation", "/opt/spark-apps/checkpoints/aircraft_raw") \
    .trigger(processingTime="30 seconds") \
    .start()

spark.streams.awaitAnyTermination()