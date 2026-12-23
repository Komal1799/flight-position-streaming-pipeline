import streamlit as st
import pandas as pd
from sqlalchemy import create_engine
import plotly.express as px
import time

REFRESH_SECONDS = 15

st.set_page_config(
    page_title="Airport Congestion Dashboard",
    layout="wide",
)


@st.cache_resource
def get_engine():
    return create_engine(
        "postgresql+psycopg2://flightuser:flightpass@postgres:5432/flightdb"
    )


engine = get_engine()

st.title("Real-Time Airport Congestion Dashboard")
st.caption(
    "Live aircraft density near 12 major US airports, streamed via Kafka, "
    "aggregated with Spark Structured Streaming (watermarked, checkpointed), "
    "and modeled with dbt."
)

# ---- Query 1: overall summary per airport, from the dbt marts model ----
@st.cache_data(ttl=REFRESH_SECONDS)
def load_airport_summary():
    query = """
        SELECT airport_code, total_aircraft_observed, avg_velocity_overall,
               peak_aircraft_in_single_window, windows_observed
        FROM airport_traffic_summary
        ORDER BY total_aircraft_observed DESC
    """
    return pd.read_sql(query, engine)


# ---- Query 2: aircraft count trend over time, per airport ----
@st.cache_data(ttl=REFRESH_SECONDS)
def load_traffic_over_time():
    query = """
        SELECT window_start, airport_code, aircraft_count
        FROM airport_congestion
        ORDER BY window_start DESC
        LIMIT 300
    """
    df = pd.read_sql(query, engine)
    return df.sort_values("window_start")


# ---- Query 3: the latest window's count per airport, used for the
# congestion alert below, compared against each airport's own average ----
@st.cache_data(ttl=REFRESH_SECONDS)
def load_latest_window_counts():
    query = """
        SELECT airport_code, aircraft_count, window_start
        FROM airport_congestion
        WHERE window_start = (SELECT MAX(window_start) FROM airport_congestion)
    """
    return pd.read_sql(query, engine)


# ---- Query 4: live, individual aircraft near each airport right now,
# from the second sink, this is the per-plane detail the aggregates discard ----
@st.cache_data(ttl=REFRESH_SECONDS)
def load_latest_aircraft():
    query = """
        SELECT event_time, airport_code, callsign, distance_km, velocity
        FROM aircraft_near_airport_raw
        ORDER BY event_time DESC
        LIMIT 25
    """
    return pd.read_sql(query, engine)


summary_df = load_airport_summary()
trend_df = load_traffic_over_time()
latest_window_df = load_latest_window_counts()
aircraft_df = load_latest_aircraft()

col1, col2 = st.columns([2, 1])

with col1:
    st.subheader("Total Aircraft Observed by Airport")
    fig = px.bar(
        summary_df,
        x="airport_code",
        y="total_aircraft_observed",
        labels={"airport_code": "Airport", "total_aircraft_observed": "Total Aircraft Observed"},
    )
    st.plotly_chart(fig, use_container_width=True)

with col2:
    st.subheader("Summary Stats")
    st.metric("Airports Tracked", len(summary_df))
    st.metric(
        "Peak Single-Window Count",
        int(summary_df["peak_aircraft_in_single_window"].max()) if not summary_df.empty else 0,
    )
    st.metric("Aircraft Tracked Near Airports (latest)", int(aircraft_df.shape[0]))

st.subheader("Aircraft Count Over Time, by Airport")
fig2 = px.line(
    trend_df,
    x="window_start",
    y="aircraft_count",
    color="airport_code",
    labels={"window_start": "Time Window", "aircraft_count": "Aircraft Count", "airport_code": "Airport"},
)
st.plotly_chart(fig2, use_container_width=True)

# ---- Congestion alert: compare the latest window's count per airport
# against that airport's own historical average, from the summary table.
# This is the concrete feature tying the dashboard to the actual business
# case, flagging unusual buildup instead of just displaying raw numbers ----
st.subheader("Congestion Alerts")

if not latest_window_df.empty and not summary_df.empty:
    merged = latest_window_df.merge(summary_df, on="airport_code", how="left")
    merged["historical_avg_per_window"] = (
        merged["total_aircraft_observed"] / merged["windows_observed"]
    )
    merged["congestion_ratio"] = merged["aircraft_count"] / merged["historical_avg_per_window"]
    alerts = merged[merged["congestion_ratio"] >= 1.5].sort_values(
        "congestion_ratio", ascending=False
    )

    if alerts.empty:
        st.info("No airports currently showing unusual congestion (latest window vs. historical average).")
    else:
        for _, row in alerts.iterrows():
            st.warning(
                f"{row['airport_code']}: {int(row['aircraft_count'])} aircraft in the latest window, "
                f"{row['congestion_ratio']:.1f}x its historical average "
                f"({row['historical_avg_per_window']:.1f})."
            )
else:
    st.info("Waiting for enough data to compute congestion alerts.")

st.subheader("Live Aircraft Near Airports")
st.dataframe(aircraft_df, use_container_width=True)

st.caption(f"Auto-refreshing every {REFRESH_SECONDS} seconds.")
time.sleep(REFRESH_SECONDS)
st.rerun()