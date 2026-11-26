"""Unified Campus Intelligence Dashboard (Streamlit).

Interactive analytical dashboard for the Models and Robotics Section (MaRS),
IIT Roorkee placement project. Reads pre-aggregated Star Schema marts via
the FastAPI serving layer (with automatic fallback to direct PostgreSQL).

All data is SIMULATED (`simulated: true`).
"""
import os
import time
from typing import Any

import httpx
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg
from psycopg.rows import dict_row
import streamlit as st

API_BASE_URL = os.getenv("API_BASE_URL", "http://localhost:8000")
POSTGRES_DSN = os.getenv(
    "POSTGRES_DSN", "postgresql://campus:campus@localhost:5433/campus"
)

st.set_page_config(
    page_title="Unified Campus Intelligence Dashboard | MaRS IITR",
    page_icon="🏛️",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Custom styling for dark-mode / IIT Roorkee gold & navy theme
st.markdown(
    """
    <style>
    .sim-banner {
        background: linear-gradient(90deg, #1e293b 0%, #0f172a 100%);
        border-left: 4px solid #f59e0b;
        padding: 0.65rem 1rem;
        border-radius: 0.375rem;
        margin-bottom: 1rem;
        font-size: 0.9rem;
    }
    </style>
    """,
    unsafe_allow_html=True,
)


def fetch_api_or_db(endpoint: str, fallback_sql: str, params: tuple = ()) -> dict[str, Any]:
    """Fetch from FastAPI service first; fall back to direct Postgres if API is offline."""
    try:
        with httpx.Client(timeout=3.0) as client:
            resp = client.get(f"{API_BASE_URL}{endpoint}")
            resp.raise_for_status()
            payload = resp.json()
            payload["source_mode"] = "FastAPI"
            return payload
    except Exception:
        t0 = time.perf_counter()
        with psycopg.connect(POSTGRES_DSN, row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(fallback_sql, params)
                rows = list(cur.fetchall())
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
        return {
            "simulated": True,
            "cached": False,
            "query_ms": elapsed_ms,
            "count": len(rows),
            "data": rows,
            "source_mode": "Direct Postgres",
        }


def run_live_benchmark_comparison(location: str) -> dict[str, float]:
    """Run a live query speed comparison: Raw JSONB scan vs. Star Schema Mart lookup."""
    raw_sql = """
        SELECT
            jsonb_extract_path_text(payload, 'location') AS location,
            event_ts::date AS date_key,
            extract(hour FROM event_ts)::smallint AS hour,
            sum(CASE WHEN jsonb_extract_path_text(payload, 'direction') = 'in'
                     THEN (jsonb_extract_path_text(payload, 'count'))::int ELSE 0 END) AS total_in,
            sum(CASE WHEN jsonb_extract_path_text(payload, 'direction') = 'out'
                     THEN (jsonb_extract_path_text(payload, 'count'))::int ELSE 0 END) AS total_out
        FROM raw.events
        WHERE event_type = 'footfall'
          AND jsonb_extract_path_text(payload, 'location') = %s
        GROUP BY 1, 2, 3
        ORDER BY 2 DESC, 3 ASC
    """
    mart_sql = """
        SELECT
            dl.location_name AS location,
            f.date_key,
            f.hour,
            f.total_in,
            f.total_out
        FROM marts.fact_footfall_hourly f
        JOIN marts.dim_location dl ON dl.location_id = f.location_id
        WHERE dl.location_name = %s
        ORDER BY f.date_key DESC, f.hour ASC
    """
    with psycopg.connect(POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            t0 = time.perf_counter()
            cur.execute(raw_sql, (location,))
            raw_rows = len(cur.fetchall())
            raw_ms = (time.perf_counter() - t0) * 1000

            t1 = time.perf_counter()
            cur.execute(mart_sql, (location,))
            mart_rows = len(cur.fetchall())
            mart_ms = (time.perf_counter() - t1) * 1000

    return {
        "raw_ms": round(raw_ms, 2),
        "mart_ms": round(mart_ms, 2),
        "speedup": round(raw_ms / max(mart_ms, 0.01), 1),
        "rows_returned": mart_rows,
    }


# ---------------------------------------------------------------------------
# Header & Sidebar
# ---------------------------------------------------------------------------

st.title("🏛️ Unified Campus Intelligence Dashboard")
st.caption("Models and Robotics Section (MaRS) • IIT Roorkee • End-to-End Streaming & Medallion Data Warehouse")

st.markdown(
    '<div class="sim-banner">'
    "⚠️ <strong>SIMULATED DATA NOTICE:</strong> All sensor counts, mess ratings, and student hashes are "
    "synthetically generated with <code>simulated: true</code> Kafka headers. Place names represent IIT Roorkee "
    "campus locations for demonstration clarity."
    "</div>",
    unsafe_allow_html=True,
)

# Load core datasets
footfall_res = fetch_api_or_db(
    "/api/v1/footfall/hourly",
    """
    SELECT dl.location_name AS location, f.date_key, f.hour, dd.day_of_week,
           dd.is_weekend, f.total_in, f.total_out, f.net_flow, f.reading_count
      FROM marts.fact_footfall_hourly f
      JOIN marts.dim_location dl ON dl.location_id = f.location_id
      JOIN marts.dim_date dd ON dd.date_key = f.date_key
     ORDER BY f.date_key DESC, f.hour ASC, dl.location_name ASC
    """,
)
mess_res = fetch_api_or_db(
    "/api/v1/mess/ratings",
    """
    SELECT dh.hostel_name AS hostel, m.date_key, m.meal, dd.is_weekend,
           m.avg_rating::float8 AS avg_rating, m.rating_count, m.min_rating, m.max_rating
      FROM marts.fact_mess_daily m
      JOIN marts.dim_hostel dh ON dh.hostel_id = m.hostel_id
      JOIN marts.dim_date dd ON dd.date_key = m.date_key
     ORDER BY m.date_key DESC, m.avg_rating DESC
    """,
)
events_res = fetch_api_or_db(
    "/api/v1/events/registrations",
    """
    SELECT r.campus_event_id, de.campus_event_name, r.date_key, dd.is_weekend,
           r.registrations, r.cancellations, r.net_signups,
           CASE WHEN r.registrations > 0
                THEN round((r.cancellations::numeric / r.registrations) * 100, 2)::float8
                ELSE 0.0 END AS cancellation_rate_pct
      FROM marts.fact_event_registrations r
      JOIN marts.dim_campus_event de ON de.campus_event_id = r.campus_event_id
      JOIN marts.dim_date dd ON dd.date_key = r.date_key
     ORDER BY r.date_key DESC, r.net_signups DESC
    """,
)

df_ff = pd.DataFrame(footfall_res["data"])
df_mess = pd.DataFrame(mess_res["data"])
df_events = pd.DataFrame(events_res["data"])

with st.sidebar:
    st.header("⚙️ Serving Telemetry")
    st.metric("Serving Mode", footfall_res.get("source_mode", "FastAPI"))
    st.metric(
        "Footfall Mart Query Time",
        f"{footfall_res['query_ms']} ms",
        delta="TTL Cache Hit" if footfall_res.get("cached") else "Postgres Index Scan",
    )
    if st.button("🔄 Refresh / Test Cache Hit", use_container_width=True):
        st.rerun()

    st.divider()
    st.subheader("🔎 Global Filters")
    if not df_ff.empty:
        all_dates = sorted(df_ff["date_key"].astype(str).unique())
        selected_dates = st.multiselect("Select Dates", all_dates, default=all_dates)
    else:
        selected_dates = []

# Filter by selected dates
if selected_dates:
    if not df_ff.empty:
        df_ff = df_ff[df_ff["date_key"].astype(str).isin(selected_dates)]
    if not df_mess.empty:
        df_mess = df_mess[df_mess["date_key"].astype(str).isin(selected_dates)]
    if not df_events.empty:
        df_events = df_events[df_events["date_key"].astype(str).isin(selected_dates)]

# Top KPI Cards
kpi1, kpi2, kpi3, kpi4 = st.columns(4)
kpi1.metric(
    "Total Footfall Entries (In)",
    f"{int(df_ff['total_in'].sum()):,}" if not df_ff.empty else "0",
    help="Sum of total_in from marts.fact_footfall_hourly",
)
kpi2.metric(
    "Sensor Readings Aggregated",
    f"{int(df_ff['reading_count'].sum()):,}" if not df_ff.empty else "0",
    help="Total raw footfall events aggregated into hourly buckets",
)
kpi3.metric(
    "Campus-Wide Mess Rating",
    f"{df_mess['avg_rating'].mean():.2f} / 5.0" if not df_mess.empty else "N/A",
    help="Mean daily hostel mess rating across all meals",
)
kpi4.metric(
    "Net Event Signups",
    f"{int(df_events['net_signups'].sum()):,}" if not df_events.empty else "0",
    delta=f"-{int(df_events['cancellations'].sum()):,} cancellations" if not df_events.empty else None,
    delta_color="normal",
)

# ---------------------------------------------------------------------------
# Tabs
# ---------------------------------------------------------------------------

tab_ff, tab_mess, tab_events, tab_health = st.tabs(
    [
        "🚶 Library & Gate Footfall",
        "🍽️ Hostel Mess Leaderboard",
        "🤖 MaRS & Campus Events",
        "⚡ Pipeline Health & Benchmarks",
    ]
)

with tab_ff:
    st.subheader("Hourly Campus Footfall & Peak-Hour Analysis")
    if df_ff.empty:
        st.warning("No footfall data available for the selected dates.")
    else:
        col_a, col_b = st.columns([3, 2])
        with col_a:
            # Location x Hour Heatmap
            pivot_ff = (
                df_ff.groupby(["location", "hour"], as_index=False)["total_in"]
                .sum()
                .pivot(index="location", columns="hour", values="total_in")
                .fillna(0)
            )
            fig_heat = px.imshow(
                pivot_ff,
                labels=dict(x="Hour of Day (IST, 0–23)", y="Campus Location", color="Total Inflow"),
                title="Footfall Inflow Heatmap (Location × Hour of Day)",
                aspect="auto",
                color_continuous_scale="YlOrRd",
            )
            st.plotly_chart(fig_heat, use_container_width=True)

        with col_b:
            loc_summary = (
                df_ff.groupby("location", as_index=False)[["total_in", "total_out", "net_flow", "reading_count"]]
                .sum()
                .sort_values("total_in", ascending=True)
            )
            fig_loc = px.bar(
                loc_summary,
                x=["total_in", "total_out"],
                y="location",
                orientation="h",
                barmode="group",
                title="Cumulative Inflow vs. Outflow by Location",
                labels={"value": "Headcount", "location": "Location", "variable": "Direction"},
            )
            st.plotly_chart(fig_loc, use_container_width=True)

        # Hourly profile for a chosen location
        loc_list = ["All Locations"] + sorted(df_ff["location"].unique().tolist())
        chosen_loc = st.selectbox("Inspect Hourly Flow Profile for Location:", loc_list)
        df_plot = df_ff if chosen_loc == "All Locations" else df_ff[df_ff["location"] == chosen_loc]
        hourly_profile = (
            df_plot.groupby("hour", as_index=False)[["total_in", "total_out", "net_flow"]].sum()
        )
        fig_hour = go.Figure()
        fig_hour.add_trace(go.Bar(x=hourly_profile["hour"], y=hourly_profile["total_in"], name="Total In"))
        fig_hour.add_trace(go.Bar(x=hourly_profile["hour"], y=hourly_profile["total_out"], name="Total Out"))
        fig_hour.add_trace(
            go.Scatter(
                x=hourly_profile["hour"],
                y=hourly_profile["net_flow"],
                name="Net Flow (In − Out)",
                mode="lines+markers",
            )
        )
        fig_hour.update_layout(
            title=f"Hourly Inflow, Outflow & Net Flow — {chosen_loc}",
            xaxis_title="Hour of Day (IST)",
            yaxis_title="People Count",
            barmode="group",
        )
        st.plotly_chart(fig_hour, use_container_width=True)

        st.divider()
        st.subheader("🧠 Footfall Anomaly Detection (seasonal baseline + IsolationForest)")
        anom_res = fetch_api_or_db(
            "/api/v1/footfall/anomalies?only_anomalies=true",
            """
            SELECT dl.location_name AS location, a.date_key, a.hour, dd.is_weekend,
                   a.total_in, a.total_out, a.net_flow, a.reading_count,
                   a.expected_in::float8 AS expected_in,
                   a.z_score::float8 AS z_score, a.anomaly_score::float8 AS anomaly_score,
                   a.is_anomaly, a.anomaly_reason
              FROM marts.fact_footfall_anomalies a
              JOIN marts.dim_location dl ON dl.location_id = a.location_id
              JOIN marts.dim_date dd ON dd.date_key = a.date_key
             WHERE a.is_anomaly = TRUE
             ORDER BY a.anomaly_score ASC, a.date_key DESC, a.hour ASC
            """,
        )
        df_anom = pd.DataFrame(anom_res.get("data", []))
        if chosen_loc != "All Locations" and not df_anom.empty:
            df_anom = df_anom[df_anom["location"] == chosen_loc]

        if df_anom.empty:
            st.info("No anomalous footfall hours flagged for the current selection.")
        else:
            c_anom1, c_anom2 = st.columns([2, 3])
            with c_anom1:
                fig_anom = px.scatter(
                    df_anom,
                    x="hour",
                    y="total_in",
                    color="location",
                    size=df_anom["z_score"].abs().clip(lower=0.5),
                    hover_data=["date_key", "expected_in", "net_flow", "z_score", "anomaly_score", "anomaly_reason"],
                    title="Flagged Hours (size = |robust z| vs. seasonal baseline)",
                )
                st.plotly_chart(fig_anom, use_container_width=True)
            with c_anom2:
                st.dataframe(
                    df_anom[
                        [
                            "location",
                            "date_key",
                            "hour",
                            "total_in",
                            "expected_in",
                            "total_out",
                            "net_flow",
                            "z_score",
                            "anomaly_score",
                            "anomaly_reason",
                        ]
                    ],
                    use_container_width=True,
                    hide_index=True,
                )

with tab_mess:
    st.subheader("Hostel Mess Quality Leaderboard & Meal Breakdown")
    if df_mess.empty:
        st.warning("No mess feedback data available.")
    else:
        col_m1, col_m2 = st.columns(2)
        with col_m1:
            leaderboard = (
                df_mess.assign(rating_sum=df_mess["avg_rating"] * df_mess["rating_count"])
                .groupby("hostel", as_index=False)
                .agg(
                    rating_sum=("rating_sum", "sum"),
                    total_reviews=("rating_count", "sum"),
                    min_rating=("min_rating", "min"),
                    max_rating=("max_rating", "max"),
                )
            )
            # Weighted by review count: a day with 300 reviews counts more than a day with 3.
            leaderboard["avg_rating"] = (leaderboard["rating_sum"] / leaderboard["total_reviews"]).round(2)
            leaderboard = leaderboard.drop(columns="rating_sum").sort_values("avg_rating", ascending=False)
            fig_lb = px.bar(
                leaderboard.sort_values("avg_rating", ascending=True),
                x="avg_rating",
                y="hostel",
                orientation="h",
                color="avg_rating",
                text="avg_rating",
                color_continuous_scale="RdYlGn",
                range_x=[1, 5],
                title="Bhawan Mess Leaderboard (Weighted Mean Rating)",
            )
            st.plotly_chart(fig_lb, use_container_width=True)

        with col_m2:
            meal_matrix = (
                df_mess.groupby(["hostel", "meal"], as_index=False)["avg_rating"]
                .mean()
                .pivot(index="hostel", columns="meal", values="avg_rating")
                .reindex(columns=["breakfast", "lunch", "snacks", "dinner"])
            )
            fig_meal = px.imshow(
                meal_matrix.round(2),
                text_auto=True,
                color_continuous_scale="RdYlGn",
                zmin=2.0,
                zmax=4.5,
                title="Hostel × Meal Rating Matrix",
                aspect="auto",
            )
            st.plotly_chart(fig_meal, use_container_width=True)

        st.dataframe(leaderboard, use_container_width=True, hide_index=True)

with tab_events:
    st.subheader("MaRS & Campus Event Registration Funnel")
    if df_events.empty:
        st.warning("No event registration data available.")
    else:
        ev_summary = (
            df_events.groupby(["campus_event_id", "campus_event_name"], as_index=False)
            .agg(
                registrations=("registrations", "sum"),
                cancellations=("cancellations", "sum"),
                net_signups=("net_signups", "sum"),
            )
            .sort_values("net_signups", ascending=False)
        )
        ev_summary["cancellation_rate_pct"] = (
            (ev_summary["cancellations"] / ev_summary["registrations"].clip(lower=1)) * 100
        ).round(2)

        col_e1, col_e2 = st.columns(2)
        with col_e1:
            fig_ev = px.bar(
                ev_summary,
                x="campus_event_name",
                y=["registrations", "cancellations", "net_signups"],
                barmode="group",
                title="Event Registrations vs. Cancellations vs. Net Signups",
            )
            st.plotly_chart(fig_ev, use_container_width=True)

        with col_e2:
            fig_trend = px.line(
                df_events.sort_values("date_key"),
                x="date_key",
                y="net_signups",
                color="campus_event_name",
                markers=True,
                title="Daily Net Signups Trend by Campus Event",
            )
            st.plotly_chart(fig_trend, use_container_width=True)

        st.dataframe(ev_summary, use_container_width=True, hide_index=True)

with tab_health:
    st.subheader("End-to-End Pipeline Health, Watermarks & Query Speedup Proof")
    try:
        with psycopg.connect(POSTGRES_DSN, row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        (SELECT count(*) FROM raw.events) AS raw_events,
                        (SELECT count(*) FROM staging.footfall) AS stg_footfall,
                        (SELECT count(*) FROM staging.mess_feedback) AS stg_mess,
                        (SELECT count(*) FROM staging.event_registration) AS stg_reg,
                        (SELECT count(*) FROM marts.fact_footfall_hourly) AS fact_ff,
                        (SELECT count(*) FROM marts.fact_mess_daily) AS fact_mess,
                        (SELECT count(*) FROM marts.fact_event_registrations) AS fact_reg,
                        round((extract(epoch FROM now() - (SELECT max(ingested_at) FROM raw.events)) / 60)::numeric, 1) AS freshness_min
                    """
                )
                counts = cur.fetchone()

                cur.execute("SELECT table_name, last_watermark FROM staging.watermarks ORDER BY table_name")
                wm_rows = cur.fetchall()

                cur.execute(
                    """
                    SELECT kafka_partition, count(*) AS messages,
                           round((count(*)::numeric / sum(count(*)) OVER ()) * 100, 1) AS share_pct
                      FROM raw.events
                     GROUP BY kafka_partition
                     ORDER BY kafka_partition
                    """
                )
                part_rows = cur.fetchall()

        h1, h2, h3, h4 = st.columns(4)
        h1.metric("Bronze (raw.events)", f"{counts['raw_events']:,}")
        h2.metric(
            "Silver (staging.* total)",
            f"{counts['stg_footfall'] + counts['stg_mess'] + counts['stg_reg']:,}",
        )
        h3.metric(
            "Gold (marts.fact_* rows)",
            f"{counts['fact_ff'] + counts['fact_mess'] + counts['fact_reg']:,}",
        )
        h4.metric("Minutes Since Last Ingest", f"{counts['freshness_min']} min")

        col_p1, col_p2 = st.columns(2)
        with col_p1:
            st.markdown("#### Incremental ETL Watermarks (`staging.watermarks`)")
            st.dataframe(pd.DataFrame(wm_rows), use_container_width=True, hide_index=True)

        with col_p2:
            st.markdown("#### Redpanda Partition Distribution (`campus.events`)")
            df_part = pd.DataFrame(part_rows)
            if not df_part.empty:
                fig_part = px.bar(
                    df_part,
                    x="kafka_partition",
                    y="messages",
                    text="share_pct",
                    title="Messages per Partition (Illustrating 16-Key Hash Skew)",
                )
                st.plotly_chart(fig_part, use_container_width=True)

        st.divider()
        st.markdown("#### 🚀 Live Query Benchmark: Raw Unindexed JSONB Scan vs. Pre-Aggregated Star Schema")
        bench_loc = st.selectbox(
            "Select Location to Benchmark:",
            sorted(df_ff["location"].unique().tolist()) if not df_ff.empty else ["Central Library Main Gate"],
        )
        if st.button("⚡ Run Live Query Speedup Benchmark"):
            res = run_live_benchmark_comparison(bench_loc)
            b1, b2, b3 = st.columns(3)
            b1.metric("Query 1: Raw JSONB Scan (`raw.events`)", f"{res['raw_ms']} ms")
            b2.metric("Query 2: Star Schema Mart (`fact_footfall_hourly`)", f"{res['mart_ms']} ms")
            b3.metric("Measured Speedup Factor", f"{res['speedup']}× faster")
    except Exception as exc:
        st.error(f"Could not query warehouse health telemetry: {exc}")
