"""Streamlit Interactive Analytics Dashboard for Real-Time Airplane Crashes Analytics."""

import time
from typing import Optional

import pandas as pd
import plotly.express as px
import streamlit as st

try:
    from dashboard import db
except ImportError:
    import db

st.set_page_config(
    page_title="Real-Time Airplane Crashes Analytics",
    page_icon="✈️",
    layout="wide",
    initial_sidebar_state="expanded",
)


def _render_overview(kpis: dict, severity_df: pd.DataFrame) -> None:
    st.subheader("1. Overview KPIs & Severity Breakdown")
    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Total Accidents", f"{kpis['total_accidents']:,}")
    col2.metric("Total Fatalities", f"{kpis['total_fatalities']:,}")
    col3.metric("Total Non-Fatal Injuries", f"{kpis['total_injuries']:,}")
    col4.metric("Countries Represented", f"{kpis['countries_represented']:,}")

    if not severity_df.empty:
        fig = px.pie(
            severity_df,
            names="injury_severity",
            values="crash_count",
            title="Crash Severity Distribution (Descriptive Counts)",
            hole=0.42,
        )
        fig.update_layout(margin=dict(t=45, b=10, l=10, r=10), height=340)
        st.plotly_chart(fig, use_container_width=True)


def _render_temporal(time_df: pd.DataFrame) -> None:
    st.subheader("2. Temporal Trends (Event Time)")
    if time_df.empty:
        st.info("No temporal aggregation rows available yet. Run the Spark consumer to populate analytics tables.")
        return

    chart_df = time_df.copy()
    chart_df["period_start"] = pd.to_datetime(chart_df["period_start"])

    c1, c2 = st.columns(2)
    with c1:
        yearly = (
            chart_df.groupby("event_year", as_index=False)[["total_crashes", "total_fatalities"]]
            .sum()
            .sort_values("event_year")
        )
        fig_year = px.line(
            yearly,
            x="event_year",
            y=["total_crashes", "total_fatalities"],
            markers=True,
            title="Accidents & Fatalities by Year",
            labels={"event_year": "Year", "value": "Count", "variable": "Metric"},
        )
        fig_year.update_layout(height=360)
        st.plotly_chart(fig_year, use_container_width=True)

    with c2:
        fig_month = px.area(
            chart_df,
            x="period_start",
            y="total_crashes",
            title="Monthly Crash Trend (Event Date)",
            labels={"period_start": "Month", "total_crashes": "Crashes"},
        )
        fig_month.update_layout(height=360)
        st.plotly_chart(fig_month, use_container_width=True)


def _render_geographic(country_df: pd.DataFrame, hotspots_df: pd.DataFrame) -> None:
    st.subheader("3. Geographic Distribution & Crash Hotspots")
    c1, c2 = st.columns(2)
    with c1:
        if country_df.empty:
            st.info("No country summary metrics available yet.")
        else:
            top_countries = country_df.head(15).sort_values("total_crashes", ascending=True)
            fig_country = px.bar(
                top_countries,
                x="total_crashes",
                y="country",
                orientation="h",
                color="fatality_rate",
                title="Top Countries by Recorded Crashes",
                labels={
                    "total_crashes": "Recorded Crashes",
                    "country": "Country",
                    "fatality_rate": "Fatal %",
                },
            )
            fig_country.update_layout(height=400)
            st.plotly_chart(fig_country, use_container_width=True)

    with c2:
        if hotspots_df.empty:
            st.info("No records with complete valid latitude/longitude pairs available yet.")
        else:
            fig_map = px.scatter_geo(
                hotspots_df,
                lat="latitude",
                lon="longitude",
                size="total_crashes",
                color="total_fatalities",
                hover_name="country",
                hover_data={
                    "location": True,
                    "total_crashes": True,
                    "total_fatalities": True,
                    "total_injuries": True,
                },
                projection="natural earth",
                title="Geospatial Crash Hotspots (Valid Coordinate Pairs)",
            )
            fig_map.update_layout(height=400, margin=dict(t=45, b=10, l=10, r=10))
            st.plotly_chart(fig_map, use_container_width=True)


def _render_aircraft(aircraft_df: pd.DataFrame) -> None:
    st.subheader("4. Aircraft Manufacturer & Model Analytics")
    if aircraft_df.empty:
        st.info("No aircraft analytics available yet.")
        return

    c1, c2 = st.columns(2)
    with c1:
        by_make = (
            aircraft_df.groupby("aircraft_make", as_index=False)[["total_crashes", "total_fatalities"]]
            .sum()
            .sort_values("total_crashes", ascending=False)
            .head(12)
        )
        fig_make = px.bar(
            by_make.sort_values("total_crashes", ascending=True),
            x="total_crashes",
            y="aircraft_make",
            orientation="h",
            title="Top Manufacturers by Recorded Crash Count",
            labels={"total_crashes": "Crash Count", "aircraft_make": "Manufacturer"},
        )
        fig_make.update_layout(height=380)
        st.plotly_chart(fig_make, use_container_width=True)

    with c2:
        top_models = aircraft_df.head(12).copy()
        top_models["aircraft_label"] = (
            top_models["aircraft_make"] + " — " + top_models["aircraft_model"]
        )
        fig_model = px.bar(
            top_models.sort_values("total_crashes", ascending=True),
            x="total_crashes",
            y="aircraft_label",
            orientation="h",
            color="non_fatal_rate",
            title="Top Aircraft Models (with Non-Fatal Rate %)",
            labels={
                "total_crashes": "Crash Count",
                "aircraft_label": "Aircraft Make & Model",
                "non_fatal_rate": "Non-Fatal %",
            },
        )
        fig_model.update_layout(height=380)
        st.plotly_chart(fig_model, use_container_width=True)


def _render_streaming_windows(windows_df: pd.DataFrame) -> None:
    st.subheader("5. Live Spark Structured Streaming Windows (Processing Time)")
    if windows_df.empty:
        st.info("No streaming window batches recorded yet.")
        return

    win_df = windows_df.copy()
    win_df["window_start"] = pd.to_datetime(win_df["window_start"])
    win_df = win_df.sort_values("window_start")
    fig_win = px.bar(
        win_df,
        x="window_start",
        y="event_count",
        color="window_type",
        barmode="group",
        title="Ingestion Throughput by Tumbling (5m) & Sliding (10m/2m) Windows",
        labels={"window_start": "Window Start", "event_count": "Events Processed", "window_type": "Window"},
    )
    fig_win.update_layout(height=320)
    st.plotly_chart(fig_win, use_container_width=True)


def main() -> None:
    st.title("✈️ Real-Time Airplane Crashes Analytics")
    st.caption(
        "Pipeline: Python Producer → Kafka (`crashes.raw`) → Apache NiFi ETL → "
        "Kafka (`crashes.cleaned`) → Spark Structured Streaming → PostgreSQL → Streamlit"
    )

    try:
        options = db.fetch_filter_options()
    except Exception as exc:
        st.error(f"Could not connect to PostgreSQL: {exc}")
        st.stop()

    with st.sidebar:
        st.header("Controls & Filters")
        selected_country = st.selectbox("Country", options["countries"], index=0)
        selected_severity = st.selectbox(
            "Injury Severity",
            ["All", "Fatal", "Non-Fatal", "Incident", "Unknown"],
            index=0,
        )

        year_from: Optional[int] = None
        year_to: Optional[int] = None
        if options["min_year"] is not None and options["max_year"] is not None:
            if options["min_year"] < options["max_year"]:
                year_from, year_to = st.slider(
                    "Event Year Range",
                    min_value=options["min_year"],
                    max_value=options["max_year"],
                    value=(options["min_year"], options["max_year"]),
                )
            else:
                year_from = options["min_year"]
                year_to = options["max_year"]

        refresh_mode = st.selectbox("Auto Refresh", ["Manual", "10 seconds", "30 seconds"], index=0)
        if st.button("Refresh Now"):
            st.rerun()

    kpis = db.fetch_overview_kpis()
    severity_df = db.fetch_severity_breakdown()
    country_df = db.fetch_country_stats(limit=25)
    aircraft_df = db.fetch_aircraft_stats(limit=25)
    time_df = db.fetch_time_series(year_from=year_from, year_to=year_to)
    hotspots_df = db.fetch_geo_hotspots(country=selected_country, limit=500)
    windows_df = db.fetch_streaming_windows(limit=100)
    recent_df = db.fetch_recent_accidents(
        limit=50,
        country=selected_country,
        severity=selected_severity,
    )

    if kpis["last_updated"] is not None:
        st.sidebar.success(f"Last DB Update:\n{kpis['last_updated']}")

    _render_overview(kpis, severity_df)
    st.divider()
    _render_temporal(time_df)
    st.divider()
    _render_geographic(country_df, hotspots_df)
    st.divider()
    _render_aircraft(aircraft_df)
    st.divider()
    _render_streaming_windows(windows_df)
    st.divider()

    st.subheader("6. Recent Accident Records")
    st.dataframe(recent_df, use_container_width=True, hide_index=True)

    st.info(
        "Analytical Note: Reported counts are descriptive statistics of ingested NTSB records. "
        "Because flight-hour and departure exposure data are not included, raw crash counts do not "
        "represent definitive safety rankings across manufacturers, airlines, or countries."
    )

    if refresh_mode == "10 seconds":
        time.sleep(10)
        st.rerun()
    elif refresh_mode == "30 seconds":
        time.sleep(30)
        st.rerun()


if __name__ == "__main__":
    main()
