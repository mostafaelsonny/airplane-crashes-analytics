"""PostgreSQL read-only query layer for the Sprint 2 Streamlit dashboard."""

import os
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd
import psycopg2
from dotenv import load_dotenv


def load_dashboard_env() -> None:
    """Load PostgreSQL connection settings from project and infrastructure .env files."""
    project_root = Path(__file__).resolve().parents[1]
    load_dotenv(project_root / ".env", override=False)
    load_dotenv(project_root / "infrastructure" / ".env", override=False)


def get_postgres_config() -> Dict[str, Any]:
    """Resolve PostgreSQL connection dictionary matching spark/src/env_config.py."""
    load_dashboard_env()
    return {
        "host": os.getenv("POSTGRES_HOST", "localhost"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "dbname": os.getenv("POSTGRES_DB", "airplane_crashes_db"),
        "user": os.getenv("POSTGRES_USER", "postgres"),
        "password": os.getenv("POSTGRES_PASSWORD", "postgres"),
    }


@contextmanager
def get_connection():
    """Open a short-lived PostgreSQL connection and close it reliably."""
    conn = psycopg2.connect(**get_postgres_config())
    try:
        yield conn
    finally:
        conn.close()


def _read_dataframe(query: str, params: Optional[tuple] = None) -> pd.DataFrame:
    """Execute a parameterized SELECT query and return a Pandas DataFrame."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, params)
            columns = [desc[0] for desc in cur.description] if cur.description else []
            rows = cur.fetchall() if columns else []
    return pd.DataFrame(rows, columns=columns)


def fetch_overview_kpis() -> Dict[str, Any]:
    """Fetch top-level KPI metrics from the deduplicated accidents table."""
    df = _read_dataframe(
        """
        SELECT
            COUNT(DISTINCT event_id) AS total_accidents,
            COALESCE(SUM(fatal_injuries), 0) AS total_fatalities,
            COALESCE(SUM(COALESCE(serious_injuries, 0) + COALESCE(minor_injuries, 0)), 0) AS total_injuries,
            COUNT(DISTINCT country) AS countries_represented,
            MAX(updated_at) AS last_updated
        FROM accidents;
        """
    )
    if df.empty:
        return {
            "total_accidents": 0,
            "total_fatalities": 0,
            "total_injuries": 0,
            "countries_represented": 0,
            "last_updated": None,
        }
    row = df.iloc[0]
    return {
        "total_accidents": int(row["total_accidents"] or 0),
        "total_fatalities": int(row["total_fatalities"] or 0),
        "total_injuries": int(row["total_injuries"] or 0),
        "countries_represented": int(row["countries_represented"] or 0),
        "last_updated": row["last_updated"],
    }


def fetch_severity_breakdown() -> pd.DataFrame:
    """Fetch crash counts grouped by injury_severity with NULL mapped to Unknown."""
    return _read_dataframe(
        """
        SELECT
            COALESCE(NULLIF(TRIM(injury_severity), ''), 'Unknown') AS injury_severity,
            COUNT(*) AS crash_count,
            COALESCE(SUM(fatal_injuries), 0) AS total_fatalities
        FROM accidents
        GROUP BY 1
        ORDER BY crash_count DESC;
        """
    )


def fetch_country_stats(limit: int = 25) -> pd.DataFrame:
    """Fetch Spark-computed country analytics from crashes_by_country."""
    return _read_dataframe(
        """
        SELECT
            country,
            total_crashes,
            total_fatalities,
            total_serious,
            total_minor,
            total_injuries,
            fatal_crashes,
            non_fatal_crashes,
            incident_crashes,
            unknown_severity_crashes,
            fatality_rate,
            updated_at
        FROM crashes_by_country
        ORDER BY total_crashes DESC, total_fatalities DESC
        LIMIT %s;
        """,
        (limit,),
    )


def fetch_aircraft_stats(limit: int = 25) -> pd.DataFrame:
    """Fetch Spark-computed aircraft make/model analytics from crashes_by_aircraft."""
    return _read_dataframe(
        """
        SELECT
            aircraft_make,
            aircraft_model,
            total_crashes,
            total_fatalities,
            total_serious,
            total_minor,
            fatal_crashes,
            non_fatal_rate,
            updated_at
        FROM crashes_by_aircraft
        ORDER BY total_crashes DESC, total_fatalities DESC
        LIMIT %s;
        """,
        (limit,),
    )


def fetch_time_series(year_from: Optional[int] = None, year_to: Optional[int] = None) -> pd.DataFrame:
    """Fetch Spark-computed monthly/yearly time-series metrics from crashes_by_time."""
    clauses: List[str] = []
    params: List[Any] = []
    if year_from is not None:
        clauses.append("event_year >= %s")
        params.append(year_from)
    if year_to is not None:
        clauses.append("event_year <= %s")
        params.append(year_to)
    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    return _read_dataframe(
        f"""
        SELECT
            event_year,
            event_month,
            period_start,
            total_crashes,
            total_fatalities,
            total_injuries,
            fatal_crashes,
            updated_at
        FROM crashes_by_time
        {where_sql}
        ORDER BY event_year ASC, event_month ASC;
        """,
        tuple(params) if params else None,
    )


def fetch_geo_hotspots(country: Optional[str] = None, limit: int = 500) -> pd.DataFrame:
    """Fetch Spark-computed geospatial hotspots from crashes_geo_hotspots."""
    if country and country != "All":
        return _read_dataframe(
            """
            SELECT
                hotspot_key,
                country,
                location,
                latitude,
                longitude,
                total_crashes,
                total_fatalities,
                total_injuries,
                latest_event_date,
                updated_at
            FROM crashes_geo_hotspots
            WHERE country = %s
            ORDER BY total_crashes DESC, total_fatalities DESC
            LIMIT %s;
            """,
            (country, limit),
        )
    return _read_dataframe(
        """
        SELECT
            hotspot_key,
            country,
            location,
            latitude,
            longitude,
            total_crashes,
            total_fatalities,
            total_injuries,
            latest_event_date,
            updated_at
        FROM crashes_geo_hotspots
        ORDER BY total_crashes DESC, total_fatalities DESC
        LIMIT %s;
        """,
        (limit,),
    )


def fetch_streaming_windows(limit: int = 100) -> pd.DataFrame:
    """Fetch Spark Tumbling and Sliding streaming window aggregations."""
    return _read_dataframe(
        """
        SELECT
            window_type,
            window_start,
            window_end,
            event_count,
            total_fatalities,
            total_injuries,
            updated_at
        FROM crashes_streaming_windows
        ORDER BY window_end DESC
        LIMIT %s;
        """,
        (limit,),
    )


def fetch_recent_accidents(
    limit: int = 50,
    country: Optional[str] = None,
    severity: Optional[str] = None,
) -> pd.DataFrame:
    """Fetch recent accident records with optional country and severity filters."""
    clauses: List[str] = []
    params: List[Any] = []
    if country and country != "All":
        clauses.append("country = %s")
        params.append(country)
    if severity and severity != "All":
        if severity == "Unknown":
            clauses.append("(injury_severity IS NULL OR TRIM(injury_severity) = '')")
        else:
            clauses.append("injury_severity = %s")
            params.append(severity)

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    params.append(limit)
    return _read_dataframe(
        f"""
        SELECT
            event_id,
            event_date,
            event_time,
            country,
            location,
            aircraft_make,
            aircraft_model,
            COALESCE(NULLIF(TRIM(injury_severity), ''), 'Unknown') AS injury_severity,
            fatal_injuries,
            serious_injuries,
            minor_injuries,
            latitude,
            longitude,
            updated_at
        FROM accidents
        {where_sql}
        ORDER BY event_date DESC, updated_at DESC
        LIMIT %s;
        """,
        tuple(params),
    )


def fetch_filter_options() -> Dict[str, List[Any]]:
    """Fetch distinct countries and year bounds for dashboard sidebar filters."""
    countries_df = _read_dataframe(
        "SELECT DISTINCT country FROM accidents WHERE country IS NOT NULL ORDER BY country;"
    )
    years_df = _read_dataframe(
        "SELECT MIN(event_year) AS min_year, MAX(event_year) AS max_year FROM crashes_by_time;"
    )
    countries = ["All"] + (countries_df["country"].tolist() if not countries_df.empty else [])
    min_year = None
    max_year = None
    if not years_df.empty and years_df.iloc[0]["min_year"] is not None:
        min_year = int(years_df.iloc[0]["min_year"])
        max_year = int(years_df.iloc[0]["max_year"])
    return {
        "countries": countries,
        "min_year": min_year,
        "max_year": max_year,
    }
