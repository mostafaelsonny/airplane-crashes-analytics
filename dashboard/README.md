# 📊 Streamlit Analytics Dashboard (Sprint 2)

Interactive visualization layer reading pre-computed Spark Structured Streaming aggregations and deduplicated NTSB accident records from PostgreSQL.

## Sections
1. **Overview KPIs & Severity Breakdown:** Total Accidents, Fatalities, Non-Fatal Injuries, Countries Represented, and severity donut chart.
2. **Temporal Trends (Event Time):** Yearly crashes & fatalities plus monthly trend chart from `crashes_by_time`.
3. **Geographic Distribution & Hotspots:** Top countries bar chart (`crashes_by_country`) and interactive geospatial hotspot map (`crashes_geo_hotspots`).
4. **Aircraft Analytics:** Top manufacturers and aircraft models with non-fatal percentage (`crashes_by_aircraft`).
5. **Live Spark Streaming Windows:** Processing-time throughput across 5-minute tumbling and 10-minute/2-minute sliding windows (`crashes_streaming_windows`).
6. **Recent Accident Records:** Filterable table with country, severity, year range, and manual / 10s / 30s auto-refresh controls.

## Run Locally
```powershell
pip install -r dashboard/requirements.txt
streamlit run dashboard/app.py
```
