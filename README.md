# PySpark Web Traffic Logs Pipeline

An end-to-end **PySpark** data pipeline that loads web traffic logs, parses timestamps and URL paths, filters bots and erroneous status/malformed records, aggregates hourly and per-page visits, generates a **Seaborn** line visualization, and exports summary CSV reports.

## Project Structure

- `web_traffic_pipeline.py` — End-to-end PySpark cleaning, transformation, aggregation, Seaborn plotting, and CSV export script.
- `requirements.txt` — Python dependencies (`pyspark`, `pandas`, `seaborn`, `matplotlib`).
- `.gitignore` — Git ignore rules for cache files and generated outputs.
- `README.md` — Project overview and usage instructions.

## Pipeline Steps
1. Initialize `SparkSession` and load web traffic log data.
2. Parse timestamps and extract clean URL paths.
3. Filter out bot user-agents and erroneous records (`status >= 400`, missing paths/timestamps).
4. Aggregate total visits per hour and per page.
5. Convert Spark aggregations to `pandas`, plot a Seaborn line chart, and save summary CSV reports.