# Transit Reliability Pipeline

An end-to-end weather and transit reliability data pipeline (	transit-reliability-pipeline) that extracts hourly weather and transit feed data, normalizes and joins records into Silver and Gold layers, exports local reporting datasets, and loads partitioned Gold summaries into Databricks Delta tables.

## Architecture & ETL Stages

1. **Extract (src/extract.py, src/extract_transit.py):** Fetches hourly weather and transit data into partitioned raw envelopes with ingested_at_utc.
2. **Transform (src/transform.py):** Normalizes records, checks quality_ok, writes Silver partitions under data/silver/ingest_date=*/, and writes Gold daily summaries to data/gold/ingest_date=*/daily_weather_transit_reliability.csv. 
3. **Local Reporting Export (src/load_gold.py):** Loads Gold outputs into SQLite and reporting CSVs (powerbi_reliability_summary.csv, weather_daily_summary.csv).
4. **Databricks Delta Load (src/load_databricks.py):** Loads Gold data for --date {{job.parameters.obs_date}} into Databricks Delta.

## Databricks Job Configuration

- **Workspace:** https://dbc-8783f54b-6920.cloud.databricks.com`n- **Job ID:** 1037895151351575`n- **Git Source:** main branch of 	transit-reliability-pipeline`n- **Task:** load_gold_delta (src/load_databricks.py --date {{job.parameters.obs_date}})
- **Environment:** Client 2`n
## Local Setup & Git Hooks

Use .venv, install 
equirements.txt plus 
uff and pytest, and run 
uff check src/ tests/, 
uff format --check src/ tests/, and pytest -v. .gitattributes enforces LF line endings, and .githooks/pre-commit (core.hooksPath = .githooks) auto-fixes/formats staged .py files and runs Ruff checks before committing.

## GitHub Actions CI/CD

.github/workflows/ci.yml runs on push to main, pull_request to main, and workflow_dispatch (job_id input defaulting to 1037895151351575), using a SHA-256 git init --object-format=sha256 checkout and running #alidate-and-test followed by #alidate-databricks-job (both required status checks on main).
