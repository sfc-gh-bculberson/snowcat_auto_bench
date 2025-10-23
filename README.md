# Snowcat Auto Bench (Cybersecurity)

Benchmark end-to-end Snowflake performance and credit consumption for a cybersecurity analytics workload.

## Overview
- Provision isolated Snowflake objects per run (database, schema, warehouse, stage).
- Generate and load a configurable dataset size (≥10 GB) into a bronze table.
- Build silver and gold layers using Dynamic Tables.
- Execute concurrent analytical queries on the gold layer.
- Record performance and credit consumption to a CSV after every run.
- Fully teardown all created objects after the run.

## Structure
- `config.yaml` – Run configuration (dataset size, warehouse size, concurrency, queries)
- `.env` – Snowflake connection settings (see `.env.example`)
- `requirements.txt` – Python dependencies
- `run_benchmark.py` – Orchestrates a full run (setup → load → dynamic tables → queries → metrics → teardown)
- `setup_env.py` – Creates database, schema, warehouse, stage
- `load_data.py` – Populates bronze data using Snowflake GENERATOR (size configurable)
  - Continuous mode for streaming-like inserts: `python load_data.py --continuous`
    - `--continuous` alone enables looping (config flag not required)
- `build_dynamic_tables.py` – Creates Dynamic Tables for silver/gold layers
- `run_queries.py` – Runs concurrent queries on the gold layer and records timings
  - Continuous mode with periodic runs and bad-actor polling: `python run_queries.py --continuous`
    - `--continuous` alone enables looping (config flag not required)
- `teardown.py` – Drops created objects for the run
- `common/` – Shared utilities (config, Snowflake connection, metrics, timing)
- `run_state.json` – Ephemeral state about the current run (names, timestamps)
- `metrics.csv` – Appended metrics across runs

## Quickstart
1. Create and populate `.env` with your Snowflake credentials (see `.env.example`).
2. Optionally edit `config.yaml` to adjust dataset size, warehouse size, and concurrency.
3. Install dependencies:
   ```bash
   python3 -m venv venv && source venv/bin/activate
   pip install -r requirements.txt
   ```
4. Run the full benchmark:
   ```bash
   python run_benchmark.py
   ```

You can also run steps individually:
```bash
python setup_env.py
python load_data.py
python build_dynamic_tables.py
python run_queries.py
python teardown.py
```

## Snowflake Privileges
The Snowflake user/role must be able to:
- CREATE/DROP WAREHOUSE, DATABASE, SCHEMA, STAGE, TABLE, DYNAMIC TABLE
- QUERY `SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY`

## Notes
- Dataset size is approximated by selecting a row count based on estimated bytes per row. Actual storage usage may vary slightly.
- Dynamic Tables are refreshed explicitly during the run to ensure queryable state.
- Credit metering is reported on a per-hour basis and aggregated for the run window.

# snowcat_auto_bench
