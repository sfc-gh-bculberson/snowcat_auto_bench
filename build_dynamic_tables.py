from __future__ import annotations

from typing import Dict

from common.config import load_run_config, load_env
from common.run_state import load_state, update_state
from common.snowflake_util import connect, execute, fq_name
from common.timing import measure_seconds


def main() -> Dict[str, float]:
    cfg = load_run_config()
    env = load_env()
    state = load_state()

    database = state["database"]
    schema = state["schema"]
    warehouse = state["warehouse"]

    session = connect(env)
    try:
        # Context
        execute(session, f"USE WAREHOUSE {warehouse}")
        execute(session, f"USE DATABASE {database}")
        execute(session, f"USE SCHEMA {schema}")

        bronze = fq_name(
            database, schema, cfg.get("bronze_table_name", "bronze_events")
        )
        silver_name = cfg.get("silver_dynamic_table_name", "silver_events")
        gold_name = cfg.get("gold_dynamic_table_name", "gold_events_hourly")
        silver = fq_name(database, schema, silver_name)
        gold = fq_name(database, schema, gold_name)

        # Ensure bronze has change tracking (required for DT incremental processing)
        execute(session, f"ALTER TABLE {bronze} SET CHANGE_TRACKING = TRUE")

        # Silver dynamic table
        sql_silver = f"""
		CREATE OR REPLACE DYNAMIC TABLE {silver}
		TARGET_LAG = '1 minute'
		WAREHOUSE = {warehouse}
		AS
		SELECT
			event_time,
			DATE_TRUNC('hour', event_time) AS event_hour,
			event_type,
			src_ip,
			dst_ip,
			user_name,
			bytes_in,
			bytes_out,
			(bytes_in + bytes_out) AS bytes_total,
			http_method,
			http_status,
			device_os,
			country
		FROM {bronze}
		"""
        execute(session, sql_silver)
        silver_refresh_s = measure_seconds(
            execute, session, f"ALTER DYNAMIC TABLE {silver} REFRESH"
        )

        # Gold dynamic table (hourly aggregates)
        sql_gold = f"""
		CREATE OR REPLACE DYNAMIC TABLE {gold}
		TARGET_LAG = '1 minute'
		WAREHOUSE = {warehouse}
		AS
		SELECT
			DATE_TRUNC('hour', event_time) AS event_hour,
			event_type,
			src_ip,
			user_name,
			COUNT(*) AS event_count,
			SUM(bytes_in) AS bytes_in,
			SUM(bytes_out) AS bytes_out,
			SUM(bytes_in + bytes_out) AS bytes_total
		FROM {silver}
		GROUP BY 1,2,3,4
		"""
        execute(session, sql_gold)
        gold_refresh_s = measure_seconds(
            execute, session, f"ALTER DYNAMIC TABLE {gold} REFRESH"
        )

        # Bad actors detection DT (15 min lookback, z-score on bytes)
        bad_name = cfg.get("bad_actor_dynamic_table_name", "bad_actors_15m")
        lookback_min = int(cfg.get("bad_actor_lookback_minutes", 15))
        z_threshold = float(cfg.get("bad_actor_zscore_threshold", 3.0))
        bad_dt = fq_name(database, schema, bad_name)

        sql_bad = f"""
		CREATE OR REPLACE DYNAMIC TABLE {bad_dt}
		TARGET_LAG = '1 minute'
		WAREHOUSE = {warehouse}
		AS
		WITH recent AS (
			SELECT *
			FROM {silver}
			WHERE event_time >= DATEADD(minute, -{lookback_min}, CURRENT_TIMESTAMP())
		),
		by_src AS (
			SELECT
				src_ip,
				SUM(bytes_in) AS total_in,
				SUM(bytes_out) AS total_out,
				SUM(bytes_in + bytes_out) AS total_bytes
			FROM recent
			GROUP BY src_ip
		),
		stats AS (
			SELECT
				AVG(total_in) AS mean_in,
				STDDEV(total_in) AS std_in,
				AVG(total_out) AS mean_out,
				STDDEV(total_out) AS std_out
			FROM by_src
		)
		SELECT
			b.src_ip,
			b.total_in,
			b.total_out,
			b.total_bytes,
			CASE WHEN s.std_in IS NULL OR s.std_in = 0 THEN 0 ELSE (b.total_in - s.mean_in) / s.std_in END AS z_in,
			CASE WHEN s.std_out IS NULL OR s.std_out = 0 THEN 0 ELSE (b.total_out - s.mean_out) / s.std_out END AS z_out,
			CASE WHEN (CASE WHEN s.std_in IS NULL OR s.std_in = 0 THEN 0 ELSE (b.total_in - s.mean_in) / s.std_in END) >= {z_threshold}
				OR (CASE WHEN s.std_out IS NULL OR s.std_out = 0 THEN 0 ELSE (b.total_out - s.mean_out) / s.std_out END) >= {z_threshold}
			THEN TRUE ELSE FALSE END AS is_bad_actor,
			CURRENT_TIMESTAMP() AS detected_at
		FROM by_src b CROSS JOIN stats s
		WHERE (CASE WHEN s.std_in IS NULL OR s.std_in = 0 THEN 0 ELSE (b.total_in - s.mean_in) / s.std_in END) >= {z_threshold}
		   OR (CASE WHEN s.std_out IS NULL OR s.std_out = 0 THEN 0 ELSE (b.total_out - s.mean_out) / s.std_out END) >= {z_threshold}
		"""
        execute(session, sql_bad)
        bad_refresh_s = measure_seconds(
            execute, session, f"ALTER DYNAMIC TABLE {bad_dt} REFRESH"
        )

        metrics = {
            "silver_refresh_s": silver_refresh_s,
            "gold_refresh_s": gold_refresh_s,
            "bad_refresh_s": bad_refresh_s,
        }
        update_state(
            {
                "silver_table": silver,
                "gold_table": gold,
                "bad_actor_table": bad_dt,
                "dynamic_refresh": metrics,
            }
        )
        return metrics
    finally:
        session.close()


if __name__ == "__main__":
    print(main())
