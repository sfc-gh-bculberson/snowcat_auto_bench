from __future__ import annotations

from typing import Dict
import sys
import time

from common.config import load_run_config, load_env
from common.run_state import load_state, update_state
from common.snowflake_util import connect, execute, fetch_scalar, fq_name
from common.timing import measure_seconds


def _estimate_rowcount_gb(target_gb: float, estimated_bytes_per_row: int) -> int:
    bytes_target = int(target_gb * (1024**3))
    return max(1, bytes_target // max(1, estimated_bytes_per_row))


def _insert_baseline_batch(
    session, bronze: str, batch_rows: int, interval_seconds: int, time_window_hours: int
) -> None:
    # Keep events recent in continuous mode; for initial loads we still use the wider window
    # interval_seconds controls recency in continuous mode; for initial we pass a larger window
    execute(
        session,
        f"""
        INSERT INTO {bronze}
        SELECT
            DATEADD('second', -UNIFORM(0, {interval_seconds}, RANDOM()), CURRENT_TIMESTAMP()) AS event_time,
            ARRAY_CONSTRUCT('LOGIN','API','DOWNLOAD','UPLOAD','SCAN','DNS')[1 + UNIFORM(0, 5, RANDOM())]::STRING AS event_type,
            TO_CHAR(UNIFORM(1, 254, RANDOM())) || '.' || TO_CHAR(UNIFORM(1, 254, RANDOM())) || '.' || TO_CHAR(UNIFORM(1, 254, RANDOM())) || '.' || TO_CHAR(UNIFORM(1, 254, RANDOM())) AS src_ip,
            TO_CHAR(UNIFORM(1, 254, RANDOM())) || '.' || TO_CHAR(UNIFORM(1, 254, RANDOM())) || '.' || TO_CHAR(UNIFORM(1, 254, RANDOM())) || '.' || TO_CHAR(UNIFORM(1, 254, RANDOM())) AS dst_ip,
            ARRAY_CONSTRUCT('alice','bob','carol','dave','erin','frank','grace')[1 + UNIFORM(0, 6, RANDOM())]::STRING AS user_name,
            UNIFORM(100, 10000, RANDOM()) AS bytes_in,
            UNIFORM(100, 10000, RANDOM()) AS bytes_out,
            ARRAY_CONSTRUCT('GET','POST','PUT','DELETE')[1 + UNIFORM(0, 3, RANDOM())]::STRING AS http_method,
            ARRAY_CONSTRUCT(200,201,204,301,302,400,401,403,404,500)[1 + UNIFORM(0, 9, RANDOM())]::NUMBER AS http_status,
            ARRAY_CONSTRUCT('Windows','macOS','Linux','iOS','Android')[1 + UNIFORM(0, 4, RANDOM())]::STRING AS device_os,
            ARRAY_CONSTRUCT('US','GB','DE','FR','JP','IN','BR','CA','AU')[1 + UNIFORM(0, 8, RANDOM())]::STRING AS country
        FROM TABLE(GENERATOR(ROWCOUNT => {batch_rows}))
        """,
    )


def _insert_bad_actor_burst(
    session,
    bronze: str,
    bad_rows: int,
    bad_recent_minutes: int,
    bad_src_ip: str,
    bad_user: str,
    bad_bytes_multiplier: float,
) -> None:
    execute(
        session,
        f"""
        INSERT INTO {bronze}
        WITH base AS (
            SELECT
                DATEADD('second', -UNIFORM(0, {bad_recent_minutes} * 60, RANDOM()), CURRENT_TIMESTAMP()) AS event_time,
                'DOWNLOAD' AS event_type,
                '{bad_src_ip}' AS src_ip,
                '198.51.100.' || TO_CHAR(UNIFORM(1, 254, RANDOM())) AS dst_ip,
                '{bad_user}' AS user_name,
                CAST(UNIFORM(50000, 150000, RANDOM()) * {bad_bytes_multiplier} AS NUMBER) AS bytes_in,
                CAST(UNIFORM(50000, 150000, RANDOM()) * {bad_bytes_multiplier} AS NUMBER) AS bytes_out,
                'GET' AS http_method,
                200 AS http_status,
                'Linux' AS device_os,
                'US' AS country
            FROM TABLE(GENERATOR(ROWCOUNT => {bad_rows}))
        )
        SELECT * FROM base
        """,
    )


def main(allow_continuous: bool = False) -> Dict[str, float]:
    cfg = load_run_config()
    env = load_env()
    state = load_state()

    database = state["database"]
    schema = state["schema"]
    warehouse = state["warehouse"]

    bronze_name = cfg.get("bronze_table_name", "bronze_events")
    bronze = fq_name(database, schema, bronze_name)

    target_gb = float(cfg.get("target_data_gb", 10))
    est_bpr = int(cfg.get("estimated_bytes_per_row", 512))
    rowcount = _estimate_rowcount_gb(target_gb, est_bpr)
    time_window_hours = int(cfg.get("time_window_hours", 12))
    # Pre-compute constant rowcount for bad-actor burst; GENERATOR requires a literal
    bad_rows = max(1000, rowcount // 500)

    # Deterministic bad actor parameters
    bad_src_ip = cfg.get("bad_actor_src_ip", "203.0.113.66")
    bad_user = cfg.get("bad_actor_user", "svc_exfil")
    bad_bytes_multiplier = float(cfg.get("bad_actor_bytes_multiplier", 50.0))
    bad_recent_minutes = int(cfg.get("bad_actor_recent_minutes", 10))

    session = connect(env)
    try:
        # Context
        execute(session, f"USE WAREHOUSE {warehouse}")
        execute(session, f"USE DATABASE {database}")
        execute(session, f"USE SCHEMA {schema}")

        # Ensure warehouse size for load step (default MEDIUM)
        load_wh_size = str(cfg.get("load_warehouse_size", "MEDIUM"))
        try:
            execute(
                session,
                f"ALTER WAREHOUSE {warehouse} SET WAREHOUSE_SIZE = {load_wh_size}",
            )
            print(f"[load] set warehouse {warehouse} size to {load_wh_size}")
        except Exception:
            # If lacking privileges, continue with current size
            print(f"[load] could not set warehouse size to {load_wh_size}; proceeding")

        # Create bronze table
        execute(
            session,
            f"""
            CREATE OR REPLACE TABLE {bronze} (
                event_time TIMESTAMP_NTZ,
                event_type STRING,
                src_ip STRING,
                dst_ip STRING,
                user_name STRING,
                bytes_in NUMBER,
                bytes_out NUMBER,
                http_method STRING,
                http_status NUMBER,
                device_os STRING,
                country STRING
            )
            """,
        )
        # Ensure change tracking is enabled for dynamic table incremental refresh
        execute(session, f"ALTER TABLE {bronze} SET CHANGE_TRACKING = TRUE")

        # Populate synthetic baseline in batches with progress output
        initial_batch_rows = int(
            cfg.get("initial_load_batch_rows", max(100000, rowcount // 50))
        )
        inserted = 0
        start_ts = time.perf_counter()
        print(
            f"[load] starting initial load: target_rows={rowcount} batch_rows={initial_batch_rows}"
        )
        while inserted < rowcount:
            batch = min(initial_batch_rows, rowcount - inserted)
            execute(
                session,
                f"""
                INSERT INTO {bronze}
                SELECT
                    DATEADD('second', UNIFORM(0, {time_window_hours} * 3600, RANDOM()), DATEADD('hour', -{time_window_hours}, CURRENT_TIMESTAMP())) AS event_time,
                    ARRAY_CONSTRUCT('LOGIN','API','DOWNLOAD','UPLOAD','SCAN','DNS')[1 + UNIFORM(0, 5, RANDOM())]::STRING AS event_type,
                    TO_CHAR(UNIFORM(1, 254, RANDOM())) || '.' || TO_CHAR(UNIFORM(1, 254, RANDOM())) || '.' || TO_CHAR(UNIFORM(1, 254, RANDOM())) || '.' || TO_CHAR(UNIFORM(1, 254, RANDOM())) AS src_ip,
                    TO_CHAR(UNIFORM(1, 254, RANDOM())) || '.' || TO_CHAR(UNIFORM(1, 254, RANDOM())) || '.' || TO_CHAR(UNIFORM(1, 254, RANDOM())) || '.' || TO_CHAR(UNIFORM(1, 254, RANDOM())) AS dst_ip,
                    ARRAY_CONSTRUCT('alice','bob','carol','dave','erin','frank','grace')[1 + UNIFORM(0, 6, RANDOM())]::STRING AS user_name,
                    UNIFORM(100, 10000, RANDOM()) AS bytes_in,
                    UNIFORM(100, 10000, RANDOM()) AS bytes_out,
                    ARRAY_CONSTRUCT('GET','POST','PUT','DELETE')[1 + UNIFORM(0, 3, RANDOM())]::STRING AS http_method,
                    ARRAY_CONSTRUCT(200,201,204,301,302,400,401,403,404,500)[1 + UNIFORM(0, 9, RANDOM())]::NUMBER AS http_status,
                    ARRAY_CONSTRUCT('Windows','macOS','Linux','iOS','Android')[1 + UNIFORM(0, 4, RANDOM())]::STRING AS device_os,
                    ARRAY_CONSTRUCT('US','GB','DE','FR','JP','IN','BR','CA','AU')[1 + UNIFORM(0, 8, RANDOM())]::STRING AS country
                FROM TABLE(GENERATOR(ROWCOUNT => {batch}))
                """,
            )
            inserted += batch
            elapsed = time.perf_counter() - start_ts
            pct = (inserted / rowcount) * 100.0 if rowcount else 100.0
            print(
                f"[load] progress: {inserted}/{rowcount} rows ({pct:.1f}%) elapsed={elapsed:.1f}s"
            )
        load_time_s = time.perf_counter() - start_ts

        # Inject a concentrated burst from a deterministic bad actor in the recent window
        _insert_bad_actor_burst(
            session=session,
            bronze=bronze,
            bad_rows=bad_rows,
            bad_recent_minutes=bad_recent_minutes,
            bad_src_ip=bad_src_ip,
            bad_user=bad_user,
            bad_bytes_multiplier=bad_bytes_multiplier,
        )
        print(
            f"[load] injected bad-actor burst: rows={bad_rows} src_ip={bad_src_ip} user={bad_user}"
        )

        # Rows inserted
        total_rows = fetch_scalar(session, f"SELECT COUNT(*) FROM {bronze}") or 0

        metrics = {"rowcount": int(total_rows), "load_time_s": float(load_time_s)}
        update_state({"bronze_table": bronze, "load": metrics})

        # Optional continuous loading loop
        if allow_continuous or bool(cfg.get("continuous_load_enabled", False)):
            interval_s = int(cfg.get("continuous_interval_seconds", 30))
            batch_rows = int(
                cfg.get("continuous_batch_rows", max(10000, rowcount // 1000))
            )
            inject_every_n = int(cfg.get("continuous_inject_bad_every_n", 3))
            bad_rows_cont = max(100, batch_rows // 5)
            try:
                cycle = 0
                while True:
                    cycle += 1
                    _insert_baseline_batch(
                        session=session,
                        bronze=bronze,
                        batch_rows=batch_rows,
                        interval_seconds=max(5, interval_s),
                        time_window_hours=time_window_hours,
                    )
                    print(f"[load-cont] cycle={cycle} inserted batch_rows={batch_rows}")
                    if inject_every_n > 0 and (cycle % inject_every_n == 0):
                        _insert_bad_actor_burst(
                            session=session,
                            bronze=bronze,
                            bad_rows=bad_rows_cont,
                            bad_recent_minutes=bad_recent_minutes,
                            bad_src_ip=bad_src_ip,
                            bad_user=bad_user,
                            bad_bytes_multiplier=bad_bytes_multiplier,
                        )
                        print(
                            f"[load-cont] cycle={cycle} injected bad-actor rows={bad_rows_cont}"
                        )
                    time.sleep(interval_s)
            except KeyboardInterrupt:
                pass

        return metrics
    finally:
        session.close()


if __name__ == "__main__":
    allow_continuous = ("--continuous" in sys.argv) or ("-c" in sys.argv)
    print(main(allow_continuous=allow_continuous))
