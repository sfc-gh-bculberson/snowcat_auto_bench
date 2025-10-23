from __future__ import annotations

import concurrent.futures as cf
import statistics
import time
from typing import Dict, List
import sys
import time as _time

from common.config import load_run_config, load_env
from common.run_state import load_state, update_state
from common.snowflake_util import connect, fetch_all, execute


def _run_query_worker(conn_env: Dict, sqls: List[str], iterations: int) -> List[float]:
    session = connect(conn_env)
    latencies_ms: List[float] = []
    try:
        for _ in range(iterations):
            for q in sqls:
                start = time.perf_counter()
                fetch_all(session, q)
                latencies_ms.append((time.perf_counter() - start) * 1000.0)
        return latencies_ms
    finally:
        session.close()


def _format_queries(cfg: Dict, state: Dict) -> List[str]:
    db = state["database"]
    schema = state["schema"]
    gold_fqn = (
        state.get("gold_table")
        or f"{db}.{schema}.{cfg.get('gold_dynamic_table_name','gold_events_hourly')}"
    )
    qs = cfg.get("queries", [])
    return [q.format(db=db, schema=schema, gold=gold_fqn.split(".")[-1]) for q in qs]


def _credits_per_hour_for_size(size: str) -> float:
    size_key = (size or "").upper().replace("-", "")
    mapping = {
        "XSMALL": 1.0,
        "SMALL": 2.0,
        "MEDIUM": 4.0,
        "LARGE": 8.0,
        "XLARGE": 16.0,
        "2XLARGE": 32.0,
        "3XLARGE": 64.0,
        "4XLARGE": 128.0,
    }
    return float(mapping.get(size_key, 0.0))


def _print_new_bad_actors(session, bad_table: str, last_seen_iso: str) -> str:
    if not bad_table:
        return last_seen_iso
    q = f"""
    SELECT src_ip, total_in, total_out, total_bytes, z_in, z_out, detected_at
    FROM {bad_table}
    WHERE detected_at > TO_TIMESTAMP_TZ('{last_seen_iso}')
    ORDER BY detected_at
    """
    rows = fetch_all(session, q)
    new_last = last_seen_iso
    for r in rows or []:
        src_ip, total_in, total_out, total_bytes, z_in, z_out, detected_at = r
        print(
            f"[bad-actors] {detected_at} src_ip={src_ip} z_in={z_in:.2f} z_out={z_out:.2f} bytes={int(total_bytes)}"
        )
        new_last = str(detected_at)
    return new_last


def _table_exists(session, database: str, schema: str, table: str) -> bool:
    q = f"""
    SELECT COUNT(*)
    FROM {database}.INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA = '{schema}' AND TABLE_NAME = '{table.upper()}'
    """
    rows = fetch_all(session, q)
    return bool(rows and rows[0] and rows[0][0] and int(rows[0][0]) > 0)


def _ensure_gold_exists(env: Dict, state: Dict, cfg: Dict) -> None:
    db = state["database"]
    schema = state["schema"]
    gold_base = cfg.get("gold_dynamic_table_name", "gold_events_hourly")
    # Prefer existing state if present
    gold_fqn = state.get("gold_table") or f"{db}.{schema}.{gold_base}"
    gold_name = gold_fqn.split(".")[-1]
    session = connect(env)
    try:
        if _table_exists(session, db, schema, gold_name):
            return
    finally:
        session.close()
    # Try to build dynamic tables if missing
    try:
        import build_dynamic_tables  # type: ignore

        build_dynamic_tables.main()
    except Exception:
        pass
    # Re-check existence
    session = connect(env)
    try:
        if not _table_exists(session, db, schema, gold_name):
            raise RuntimeError(
                f"Gold dynamic table not found: {db}.{schema}.{gold_name}. Run build_dynamic_tables.py first."
            )
    finally:
        session.close()


def main(allow_continuous: bool = False) -> Dict[str, float]:
    cfg = load_run_config()
    env = load_env()
    state = load_state()

    concurrency = int(cfg.get("concurrency", 8))
    iterations = int(cfg.get("query_iterations_per_worker", 3))
    warehouse = state["warehouse"]

    # Ensure gold table exists (helpful when running directly)
    _ensure_gold_exists(env, state, cfg)
    queries = _format_queries(cfg, state)
    if not queries:
        return {
            "total_queries": 0,
            "total_time_s": 0.0,
            "avg_latency_ms": 0.0,
            "p95_latency_ms": 0.0,
            "credits_used": 0.0,
        }

    def _run_once() -> Dict[str, float]:
        start = time.perf_counter()
        with cf.ThreadPoolExecutor(max_workers=concurrency) as pool:
            futs = [
                pool.submit(_run_query_worker, env, queries, iterations)
                for _ in range(concurrency)
            ]
            latencies: List[float] = []
            for fut in cf.as_completed(futs):
                latencies.extend(fut.result())
        elapsed = time.perf_counter() - start
        avg_ms = statistics.mean(latencies) if latencies else 0.0
        p95_ms = (
            statistics.quantiles(latencies, n=100)[94]
            if len(latencies) >= 20
            else (max(latencies) if latencies else 0.0)
        )
        wh_size = cfg.get("warehouse_size") or state.get("config", {}).get(
            "warehouse_size"
        )
        credits_per_hour = _credits_per_hour_for_size(str(wh_size))
        credits = credits_per_hour * (elapsed / 3600.0)
        return {
            "total_queries": len(latencies),
            "total_time_s": elapsed,
            "avg_latency_ms": round(avg_ms, 3),
            "p95_latency_ms": round(p95_ms, 3),
            "credits_used": round(credits, 3),
        }

    # Single run by default
    metrics = _run_once()
    update_state({"query_metrics": metrics})

    # Optional continuous loop
    if allow_continuous or bool(cfg.get("queries_continuous_enabled", False)):
        interval_s = int(cfg.get("queries_continuous_interval_seconds", 30))
        cycles = int(cfg.get("queries_continuous_cycles", 0))  # 0 = infinite
        bad_table = state.get("bad_actor_table", "")
        last_seen_iso = state.get("started_at", "1970-01-01T00:00:00Z")
        session = connect(env)
        try:
            i = 0
            while cycles == 0 or i < cycles:
                i += 1
                metrics = _run_once()
                update_state({"query_metrics": metrics})
                print(
                    f"[queries] cycle={i} total={metrics['total_queries']} avg_ms={metrics['avg_latency_ms']} p95_ms={metrics['p95_latency_ms']} credits={metrics['credits_used']}"
                )
                # Poll and print newly detected bad actors
                last_seen_iso = _print_new_bad_actors(session, bad_table, last_seen_iso)
                _time.sleep(max(1, interval_s))
        except KeyboardInterrupt:
            pass
        finally:
            session.close()

    return metrics


if __name__ == "__main__":
    # Accept common misspelling --contiuous as an alias
    allow_continuous = any(f in sys.argv for f in ("--continuous", "--contiuous", "-c"))
    print(main(allow_continuous=allow_continuous))
