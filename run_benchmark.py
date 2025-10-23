from __future__ import annotations

import statistics
from typing import Any, Dict

from common.config import load_run_config
from common.metrics import append_metrics
from common.run_state import load_state, update_state

import setup_env
import load_data
import build_dynamic_tables
import run_queries
import teardown


def main() -> None:
    cfg = load_run_config()

    # 1) Setup environment
    setup_env.main()
    state = load_state()

    # 2) Load data (bronze)
    load_metrics = load_data.main()
    state = update_state({"load": load_metrics})

    # 3) Build dynamic tables (silver, gold, bad actors)
    dt_metrics = build_dynamic_tables.main()
    state = update_state({"dynamic_tables": dt_metrics})

    # 4) Run queries concurrently on gold
    q_metrics = run_queries.main()
    state = update_state({"queries": q_metrics})

    # 5) Collect credits (may be delayed in ACCOUNT_USAGE; best-effort handled in run_queries/main)
    credits_used = q_metrics.get("credits_used", 0.0)

    # 6) Write consolidated metrics row
    row = {
        "run_id": state["run_id"],
        "warehouse": state["warehouse"],
        "warehouse_size": cfg.get("warehouse_size"),
        "target_data_gb": cfg.get("target_data_gb"),
        "estimated_bytes_per_row": cfg.get("estimated_bytes_per_row"),
        "rowcount": load_metrics.get("rowcount"),
        "load_time_s": load_metrics.get("load_time_s"),
        "silver_refresh_s": dt_metrics.get("silver_refresh_s"),
        "gold_refresh_s": dt_metrics.get("gold_refresh_s"),
        "bad_refresh_s": dt_metrics.get("bad_refresh_s"),
        "concurrency": cfg.get("concurrency"),
        "query_iterations_per_worker": cfg.get("query_iterations_per_worker"),
        "total_queries": q_metrics.get("total_queries"),
        "query_total_time_s": q_metrics.get("total_time_s"),
        "avg_query_latency_ms": q_metrics.get("avg_latency_ms"),
        "p95_query_latency_ms": q_metrics.get("p95_latency_ms"),
        "credits_used": credits_used,
    }
    append_metrics(row)

    # 7) Teardown
    teardown.main()


if __name__ == "__main__":
    main()
