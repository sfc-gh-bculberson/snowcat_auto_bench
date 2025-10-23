from __future__ import annotations

import sys
from typing import Dict

from common.config import load_run_config, load_env, generate_run_id
from common.run_state import save_state, utcnow_iso
from common.snowflake_util import connect, execute


def main() -> Dict[str, str]:
    cfg = load_run_config()
    env = load_env()
    prefix = cfg.get("run_name_prefix", "sc_bench")
    run_id = generate_run_id(prefix)

    warehouse_size = env.get("default_warehouse_size") or cfg.get(
        "warehouse_size", "XSMALL"
    )
    min_clusters = cfg.get("warehouse_min_cluster_count", 1)
    max_clusters = cfg.get("warehouse_max_cluster_count", 1)
    auto_suspend = cfg.get("auto_suspend_seconds", 60)
    auto_resume = cfg.get("auto_resume", True)
    scaling_policy = cfg.get("scaling_policy", "ECONOMY")

    database = f"{run_id}_DB"
    schema = "BENCH"
    warehouse = f"{run_id}_WH"
    stage = f"{run_id}_STAGE"

    session = connect(env)
    try:
        # Create warehouse
        execute(
            session,
            f"CREATE WAREHOUSE IF NOT EXISTS {warehouse} WITH \n"
            f"WAREHOUSE_SIZE = {warehouse_size} \n"
            f"MIN_CLUSTER_COUNT = {min_clusters} \n"
            f"MAX_CLUSTER_COUNT = {max_clusters} \n"
            f"AUTO_SUSPEND = {int(auto_suspend)} \n"
            f"AUTO_RESUME = {'TRUE' if auto_resume else 'FALSE'} \n"
            f"SCALING_POLICY = {scaling_policy}",
        )

        # Create database and schema
        execute(session, f"CREATE DATABASE IF NOT EXISTS {database}")
        execute(session, f"CREATE SCHEMA IF NOT EXISTS {database}.{schema}")

        # Use context
        execute(session, f"USE ROLE {env.get('role')}") if env.get("role") else None
        execute(session, f"USE WAREHOUSE {warehouse}")
        execute(session, f"USE DATABASE {database}")
        execute(session, f"USE SCHEMA {schema}")

        # Internal stage (may be unused depending on load strategy)
        execute(session, f"CREATE STAGE IF NOT EXISTS {stage}")

        state = {
            "run_id": run_id,
            "database": database,
            "schema": schema,
            "warehouse": warehouse,
            "stage": stage,
            "started_at": utcnow_iso(),
            "config": cfg,
        }
        save_state(state)
        return state
    finally:
        session.close()


if __name__ == "__main__":
    result = main()
    print(result)
