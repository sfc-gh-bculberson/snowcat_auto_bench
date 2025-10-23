from __future__ import annotations

from common.config import load_env
from common.run_state import load_state, update_state
from common.snowflake_util import connect, execute


def main() -> None:
    state = load_state()
    env = load_env()

    warehouse = state.get("warehouse")
    database = state.get("database")

    session = connect(env)
    try:
        if warehouse:
            # Best-effort suspend; ignore invalid-state errors
            try:
                execute(session, f"ALTER WAREHOUSE IF EXISTS {warehouse} SUSPEND")
            except Exception:
                pass
            # Attempt drop regardless of suspend outcome
            try:
                execute(session, f"DROP WAREHOUSE IF EXISTS {warehouse}")
            except Exception:
                pass
        if database:
            try:
                execute(session, f"DROP DATABASE IF EXISTS {database}")
            except Exception:
                pass
        update_state({"teardown": True})
    finally:
        session.close()


if __name__ == "__main__":
    main()
