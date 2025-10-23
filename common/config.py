import os
import yaml
from datetime import datetime
from dotenv import load_dotenv


def load_run_config(path: str = "config.yaml") -> dict:
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            return yaml.safe_load(f) or {}
    return {}


def load_env() -> dict:
    # Load from .env if present
    load_dotenv(override=False)
    return {
        "account": os.getenv("SNOWFLAKE_ACCOUNT"),
        "user": os.getenv("SNOWFLAKE_USER"),
        "password": os.getenv("SNOWFLAKE_PASSWORD"),
        "role": os.getenv("SNOWFLAKE_ROLE"),
        "region": os.getenv("SNOWFLAKE_REGION"),
        "auth_method": os.getenv("SNOWFLAKE_AUTH_METHOD", "password"),
        "private_key_path": os.getenv("SNOWFLAKE_PRIVATE_KEY_PATH"),
        "private_key_passphrase": os.getenv("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
        "default_warehouse_size": os.getenv("DEFAULT_WAREHOUSE_SIZE"),
    }


def generate_run_id(prefix: str = "sc_bench") -> str:
    ts = datetime.utcnow().strftime("%Y%m%d%H%M%S")
    return f"{prefix}_{ts}"

