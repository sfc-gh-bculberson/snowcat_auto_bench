from __future__ import annotations

import os
import time
from typing import Any, Dict, Iterable, Optional, Tuple

import snowflake.connector
from tenacity import retry, stop_after_attempt, wait_exponential

try:
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.backends import default_backend
except Exception:  # pragma: no cover
    serialization = None  # type: ignore
    default_backend = None  # type: ignore


class SnowflakeSession:
    def __init__(self, conn: snowflake.connector.SnowflakeConnection):
        self.conn = conn

    def cursor(self):  # context manager support
        return self.conn.cursor()

    def close(self):
        self.conn.close()


def _load_private_key(path: str, passphrase: Optional[str]):
    if serialization is None:
        raise RuntimeError("cryptography not installed; cannot use key_pair auth")
    with open(path, "rb") as key_file:
        return serialization.load_pem_private_key(
            key_file.read(),
            password=None if not passphrase else passphrase.encode("utf-8"),
            backend=default_backend(),
        )


def connect(env: Dict[str, Optional[str]]) -> SnowflakeSession:
    account = env.get("account")
    user = env.get("user")
    role = env.get("role")
    auth_method = (env.get("auth_method") or "password").lower()

    kwargs: Dict[str, Any] = {
        "account": account,
        "user": user,
        "role": role,
    }

    if auth_method == "password":
        kwargs["password"] = env.get("password")
    elif auth_method == "key_pair":
        pk_path = env.get("private_key_path")
        pk_pass = env.get("private_key_passphrase")
        if not pk_path:
            raise ValueError("SNOWFLAKE_PRIVATE_KEY_PATH is required for key_pair auth")
        private_key = _load_private_key(pk_path, pk_pass)
        kwargs["private_key"] = private_key
    else:
        raise ValueError(f"Unsupported SNOWFLAKE_AUTH_METHOD: {auth_method}")

    conn = snowflake.connector.connect(**kwargs)
    return SnowflakeSession(conn)


@retry(wait=wait_exponential(multiplier=0.5, max=8), stop=stop_after_attempt(5))
def execute(
    session: SnowflakeSession, sql: str, params: Optional[Iterable[Any]] = None
) -> None:
    with session.cursor() as cur:
        cur.execute(sql, params=params)


def fetch_all(
    session: SnowflakeSession, sql: str, params: Optional[Iterable[Any]] = None
):
    with session.cursor() as cur:
        cur.execute(sql, params=params)
        return cur.fetchall()


def fetch_one(
    session: SnowflakeSession, sql: str, params: Optional[Iterable[Any]] = None
):
    with session.cursor() as cur:
        cur.execute(sql, params=params)
        return cur.fetchone()


def fetch_scalar(
    session: SnowflakeSession, sql: str, params: Optional[Iterable[Any]] = None
):
    row = fetch_one(session, sql, params)
    return row[0] if row else None


def fq_name(database: str, schema: str, object_name: str) -> str:
    return f"{database}.{schema}.{object_name}"


def time_sql(session: SnowflakeSession, sql: str) -> float:
    start = time.perf_counter()
    execute(session, sql)
    return time.perf_counter() - start

