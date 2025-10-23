import csv
import os
from typing import Dict, List


DEFAULT_METRICS_FILE = "metrics.csv"


def append_metrics(row: Dict[str, object], path: str = DEFAULT_METRICS_FILE) -> None:
    headers: List[str] = [
        "run_id",
        "warehouse",
        "warehouse_size",
        "target_data_gb",
        "estimated_bytes_per_row",
        "rowcount",
        "load_time_s",
        "silver_refresh_s",
        "gold_refresh_s",
        "bad_refresh_s",
        "concurrency",
        "query_iterations_per_worker",
        "total_queries",
        "query_total_time_s",
        "avg_query_latency_ms",
        "p95_query_latency_ms",
        "credits_used",
    ]
    file_exists = os.path.exists(path)
    with open(path, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=headers)
        if not file_exists:
            writer.writeheader()
        writer.writerow({k: row.get(k) for k in headers})
