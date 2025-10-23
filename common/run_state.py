import json
import os
from datetime import datetime
from typing import Any, Dict, Optional


STATE_FILE = "run_state.json"


def utcnow_iso() -> str:
    return datetime.utcnow().isoformat() + "Z"


def save_state(state: Dict[str, Any], path: str = STATE_FILE) -> None:
    with open(path, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2, sort_keys=True)


def load_state(path: str = STATE_FILE) -> Dict[str, Any]:
    if not os.path.exists(path):
        return {}
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def update_state(updates: Dict[str, Any], path: str = STATE_FILE) -> Dict[str, Any]:
    state = load_state(path)
    state.update(updates)
    save_state(state, path)
    return state

