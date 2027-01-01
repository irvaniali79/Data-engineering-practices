from __future__ import annotations

import os
from pathlib import Path

import yaml


def load_config(env: str | None = None) -> dict:
    environment = env or os.getenv("ETL_ENV", "dev")
    if environment not in {"dev", "prod"}:
        raise ValueError(f"Unsupported ETL environment: {environment}")

    # Project root is two levels above src/etl/config.py.
    project_root = Path(__file__).resolve().parents[2]
    config_path = project_root / "conf" / f"{environment}.yaml"
    with config_path.open(encoding="utf-8") as stream:
        return yaml.safe_load(stream)
