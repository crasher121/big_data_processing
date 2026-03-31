"""Чтение конфига и переменых окружения."""

import os
from pathlib import Path
import yaml
from dotenv import load_dotenv

load_dotenv()

def load_config() -> dict:
    """Читает config.yaml и возвращет dict."""
    config_path = Path(__file__).parent.parent / "config" / "config.yaml"
    with open(config_path) as f:
        return yaml.safe_load(f)


def get_pg_credentials() -> dict:
    """Креды постгреса из .env (или дефолтные)."""
    return {
        "user":  os.getenv("POSTGRES_USER", "etl_user"),
        "password": os.getenv("POSTGRES_PASSWORD", "etl_password"),
    }
