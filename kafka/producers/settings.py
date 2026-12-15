"""Configuration des producteurs : variables d'environnement + fichiers YAML."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

CONFIG_DIR = Path(os.environ.get("CONFIG_DIR", Path(__file__).resolve().parent.parent / "config"))


@dataclass(frozen=True)
class Settings:
    bootstrap_servers: str
    client_id: str
    state_dir: Path
    census_api_key: str | None
    config_dir: Path

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
            client_id=os.environ.get("KAFKA_CLIENT_ID", "census-producer"),
            state_dir=Path(os.environ.get("STATE_DIR", "/data/state/producers")),
            census_api_key=os.environ.get("CENSUS_API_KEY") or None,
            config_dir=CONFIG_DIR,
        )


def load_yaml(name: str, config_dir: Path = CONFIG_DIR) -> dict[str, Any]:
    with open(config_dir / name, encoding="utf-8") as fh:
        return yaml.safe_load(fh) or {}


def load_sources(config_dir: Path = CONFIG_DIR) -> dict[str, Any]:
    return load_yaml("sources.yaml", config_dir)


def load_topics(config_dir: Path = CONFIG_DIR) -> dict[str, Any]:
    return load_yaml("topics.yaml", config_dir)
