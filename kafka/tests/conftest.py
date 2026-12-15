"""Fixtures partagées (les outils sont dans tests/helpers.py)."""

from __future__ import annotations

import os

import pytest

from producers.kafka_utils import IngestionProducer
from tests.helpers import PUMS_PERSON_HEADER, FakeProducer, pums_rows, write_zip


def pytest_collection_modifyitems(config, items):
    if os.environ.get("RUN_INTEGRATION") == "1":
        return
    skip = pytest.mark.skip(reason="RUN_INTEGRATION=1 requis (broker Kafka)")
    for item in items:
        if "integration" in item.keywords:
            item.add_marker(skip)


@pytest.fixture
def fake_kafka():
    return FakeProducer()


@pytest.fixture
def ingestion(fake_kafka):
    return IngestionProducer(fake_kafka, source="test")


@pytest.fixture
def pums_zip(tmp_path):
    """Archive façon csv_pus.zip : 2 CSV de personnes + un PDF à ignorer."""
    path = tmp_path / "raw" / "pums" / "2023" / "5-Year" / "csv_pus.zip"
    write_zip(
        path,
        {
            "psam_pusa.csv": (PUMS_PERSON_HEADER, pums_rows(30, "50", 1)),
            "psam_pusb.csv": (PUMS_PERSON_HEADER, pums_rows(20, "10", 31)),
        },
        extra={"ACS2019_2023_PUMS_README.pdf": b"%PDF-1.4 fake"},
    )
    return path
