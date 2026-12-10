"""Shared pytest fixtures.

One Spark session for the whole test run, built by the SAME function the
local runner uses (io.local_spark), so tests exercise the real Iceberg
configuration. Unit tests only need DataFrames; scenario tests also write
real Iceberg tables into a temporary warehouse.
"""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from swiftroute import io  # noqa: E402
from swiftroute.config import Settings  # noqa: E402


@pytest.fixture(scope="session")
def warehouse(tmp_path_factory) -> Path:
    return tmp_path_factory.mktemp("warehouse")


@pytest.fixture(scope="session")
def spark(warehouse):
    settings = Settings(bronze_root="", warehouse=warehouse.as_uri(), silver_db="s", gold_db="g", quarantine_db="q")
    session = io.local_spark(settings, app_name="swiftroute-tests")
    yield session
    session.stop()
