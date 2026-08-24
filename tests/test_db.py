"""Database helper unit tests — no live Postgres required."""

import pytest

from specimenflow.db import ensure_database


def test_ensure_database_rejects_invalid_names():
    with pytest.raises(ValueError):
        ensure_database("warehouse;drop")
    with pytest.raises(ValueError):
        ensure_database("Warehouse")
