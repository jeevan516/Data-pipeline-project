"""Config parsing, URL safety and the load step (no network needed)."""

import importlib
import json

import pandas as pd
import pytest

from green_taxi import config
from green_taxi.load import load
from green_taxi.transform import CleaningReport


def test_months_are_parsed_from_a_comma_list():
    assert config._months(" 2025-01, 2025-02 ,,") == ("2025-01", "2025-02")


def test_defaults_are_jan_to_mar_2025():
    assert config.MONTHS == ("2025-01", "2025-02", "2025-03")


def test_environment_overrides_months_and_folders(monkeypatch, tmp_path):
    monkeypatch.setenv("GREEN_TAXI_MONTHS", "2024-12")
    monkeypatch.setenv("GREEN_TAXI_RAW_DIR", str(tmp_path / "raw"))
    try:
        reloaded = importlib.reload(config)
        assert reloaded.MONTHS == ("2024-12",)
        assert reloaded.RAW_DIR == tmp_path / "raw"
    finally:
        monkeypatch.undo()
        importlib.reload(config)


def test_file_url_refuses_non_http_base():
    with pytest.raises(ValueError, match="http"):
        config.file_url("2025-01", base_url="file:///etc")


def test_load_writes_tables_and_report(tmp_path):
    daily = pd.DataFrame(
        {"date": pd.to_datetime(["2025-01-01", "2025-01-02"]), "trips": [3, 4], "revenue": [30.5, 41.25]}
    )
    report = CleaningReport(rows_read=9, removed={"x": 2}, rows_kept=7)

    parquet, csv, report_path = load(daily, report, tmp_path)

    assert pd.read_parquet(parquet)["trips"].tolist() == [3, 4]
    assert csv.read_text().splitlines()[1] == "2025-01-01,3,30.5"
    summary = json.loads(report_path.read_text())
    assert summary["days"] == 2
    assert summary["paid_trips"] == 7
    assert summary["total_revenue"] == 71.75
    assert summary["first_day"] == "2025-01-01"
