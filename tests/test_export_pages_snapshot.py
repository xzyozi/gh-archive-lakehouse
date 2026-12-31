"""Unit tests for GitHub Pages BigQuery snapshot exporter (Issue #67)."""

from __future__ import annotations

import datetime
import json
from pathlib import Path
import sys
import types
from typing import Any

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))

from export_pages_snapshot import (  # noqa: E402
    MAX_BYTES_BILLED,
    build_export_query,
    export_snapshot,
    format_snapshot_payload,
)


def test_build_export_query_contract() -> None:
    sql = build_export_query("my-proj", "octopulse")
    assert "`my-proj.octopulse_gold.mart_oss_quadrant`" in sql
    assert "@days" in sql
    assert "attention_velocity" in sql
    assert "engagement_depth" in sql

    with pytest.raises(ValueError, match="GCP_PROJECT_ID"):
        build_export_query("   ")


def test_format_snapshot_payload_serializes_dates() -> None:
    payload = format_snapshot_payload(
        [
            {
                "target_date": datetime.date(2026, 12, 30),
                "repo_name": "octocat/hello",
                "daily_stars": 42,
            }
        ],
        days=7,
        generated_at="2026-12-31T04:00:00Z",
    )
    assert payload["meta"] == {
        "source": "bigquery_export",
        "generated_at": "2026-12-31T04:00:00Z",
        "days": 7,
        "row_count": 1,
    }
    assert payload["rows"][0]["target_date"] == "2026-12-30"


def test_export_snapshot_sets_1gb_guardrail_and_writes_json(tmp_path: Path) -> None:
    captured: dict[str, Any] = {}

    class _FakeJob:
        def result(self) -> list[dict[str, Any]]:
            return [{"target_date": datetime.date(2026, 12, 30), "repo_name": "a/b", "daily_stars": 10}]

    class _FakeClient:
        def query(self, sql: str, job_config: Any = None) -> _FakeJob:
            captured["sql"] = sql
            captured["job_config"] = job_config
            return _FakeJob()

    fake_bq_mod = types.ModuleType("google.cloud.bigquery")
    fake_bq_mod.QueryJobConfig = lambda **kwargs: kwargs  # type: ignore[attr-defined]
    fake_bq_mod.ScalarQueryParameter = lambda name, typ, val: (name, typ, val)  # type: ignore[attr-defined]
    prev = sys.modules.get("google.cloud.bigquery")
    sys.modules["google.cloud.bigquery"] = fake_bq_mod
    try:
        out = tmp_path / "mart_oss_quadrant.json"
        payload = export_snapshot(
            project_id="my-proj",
            dataset_prefix="octopulse",
            days=14,
            output_path=out,
            bq_client=_FakeClient(),
        )
    finally:
        if prev is None:
            sys.modules.pop("google.cloud.bigquery", None)
        else:
            sys.modules["google.cloud.bigquery"] = prev

    assert captured["job_config"]["maximum_bytes_billed"] == MAX_BYTES_BILLED
    assert payload["meta"]["source"] == "bigquery_export"
    written = json.loads(out.read_text(encoding="utf-8"))
    assert written["meta"]["row_count"] == 1
    assert written["rows"][0]["target_date"] == "2026-12-30"
