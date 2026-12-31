"""Export recent mart_oss_quadrant rows from BigQuery for GitHub Pages (Issue #67).

Runs inside GitHub Actions with Workload Identity Federation (NFR-002) and
writes ``site/data/mart_oss_quadrant.json`` transiently for the Pages artifact
without committing daily snapshots to Git.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import datetime
import json
import os
from pathlib import Path
from typing import Any

MAX_BYTES_BILLED = 1_073_741_824  # 1 GB scan guardrail (BD-001 3.2)
DEFAULT_DAYS = 14
DEFAULT_DATASET_PREFIX = "octopulse"
DEFAULT_OUTPUT_PATH = Path("site/data/mart_oss_quadrant.json")


def build_export_query(project_id: str, dataset_prefix: str = DEFAULT_DATASET_PREFIX) -> str:
    """Build parameterized BigQuery SQL reading recent partitions of mart_oss_quadrant."""
    if not project_id or not project_id.strip():
        raise ValueError("GCP_PROJECT_ID is required to export mart_oss_quadrant.")
    table_ref = f"`{project_id.strip()}.{dataset_prefix}_gold.mart_oss_quadrant`"
    return f"""
SELECT
    target_date,
    repo_name,
    primary_language,
    topics_display,
    repo_age_days,
    daily_stars,
    daily_forks,
    daily_issues,
    daily_prs,
    attention_velocity,
    engagement_depth,
    quadrant_segment,
    is_suspicious_star_surge,
    is_bot_generated_prs,
    is_newborn_buzz
FROM {table_ref}
WHERE target_date >= DATE_SUB(CURRENT_DATE(), INTERVAL @days DAY)
ORDER BY target_date DESC, daily_stars DESC, repo_name ASC
""".strip()


def _serialize_value(value: Any) -> Any:
    if isinstance(value, (datetime.date, datetime.datetime)):
        return value.isoformat()
    return value


def format_snapshot_payload(
    rows: Sequence[Mapping[str, Any]],
    *,
    days: int,
    generated_at: str | None = None,
) -> dict[str, Any]:
    """Convert BigQuery rows into the JSON payload expected by site/app.js."""
    timestamp = generated_at or (
        datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    )
    serialized_rows = [{key: _serialize_value(val) for key, val in dict(row).items()} for row in rows]
    return {
        "meta": {
            "source": "bigquery_export",
            "generated_at": timestamp,
            "days": days,
            "row_count": len(serialized_rows),
        },
        "rows": serialized_rows,
    }


def export_snapshot(
    *,
    project_id: str,
    dataset_prefix: str = DEFAULT_DATASET_PREFIX,
    days: int = DEFAULT_DAYS,
    output_path: Path = DEFAULT_OUTPUT_PATH,
    bq_client: Any | None = None,
) -> dict[str, Any]:
    """Execute the BigQuery export query with the 1GB guardrail and write JSON."""
    from google.cloud import bigquery  # lazy import so unit tests do not require GCP SDK

    if days < 1:
        raise ValueError("days must be >= 1")

    client = bq_client if bq_client is not None else bigquery.Client(project=project_id)
    sql = build_export_query(project_id, dataset_prefix=dataset_prefix)
    job_config = bigquery.QueryJobConfig(
        maximum_bytes_billed=MAX_BYTES_BILLED,
        query_parameters=[bigquery.ScalarQueryParameter("days", "INT64", days)],
    )
    result_rows = [dict(row) for row in client.query(sql, job_config=job_config).result()]
    payload = format_snapshot_payload(result_rows, days=days)

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return payload


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Export mart_oss_quadrant snapshot JSON for GitHub Pages.")
    parser.add_argument(
        "--project-id",
        default=os.environ.get("GCP_PROJECT_ID", ""),
        help="GCP project ID (defaults to GCP_PROJECT_ID env var)",
    )
    parser.add_argument(
        "--dataset-prefix",
        default=os.environ.get("GCP_DATASET_PREFIX", DEFAULT_DATASET_PREFIX),
        help="BigQuery dataset prefix (defaults to GCP_DATASET_PREFIX or 'octopulse')",
    )
    parser.add_argument(
        "--days",
        type=int,
        default=int(os.environ.get("PAGES_EXPORT_DAYS", str(DEFAULT_DAYS))),
        help="Number of recent days to export (default: 14)",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT_PATH,
        help="Output JSON path (default: site/data/mart_oss_quadrant.json)",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    payload = export_snapshot(
        project_id=args.project_id,
        dataset_prefix=args.dataset_prefix,
        days=args.days,
        output_path=args.output,
    )
    print(f"Exported {payload['meta']['row_count']} rows to {args.output}")


if __name__ == "__main__":
    main()
