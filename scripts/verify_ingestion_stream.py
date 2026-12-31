"""Verification script for GH Archive In-flight Streaming and Event Extraction.

Measures memory usage, event extraction counts, and top repos without local disk writes.
"""

from __future__ import annotations

import argparse
from collections import Counter
import datetime
from pathlib import Path
import sys
import time
import tracemalloc

# Add src to sys.path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from octopulse.ingestion.stream_engine import extract_target_events, fetch_hourly_stream


def run_verification(target_date: datetime.date, hour: int, limit_events: int | None = None) -> None:
    print(f"=== Starting Ingestion Verification for {target_date} Hour {hour} ===")

    tracemalloc.start()
    start_time = time.time()

    byte_stream = fetch_hourly_stream(target_date, hour, chunk_size=65536)
    event_counts: Counter[str] = Counter()
    star_by_repo: Counter[str] = Counter()
    fork_by_repo: Counter[str] = Counter()
    pr_by_repo: Counter[str] = Counter()
    issue_by_repo: Counter[str] = Counter()

    total_extracted = 0

    try:
        for event in extract_target_events(byte_stream):
            total_extracted += 1
            event_type = event.get("type", "Unknown")
            event_counts[event_type] += 1

            repo_name = event.get("repo", {}).get("name")
            if repo_name:
                if event_type == "WatchEvent":
                    star_by_repo[repo_name] += 1
                elif event_type == "ForkEvent":
                    fork_by_repo[repo_name] += 1
                elif event_type == "PullRequestEvent":
                    pr_by_repo[repo_name] += 1
                elif event_type == "IssuesEvent":
                    issue_by_repo[repo_name] += 1

            if limit_events and total_extracted >= limit_events:
                print(f"Reached event limit ({limit_events}). Stopping stream.")
                break

            if total_extracted % 20000 == 0:
                current, peak = tracemalloc.get_traced_memory()
                elapsed = time.time() - start_time
                peak_mb = peak / 1024 / 1024
                print(f"  Processed {total_extracted:,} events ({elapsed:.1f}s) - Peak RAM: {peak_mb:.2f} MB")

    except Exception as exc:
        print(f"Error during streaming: {exc}")
        raise

    elapsed_total = time.time() - start_time
    current_mem, peak_mem = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    print("\n=== Verification Results ===")
    print(f"Total Target Events Extracted: {total_extracted:,}")
    print(f"Elapsed Time: {elapsed_total:.2f} seconds")
    print(f"Peak Memory Usage: {peak_mem / 1024 / 1024:.2f} MB")
    print("Target Events Breakdown:")
    for event_type, count in event_counts.most_common():
        percentage = (count / total_extracted * 100) if total_extracted > 0 else 0
        print(f"  - {event_type:<18}: {count:>7,} ({percentage:5.1f}%)")

    print(f"\nUnique Repositories with Activity: {len(set(star_by_repo.keys()) | set(fork_by_repo.keys())):,}")
    print("\nTop 10 Repositories by Star (WatchEvent) in this hour:")
    for rank, (repo, count) in enumerate(star_by_repo.most_common(10), 1):
        print(f"  {rank:>2}. {repo:<45} : +{count} stars (Forks: {fork_by_repo[repo]}, PRs: {pr_by_repo[repo]})")

    print("\nTop 5 Repositories by PR (PullRequestEvent) in this hour:")
    for rank, (repo, count) in enumerate(pr_by_repo.most_common(5), 1):
        print(f"  {rank:>2}. {repo:<45} : {count} PRs (Stars: {star_by_repo[repo]})")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Verify GH Archive streaming ingestion for a specific UTC date and hour."
    )
    parser.add_argument(
        "date",
        nargs="?",
        default="2024-01-01",
        type=datetime.date.fromisoformat,
        help="Target UTC date in YYYY-MM-DD format (default: 2024-01-01)",
    )
    parser.add_argument(
        "hour",
        nargs="?",
        default=15,
        type=int,
        choices=range(24),
        metavar="HOUR",
        help="Target UTC hour 0-23 (default: 15)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Optional maximum number of extracted target events to process",
    )
    return parser.parse_args(argv)


if __name__ == "__main__":
    args = parse_args()
    run_verification(args.date, args.hour, limit_events=args.limit)
