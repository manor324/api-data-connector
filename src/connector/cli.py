"""CLI entry point for the API Data Connector Platform."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import datetime
from typing import List, Optional

from connector.adapters.github import GitHubIssuesAdapter
from connector.client.http import HttpClient
from connector.client.retry import RetryPolicy
from connector.config import Settings
from connector.db.repository import DatabaseRepository
from connector.orchestrator.engine import SyncOrchestrator


def setup_logging(verbose: bool = False) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    format_str = "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
    logging.basicConfig(level=level, format=format_str, datefmt="%Y-%m-%d %H:%M:%S")


def create_components(settings: Settings) -> tuple[DatabaseRepository, GitHubIssuesAdapter, SyncOrchestrator]:
    repository = DatabaseRepository(settings.database_url)
    repository.create_tables()

    retry_policy = RetryPolicy(
        max_retries=settings.max_retries,
        backoff_factor=settings.backoff_factor,
    )
    http_client = HttpClient(
        token=settings.github_token,
        retry_policy=retry_policy,
    )
    adapter = GitHubIssuesAdapter(
        http_client=http_client,
        owner=settings.github_owner,
        repo=settings.github_repo,
    )
    orchestrator = SyncOrchestrator(
        adapter=adapter,
        repository=repository,
        overlap_seconds=settings.overlap_seconds,
        page_size=settings.page_size,
        max_pages=settings.max_pages,
        store_raw_payload=settings.store_raw_payload,
    )
    return repository, adapter, orchestrator


def cmd_init_db(args: argparse.Namespace, settings: Settings) -> int:
    repository = DatabaseRepository(settings.database_url)
    repository.create_tables()
    print(f"Database schema initialized successfully at: {settings.database_url}")
    return 0


def cmd_sync(args: argparse.Namespace, settings: Settings) -> int:
    repository, adapter, orchestrator = create_components(settings)
    max_pages = args.max_pages if args.max_pages > 0 else (settings.max_pages or None)

    print(f"Starting incremental sync for {settings.github_owner}/{settings.github_repo}...")
    summary = orchestrator.run_sync(
        run_type="incremental",
        max_pages_override=max_pages,
        resume_cursor=args.resume,
    )

    if args.json:
        print(summary.model_dump_json(indent=2))
    else:
        print("\n=== Sync Run Summary ===")
        print(f"Run ID:           {summary.run_id}")
        print(f"Status:           {summary.status.upper()}")
        print(f"Started:          {summary.started_at.isoformat()}")
        print(f"Ended:            {summary.ended_at.isoformat() if summary.ended_at else 'N/A'}")
        print(f"Records Fetched:  {summary.metrics.records_fetched}")
        print(f"Records Inserted: {summary.metrics.records_inserted}")
        print(f"Records Updated:  {summary.metrics.records_updated}")
        print(f"Records Skipped:  {summary.metrics.records_skipped}")
        print(f"Records Failed:   {summary.metrics.records_failed}")
        if summary.error_message:
            print(f"Error:            {summary.error_message}")

    return 0 if summary.status == "success" else 1


def cmd_backfill(args: argparse.Namespace, settings: Settings) -> int:
    repository, adapter, orchestrator = create_components(settings)

    since_dt = None
    if args.since:
        try:
            since_dt = datetime.fromisoformat(args.since.replace("Z", "+00:00"))
        except ValueError:
            print(f"Error: Invalid ISO format for --since: {args.since}", file=sys.stderr)
            return 1

    max_pages = args.pages if args.pages > 0 else (settings.max_pages or None)

    print(f"Starting backfill sync for {settings.github_owner}/{settings.github_repo}...")
    summary = orchestrator.run_sync(
        run_type="backfill",
        max_pages_override=max_pages,
        since_override=since_dt,
    )

    if args.json:
        print(summary.model_dump_json(indent=2))
    else:
        print("\n=== Backfill Summary ===")
        print(f"Run ID:           {summary.run_id}")
        print(f"Status:           {summary.status.upper()}")
        print(f"Records Fetched:  {summary.metrics.records_fetched}")
        print(f"Records Inserted: {summary.metrics.records_inserted}")
        print(f"Records Updated:  {summary.metrics.records_updated}")
        print(f"Records Skipped:  {summary.metrics.records_skipped}")

    return 0 if summary.status == "success" else 1


def cmd_status(args: argparse.Namespace, settings: Settings) -> int:
    repository = DatabaseRepository(settings.database_url)
    repository.create_tables()

    state = repository.get_sync_state("github", "issues")
    total_records = repository.get_total_records("github", "issues")
    recent_runs = repository.get_recent_runs(limit=args.limit)
    error_count = repository.get_error_count()

    if args.json:
        payload = {
            "source": "github",
            "resource": "issues",
            "target_repo": f"{settings.github_owner}/{settings.github_repo}",
            "total_records": total_records,
            "sync_state": state,
            "error_count": error_count,
            "recent_runs": recent_runs,
        }
        print(json.dumps(payload, indent=2, default=str))
        return 0

    print("========================================")
    print("      API DATA CONNECTOR STATUS         ")
    print("========================================")
    print(f"Target Repository: {settings.github_owner}/{settings.github_repo}")
    print(f"Database URL:      {settings.database_url}")
    print(f"Total Stored:      {total_records} records")
    print(f"Logged Errors:     {error_count}")

    if state:
        print(f"Last Watermark:    {state.get('watermark') or 'None'}")
        print(f"Last Page Cursor:  {state.get('cursor') or 'None'}")
        print(f"State Updated:     {state.get('updated_at')}")
    else:
        print("Sync State:        No previous sync state found (initial state).")

    print("\n--- Recent Sync Runs ---")
    if not recent_runs:
        print("No recorded runs yet.")
    else:
        for r in recent_runs:
            print(
                f"[{r['started_at']}] Run {r['run_id'][:8]} | {r['run_type'].upper()} | "
                f"Status: {r['status']} | Fetched: {r['records_fetched']} | "
                f"+{r['records_inserted']} ins, ~{r['records_updated']} upd, !{r['records_failed']} fail"
            )

    return 0


def cmd_reset_state(args: argparse.Namespace, settings: Settings) -> int:
    repository = DatabaseRepository(settings.database_url)
    repository.reset_watermark("github", "issues")
    print(f"Reset sync state for github/issues in {settings.database_url}.")
    return 0


def build_parser() -> argparse.ArgumentParser:
    common_parser = argparse.ArgumentParser(add_help=False)
    common_parser.add_argument("-v", "--verbose", action="store_true", help="Enable verbose debug logging")
    common_parser.add_argument("--json", action="store_true", help="Output results in JSON format")
    common_parser.add_argument("--env-file", type=str, default=None, help="Path to .env configuration file")

    parser = argparse.ArgumentParser(
        description="API Data Connector Platform - Ingest, normalize, and incrementally sync API records to PostgreSQL.",
        parents=[common_parser],
    )

    subparsers = parser.add_subparsers(dest="command", required=True, help="Sub-commands")

    # init-db
    subparsers.add_parser("init-db", parents=[common_parser], help="Initialize database schema and tables")

    # sync
    p_sync = subparsers.add_parser("sync", parents=[common_parser], help="Run incremental synchronization")
    p_sync.add_argument("--max-pages", type=int, default=0, help="Maximum number of pages to fetch (0 for all)")
    p_sync.add_argument("--resume", action="store_true", help="Resume from stored page cursor if present")

    # backfill
    p_backfill = subparsers.add_parser("backfill", parents=[common_parser], help="Run a historical backfill")
    p_backfill.add_argument("--pages", type=int, default=0, help="Maximum pages to backfill")
    p_backfill.add_argument("--since", type=str, default=None, help="Start timestamp in ISO 8601 (e.g. 2024-01-01T00:00:00Z)")

    # status
    p_status = subparsers.add_parser("status", parents=[common_parser], help="Show current sync state and history")
    p_status.add_argument("--limit", type=int, default=5, help="Number of recent runs to display")

    # reset-state
    subparsers.add_parser("reset-state", parents=[common_parser], help="Reset watermark and cursor state for github/issues")

    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    setup_logging(args.verbose)
    settings = Settings.from_env(args.env_file)

    commands = {
        "init-db": cmd_init_db,
        "sync": cmd_sync,
        "backfill": cmd_backfill,
        "status": cmd_status,
        "reset-state": cmd_reset_state,
    }

    handler = commands.get(args.command)
    if not handler:
        parser.print_help()
        return 1

    try:
        return handler(args, settings)
    except Exception as exc:
        logging.getLogger(__name__).error("Command %s failed: %s", args.command, exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
