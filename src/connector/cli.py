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
from connector.logging import setup_logging
from connector.orchestrator.engine import SyncOrchestrator
from connector.report import collect_report_data, format_report_text


def create_components(
    settings: Settings,
) -> tuple[DatabaseRepository, GitHubIssuesAdapter, SyncOrchestrator]:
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
    _, _, orchestrator = create_components(settings)
    max_pages = args.max_pages if args.max_pages > 0 else (settings.max_pages or None)

    summary = orchestrator.run_sync(
        run_type="incremental",
        max_pages_override=max_pages,
        resume_cursor=args.resume,
    )

    if args.json:
        print(summary.model_dump_json(indent=2))
    else:
        print(
            f"run_id={summary.run_id} status={summary.status} "
            f"fetched={summary.metrics.records_fetched} "
            f"succeeded={summary.metrics.records_succeeded} "
            f"inserted={summary.metrics.records_inserted} "
            f"updated={summary.metrics.records_updated} "
            f"failed={summary.metrics.records_failed} "
            f"retries={summary.metrics.retry_count} "
            f"avg_ms={summary.metrics.avg_latency_ms:.2f} "
            f"p95_ms={summary.metrics.p95_latency_ms:.2f} "
            f"rps={summary.metrics.throughput_rps:.2f}"
        )
        if summary.error_message:
            print(f"error={summary.error_message}")

    return 0 if summary.status == "success" else 1


def cmd_backfill(args: argparse.Namespace, settings: Settings) -> int:
    _, _, orchestrator = create_components(settings)

    since_dt = None
    if args.since:
        try:
            since_dt = datetime.fromisoformat(args.since.replace("Z", "+00:00"))
        except ValueError:
            print(f"Invalid ISO format for --since: {args.since}", file=sys.stderr)
            return 1

    max_pages = args.pages if args.pages > 0 else (settings.max_pages or None)

    summary = orchestrator.run_sync(
        run_type="backfill",
        max_pages_override=max_pages,
        since_override=since_dt,
    )

    if args.json:
        print(summary.model_dump_json(indent=2))
    else:
        print(
            f"run_id={summary.run_id} status={summary.status} "
            f"fetched={summary.metrics.records_fetched} "
            f"succeeded={summary.metrics.records_succeeded} "
            f"inserted={summary.metrics.records_inserted} "
            f"updated={summary.metrics.records_updated} "
            f"failed={summary.metrics.records_failed} "
            f"retries={summary.metrics.retry_count} "
            f"rps={summary.metrics.throughput_rps:.2f}"
        )

    return 0 if summary.status == "success" else 1


def cmd_status(args: argparse.Namespace, settings: Settings) -> int:
    repository = DatabaseRepository(settings.database_url)
    repository.create_tables()

    if getattr(args, "report", False):
        data = collect_report_data(repository, limit=args.limit)
        if args.json:
            print(json.dumps(data, indent=2, default=str))
        else:
            print(format_report_text(data))
        return 0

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

    print(f"target_repo: {settings.github_owner}/{settings.github_repo}")
    print(f"database_url: {settings.database_url}")
    print(f"total_records: {total_records}")
    print(f"logged_errors: {error_count}")
    if state:
        print(f"watermark: {state.get('watermark') or 'none'}")
        print(f"cursor: {state.get('cursor') or 'none'}")
        print(f"state_updated_at: {state.get('updated_at')}")
    else:
        print("sync_state: none")

    if not recent_runs:
        print("recent_runs: none")
    else:
        print("recent_runs:")
        for r in recent_runs:
            print(
                f"  {str(r['run_id'])[:8]} {r['run_type']} status={r['status']} "
                f"fetched={r['records_fetched']} inserted={r['records_inserted']} "
                f"updated={r['records_updated']} failed={r['records_failed']}"
            )

    return 0


def cmd_report(args: argparse.Namespace, settings: Settings) -> int:
    repository = DatabaseRepository(settings.database_url)
    repository.create_tables()
    data = collect_report_data(repository, limit=args.limit)
    if args.json:
        print(json.dumps(data, indent=2, default=str))
    else:
        print(format_report_text(data))
    return 0


def cmd_reset_state(args: argparse.Namespace, settings: Settings) -> int:
    repository = DatabaseRepository(settings.database_url)
    repository.reset_watermark("github", "issues")
    print(f"Reset sync state for github/issues in {settings.database_url}.")
    return 0


def build_parser() -> argparse.ArgumentParser:
    common_parser = argparse.ArgumentParser(add_help=False)
    common_parser.add_argument("-v", "--verbose", action="store_true", help="Enable debug logging")
    common_parser.add_argument("--json", action="store_true", help="Output results as JSON")
    common_parser.add_argument("--env-file", type=str, default=None, help="Path to .env file")

    parser = argparse.ArgumentParser(
        description="API data connector CLI for paginated ingestion and PostgreSQL sync.",
        parents=[common_parser],
    )

    subparsers = parser.add_subparsers(dest="command", required=True, help="Sub-commands")

    subparsers.add_parser("init-db", parents=[common_parser], help="Initialize database schema")

    p_sync = subparsers.add_parser("sync", parents=[common_parser], help="Run incremental sync")
    p_sync.add_argument("--max-pages", type=int, default=0, help="Max pages to fetch (0 for all)")
    p_sync.add_argument("--resume", action="store_true", help="Resume from stored cursor")

    p_backfill = subparsers.add_parser("backfill", parents=[common_parser], help="Run backfill")
    p_backfill.add_argument("--pages", type=int, default=0, help="Max pages to backfill")
    p_backfill.add_argument("--since", type=str, default=None, help="ISO 8601 start timestamp")

    p_status = subparsers.add_parser("status", parents=[common_parser], help="Show sync state")
    p_status.add_argument("--limit", type=int, default=5, help="Number of recent runs to show")
    p_status.add_argument("--report", action="store_true", help="Show SQL operational report")

    p_report = subparsers.add_parser("report", parents=[common_parser], help="Show SQL status report")
    p_report.add_argument("--limit", type=int, default=10, help="Number of recent runs to include")

    subparsers.add_parser("reset-state", parents=[common_parser], help="Reset watermark and cursor")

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
        "report": cmd_report,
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
