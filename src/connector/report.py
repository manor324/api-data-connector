from __future__ import annotations

import argparse
import json
import sys
from typing import Any, Dict, List, Optional

from connector.config import Settings
from connector.db.repository import DatabaseRepository


def collect_report_data(
    repository: DatabaseRepository,
    limit: int = 10,
    source: str = "github",
    resource: str = "issues",
) -> Dict[str, Any]:
    runs = repository.get_recent_runs(limit=limit)
    latency_summary = repository.get_latency_summary()
    error_breakdown = repository.get_error_breakdown()
    total_records = repository.get_total_records(source, resource)
    sync_state = repository.get_sync_state(source, resource)

    return {
        "source": source,
        "resource": resource,
        "total_records": total_records,
        "watermark": sync_state.get("watermark") if sync_state else None,
        "latency_summary": latency_summary,
        "error_breakdown": error_breakdown,
        "recent_runs": runs,
    }


def _format_table(headers: List[str], rows: List[List[str]]) -> str:
    widths = [len(h) for h in headers]
    for row in rows:
        for idx, cell in enumerate(row):
            if len(cell) > widths[idx]:
                widths[idx] = len(cell)

    def _join(cells: List[str]) -> str:
        return "  ".join(cell.ljust(widths[idx]) for idx, cell in enumerate(cells)).rstrip()

    lines = [_join(headers), _join(["-" * w for w in widths])]
    for row in rows:
        lines.append(_join(row))
    return "\n".join(lines)


def format_report_text(data: Dict[str, Any]) -> str:
    lines: List[str] = []

    watermark_str = str(data["watermark"]) if data["watermark"] else "none"
    lines.append(
        f"Sync Status ({data['source']}/{data['resource']}): "
        f"records={data['total_records']} watermark={watermark_str}"
    )

    lat = data["latency_summary"]
    lines.append(
        f"Latency Summary (across {lat['total_runs']} runs): "
        f"avg_latency_ms={lat['avg_latency_ms']:.2f} "
        f"avg_p95_ms={lat['avg_p95_latency_ms']:.2f} "
        f"max_p95_ms={lat['max_p95_latency_ms']:.2f}"
    )

    lines.append("")
    lines.append("Recent Runs:")
    runs = data["recent_runs"]
    if not runs:
        lines.append("none")
    else:
        headers = [
            "RUN_ID",
            "STATUS",
            "SUCCEEDED",
            "FAILED",
            "RETRIES",
            "RPS",
            "LAG_SEC",
            "AVG_MS",
            "P95_MS",
            "STARTED_AT",
        ]
        rows: List[List[str]] = []
        for r in runs:
            succeeded = r.get("records_succeeded")
            if succeeded is None:
                succeeded = (r.get("records_inserted") or 0) + (r.get("records_updated") or 0)
            lag = r.get("sync_delay_sec")
            lag_str = f"{lag:.2f}" if lag is not None else "-"
            rps = r.get("throughput_rps") or 0.0
            avg_ms = r.get("avg_latency_ms") or 0.0
            p95_ms = r.get("p95_latency_ms") or 0.0
            started = str(r.get("started_at", ""))[:19]
            rows.append(
                [
                    str(r["run_id"])[:8],
                    str(r["status"]),
                    str(succeeded),
                    str(r.get("records_failed") or 0),
                    str(r.get("retry_count") or 0),
                    f"{rps:.2f}",
                    lag_str,
                    f"{avg_ms:.2f}",
                    f"{p95_ms:.2f}",
                    started,
                ]
            )
        lines.append(_format_table(headers, rows))

    lines.append("")
    lines.append("Errors by Class:")
    errors = data["error_breakdown"]
    if not errors:
        lines.append("none")
    else:
        err_headers = ["ERROR_CLASS", "COUNT"]
        err_rows = [[str(e["error_class"]), str(e["error_count"])] for e in errors]
        lines.append(_format_table(err_headers, err_rows))

    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Show SQL-backed sync status report.")
    parser.add_argument("--limit", type=int, default=10, help="Number of recent runs to include")
    parser.add_argument("--json", action="store_true", help="Output report as JSON")
    parser.add_argument("--env-file", type=str, default=None, help="Path to .env file")
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    settings = Settings.from_env(args.env_file)
    repository = DatabaseRepository(settings.database_url)
    repository.create_tables()

    data = collect_report_data(repository, limit=args.limit)
    if args.json:
        print(json.dumps(data, indent=2, default=str))
    else:
        print(format_report_text(data))
    return 0


if __name__ == "__main__":
    sys.exit(main())
