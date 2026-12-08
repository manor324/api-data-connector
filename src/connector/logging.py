from __future__ import annotations

import json
import logging
import math
import sys
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

run_id_var: ContextVar[Optional[str]] = ContextVar("run_id", default=None)
correlation_id_var: ContextVar[Optional[str]] = ContextVar("correlation_id", default=None)
page_var: ContextVar[Optional[int]] = ContextVar("page", default=None)
telemetry_var: ContextVar[Optional[RunTelemetry]] = ContextVar("run_telemetry", default=None)

_STRUCTURED_FIELDS = (
    "endpoint",
    "page",
    "status_code",
    "attempt",
    "latency_ms",
    "error_class",
)


@dataclass
class RunTelemetry:
    latencies_ms: List[float] = field(default_factory=list)
    retry_count: int = 0
    error_counts_by_class: Dict[str, int] = field(default_factory=dict)

    def record_attempt(self, latency_ms: float) -> None:
        self.latencies_ms.append(round(latency_ms, 3))

    def record_retry(self) -> None:
        self.retry_count += 1

    def record_error(self, error_class: str) -> None:
        self.error_counts_by_class[error_class] = (
            self.error_counts_by_class.get(error_class, 0) + 1
        )

    def avg_latency_ms(self) -> float:
        if not self.latencies_ms:
            return 0.0
        return round(sum(self.latencies_ms) / len(self.latencies_ms), 2)

    def p95_latency_ms(self) -> float:
        if not self.latencies_ms:
            return 0.0
        ordered = sorted(self.latencies_ms)
        idx = max(0, min(len(ordered) - 1, math.ceil(0.95 * len(ordered)) - 1))
        return round(ordered[idx], 2)


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        ts = datetime.fromtimestamp(record.created, tz=timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%S.%fZ"
        )
        payload: Dict[str, Any] = {
            "timestamp": ts,
            "level": record.levelname,
            "logger": record.name,
        }

        run_id = getattr(record, "run_id", None) or run_id_var.get()
        if run_id is not None:
            payload["run_id"] = run_id

        correlation_id = getattr(record, "correlation_id", None) or correlation_id_var.get()
        if correlation_id is not None:
            payload["correlation_id"] = correlation_id

        ctx_page = page_var.get()
        for key in _STRUCTURED_FIELDS:
            val = getattr(record, key, None)
            if val is None and key == "page":
                val = ctx_page
            if val is not None:
                payload[key] = val

        payload["message"] = record.getMessage()

        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)

        return json.dumps(payload, default=str)


def setup_logging(verbose: bool = False, stream: Any = None) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    connector_logger = logging.getLogger("connector")
    connector_logger.setLevel(level)
    connector_logger.handlers.clear()

    handler = logging.StreamHandler(stream if stream is not None else sys.stderr)
    handler.setLevel(level)
    handler.setFormatter(JsonFormatter())
    connector_logger.addHandler(handler)

    # Prevent duplicate plain-text httpx request logs alongside structured HttpClient logs
    logging.getLogger("httpx").setLevel(logging.WARNING)
