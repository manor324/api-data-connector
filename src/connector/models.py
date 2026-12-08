from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator


class GitHubUser(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: int
    login: str
    html_url: Optional[str] = None
    type: Optional[str] = None


class GitHubLabel(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: Optional[int] = None
    name: str
    color: Optional[str] = None
    description: Optional[str] = None


class GitHubIssueRaw(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: int
    number: int
    title: str
    state: str
    user: Optional[GitHubUser] = None
    labels: List[GitHubLabel] = Field(default_factory=list)
    comments: int = 0
    created_at: datetime
    updated_at: datetime
    closed_at: Optional[datetime] = None
    html_url: str
    pull_request: Optional[dict[str, Any]] = None
    body: Optional[str] = None

    @field_validator("created_at", "updated_at", "closed_at", mode="after")
    @classmethod
    def ensure_utc(cls, v: Optional[datetime]) -> Optional[datetime]:
        if v is None:
            return None
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)

    @property
    def is_pull_request(self) -> bool:
        return self.pull_request is not None

    def to_normalized_record(
        self,
        repo_slug: str,
        store_raw: bool = False,
        raw_dict: Optional[dict[str, Any]] = None,
    ) -> NormalizedRecord:
        payload: dict[str, Any] = {
            "number": self.number,
            "title": self.title,
            "state": self.state,
            "author": self.user.login if self.user else None,
            "author_id": self.user.id if self.user else None,
            "labels": [label.name for label in self.labels],
            "comments_count": self.comments,
            "is_pull_request": self.is_pull_request,
            "html_url": self.html_url,
            "body_snippet": (self.body[:500] if self.body else None),
            "closed_at": self.closed_at.isoformat() if self.closed_at else None,
        }

        return NormalizedRecord(
            source="github",
            resource="issues",
            external_id=str(self.id),
            natural_key=f"{repo_slug}#{self.number}",
            payload=payload,
            source_created_at=self.created_at,
            source_updated_at=self.updated_at,
            raw_payload=raw_dict if store_raw else None,
        )


class NormalizedRecord(BaseModel):
    model_config = ConfigDict(extra="ignore")

    source: str
    resource: str
    external_id: str
    natural_key: str
    payload: dict[str, Any]
    source_created_at: Optional[datetime] = None
    source_updated_at: datetime
    raw_payload: Optional[dict[str, Any]] = None

    @field_validator("source_created_at", "source_updated_at", mode="after")
    @classmethod
    def ensure_utc(cls, v: Optional[datetime]) -> Optional[datetime]:
        if v is None:
            return None
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


class SyncMetrics(BaseModel):
    records_fetched: int = 0
    records_inserted: int = 0
    records_updated: int = 0
    records_succeeded: int = 0
    records_skipped: int = 0
    records_failed: int = 0
    retry_count: int = 0
    error_counts_by_class: Dict[str, int] = Field(default_factory=dict)
    avg_latency_ms: float = 0.0
    p95_latency_ms: float = 0.0
    throughput_rps: float = 0.0
    sync_delay_sec: Optional[float] = None


class RunSummary(BaseModel):
    run_id: UUID = Field(default_factory=uuid4)
    source: str
    resource: str
    run_type: str
    status: str
    started_at: datetime
    ended_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    metrics: SyncMetrics = Field(default_factory=SyncMetrics)
    error_message: Optional[str] = None
