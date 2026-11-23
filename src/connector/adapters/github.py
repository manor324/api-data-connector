"""GitHub Issues & Pull Requests adapter implementation."""

from __future__ import annotations

import logging
import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from pydantic import ValidationError

from connector.adapters.base import (
    BaseSourceAdapter,
    PageResult,
    ValidationErrorInfo,
)
from connector.client.http import HttpClient
from connector.client.retry import RetryPolicy
from connector.models import GitHubIssueRaw, NormalizedRecord

logger = logging.getLogger(__name__)

# Regex for parsing standard RFC 5988 Link headers: <url>; rel="next"
LINK_RE = re.compile(r'<([^>]+)>;\s*rel="([^"]+)"')


class GitHubIssuesAdapter(BaseSourceAdapter):
    """Source adapter for GitHub Repository Issues and Pull Requests."""

    def __init__(
        self,
        http_client: HttpClient,
        owner: str,
        repo: str,
    ) -> None:
        self.http_client = http_client
        self.owner = owner.strip()
        self.repo = repo.strip()
        self.repo_slug = f"{self.owner}/{self.repo}"

    @property
    def source_name(self) -> str:
        return "github"

    @property
    def resource_name(self) -> str:
        return "issues"

    @staticmethod
    def parse_next_link(link_header: Optional[str]) -> Optional[str]:
        """Extract the next page URL from RFC 5988 Link header."""
        if not link_header:
            return None
        matches = LINK_RE.findall(link_header)
        for url, rel in matches:
            if rel.lower() == "next":
                return url
        return None

    def fetch_page(
        self,
        cursor: Optional[str] = None,
        watermark: Optional[datetime] = None,
        page_size: int = 50,
    ) -> PageResult:
        """Fetch a page of GitHub issues.

        If cursor is provided and starts with http, it is treated as a direct next URL.
        Otherwise it is treated as page number.
        """
        if cursor and cursor.startswith("http"):
            url = cursor
            params = None
        else:
            url = f"https://api.github.com/repos/{self.owner}/{self.repo}/issues"
            params: Dict[str, Any] = {
                "state": "all",
                "sort": "updated",
                "direction": "asc",
                "per_page": page_size,
            }
            if cursor:
                params["page"] = cursor
            else:
                params["page"] = "1"

            if watermark is not None:
                if watermark.tzinfo is None:
                    watermark = watermark.replace(tzinfo=timezone.utc)
                else:
                    watermark = watermark.astimezone(timezone.utc)
                params["since"] = watermark.strftime("%Y-%m-%dT%H:%M:%SZ")

        response = self.http_client.get(url, params=params)
        raw_items = response.json()
        if not isinstance(raw_items, list):
            raw_items = []

        link_header = response.headers.get("link")
        next_link = self.parse_next_link(link_header)
        rate_info = RetryPolicy.parse_github_rate_limits(dict(response.headers))

        # Check whether more records exist
        if next_link:
            has_more = True
            next_cursor = next_link
        else:
            # Fallback if Link header was missing: if we got exactly page_size items,
            # there could be more on the next page
            has_more = False
            next_cursor = None
            if len(raw_items) == page_size and params and "page" in params:
                try:
                    next_page = int(params["page"]) + 1
                    has_more = True
                    next_cursor = str(next_page)
                except ValueError:
                    pass

        return PageResult(
            records=raw_items,
            next_cursor=next_cursor,
            has_more=has_more,
            rate_limit_info=rate_info,
        )

    def validate_and_normalize(
        self,
        raw_items: List[Dict[str, Any]],
        store_raw: bool = False,
    ) -> Tuple[List[NormalizedRecord], List[ValidationErrorInfo]]:
        """Validate and normalize raw GitHub issues/PRs."""
        valid_records: List[NormalizedRecord] = []
        validation_errors: List[ValidationErrorInfo] = []

        for item in raw_items:
            item_id = str(item.get("id", "unknown"))
            try:
                raw_model = GitHubIssueRaw.model_validate(item)
                normalized = raw_model.to_normalized_record(
                    repo_slug=self.repo_slug,
                    store_raw=store_raw,
                    raw_dict=item if store_raw else None,
                )
                valid_records.append(normalized)
            except (ValidationError, Exception) as exc:
                logger.warning(
                    "Skipping malformed record ID %s in %s: %s",
                    item_id,
                    self.repo_slug,
                    exc,
                )
                validation_errors.append(
                    ValidationErrorInfo(
                        record_identifier=item_id,
                        error_message=str(exc),
                        raw_item=item,
                    )
                )

        return valid_records, validation_errors
