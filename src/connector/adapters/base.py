"""Abstract base source adapter definition."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from connector.client.retry import RateLimitInfo
from connector.models import NormalizedRecord


@dataclass
class PageResult:
    """Represents a single fetched page from an external API."""

    records: List[Dict[str, Any]]
    next_cursor: Optional[str] = None
    has_more: bool = False
    rate_limit_info: Optional[RateLimitInfo] = None


@dataclass
class ValidationErrorInfo:
    """Diagnostic details for an individual record failing validation."""

    record_identifier: Optional[str]
    error_message: str
    raw_item: Dict[str, Any]


class BaseSourceAdapter(ABC):
    """Abstract interface defining the contract for API connectors."""

    @property
    @abstractmethod
    def source_name(self) -> str:
        """Name of the source system, e.g. 'github'."""
        ...

    @property
    @abstractmethod
    def resource_name(self) -> str:
        """Name of the resource entity, e.g. 'issues'."""
        ...

    @abstractmethod
    def fetch_page(
        self,
        cursor: Optional[str] = None,
        watermark: Optional[datetime] = None,
        page_size: int = 50,
    ) -> PageResult:
        """Fetch a single page of raw records from the API."""
        ...

    @abstractmethod
    def validate_and_normalize(
        self,
        raw_items: List[Dict[str, Any]],
        store_raw: bool = False,
    ) -> Tuple[List[NormalizedRecord], List[ValidationErrorInfo]]:
        """Validate raw items and transform valid ones into NormalizedRecords."""
        ...
