from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from connector.client.retry import RateLimitInfo
from connector.models import NormalizedRecord


@dataclass
class PageResult:
    records: List[Dict[str, Any]]
    next_cursor: Optional[str] = None
    has_more: bool = False
    rate_limit_info: Optional[RateLimitInfo] = None


@dataclass
class ValidationErrorInfo:
    record_identifier: Optional[str]
    error_message: str
    raw_item: Dict[str, Any]


class BaseSourceAdapter(ABC):
    @property
    @abstractmethod
    def source_name(self) -> str:
        ...

    @property
    @abstractmethod
    def resource_name(self) -> str:
        ...

    @abstractmethod
    def fetch_page(
        self,
        cursor: Optional[str] = None,
        watermark: Optional[datetime] = None,
        page_size: int = 50,
    ) -> PageResult:
        ...

    @abstractmethod
    def validate_and_normalize(
        self,
        raw_items: List[Dict[str, Any]],
        store_raw: bool = False,
    ) -> Tuple[List[NormalizedRecord], List[ValidationErrorInfo]]:
        ...
