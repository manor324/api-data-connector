"""Data source adapters package."""

from connector.adapters.base import BaseSourceAdapter, PageResult
from connector.adapters.github import GitHubIssuesAdapter

__all__ = ["BaseSourceAdapter", "PageResult", "GitHubIssuesAdapter"]
