"""Request bodies of the API. Pydantic checks every field before a handler runs, so bad
input is answered with 422 and a message per field instead of reaching the database."""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field, model_validator

MAX_INGEST_LINES = 50_000


class IngestRequest(BaseModel):
    dataset: str = Field(
        min_length=1,
        max_length=100,
        pattern=r"^[A-Za-z0-9._-]+$",
        description="HDFS_v1, BGL (formats are known) or any name for your own logs.",
    )
    source: str = Field(
        min_length=1,
        max_length=200,
        pattern=r"^[A-Za-z0-9._-]+$",
        description="File name: lines are keyed by (dataset, source, line number).",
    )
    lines: list[str] = Field(
        min_length=1,
        max_length=MAX_INGEST_LINES,
        description="Raw log lines, in log order.",
    )
    first_line_no: int | None = Field(
        default=None,
        ge=1,
        description="Line number of the first line. Default: one after the source's "
        "checkpoint, so posting the next lines continues the source. Posting the same "
        "lines with the same numbers again inserts nothing.",
    )


class DiffRequest(BaseModel):
    at: datetime | None = Field(
        default=None, description="Simulated deploy time, for example 2008-11-10 12:44."
    )
    suggested: int | None = Field(
        default=None, ge=1, description="Use candidate N of the suggest list instead of at."
    )
    before_minutes: int = Field(default=60, ge=1, le=24 * 60)
    after_minutes: int = Field(default=60, ge=1, le=24 * 60)
    spike_ratio: float = Field(default=3.0, gt=1.0)
    min_count: int = Field(default=10, ge=1)
    top: int = Field(default=5, ge=1, le=50, description="Suggest list length (suggested).")
    min_error_lines: int = Field(default=10, ge=0, description="Suggest list filter.")
    all_templates: bool = Field(default=False, description="Also return non-error templates.")
    save: bool = True
    explain: bool = Field(
        default=True, description="Ask the local model for the summary (tens of seconds)."
    )

    @model_validator(mode="after")
    def one_time(self) -> DiffRequest:
        if (self.at is None) == (self.suggested is None):
            raise ValueError("give either at or suggested")
        return self


class SearchRequest(BaseModel):
    query: str = Field(min_length=1, max_length=2000)
    k: int = Field(default=4, ge=1, le=20)
    mode: Literal["vector", "keyword", "hybrid"] | None = None


class CheckTextRequest(BaseModel):
    text: str = Field(min_length=1, max_length=10_000)
