"""From a raw log line to an event: the steps every log goes through, wherever it comes
from (a stored dataset, an uploaded file, a live stream).

    header split -> time and level -> masking -> Drain3 message pattern -> error or not

The batch loader and the API store the events in PostgreSQL; analysis.py keeps only
counts in memory. Both use this module, so a line means the same everywhere.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime

from emberwatch.ingestion import datasets
from emberwatch.logs.errors import is_error
from emberwatch.logs.formats import Record, detect_format, parse_line
from emberwatch.logs.masking import redact, template_text
from emberwatch.logs.timestamps import after, parse_timestamp
from emberwatch.masking.regex_masker import mask_text
from emberwatch.parsing.template_parser import TemplateParser, extract_params, variable_positions

EMPTY = "<EMPTY>"  # stands for a message that has no text


@dataclass(frozen=True)
class Settings:
    """How to read one log. generic=True is for logs whose format was detected: secrets are
    masked as well, numbers, paths and URLs are hidden from the pattern miner, because no
    list of variables was tuned for them, and messages with different words stay apart. On
    Loghub's 16 labelled samples, read as unknown logs, the first raises mean template
    accuracy from 0.731 to 0.767 and the second to 0.799."""

    format: str
    sim_th: float = 0.5
    depth: int = 4
    variables: tuple[str, ...] = ()
    generic: bool = False

    def parser(self, state: bytes | None = None) -> TemplateParser:
        return TemplateParser(state, self.sim_th, self.depth, self.variables, self.generic)

    def mask(self, text: str) -> str:
        """Text without sensitive values: what is stored, shown and sent to a model."""
        if self.generic:
            text, _ = redact(text)
        return mask_text(text) if text.strip() else EMPTY

    def pattern_text(self, masked: str) -> str:
        """What the pattern miner sees: the first line of the message."""
        return template_text(masked.lstrip().split("\n", 1)[0]) if self.generic else masked


def settings_for(dataset: str | None, sample: list[str]) -> Settings:
    """The known settings of HDFS_v1 and BGL; for any other log the format detected from
    its first lines, with Drain's default settings."""
    try:
        d = datasets.get(dataset or "")
    except KeyError:
        return Settings(detect_format(sample)[0], generic=True)
    return Settings(d.format, d.sim_th, d.depth, d.variables)


@dataclass(slots=True)
class Event:
    record: Record
    ts: datetime | None
    masked: str
    template_id: int
    template: str  # the pattern as it was when this line was read; it can widen later

    @property
    def line_no(self) -> int:
        return self.record.line_no

    @property
    def is_error(self) -> bool:
        return is_error(self.record.level, self.masked)

    @property
    def params(self) -> list[str]:
        """The original values at the variable positions of the pattern (not masked)."""
        return extract_params(self.record.content, variable_positions(self.template))


class LogPipeline:
    """Reads the lines of one file in order. A line without its own time (a stack frame, a
    wrapped message) takes the time of the line before it; last_ts is the time of the
    line stored just before the first one, when a load resumes. near, for a live log, tells the
    year of times that name none."""

    def __init__(
        self,
        settings: Settings,
        parser: TemplateParser | None = None,
        last_ts: datetime | None = None,
        near: datetime | None = None,
    ) -> None:
        self.settings = settings
        self.parser = parser or settings.parser()
        self.last_ts = last_ts
        self.near = near

    def parse(self, line_no: int, line: str) -> Record | None:
        """The line's header fields and message; None for a blank line."""
        line = line.replace("\x00", "")  # Postgres text cannot hold NUL (found in BGL)
        return parse_line(line_no, line, self.settings.format) if line.strip() else None

    def event(self, rec: Record) -> Event:
        self.last_ts = after(parse_timestamp(rec), self.last_ts or self.near) or self.last_ts
        masked = self.settings.mask(rec.content)
        parsed = self.parser.parse(self.settings.pattern_text(masked))
        return Event(rec, self.last_ts, masked, parsed.template_id, parsed.template)

    def events(self, lines: Iterable[tuple[int, str]]) -> Iterator[Event]:
        for line_no, line in lines:
            rec = self.parse(line_no, line)
            if rec is not None:
                yield self.event(rec)
