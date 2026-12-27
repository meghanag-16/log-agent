"""Drain3 wrapper that turns a masked message into a template id and parameters.

Masking happens before Drain3, so templates never contain raw IPs, emails or IDs.
The Drain3 state is not written to a file: the caller stores it in PostgreSQL in the
same transaction as the parsed rows (see ingestion/pipeline.py).
"""

from __future__ import annotations

import logging
import re
from collections.abc import Sequence
from dataclasses import dataclass
from functools import lru_cache

from drain3 import TemplateMiner
from drain3.drain import Drain, LogCluster
from drain3.persistence_handler import PersistenceHandler
from drain3.template_miner_config import TemplateMinerConfig

WILDCARD = "<*>"
MAX_NEAR = 300  # patterns a line of an unknown log is compared with
# Drain3 reports every start at INFO, which a program with logging set up would print.
logging.getLogger("drain3").setLevel(logging.WARNING)
# A word, with the punctuation after it or the dots that lead to its value ("operation..0").
_WORD = re.compile(r"[A-Za-z][A-Za-z'_-]*(?:[.,:;!?)]*|\.{2,}\d+)")


def default_config(sim_th: float = 0.5, depth: int = 4) -> TemplateMinerConfig:
    cfg = TemplateMinerConfig()
    # The Loghub Drain benchmark sets these per dataset (0.5 and 4 for HDFS); see
    # ingestion/datasets.py. Files of unknown origin get the HDFS values.
    cfg.drain_sim_th = sim_th
    cfg.drain_depth = depth
    cfg.drain_max_children = 100
    cfg.parametrize_numeric_tokens = True
    cfg.masking_instructions = []  # masking is done earlier by emberwatch.masking
    cfg.snapshot_compress_state = True
    return cfg


class _BytesHandler(PersistenceHandler):
    """Keeps the serialized state in memory so the caller decides where to store it."""

    def __init__(self, state: bytes | None) -> None:
        self.state = state

    def save_state(self, state: bytes) -> None:
        self.state = state

    def load_state(self) -> bytes | None:
        return self.state


class _WordDrain(Drain):
    """Drain that does not merge messages which differ in two or more plain words.

    Drain only asks that half of the tokens agree, so "... <IP>, Connection reset by peer"
    and "... <IP>, Link has been severed" became one pattern. One word may still differ: it
    is often a value, such as a user name or a state.

    A line is compared with the MAX_NEAR newest patterns it could belong to. Real logs have far
    fewer; free text makes a new pattern of every line, and comparing with all of them would take
    hours for a large file.
    """

    def fast_match(
        self, cluster_ids: Sequence[int], tokens: Sequence[str], sim_th: float, include_params: bool
    ) -> LogCluster | None:
        plain = [_is_word(t) for t in tokens]
        near = [
            i for i in cluster_ids[-MAX_NEAR:]
            if _few_other_words(self.id_to_cluster[i].log_template_tokens, tokens, plain)
        ]  # fmt: skip
        return super().fast_match(near, tokens, sim_th, include_params)


@lru_cache(maxsize=100_000)
def _is_word(token: str) -> bool:
    return _WORD.fullmatch(token) is not None


def _few_other_words(template: Sequence[str], tokens: Sequence[str], plain: list[bool]) -> bool:
    """Whether at most one position holds a plain word in both, and not the same one."""
    n = 0
    for a, b, word in zip(template, tokens, plain, strict=True):
        if word and a != b and _is_word(a):
            n += 1
            if n == 2:
                return False
    return True


class _Miner(TemplateMiner):
    def __init__(self, handler: _BytesHandler, cfg: TemplateMinerConfig, split_words: bool) -> None:
        super().__init__(None, cfg)
        if split_words:
            self.drain = _WordDrain(
                depth=cfg.drain_depth, sim_th=cfg.drain_sim_th,
                max_children=cfg.drain_max_children, param_str=WILDCARD,
                parametrize_numeric_tokens=cfg.parametrize_numeric_tokens,
            )  # fmt: skip
        self.persistence_handler = handler
        self.load_state()

    # Drain3 normally snapshots on every template change. Here state is saved once per
    # committed batch instead, which is both faster and transaction-safe.
    def get_snapshot_reason(self, change_type, cluster_id):  # noqa: ARG002
        return None


@dataclass(frozen=True)
class ParsedMessage:
    template_id: int
    template: str
    param_positions: tuple[int, ...]


class TemplateParser:
    def __init__(
        self,
        state: bytes | None = None,
        sim_th: float = 0.5,
        depth: int = 4,
        variables: Sequence[str] = (),
        split_words: bool = False,
    ) -> None:
        """variables: regexes for values the generic masking does not catch in one system
        (the Loghub benchmark's per-dataset list); each token they touch becomes <*>.
        split_words: keep messages that differ in two or more plain words apart."""
        self._handler = _BytesHandler(state)
        self._miner = _Miner(self._handler, default_config(sim_th, depth), split_words)
        self._variables = [re.compile(v) for v in variables]

    def _mark_variables(self, message: str) -> str:
        # Each non-space run inside a match becomes <*> and the spaces stay, so the token
        # count never changes (extract_params relies on it), unlike a plain re.sub.
        for rx in self._variables:
            message = rx.sub(lambda m: re.sub(r"\S+", WILDCARD, m.group(0)), message)
        return message

    def parse(self, masked_message: str) -> ParsedMessage:
        result = self._miner.add_log_message(self._mark_variables(masked_message))
        template = result["template_mined"]
        return ParsedMessage(
            template_id=int(result["cluster_id"]),
            template=template,
            param_positions=variable_positions(template),
        )

    def template(self, template_id: int) -> str:
        return self._miner.drain.id_to_cluster[template_id].get_template()

    def dump_state(self) -> bytes:
        self._miner.save_state("batch commit")
        assert self._handler.state is not None
        return self._handler.state

    @property
    def cluster_count(self) -> int:
        return len(self._miner.drain.clusters)


def variable_positions(template: str) -> tuple[int, ...]:
    """Token positions that hold a value: Drain3 wildcards and masked placeholders."""
    return tuple(
        i
        for i, tok in enumerate(template.split())
        if tok == WILDCARD or ("<" in tok and ">" in tok)
    )


def extract_params(raw_message: str, positions: tuple[int, ...]) -> list[str]:
    """Pick the original values at the variable positions.

    Masking never changes the token count, and Drain3 only groups messages with the same
    token count, so token i of the raw message lines up with token i of the template.
    """
    tokens = raw_message.split()
    return [tokens[i] for i in positions if i < len(tokens)]
