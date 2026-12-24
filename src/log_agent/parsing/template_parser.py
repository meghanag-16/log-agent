"""Drain3 wrapper that turns a masked message into a template id and parameters.

Masking happens before Drain3, so templates never contain raw IPs, emails or IDs.
The Drain3 state is not written to a file: the caller stores it in PostgreSQL in the
same transaction as the parsed rows (see ingestion/pipeline.py).
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass

from drain3 import TemplateMiner
from drain3.persistence_handler import PersistenceHandler
from drain3.template_miner_config import TemplateMinerConfig

WILDCARD = "<*>"


def default_config(sim_th: float = 0.5, depth: int = 4) -> TemplateMinerConfig:
    cfg = TemplateMinerConfig()
    # The Loghub Drain benchmark sets these per dataset (0.5 and 4 for HDFS); see
    # ingestion/datasets.py. Files of unknown origin get the HDFS values.
    cfg.drain_sim_th = sim_th
    cfg.drain_depth = depth
    cfg.drain_max_children = 100
    cfg.parametrize_numeric_tokens = True
    cfg.masking_instructions = []  # masking is done earlier by log_agent.masking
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


class _ManualSnapshotMiner(TemplateMiner):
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
    ) -> None:
        """variables: regexes for values the generic masking does not catch in one system
        (the Loghub benchmark's per-dataset list); each token they touch becomes <*>."""
        self._handler = _BytesHandler(state)
        self._miner = _ManualSnapshotMiner(self._handler, default_config(sim_th, depth))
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
