"""Where a log line comes from: the machine and the HDFS blocks it names, unmasked.

For the person who has to repair something, on the screen only. The checks of the agent do
not use this module, so real names and ids never reach a model, an alert or a saved report.
"""

from __future__ import annotations

from emberwatch.logs.formats import KUBERNETES, Record
from emberwatch.masking.patterns import BLOCK_ID_RE, IP_RE

# The header field that names the machine. HPC and BGL name a node, syslog a host.
MACHINE_FIELD = {
    "BGL": "Node",
    "HPC": "Node",
    "Thunderbird": "Location",
    "Linux": "Host",
    "Mac": "User",
    "OpenSSH": "Component",  # Loghub's names for syslog fields are shifted by one here
}
JSON_FIELDS = ("host", "hostname", "node", "server", "instance", "pod")


def machine(rec: Record) -> str | None:
    """The machine named in the header of a line, or None when the format has none."""
    if rec.format == KUBERNETES:
        return rec.fields["Pod"]
    if rec.format == "json":
        return next((rec.fields[k] for k in JSON_FIELDS if rec.fields.get(k)), None)
    return rec.fields.get(MACHINE_FIELD.get(rec.format, "")) or None


def machines(rec: Record) -> list[str]:
    """The machine of the header, else the addresses the message names (HDFS_v1 has no host
    in its header, but its messages name the DataNodes)."""
    named = machine(rec)
    return [named] if named else list(dict.fromkeys(IP_RE.findall(rec.content)))


def blocks(rec: Record) -> list[str]:
    return list(dict.fromkeys(BLOCK_ID_RE.findall(rec.content)))
