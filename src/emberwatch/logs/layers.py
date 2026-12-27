"""Which layer of a system wrote a log line. One fault often leaves traces in several: a
stopped database shows as refused connections in the application and as 502 answers in the
web server.

The layer comes from the format of the line, the component that BGL names, or the name of the
container. A log that says none of these counts as an application.
"""

from __future__ import annotations

import re

from emberwatch.logs.formats import KUBERNETES, Record

WEB = "web server"
APPLICATION = "application"
STORAGE = "database and storage"
CLUSTER = "cluster"
SYSTEM = "system"
HARDWARE = "hardware"
LAYERS = (WEB, APPLICATION, STORAGE, CLUSTER, SYSTEM, HARDWARE)  # from the user down

BY_FORMAT = {
    "access": WEB, "nginx-error": WEB, "Apache": WEB,
    "HDFS": STORAGE, "postgres": STORAGE,
    "Hadoop": CLUSTER, "Zookeeper": CLUSTER, "OpenStack": CLUSTER,
    "journal": SYSTEM, "Linux": SYSTEM, "Mac": SYSTEM, "Windows": SYSTEM, "OpenSSH": SYSTEM,
    "Android": SYSTEM, "HPC": SYSTEM, "Thunderbird": SYSTEM,
}  # fmt: skip
# The part of BlueGene/L that reported a line (its RAS facility).
BGL_COMPONENTS = {
    "KERNEL": SYSTEM, "APP": APPLICATION, "HARDWARE": HARDWARE, "MONITOR": HARDWARE,
    "LINKCARD": HARDWARE, "DISCOVERY": HARDWARE, "MMCS": CLUSTER, "CMCS": CLUSTER,
    "BGLMASTER": CLUSTER, "SERV_NET": HARDWARE,
}  # fmt: skip
KUBERNETES_EVENTS = "kubernetes"  # container name of the lines emberwatch.kubernetes adds
_CONTAINERS = [
    (SYSTEM, re.compile(r"^node-(logs|problem-detector)$")),
    (CLUSTER, re.compile(
        r"^(kubernetes|etcd|coredns|kindnet-cni|storage-provisioner|local-path-provisioner"
        r"|kube-.*)$"
    )),
    (WEB, re.compile(r"nginx|envoy|haproxy|traefik|httpd|apache|ingress|istio-proxy|caddy")),
    (STORAGE, re.compile(
        r"postgres|mysql|mariadb|mongo|redis|valkey|cassandra|elasticsearch|opensearch|minio"
        r"|(^|-)(db|database)(-|$)"
    )),
]  # fmt: skip


def layer(rec: Record) -> str:
    if rec.format == KUBERNETES:
        return _of_container(rec.fields["Container"], rec.fields["Format"])
    return layer_of(rec.format, rec.component)


def layer_of(fmt: str, component: str | None = None) -> str:
    if fmt == "BGL":
        return BGL_COMPONENTS.get(component or "", SYSTEM)
    return BY_FORMAT.get(fmt, APPLICATION)


def _of_container(name: str, fmt: str) -> str:
    """The name first: a container that is named after a tool runs it, while the format can be
    that of another line, such as the start script of a database image."""
    by_name = next((where for where, names in _CONTAINERS if names.search(name)), None)
    return by_name or layer_of(fmt)
