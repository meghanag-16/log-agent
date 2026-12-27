"""Logs of a cluster, with a fake kubectl: which lines are read, what the states of containers
add to them, the layer of every line, and that the demo changes nothing but its own shop."""

import json
import queue
import threading

import pytest

from emberwatch import demo, kubernetes
from emberwatch.kubernetes import KubectlError, PodStates, line
from emberwatch.logs.formats import detect_format, parse_line
from emberwatch.logs.layers import CLUSTER, HARDWARE, STORAGE, SYSTEM, WEB, layer
from emberwatch.pipeline.analysis import analyse

RUNNING = {"running": {"startedAt": "2026-12-26T04:00:00Z"}}


def _pod(name="orders-1", container="orders", restarts=0, state=None, last=None, **meta):
    status = {
        "name": container, "containerID": f"id-{restarts}", "restartCount": restarts,
        "state": state or RUNNING, "lastState": last or {},
    }  # fmt: skip
    return {"metadata": {"name": name} | meta, "status": {"containerStatuses": [status]}}


KILLED = {"terminated": {"reason": "OOMKilled", "exitCode": 137, "containerID": "id-0"}}
AT = "2026-12-26T04:24:43.7"
REQUEST = '"GET / HTTP/1.1" 502 9'
POD_LINES = [
    line("gw-1", "nginx", f"{AT}Z 10.1.0.1 - - [26/Dec/2026:04:24:43 +0000] {REQUEST}"),
    line("orders-1", "orders", AT + 'Z {"level": "ERROR", "message": "no answer in 3 s"}'),
    line("db-1", "postgres", f"{AT}Z 2026-12-26 04:24:43.700 UTC [1] LOG:  database is shut down"),
    line("node-1", "node-logs", f"{AT}Z 2026-12-26T04:24:43+0000 n1 kubelet[7]: E1226 "
         "04:24:43.700000       7 pod.go:1] Error syncing pod"),
    line("orders-1", "kubernetes", f"{AT}Z FATAL OOMKilled: container orders was terminated"),
]  # fmt: skip


def test_every_line_of_a_cluster_gets_its_level_time_and_layer():
    assert detect_format(POD_LINES)[0] == "kubernetes"
    recs = [parse_line(n, text, "kubernetes") for n, text in enumerate(POD_LINES, 1)]
    assert [r.level for r in recs] == ["ERROR", "ERROR", "INFO", "ERROR", "FATAL"]
    assert [layer(r) for r in recs] == [WEB, "application", STORAGE, SYSTEM, CLUSTER]
    assert recs[1].content == "no answer in 3 s" and recs[3].content == "Error syncing pod"
    a = analyse(POD_LINES)
    assert [str(w.start) for w in a.windows] == ["2026-12-26 04:24:00"]


def test_the_layer_of_other_logs_comes_from_their_format():
    bgl = "- 1 2005.06.03 R02 2005-06-03-15.42.50.363779 R02 RAS LINKCARD FATAL power fault"
    assert layer(parse_line(1, bgl, "BGL")) == HARDWARE
    syslog = "Dec 10 06:55:46 host sshd[1]: Failed password for root"
    assert layer(parse_line(1, syslog, "Linux")) == SYSTEM


def test_a_killed_container_is_told_once_and_old_news_not_at_all():
    states = PodStates()
    assert states.news([_pod(last=KILLED)], first=True) == []  # killed before we looked
    assert states.news([_pod(last=KILLED)]) == []
    again = {"terminated": KILLED["terminated"] | {"containerID": "id-1"}}
    [text] = states.news([_pod(restarts=2, last=again)])
    assert text.startswith("[pod/orders-1/kubernetes]")
    assert "FATAL OOMKilled: container orders was terminated (exit code 137)" in text
    assert states.news([_pod(restarts=2, last=again)]) == []
    waiting = _pod("new-1", state={"waiting": {"reason": "ImagePullBackOff"}})
    assert "ERROR ImagePullBackOff" in states.news([waiting])[0]
    starting = _pod("new-2", state={"waiting": {"reason": "ContainerCreating"}})
    stopped = _pod("old-1", last=KILLED, deletionTimestamp="2026-12-26T04:00:00Z")
    done = _pod("job-1", state={"terminated": {"reason": "Completed", "exitCode": 0}})
    assert states.news([starting, stopped, done]) == []


def test_following_a_namespace_through_a_restart(monkeypatch):
    """The first look opens the streams at their end; a container that started later is read
    from its beginning; a cluster that stops answering is reported once."""
    event = {
        "metadata": {"uid": "u1"}, "count": 1, "type": "Warning", "reason": "Unhealthy",
        "message": "probe\nfailed", "involvedObject": {"name": "orders-1"},
        "lastTimestamp": "2026-12-26T04:24:43Z",
    }  # fmt: skip
    down = KubectlError("no answer")
    looks = [([_pod()], []), down, down, ([_pod(restarts=1, last=KILLED)], [event])]
    stop, q, opened, now = threading.Event(), queue.Queue(), [], {}

    def get(kind, namespace):
        if kind == "pods":
            now["look"] = looks.pop(0)
            if not looks:
                stop.set()
        if isinstance(now["look"], Exception):
            raise now["look"]
        return now["look"][0 if kind == "pods" else 1]

    class Stream:
        def poll(self):
            return None

        def terminate(self):
            opened.append("ended")

    def stream(namespace, key, options, q, newest):
        opened.append((*key[:2], *options))
        return Stream()

    monkeypatch.setattr(kubernetes, "_get", get)
    monkeypatch.setattr(kubernetes, "_stream", stream)
    monkeypatch.setattr(kubernetes, "LOOKUP_SECONDS", 0)
    kubernetes.follow_pods("shop", q, stop)
    got = [q.get_nowait() for _ in range(q.qsize())]
    assert opened[:2] == [("orders-1", "orders", "-f", "--tail=0"), ("orders-1", "orders", "-f")]
    assert opened[2:] == ["ended", "ended"]
    assert [text and text.split(" ", 2)[2] for text in got] == [
        "ERROR cannot read the cluster: no answer",
        "WARN Unhealthy: probe failed",
        "FATAL OOMKilled: container orders was terminated (exit code 137)",
        None,
    ]


def test_a_namespace_name_cannot_carry_an_option(monkeypatch):
    monkeypatch.setattr(kubernetes, "kubectl", lambda *a: pytest.fail("kubectl was called"))
    for name in ("--all-namespaces", "a b", "", "Shop"):
        with pytest.raises(ValueError, match="not a valid namespace"):
            kubernetes.pods(name)


def test_the_demo_changes_only_a_namespace_that_carries_its_label(monkeypatch):
    calls, labels = [], {}

    def kubectl(*args):
        calls.append(args)
        return json.dumps({"metadata": {"labels": labels}})

    monkeypatch.setattr(demo, "kubectl", kubectl)
    for change in (lambda: demo.break_shop("database-down"), demo.repair_shop,
                   lambda: demo.main(["stop"])):  # fmt: skip
        with pytest.raises(KubectlError, match="does not belong to the demo"):
            change()
    assert {c[0] for c in calls} == {"get"}  # looked, and changed nothing
    for label in ("emberwatch-demo", "log-agent-demo"):  # and the one it had before
        labels.clear()
        labels[label] = "true"
        demo.break_shop("database-down")
        assert calls.pop() == ("scale", "deployment/postgres", "--replicas=0", "-n", "shop")


def test_the_demo_starts_on_local_clusters_only(monkeypatch):
    monkeypatch.setattr(demo, "kubectl", lambda *a: "production-eu\n")
    ran = []
    monkeypatch.setattr(demo, "_run", lambda *a: ran.append(a))
    with pytest.raises(KubectlError, match="only on minikube, kind"):
        demo.start_shop()
    assert not [r for r in ran if r[0] == "kubectl"]


def test_short_jobs_init_containers_and_broken_streams(monkeypatch):
    """A job that ended between two looks is read once; a stream that broke off goes on after
    the last line that was read; an init container is followed like any other."""
    done = {"terminated": {"reason": "Completed", "exitCode": 0}}
    init = _pod("web-1", "migrate")
    init["status"]["initContainerStatuses"] = init["status"].pop("containerStatuses")
    looks = [[_pod()], [_pod(), _pod("job-1", "job", state=done), init]]
    looks.append(looks[1])
    stop, q, opened = threading.Event(), queue.Queue(), []

    def get(kind, namespace):
        if kind == "events":
            return []
        found = looks.pop(0)
        if not looks:
            stop.set()
        return found

    class Broken:
        def poll(self):
            return 1

        def terminate(self):
            pass

    def stream(namespace, key, options, q, newest):
        opened.append((key[0], *options))
        newest[key] = "2026-12-26T04:24:43.7Z"
        return Broken()

    monkeypatch.setattr(kubernetes, "_get", get)
    monkeypatch.setattr(kubernetes, "_stream", stream)
    monkeypatch.setattr(kubernetes, "LOOKUP_SECONDS", 0)
    kubernetes.follow_pods("shop", q, stop)
    again = "--since-time=2026-12-26T04:24:43.7Z"
    assert opened == [
        ("orders-1", "-f", "--tail=0"),
        ("orders-1", "-f", again), ("job-1",), ("web-1", "-f"),
        ("orders-1", "-f", again), ("web-1", "-f", again),
    ]  # fmt: skip


def test_lines_read_before_a_break_are_not_read_twice():
    lines = [f"2026-12-26T04:24:{s}Z text{s}\n" for s in ("43", "43.1", "43.12", "43.2", "44")]
    got = [text.split()[1] for _, text in kubernetes._after("2026-12-26T04:24:43.12Z", iter(lines))]
    assert got == ["text43.2", "text44"]
    assert len(list(kubernetes._after(None, iter(lines)))) == 5


def test_events_of_newer_clusters_and_broken_volumes():
    def event(**fields):
        return {"metadata": {"uid": "u"}, "type": "Warning", "message": "x",
                "involvedObject": {"name": "p"}, "lastTimestamp": None} | fields  # fmt: skip

    states = PodStates()
    first = event(reason="FailedMount", eventTime="2026-12-26T04:00:00.5Z")
    [text] = states.events([first])
    assert "2026-12-26T04:00:00.5Z ERROR FailedMount: x" in text
    assert states.events([first]) == []
    series = {"count": 7, "lastObservedTime": "2026-12-26T04:09:00Z"}
    [text] = states.events([first | {"series": series}])
    assert "04:09:00Z" in text
