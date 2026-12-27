"""The demo shop on a local Kubernetes cluster: start it, break it, repair it.

  uv run emberwatch demo start                  # build the image and start the shop
  uv run emberwatch demo faults                 # what can be broken
  uv run emberwatch demo break database-down
  uv run emberwatch demo repair                 # undo every fault
  uv run emberwatch demo stop                   # remove the shop from the cluster
  uv run emberwatch demo record                 # let a model explain the top incidents of the
                                                # example logs, for the dashboard to play

Needs kubectl, Docker and a running local cluster: minikube, kind or Docker Desktop. The
files are in demo/kubernetes. A fault is an ordinary kubectl command, printed before it runs.
Only a namespace with the label emberwatch-demo=true is ever changed.
"""

from __future__ import annotations

import argparse
import json
import logging
import subprocess
import sys
from dataclasses import dataclass

from emberwatch.kubernetes import KubectlError, kubectl
from emberwatch.state import project_path

NAMESPACE = "shop"
FOLDER = project_path("demo/kubernetes")
IMAGE = "shop-app:1"
LOCAL = ("minikube", "docker-desktop")  # and kind-*: the only clusters the shop starts on
IMAGES = (IMAGE, "nginx:1.29-alpine", "postgres:17-alpine")


@dataclass(frozen=True)
class Fault:
    name: str
    title: str
    expect: str  # what the logs should show, for the person who judges the answer
    change: tuple[str, ...]  # kubectl arguments, without the namespace


FAULTS = {
    f.name: f
    for f in (
        Fault(
            "database-down", "Stop the database",
            "PostgreSQL shuts down; payments and orders cannot reach it; nginx answers 502.",
            ("scale", "deployment/postgres", "--replicas=0"),
        ),
        Fault(
            "bad-release", "Release a faulty version of payments",
            "New payments containers fail with KeyError: 'currency'; nginx answers 502.",
            ("set", "env", "deployment/payments", "RELEASE=2.1.0"),
        ),
        Fault(
            "out-of-memory", "Let the orders service run out of memory",
            "orders keeps every order in memory until Kubernetes kills it (OOMKilled).",
            ("set", "env", "deployment/orders", "CACHE_ORDERS=on"),
        ),
        Fault(
            "slow-payments", "Make payments slow",
            "payments takes 6 seconds, orders gives up after 3 and nginx answers 504.",
            ("set", "env", "deployment/payments", "DELAY_SECONDS=6"),
        ),
        Fault(
            "missing-image", "Deploy an image that does not exist",
            "The new payments container never starts (ErrImagePull); the old ones go on.",
            ("set", "image", "deployment/payments", "payments=shop-app:missing"),
        ),
    )
}  # fmt: skip


def _own(*args: str) -> str:
    """kubectl on the demo namespace, after making sure that it is the demo's."""
    found = json.loads(kubectl("get", "namespace", NAMESPACE, "-o", "json"))
    labels = found["metadata"].get("labels", {})
    # A shop that was started under the earlier name of the product carries log-agent-demo.
    if "true" not in (labels.get("emberwatch-demo"), labels.get("log-agent-demo")):
        raise KubectlError(f"namespace {NAMESPACE} does not belong to the demo; nothing changed")
    return kubectl(*args, "-n", NAMESPACE)


def break_shop(name: str) -> Fault:
    fault = FAULTS.get(name)
    if fault is None:
        raise ValueError(f"no such fault; choose one of: {', '.join(FAULTS)}")
    _own(*fault.change)
    return fault


def repair_shop() -> None:
    """The deployments as they are in shop.yaml, whatever was changed."""
    _own("get", "deployments")
    kubectl("apply", "-f", str(FOLDER / "shop.yaml"))


def stop_shop() -> None:
    _own("get", "deployments")
    kubectl("delete", "namespace", NAMESPACE, "--wait=false")


def _run(*command: str) -> None:
    print("$", " ".join(command), flush=True)
    try:
        code = subprocess.run(command).returncode
    except FileNotFoundError as exc:
        raise KubectlError(f"{command[0]} is not installed or not on the PATH") from exc
    if code:
        raise KubectlError(f"{command[0]} failed with exit code {code}")


def start_shop() -> None:
    if not (FOLDER / "shop.yaml").is_file():
        raise KubectlError(f"{FOLDER} not found")
    context = kubectl("config", "current-context").strip()
    _run("docker", "build", "-t", IMAGE, str(FOLDER / "app"))
    # The cluster has an image store of its own; Docker Desktop shares Docker's.
    if context == "minikube":
        for image in IMAGES[1:]:
            _run("docker", "pull", image)
        for image in IMAGES:
            _run("minikube", "image", "load", image)
    elif context.startswith("kind-"):
        for image in IMAGES[1:]:
            _run("docker", "pull", image)
        _run("kind", "load", "docker-image", *IMAGES, "--name", context.removeprefix("kind-"))
    elif context != "docker-desktop":
        raise KubectlError(
            f"the current cluster is {context!r}; the demo starts only on minikube, kind or "
            "docker-desktop (kubectl config use-context NAME)"
        )
    _run("kubectl", "apply", "-f", str(FOLDER / "shop.yaml"))
    for name in ("postgres", "payments", "orders", "gateway"):
        _run("kubectl", "rollout", "status", f"deployment/{name}", "-n", NAMESPACE,
             "--timeout=180s")  # fmt: skip
    print(f"The shop runs. Follow it with: emberwatch watch --kubernetes {NAMESPACE}")


def record_answers(logs: dict[str, int]) -> None:
    """Investigate the first incidents of the example logs and keep what a model answered."""
    from fastapi.testclient import TestClient

    from emberwatch.api import answers
    from emberwatch.api.app import create_app

    logging.getLogger("httpx2").setLevel(logging.WARNING)  # a line for every request
    with TestClient(create_app(), base_url="http://127.0.0.1") as api:
        for log_id, n in logs.items():
            for number in range(1, n + 1):
                print(f"{log_id} incident {number}: asking a model...", flush=True)
                r = api.post(f"/logs/{log_id}/investigate", json={"incident": number})
                r.raise_for_status()
                out = r.json()
                if out["model"] is None or "recorded" in out:
                    raise RuntimeError(f"no model answered: {'; '.join(out['notes'])}")
                answers.record(log_id, number, out)
                print(f"  {out['model']}, {out['seconds']:.0f} s: {out['report']['likely_cause']}")
    print(f"saved to {project_path(answers.PATH)}")


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        prog="emberwatch demo", description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )  # fmt: skip
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("start", help="build the image and start the shop")
    sub.add_parser("faults", help="what can be broken")
    b = sub.add_parser("break", help="start one fault")
    b.add_argument("fault", choices=list(FAULTS))
    sub.add_parser("repair", help="undo every fault")
    sub.add_parser("stop", help="remove the shop from the cluster")
    sub.add_parser("record", help="save a model's answers for the example logs")
    args = p.parse_args(argv)
    if args.cmd == "start":
        start_shop()
    elif args.cmd == "faults":
        for f in FAULTS.values():
            print(f"{f.name:<15} {f.title}\n{'':<15} {f.expect}")
    elif args.cmd == "break":
        print("$ kubectl", *FAULTS[args.fault].change, "-n", NAMESPACE)
        print(break_shop(args.fault).expect)
    elif args.cmd == "repair":
        repair_shop()
        print("Repaired: the deployments are as in demo/kubernetes/shop.yaml again.")
    elif args.cmd == "record":
        record_answers({"bgl-sample": 3, "shop-recording": 2})
    else:
        stop_shop()
        print("The shop is being removed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
