"""What people do on the dashboard, as requests to the API. Started by run.py, or by hand
against a running API:

    uv run --group load locust -f loadtests/locustfile.py --host http://127.0.0.1:8000

LOADTEST_LOG names the log they look at (default bgl-sample); API_TOKEN is needed when the API
has one. Requests that ask a model are
left out: they would measure the free tier of the provider.
"""

import os
import random
from pathlib import Path

from locust import HttpUser, between, task

LOG = os.getenv("LOADTEST_LOG", "bgl-sample")
WORDS = ("program image", "kernel terminated", "ciod error", "no such words here")
UPLOAD = Path(__file__).resolve().parents[1] / "demo" / "HDFS_sample.log"


class DashboardUser(HttpUser):
    wait_time = between(1, 3)  # seconds between two clicks

    def on_start(self) -> None:
        if token := os.getenv("API_TOKEN"):
            self.client.headers["Authorization"] = f"Bearer {token}"
        found = self.client.get(f"/logs/{LOG}/incidents", name="incidents").json()
        self.numbers = [i["incident"] for i in found["incidents"]]

    @task(4)
    def open_log(self) -> None:
        self.client.get(f"/logs/{LOG}", name="overview")
        self.client.get(f"/logs/{LOG}/timeline", name="timeline")
        self.client.get(f"/logs/{LOG}/incidents", name="incidents")

    @task(4)
    def open_incident(self) -> None:
        n = random.choice(self.numbers)
        self.client.get(f"/logs/{LOG}/incidents/{n}", name="one incident")
        self.client.get(f"/logs/{LOG}/lines?incident={n}&errors_only=true", name="incident lines")

    @task(3)
    def search(self) -> None:
        text = random.choice(WORDS)
        self.client.get(f"/logs/{LOG}/lines", params={"text": text}, name="search")

    @task(1)
    def newest_lines(self) -> None:
        self.client.get(f"/logs/{LOG}/lines?newest=true", name="newest lines")

    @task(1)
    def patterns(self) -> None:
        self.client.get(f"/logs/{LOG}/patterns", name="patterns")

    @task(1)
    def upload(self) -> None:
        self.client.post("/logs?name=app.log", data=UPLOAD.read_bytes(), name="upload 2,000 lines")
