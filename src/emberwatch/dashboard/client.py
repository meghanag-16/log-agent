"""The dashboard's only way to the data: HTTP calls to the Emberwatch API.

The dashboard never opens a database connection itself, so everything it shows goes
through the same read-only access and guardrails as any other API client.
API_URL (default http://127.0.0.1:8000) says where the API runs. If the API was started with
an API_TOKEN, the dashboard needs the same one.
"""

from __future__ import annotations

import os
from typing import Any

import httpx

API_URL = os.getenv("API_URL", "http://127.0.0.1:8000").rstrip("/")
# An answer of a 1-3B model on a CPU, with a retry and the checks around it.
SLOW_TIMEOUT = float(os.getenv("DASHBOARD_TIMEOUT_SECONDS", "600"))
FAST_TIMEOUT = 60.0


class ApiError(RuntimeError):
    def __init__(self, status: int | None, detail: str) -> None:
        super().__init__(detail)
        self.status = status
        self.detail = detail


def _detail(resp: httpx.Response) -> str:
    try:
        body = resp.json()
    except ValueError:
        return resp.text[:500]
    detail = body.get("detail", body) if isinstance(body, dict) else body
    if isinstance(detail, list):  # FastAPI validation errors: one entry per field
        return "; ".join(
            f"{'.'.join(str(p) for p in d.get('loc', [])[1:])}: {d.get('msg')}" for d in detail
        )
    return str(detail)


def request(method: str, path: str, *, slow: bool = False, **kwargs: Any) -> Any:
    token = os.getenv("API_TOKEN")
    if token:
        kwargs["headers"] = {"Authorization": f"Bearer {token}"}
    try:
        resp = httpx.request(
            method, f"{API_URL}{path}", timeout=SLOW_TIMEOUT if slow else FAST_TIMEOUT, **kwargs
        )
    except httpx.TimeoutException as exc:
        raise ApiError(None, f"the API did not answer in time ({exc})") from exc
    except httpx.HTTPError as exc:
        raise ApiError(
            None,
            f"cannot reach the API at {API_URL} ({exc}). Start it with: "
            "uv run --env-file .env emberwatch api",
        ) from exc
    if resp.status_code >= 400:
        raise ApiError(resp.status_code, _detail(resp))
    return resp.json()


def get(path: str, **params: Any) -> Any:
    clean = {k: v for k, v in params.items() if v is not None}
    return request("GET", path, params=clean)


def post(path: str, json: dict | None = None, *, slow: bool = False, **params: Any) -> Any:
    clean = {k: v for k, v in params.items() if v is not None}
    return request("POST", path, json=json, params=clean, slow=slow)


def upload(name: str, data: bytes) -> Any:
    return request("POST", "/logs", slow=True, params={"name": name}, content=data)
