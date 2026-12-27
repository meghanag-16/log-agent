"""Small JSON files under ~/.emberwatch (or EMBERWATCH_HOME): model usage and the memory of
past problems."""

from __future__ import annotations

import json
import os
import tempfile
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any


def state_dir() -> Path:
    if home := os.getenv("EMBERWATCH_HOME"):
        return Path(home)
    folder, earlier = Path.home() / ".emberwatch", Path.home() / ".log-agent"
    if not folder.exists() and earlier.is_dir():  # the folder's name before the product's changed
        try:
            earlier.rename(folder)
        except OSError:  # a file in it is open, or another command has just moved it
            return folder if folder.exists() else earlier
    return folder


PROJECT = Path(__file__).resolve().parents[2]


def project_path(path: str | Path) -> Path:
    """A file of the project, such as demo/answers.json: in the current folder, else in the
    folder of the project, so that Emberwatch works from every folder."""
    here = Path(path)
    return here if here.exists() else PROJECT / here


def env_file() -> Path:
    """Only the project's own: the .env of another program could name another database."""
    return Path(os.getenv("EMBERWATCH_ENV_FILE") or PROJECT / ".env")


LOCK_WAIT = 5.0  # seconds; a lock is held for a few milliseconds
LOCK_STALE = 30.0  # a lock this old was left behind by a program that was killed


@contextmanager
def locked(path: Path) -> Iterator[None]:
    """One program at a time changes this file. Without it, two that read, change and write
    it (the API, a running watch, a second command) would undo each other's changes."""
    path.parent.mkdir(parents=True, exist_ok=True)
    lock = path.with_name(path.name + ".lock")
    end = time.monotonic() + LOCK_WAIT
    while True:
        try:
            os.close(os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY))
            break
        except (FileExistsError, PermissionError) as exc:  # Windows: being deleted right now
            try:
                if time.time() - lock.stat().st_mtime > LOCK_STALE:
                    lock.unlink(missing_ok=True)
                    continue
            except OSError:
                pass
            if time.monotonic() >= end:
                raise TimeoutError(f"{path} stays locked by another program ({lock})") from exc
            time.sleep(0.02)
    try:
        yield
    finally:
        lock.unlink(missing_ok=True)


def write_json(path: Path, data: Any) -> None:
    """Replaces the file in one step, so a crash never leaves half a file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, indent=1)
        for wait in (0.05, 0.1, 0.2, 0.4, None):
            try:
                os.replace(tmp, path)
                break
            except PermissionError:  # Windows: somebody is reading the file at this moment
                if wait is None:
                    raise
                time.sleep(wait)
    finally:
        Path(tmp).unlink(missing_ok=True)


def load_config_env(path: Path | None = None) -> None:
    """Settings from KEY=VALUE lines: .env of the project (PostgreSQL, ports) and then
    ~/.emberwatch/config.env (keys of models and services). The environment wins."""
    if path is None:
        load_config_env(env_file())
        path = state_dir() / "config.env"
    try:
        text = path.read_text(encoding="utf-8-sig")  # Notepad can put a mark in front
    except FileNotFoundError:
        return
    except UnicodeDecodeError as exc:
        raise ValueError(f"{path} is not UTF-8 text; save it again as UTF-8") from exc
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key, value = key.strip(), value.strip().strip('"').strip("'")
        if value and key not in os.environ:
            os.environ[key] = value
