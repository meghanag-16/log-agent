"""Downloads a Loghub archive from Zenodo and extracts it into data/raw/<dataset>/.

Paths inside an archive are rebuilt from their plain parts, so a member like "../../x" or
"/etc/x" can never be written outside the target folder.
"""

from __future__ import annotations

import json
import shutil
import urllib.request
import zipfile
import zlib
from pathlib import Path, PurePosixPath

MANIFEST = "manifest.json"


def download(url: str, dest: Path, log=print, chunk: int = 1 << 20) -> Path:
    if dest.exists():
        log(f"{dest} already exists, skipping download (delete it to download again)")
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    partial = dest.with_suffix(dest.suffix + ".part")
    with urllib.request.urlopen(url, timeout=60) as resp, partial.open("wb") as out:
        total = int(resp.headers.get("Content-Length") or 0)
        done = 0
        next_report = 0
        while block := resp.read(chunk):
            out.write(block)
            done += len(block)
            if done >= next_report:
                pct = f" ({done / total:.0%})" if total else ""
                log(f"downloaded {done / 2**20:,.0f} MiB{pct}")
                next_report = done + 100 * 2**20
    if total and done != total:
        # The server closed the connection early; keeping the file would look complete.
        partial.unlink()
        raise OSError(
            f"download of {dest.name} stopped at {done / 2**20:,.0f} of "
            f"{total / 2**20:,.0f} MiB; run the command again"
        )
    partial.replace(dest)  # only a complete file gets the final name
    return dest


def safe_relative(name: str) -> Path | None:
    """The member path without empty, '.', '..' or drive parts; None if nothing is left."""
    parts = [
        p
        for p in PurePosixPath(name.replace("\\", "/")).parts
        if p not in ("", ".", "..", "/") and not p.endswith(":")
    ]
    return Path(*parts) if parts else None


def extract(archive: Path, out_dir: Path, log=print) -> list[dict]:
    """Extract every file; returns the manifest entries (also written to manifest.json)."""
    out_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = out_dir / MANIFEST
    if manifest_path.exists():
        log(f"{out_dir} already extracted (delete {MANIFEST} to extract again)")
        return json.loads(manifest_path.read_text(encoding="utf-8"))["files"]
    files: list[dict] = []
    try:
        with zipfile.ZipFile(archive) as zf:
            for member in zf.infolist():
                rel = safe_relative(member.filename)
                if rel is None or member.is_dir():
                    continue
                target = out_dir / rel
                target.parent.mkdir(parents=True, exist_ok=True)
                with zf.open(member) as src, target.open("wb") as dst:
                    shutil.copyfileobj(src, dst, 1 << 20)
                files.append({"path": rel.as_posix(), "bytes": target.stat().st_size})
    except (EOFError, zipfile.BadZipFile, zlib.error) as exc:
        raise ValueError(
            f"{archive} is incomplete or damaged ({exc}); delete it and run the command again"
        ) from exc
    # Written last, so an interrupted extraction is done again.
    manifest = {"archive": archive.name, "files": files}
    manifest_path.write_text(json.dumps(manifest, indent=1), encoding="utf-8")
    return files
