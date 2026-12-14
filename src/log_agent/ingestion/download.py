"""Downloads HDFS_v1 from Zenodo (the link in the Loghub README) and extracts two files.

Only HDFS.log and anomaly_label.csv are needed. They are found by file name anywhere
inside the archive and written by name only, so paths inside the zip cannot escape
the target folder.
"""

from __future__ import annotations

import shutil
import urllib.request
import zipfile
from pathlib import Path

HDFS_V1_URL = "https://zenodo.org/records/8196385/files/HDFS_v1.zip?download=1"
WANTED = ("HDFS.log", "anomaly_label.csv")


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
    partial.replace(dest)  # only a complete file gets the final name
    return dest


def extract(zip_path: Path, out_dir: Path, wanted: tuple[str, ...] = WANTED) -> dict[str, Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    found: dict[str, Path] = {}
    with zipfile.ZipFile(zip_path) as zf:
        for info in zf.infolist():
            name = Path(info.filename).name
            if info.is_dir() or name not in wanted or name in found:
                continue
            target = out_dir / name
            found[name] = target
            if target.exists() and target.stat().st_size == info.file_size:
                continue  # already extracted
            with zf.open(info) as src, target.open("wb") as dst:
                shutil.copyfileobj(src, dst, 1 << 20)
    missing = [w for w in wanted if w not in found]
    if missing:
        raise FileNotFoundError(f"not found in {zip_path}: {', '.join(missing)}")
    return found
