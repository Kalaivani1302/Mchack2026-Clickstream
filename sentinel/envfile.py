"""Tiny .env loader (standard library). Reads KEY=VALUE lines from local.env in the project folder, or from SENTINEL_ENV_FILE.

Real environment variables always win over the file. The file holds secrets: it is git-ignored and must never be shared.
Only key NAMES are ever returned or logged, never values.
"""
from __future__ import annotations

import os
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
KEY = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def parse(text: str) -> dict:
    out = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[7:].lstrip()
        k, v = line.split("=", 1)
        k, v = k.strip(), v.strip()
        if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'":
            v = v[1:-1]
        if KEY.fullmatch(k):
            out[k] = v
    return out


def load_env_file(path: str | os.PathLike | None = None) -> list[str]:
    """Set variables from the file that are not already set. Returns the NAMES it set. A missing file is fine."""
    p = Path(path or os.getenv("SENTINEL_ENV_FILE") or ROOT / "local.env")
    try:
        values = parse(p.read_text())
    except OSError:
        return []
    loaded = []
    for k, v in values.items():
        if os.environ.get(k) in (None, ""):
            os.environ[k] = v
            loaded.append(k)
    return loaded
