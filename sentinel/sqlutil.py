"""SQL helpers shared by the loader, the DuckDB creation script and the SQL loader (standard library only)."""
from __future__ import annotations

import json
from datetime import datetime, timezone


def ts(v):
    """Any ISO-ish timestamp -> 'YYYY-MM-DD HH:MM:SS.mmm' (UTC, no zone), the format both engines compare correctly."""
    if v is None or v == "":
        return None
    d = datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    if d.tzinfo is not None:
        d = d.astimezone(timezone.utc).replace(tzinfo=None)
    return d.strftime("%Y-%m-%d %H:%M:%S.") + f"{d.microsecond // 1000:03d}"


def now_ts() -> str:
    return ts(datetime.now(timezone.utc))


def bi(v):
    """16-digit event ids travel as strings; the database stores them as BIGINT."""
    return None if v is None else int(v)


def js(v):
    return None if v is None else json.dumps(v, separators=(",", ":"))


class StepError(Exception):
    pass


def split_sql(text: str) -> list[str]:
    """Split a script into statements, ignoring semicolons inside quotes and comments."""
    out, buf, i, quote = [], [], 0, None
    while i < len(text):
        ch = text[i]
        if quote:
            buf.append(ch)
            if ch == quote:
                quote = None
        elif ch in "'\"":
            quote = ch
            buf.append(ch)
        elif text.startswith("--", i):
            j = text.find("\n", i)
            i = len(text) if j < 0 else j
            continue
        elif ch == ";":
            stmt = "".join(buf).strip()
            if stmt:
                out.append(stmt)
            buf = []
        else:
            buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    return out + ([tail] if tail else [])


def run_script(conn, text: str, translate=None):
    for stmt in split_sql(text):
        try:
            conn.execute(translate(stmt) if translate else stmt)
        except Exception as e:
            raise StepError(f"{type(e).__name__}: {e}\n    in statement: {' '.join(stmt.split())[:140]}") from None


def to_sqlite(sql: str) -> str:
    """The warehouse views use DuckDB's date_diff; this rewrites it so a SQLite warehouse can query the same views."""
    import re
    return re.sub(r"date_diff\('millisecond',\s*([\w.]+),\s*([\w.]+)\)\s*/\s*1000\.0", r"((julianday(\2) - julianday(\1)) * 86400.0)", sql)
