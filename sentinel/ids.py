"""16-digit numeric event ids.

Layout (always exactly 16 decimal digits, first digit 1-9):

    PPPPPPPPP RRRRRRR
    |         `-- 7 digits: random, or shard(3) + counter(4) for collision-free generators
    `------------ 9 digits: 100,000,000 + seconds since 2026-01-01 00:00:00 UTC   (valid until about 2054)

Why a string on the wire: a 16-digit number can exceed 2^53 (9,007,199,254,740,991), the largest integer a JavaScript
number (and many JSON tools) hold exactly, so a JSON *number* would be silently corrupted. Send it as a string, store it
as BIGINT (a 64-bit integer holds up to 19 digits).
"""
from __future__ import annotations

import math
import re
import secrets
from datetime import datetime, timezone

EPOCH = datetime(2026, 1, 1, tzinfo=timezone.utc)
PREFIX_BASE = 100_000_000
PATTERN = re.compile(r"[1-9][0-9]{15}")
PER_SECOND = 10 ** 7


def _secs(ts) -> int:
    if ts is None:
        ts = datetime.now(timezone.utc)
    elif isinstance(ts, str):
        ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return int((ts - EPOCH).total_seconds())


def new_event_id(ts=None, rng=None, shard: int | None = None, seq: int | None = None) -> str:
    """Create an id from the event time. Random suffix by default; pass shard (0-999) and seq (0-9999) for a collision-free id."""
    prefix = PREFIX_BASE + _secs(ts)
    if not (PREFIX_BASE <= prefix <= 999_999_999):
        raise ValueError("event time outside the supported range (2026-01-01 to about 2054)")
    if shard is not None:
        if not (0 <= shard <= 999 and seq is not None and 0 <= seq <= 9999):
            raise ValueError("shard must be 0-999 and seq 0-9999")
        suffix = shard * 10_000 + seq
    else:
        suffix = rng.randrange(PER_SECOND) if rng is not None else secrets.randbelow(PER_SECOND)
    return f"{prefix}{suffix:07d}"


def is_valid(event_id) -> bool:
    """True only for a STRING of exactly 16 digits (a JSON number is rejected on purpose)."""
    return isinstance(event_id, str) and bool(PATTERN.fullmatch(event_id))


def created_at(event_id: str) -> datetime:
    """The second the id was minted (useful to cross-check against the event timestamp)."""
    if not is_valid(event_id):
        raise ValueError("not a valid 16-digit event id")
    return datetime.fromtimestamp(EPOCH.timestamp() + int(event_id[:9]) - PREFIX_BASE, timezone.utc)


def collision_probability(events_in_one_second: int) -> float:
    """Chance that at least two of n randomly generated ids in the same second collide (birthday bound)."""
    n = events_in_one_second
    return 1.0 - math.exp(-n * (n - 1) / (2 * PER_SECOND))
