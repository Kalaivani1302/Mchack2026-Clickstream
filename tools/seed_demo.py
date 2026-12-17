#!/usr/bin/env python3
"""Load a simulated demo week into the warehouse (campaigns, offers, orders, loyalty, consent, and realistic faults).

    python tools/seed_demo.py                         # DuckDB at data/sentinel.duckdb (or SENTINEL_DB_URL)
    python tools/seed_demo.py --db sqlite:data/demo.db --customers 800 --no-faults
It REPLACES what is in the warehouse unless --keep is given. This is simulated demonstration data, not real traffic.
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from sentinel import envfile  # noqa: E402,F401
from sentinel.seed import seed_warehouse  # noqa: E402
from sentinel.warehouse import DEFAULT_URL, Warehouse  # noqa: E402


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", default=os.getenv("SENTINEL_DB_URL") or os.getenv("SENTINEL_DB") or DEFAULT_URL)
    ap.add_argument("--customers", type=int, default=1500)
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--no-faults", action="store_true", help="a clean week: nothing lost, nothing drifted, no personal data leaking")
    ap.add_argument("--keep", action="store_true", help="add to what is already there instead of replacing it")
    a = ap.parse_args(argv)
    wh = Warehouse(a.db)
    info = seed_warehouse(wh, customers=a.customers, days=a.days, seed=a.seed, faults=not a.no_faults, reset=not a.keep)
    print(f"Loaded into {wh.describe()['url']}:")
    print(f"  {info['customers']:,} customers · {info['events']:,} events intended · {info['landed']:,} landed · {info['rejected_429']:,} rejected by the quota ({info['quotas']['mobile_app']}/min) ")
    print("  Open the control tower:  streamlit run app.py")
    return 0


if __name__ == "__main__":
    sys.exit(main())
