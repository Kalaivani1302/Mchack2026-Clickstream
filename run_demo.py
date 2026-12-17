"""Run the full demo story headless: python run_demo.py  (no API key or UI needed)."""
from __future__ import annotations

import os as _os

for _v in ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS"):          # numpy's math library reserves memory per CPU thread; on some Windows
    _os.environ.setdefault(_v, "1")                                                # and virtual-desktop machines that fails at start-up. One thread is plenty here.

import pandas as pd

from sentinel import discover
from sentinel.copilot import Copilot
from sentinel.governance import policy_matrix, run_dsar
from sentinel.loss import waterfall
from sentinel.schema import heal_all
from sentinel.store import Store

pd.set_option("display.width", 200, "display.max_columns", 30)


def h(t): print(f"\n{'=' * 8} {t} {'=' * 8}")


def scores(s): return {k: f"{v['score']} {v['status']}" for k, v in s.trust.items()}


def main():
    s = Store.build()
    cp = Copilot(s)
    h("1. TRUST SCORES (dashboard looks green until you measure)")
    print(scores(s))
    h("2. LOSS WATERFALL, mobile_app")
    print(waterfall(s.ledger, "mobile_app")[["stage", "events", "dropped", "pct_of_emitted"]])
    h("3. COPILOT: what happened?")
    print(cp.ask("What happened?")["answer"])
    h("4. GATE: export lapsed-breakfast audience BEFORE healing")
    feats = discover.user_features(s)
    seg = discover.build_segment(feats, "lapsed_breakfast")
    r = discover.export_audience(s, seg.user_id, "Lapsed breakfast", "marketing_email", "ALL")
    print(r["status"], "-", r.get("message"))
    h("5. HUMAN APPROVES AUTO-FIXABLE FIXES -> replay quarantine")
    for res in heal_all(s, approved_by="kalaivani"):
        print(" ", res)
    print("Trust after healing:", scores(s))
    print("Remaining drift (needs upstream fix):\n", s.drift[["drift_id", "kind", "source", "event_type", "field", "events"]])
    h("6. 'Can I use this for a Canada email campaign?'")
    print(cp.ask("Can I use this for a Canada email campaign?")["answer"])
    h("7. EXPORT again - consent-filtered, trust gate passes")
    r = discover.export_audience(s, seg.user_id, "Lapsed breakfast", "marketing_email", "ALL")
    print(r["status"], "requested", r["requested"], "exported", r["eligible"], "excluded", r["excluded"])
    h("8. DSAR delete for one exported user")
    uid = r["export_df"].user_id.iloc[0]
    rep = run_dsar(s, uid, "delete")
    print(rep["status"], rep["found"], "after:", rep["after"])
    print("audit tail:", s.audit[-1])
    h("9. SEGMENTS (KMeans, named)")
    print(discover.describe_segments(discover.segment_users(discover.user_features(s))))
    h("10. FUNNEL")
    print(discover.funnel(s.gold))
    print(policy_matrix(s.users))


if __name__ == "__main__":
    main()
