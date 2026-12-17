"""Render every page of app.py with a stub Streamlit against a seeded SQLite warehouse and press the buttons. (Real Streamlit is not required.)"""
from __future__ import annotations

import os as _os

_os.environ["SENTINEL_ENV_FILE"] = "/nonexistent/none.env"
import importlib, sys, tempfile
from pathlib import Path
from unittest.mock import MagicMock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))


class Rerun(Exception):
    pass


def make_st(click: set, text: dict):
    st = MagicMock(name="st")
    st.session_state = type("SS", (dict,), {"__getattr__": lambda s, k: s[k], "__setattr__": lambda s, k, v: s.__setitem__(k, v)})()
    st.secrets = {}
    st.tabs.side_effect = lambda labels: [MagicMock() for _ in labels]

    def col():
        c = MagicMock()
        for n in ("selectbox", "text_input", "button", "radio", "checkbox", "number_input", "download_button", "slider", "text_area"):
            setattr(c, n, getattr(st, n))
        return c
    st.columns.side_effect = lambda n: [col() for _ in range(n if isinstance(n, int) else len(n))]
    st.button.side_effect = lambda label, key=None, **k: (key in click) and not k.get("disabled", False)
    st.download_button.side_effect = lambda *a, **k: False
    st.selectbox.side_effect = lambda label, options, index=0, key=None, **k: text.get(key, list(options)[index])
    st.radio.side_effect = lambda label, options, key=None, **k: text.get(key, st.session_state.get(key) or list(options)[0])
    st.checkbox.side_effect = lambda label, value=False, key=None, **k: text.get(key, value)
    st.number_input.side_effect = lambda label, value=0, key=None, **k: text.get(key, value)
    st.slider.side_effect = lambda label, a=0, b=0, value=None, *x, key=None, **k: text.get(key, 1500 if key == "seed_n" else a)
    st.text_input.side_effect = lambda label, value="", key=None, **k: text.get(key, value)
    st.text_area.side_effect = lambda label, value="", key=None, **k: text.get(key, value)
    st.chat_input.return_value = text.get("chat")
    st.rerun.side_effect = Rerun
    return st


def run(click=(), text=None, state=None):
    st = make_st(set(click), text or {})
    if state:
        st.session_state.update(state)
    sys.modules["streamlit"] = st
    for m in [m for m in sys.modules if m == "app" or m.startswith("sentinel_ui")]:
        sys.modules.pop(m)
    try:
        importlib.import_module("app")
    except Rerun:
        pass
    return st


def carry(st):
    return {k: v for k, v in st.session_state.items()}


def md_text(st):
    return " ".join(str(c.args[0]) for c in st.markdown.call_args_list if c.args)


PAGES = ["Command center", "1 · Collect & Verify", "2 · Validate & Heal", "3 · Govern & Protect", "4 · Discover & Act", "Copilot", "Actions & Audit", "Pipeline & Sources"]

if __name__ == "__main__":
    from sentinel.seed import seed_warehouse
    from sentinel.warehouse import Warehouse
    db = str(Path(tempfile.mkdtemp()) / "ui.db")
    wh = Warehouse("sqlite:" + db)
    seed_warehouse(wh, customers=900)
    _os.environ["SENTINEL_DB_URL"] = "sqlite:" + db
    st = run()
    state = carry(st)
    assert state["snap"] is not None and not state["snap"].empty
    print("ok initial render")
    for p in PAGES:                                                   # every page renders against real data
        st = run(text={"nav": p}, state=dict(state))
        state = carry(st)
        errs = [c for c in st.error.call_args_list]
        assert not errs, (p, errs[:1])
        print("ok page:", p)
    snap = state["snap"]
    inc = next(i for i in snap.report["rec"]["incidents"] if i["cause_code"] == "RATE_LIMIT")
    d = snap.report["drift"]
    tf = d[d.kind == "TYPE_CHANGE"].iloc[0]
    uid = snap.customers.sort_values("events").user_id.iloc[-1]
    steps = [
        ("Collect: queue the quota fix", dict(click={f"q_{inc['incident_id']}"}, text={"nav": PAGES[1]})),
        ("Heal: pick a drift and queue its repair", dict(click={"heal_queue"}, text={"nav": PAGES[2], "heal_pick": tf.drift_id})),
        ("Heal: approve and apply the repair", dict(click={"heal_apply"}, text={"nav": PAGES[2], "heal_pick": tf.drift_id})),
        ("Govern: may I use (CA, raw)", dict(click=set(), text={"nav": PAGES[3], "mu_rg": "CA", "mu_ds": "raw"})),
        ("Govern: locate + build the access export", dict(click={"dsar_access"}, text={"nav": PAGES[3], "dsar_uid": uid})),
        ("Discover: audience preview with an override", dict(click=set(), text={"nav": PAGES[4], "au_recipe": "lapsed_buyers", "au_region": "CA", "au_override": "CMO ticket 9"})),
        ("Discover: release it", dict(click={"au_now"}, text={"nav": PAGES[4], "au_recipe": "lapsed_buyers", "au_region": "CA", "au_override": "CMO ticket 9"})),
        ("Copilot: What happened?", dict(click=set(), text={"nav": PAGES[5], "chat": "What happened?"})),
        ("Copilot: policy question", dict(click=set(), text={"nav": PAGES[5], "chat": "Can I use this for a Canada email campaign?"})),
        ("Actions: run the monitor", dict(click={"act_monitor"}, text={"nav": PAGES[6]})),
        ("Pipeline: demo data button disabled without the checkbox", dict(click={"seed_go"}, text={"nav": PAGES[7]})),
    ]
    for label, kw in steps:
        st = run(click=kw["click"], text=kw["text"], state=dict(state))
        state = carry(st)
        assert not st.error.call_args_list, (label, st.error.call_args_list[:1])
        print("ok", label)
    from sentinel import actions, monitor
    from sentinel.audit import read_audit
    assert len(wh.table_rows("schema_fixes")) == 1, "the repair button did not persist a fix"
    assert wh.table_rows("audience_exports"), "the release button did not export an audience"
    assert any(a["kind"] == "raise_quota" for a in actions.list_actions(wh, "PROPOSED")), "queue button did not queue"
    assert monitor.list_alerts(wh), "monitor button raised no alerts"
    assert state["chat"] and state["chat"][-1]["role"] == "assistant"
    assert any(a["action"] == "AUDIENCE_EXPORT_OVERRIDE" for a in read_audit(wh))
    # with no gateway connected, Approve on a quota change is disabled (it cannot be applied); Reject still works
    aid = next(a["action_id"] for a in actions.list_actions(wh, "PROPOSED") if a["kind"] == "raise_quota")
    run(click={f"ap_{aid}"}, text={"nav": PAGES[6]}, state=dict(state))
    assert next(a for a in actions.list_actions(wh) if a["action_id"] == aid)["status"] == "PROPOSED"
    st = run(click={f"rj_{aid}"}, text={"nav": PAGES[6]}, state=dict(state))
    assert next(a for a in actions.list_actions(wh) if a["action_id"] == aid)["status"] == "REJECTED" and st.session_state["flash"][0] == "success"
    print("UI smoke test passed")
