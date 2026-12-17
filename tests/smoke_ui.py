"""Exercise app_synthetic.py (the original synthetic-week lab) with a stub Streamlit: all tabs render; every button path runs. (Real Streamlit not required.)"""
import importlib, sys, types
from pathlib import Path
from unittest.mock import MagicMock
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

class Rerun(Exception): pass

def make_st(click: set, text: dict):
    st = MagicMock(name="st")
    st.session_state = type("SS", (dict,), {"__getattr__": lambda s, k: s[k], "__setattr__": lambda s, k, v: s.__setitem__(k, v)})()
    st.cache_resource = lambda *a, **k: (lambda f: f) if not (a and callable(a[0])) else a[0]
    st.tabs.side_effect = lambda labels: [MagicMock() for _ in labels]
    def col():
        c = MagicMock()
        for name in ("selectbox", "text_input", "button", "radio", "checkbox", "number_input"):
            setattr(c, name, getattr(st, name))
        return c
    st.columns.side_effect = lambda n: [col() for _ in range(n if isinstance(n, int) else len(n))]
    st.button.side_effect = lambda label, key=None, **k: (key in click)
    st.selectbox.side_effect = lambda label, options, index=0, **k: list(options)[index]
    st.radio.side_effect = lambda label, options, **k: text.get("radio", options[0])
    st.checkbox.side_effect = lambda *a, **k: True
    st.number_input.side_effect = lambda label, value=0, **k: value
    st.text_input.side_effect = lambda label, value="", key=None, **k: text.get(key, value)
    st.chat_input.return_value = text.get("chat")
    st.rerun.side_effect = Rerun
    return st

def run(click=(), text=None, state=None):
    st = make_st(set(click), text or {})
    if state: st.session_state.update(state)
    sys.modules["streamlit"] = st
    sys.modules.pop("app_synthetic", None)
    try:
        importlib.import_module("app_synthetic")
    except Rerun:
        pass
    return st

if __name__ == "__main__":
    st1 = run()                                   # initial render, all tabs
    assert st1.session_state["store"] is not None
    state = dict(st1.session_state)
    for click, text in [({"heal_all"}, {}), ({"heal_all_c"}, {}), ({"dsar_run"}, {"radio": "access"}), ({"dsar_run"}, {"radio": "delete"}),
                        ({"au_go"}, {}), ({"reset"}, {}), (set(), {"chat": "What happened?"}), ({"pp_What happened?"}, {})]:
        run(click, text, dict(state))
        print("ok", sorted(click), text)
    # Fix buttons, one by one (loss incidents first, then drift)
    st = run(); s = st.session_state["store"]
    for inc in list(s.incidents):
        run({f"lfix_{inc['incident_id']}"}, {}, {"store": s, "chat": []})
    for did in list(s.drift.drift_id):
        run({f"fix_{did}"}, {}, {"store": s, "chat": []})
    run({"heal_all_c"}, {}, {"store": s, "chat": []})
    print("trust after UI fixes:", {k: v["status"] for k, v in s.trust.items()})
    # Live tab with real data produced by the gateway + SDK client, driven through approve buttons
    import os, tempfile, threading
    from datetime import datetime, timedelta, timezone
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from test_live import Env, campaign
    env = Env()
    c, orders = campaign(env)
    os.environ["SENTINEL_LIVE_DIR"] = env.tmp.name
    try:
        st = run({"live_refresh"}, {"gw_url": env.base})
        s2 = st.session_state["live"]
        rep = __import__("sentinel.live", fromlist=["live_report"]).live_report(s2, window_s=1800, target=0.3, quotas={"mobile_app": 10})
        inc = next(i for i in rep["rec"]["incidents"] if i["cause_code"] == "RATE_LIMIT")
        st = run({f"live_q_{inc['incident_id']}"}, {"gw_url": env.base}, {"live": s2, "store": st.session_state["store"], "chat": []})
        assert env.gw.quotas["mobile_app"] == inc["evidence"]["recommended_quota"], "approve button did not raise the quota"
        print("live tab ok: incident", inc["incident_id"], "-> quota raised to", env.gw.quotas["mobile_app"])
    finally:
        env.close()
    print("UI smoke test passed")
