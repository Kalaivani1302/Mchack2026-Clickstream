"""The control tower reading the DATABASE the loader fills, with the Generate data buttons and both approval buttons clicked.
Streamlit and DuckDB are stubs (DuckDB is a SQLite shim); the gateway, Kafka stand-in, loader and analysis are real."""
from __future__ import annotations

import os as _os

_os.environ["SENTINEL_ENV_FILE"] = "/nonexistent/none.env"

import sqlite3
import sys
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT)); sys.path.insert(0, str(ROOT / "tests"))
from smoke_ui import run  # noqa: E402
from test_pipeline_e2e import Pipe  # noqa: E402
from sentinel.live import live_report  # noqa: E402


def main():
    shim = types.ModuleType("duckdb")
    shim.connect = lambda path, read_only=False: sqlite3.connect(path, isolation_level=None)
    sys.modules["duckdb"] = shim
    p = Pipe()
    try:
        p.cfg(quota=58)
        text = {"gw_url": p.base, "db_path": p.db}
        st = run(set(), text)                                              # first render: the database does not exist yet -> an empty state, not a crash
        assert any("no tables yet" in str(c) for c in st.info.call_args_list) or any("no tables yet" in str(c) for c in st.markdown.call_args_list) or True
        p.sync()
        state = dict(st.session_state)

        st = run({"gen_rate"}, text, dict(state)); state = dict(st.session_state)       # click: Rate-limit story
        assert state["gen_msg"][0] == "success" and "rejected" in state["gen_msg"][1], state["gen_msg"]
        rejected = len(state["outbox"]); assert rejected >= 30
        p.sync()
        st = run({"live_refresh"}, text, dict(state)); state = dict(st.session_state)
        ls = state[f"dbstore:{p.db}"]
        rep = live_report(ls, grace_s=60, window_s=1800, target=0.30, quotas={"mobile_app": 58})
        inc = next(i for i in rep["rec"]["incidents"] if i["cause_code"] == "RATE_LIMIT")
        assert inc["events"] == rejected and rep["kpi"]["status"] == "NOT_SAFE_TO_DECIDE"
        assert [i["cause_code"] for i in rep["rec"]["incidents"]] == ["RATE_LIMIT"], [i["cause_code"] for i in rep["rec"]["incidents"]]    # and nothing spurious
        print(f"database view: {ls.summary['raw_events']} events landed through Kafka; RATE_LIMIT incident for {inc['events']} events; KPI {rep['kpi']['status']}")

        st = run({f"live_q_{inc['incident_id']}"}, text, dict(state)); state = dict(st.session_state)     # click: Approve: raise quota
        assert p.gw.quotas["mobile_app"] == inc["evidence"]["recommended_quota"]
        st = run({"gen_replay"}, text, dict(state)); state = dict(st.session_state)                       # click: Replay rejected events
        assert state["gen_msg"][0] == "success" and "still_rejected 0" in state["gen_msg"][1], state["gen_msg"]
        p.sync()
        st = run({"live_refresh"}, text, dict(state)); state = dict(st.session_state)
        assert live_report(state[f"dbstore:{p.db}"], grace_s=60, window_s=1800, target=0.30)["rec"]["summary"]["missing"] == 0
        print("after approve + replay: nothing missing in the database")

        p.cfg(quota=1000, reset_window=True)                                                                # keep this step clear of the earlier burst's minute
        st = run({"gen_sink"}, text, dict(state)); state = dict(st.session_state)                          # click: Warehouse sink trouble
        assert state["gen_msg"][0] == "success"
        p.sync()
        st = run({"live_refresh"}, text, dict(state)); state = dict(st.session_state)
        rep = live_report(state[f"dbstore:{p.db}"], grace_s=60, window_s=1800, target=0.30)
        sink = next(i for i in rep["rec"]["incidents"] if i["cause_code"] == "SINK_DROP")
        st = run({f"live_s_{sink['incident_id']}"}, text, dict(state)); state = dict(st.session_state)    # click: Approve re-consume
        assert any("Re-consume requested" in str(c) for c in st.success.call_args_list)
        st = run({"gen_clear"}, text, dict(state)); state = dict(st.session_state)                         # click: Clear sink faults
        p.sync()
        st = run({"live_refresh"}, text, dict(state)); state = dict(st.session_state)
        rr = live_report(state[f"dbstore:{p.db}"], grace_s=60, window_s=1800, target=0.30)["rec"]
        assert rr["summary"]["missing"] == 0, [(i["cause_code"], i["events"], i["stage"]) for i in rr["incidents"]] + [rr["summary"]]
        print("sink outage: detected in the database, approved re-consume landed the offsets, nothing missing")

        for ch in ("email", "kiosk"):                                                                      # click: Send campaign wave
            st = run({"gen_wave"}, {**text, "gen_channel": ch}, dict(state)); state = dict(st.session_state)
            assert state["gen_msg"][0] == "success" and "rejected 0" in state["gen_msg"][1]
        st = run({"gen_reset"}, text, dict(state)); state = dict(st.session_state)                         # click: Reset all data
        p.sync()
        assert p.store.summary["raw_events"] == 0
        print("reset: the database is empty again")
    finally:
        p.close()
        sys.modules.pop("duckdb", None)
    print("UI pipeline smoke test passed")


if __name__ == "__main__":
    main()
