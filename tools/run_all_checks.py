#!/usr/bin/env python3
"""Run every automated check and print one table.

    python tools/run_all_checks.py                       # everything that can run on this machine
    python tools/run_all_checks.py --deployed http://127.0.0.1:8080 --admin-token TOKEN     # also smoke-test a running gateway
    python tools/run_all_checks.py --confluent           # also test your real Confluent Cloud cluster (reads local.env)

Checks that need something not installed (Node, DuckDB, Streamlit) say so; they are never silently counted as passed.
"""
from __future__ import annotations

import argparse
import importlib.util
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PY = sys.executable

# (area, what it proves, command, how success looks)
SUITES = [
    ("Event contract and ids", "19 event types, 12 channels, channel rules, 16-digit ids, catalogue in sync", [PY, "tests/test_contract.py"], "n_of_n"),
    ("Core engine (synthetic week)", "loss detection, trust score, schema drift and repair, consent, DSAR, funnel, segments, copilot", [PY, "tests/test_sentinel.py"], "n_of_n"),
    ("Live pipeline end to end", "real gateway + phone app JavaScript + reconciliation, KPI, audience gate, loyalty, schema repair", [PY, "tests/test_live.py"], "n_of_n"),
    ("SQL data model", "tables and views reproduce the Python reconciler for every sample event", [PY, "tests/test_sql.py"], "n_of_n"),
    ("DuckDB creation script", "tables, views, samples, live snapshot, error reporting", [PY, "tests/test_create_duckdb.py"], "n_of_n"),
    ("Deployment", "gateway as a separate process, admin protection, storage guard, 25-check smoke test", [PY, "tests/test_deploy.py"], "n_of_n"),
    ("Kafka REST client", "produce, topics, errors 401/403/404/429, connectivity check", [PY, "tests/test_kafka_rest.py"], "n_of_n"),
    ("Sink loader (Kafka to database)", "idempotent landing, commit after write, dead letters, faults, re-consume, reset, locks", [PY, "tests/test_sink.py"], "n_of_n"),
    ("Whole pipeline end to end", "gateway, Kafka stand-in, loader, database, Sentinel: same findings as the file path", [PY, "tests/test_pipeline_e2e.py"], "n_of_n"),
    ("Data generators", "the Generate data buttons: scenarios and all five campaign channels", [PY, "tests/test_traffic.py"], "n_of_n"),
    ("Loader command", "settings, blocked port 9092, real-consumer adapter (against stubs)", [PY, "tests/test_run_sink.py"], "n_of_n"),
    ("Gateway writing to Kafka", "real partition and offset, no double writes, parallel, 503 on failure", [PY, "tests/test_gateway_kafka.py"], "n_of_n"),
    ("Kafka native checker", "login, topics, produce, read back (against a stub library)", [PY, "tests/test_check_confluent.py"], "n_of_n"),
    ("Private config and secrets", "local.env loading, precedence, no secret in logs or in the project tree", [PY, "tests/test_envfile.py"], "n_of_n"),
    ("Install check", "detects a stale or partial copy of the project and says how to fix it", [PY, "tests/test_check_install.py"], "n_of_n"),
    ("Startup safety (Windows)", "one math thread, Streamlit bound to this machine only, no telemetry", [PY, "tests/test_threads.py"], "n_of_n"),
    ("Warehouse layer", "DuckDB/SQLite engines, schema, transactions, BigQuery stub", [PY, "tests/test_warehouse.py"], "n_of_n"),
    ("Live trust, governance, discovery", "radar vs injected faults, PII, may-I-use, DSAR, sessions, funnels, segments, audience gates", [PY, "tests/test_live_modules.py"], "n_of_n"),
    ("Monitor agent and approval queue", "alerts, webhook, propose/approve/reject, audit, erasure leaves no identifier", [PY, "tests/test_monitor_actions.py"], "n_of_n"),
    ("Agents", "routing, grounded answers, proposals only, read-only tools, Claude tool loop", [PY, "tests/test_agents.py"], "n_of_n"),
    ("Source connectors", "any source in: POS and CDP payloads through gateway, Kafka, loader, Sentinel", [PY, "tests/test_connectors_live.py"], "n_of_n"),
    ("Whole platform end to end", "pipeline traffic, agents, approvals on the real gateway, replay, alerts resolve, erasure refused by the loader", [PY, "tests/test_platform_e2e.py"], "n_of_n"),
    ("Control tower (main UI)", "all eight pages and every button path against a stub of Streamlit", [PY, "tests/smoke_ui_app.py"], "UI smoke test passed"),
    ("Synthetic-week lab UI", "the original app_synthetic.py: every tab and button path", [PY, "tests/smoke_ui.py"], "UI smoke test passed"),
    ("Synthetic lab on the database", "its live tab against the loader's database", [PY, "tests/smoke_ui_pipeline.py"], "UI pipeline smoke test passed"),
]
NODE_SUITES = [("Architecture explainer page", "21 components, 34 connections, every interaction", ["node", "tests/explainer_smoke.js"], "explainer smoke ok")]


def run(cmd, timeout=600):
    t = time.time()
    try:
        env = {**os.environ, **{k: os.environ.get(k, "1") for k in ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS")}}
        r = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=timeout, env=env)
        return r.returncode, (r.stdout + r.stderr), time.time() - t
    except subprocess.TimeoutExpired:
        return 124, "timed out", time.time() - t


def judge(rc, out, how):
    if how == "n_of_n":
        m = re.findall(r"(\d+)/(\d+) passed", out)
        if m:
            a, b = map(int, m[-1])
            return (rc == 0 and a == b), f"{a}/{b} passed"
        return False, "no result line"
    return (rc == 0 and how in out), ("passed" if rc == 0 and how in out else "failed")


def have(mod):
    return importlib.util.find_spec(mod) is not None


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--deployed", metavar="URL", help="also run the smoke test against a running gateway")
    ap.add_argument("--admin-token", default=None)
    ap.add_argument("--confluent", action="store_true", help="also test your real Confluent Cloud cluster over REST (reads local.env)")
    a = ap.parse_args(argv)

    sys.path.insert(0, str(ROOT))
    from sentinel import BUILD, __version__
    print(f"sentinel {__version__} ({BUILD})")
    print(f"Python {sys.version.split()[0]}  |  node: {'yes' if shutil.which('node') else 'NO'}  |  duckdb: {'yes' if have('duckdb') else 'NO'}  |  "
          f"streamlit: {'yes' if have('streamlit') else 'NO'}  |  confluent-kafka: {'yes' if have('confluent_kafka') else 'NO'}\n")
    rows, failed = [], 0
    jobs = list(SUITES) + (NODE_SUITES if shutil.which("node") else [])
    for area, proves, cmd, how in jobs:
        print(f"running {area} ...", end=" ", flush=True)
        rc, out, secs = run(cmd)
        ok, detail = judge(rc, out, how)
        failed += not ok
        rows.append((area, "PASS" if ok else "FAIL", detail, f"{secs:.0f}s", proves))
        print("PASS" if ok else "FAIL", f"({detail}, {secs:.0f}s)")
        if not ok:
            print("    last output:\n      " + "\n      ".join(out.strip().splitlines()[-8:]))
    if not shutil.which("node"):
        rows.append(("Architecture explainer page", "SKIPPED", "node not installed", "", NODE_SUITES[0][1]))
    if a.deployed:
        cmd = [PY, "tools/smoke_deployed.py", "--base", a.deployed] + (["--admin-token", a.admin_token] if a.admin_token else [])
        print("running Deployed gateway smoke test ...", end=" ", flush=True)
        rc, out, secs = run(cmd, 300)
        m = re.search(r"(\d+) passed, (\d+) failed, (\d+) skipped", out)
        ok = rc == 0 and m is not None
        failed += not ok
        rows.append(("Deployed gateway", "PASS" if ok else "FAIL", m.group(0) if m else "no result", f"{secs:.0f}s", a.deployed))
        print("PASS" if ok else "FAIL", m.group(0) if m else "")
        if not ok:
            print("\n".join(out.strip().splitlines()[-12:]))
    if a.confluent:
        print("running Confluent Cloud (REST) ...", end=" ", flush=True)
        rc, out, secs = run([PY, "tools/check_confluent.py", "--rest"], 120)
        m = re.search(r"(\d+) of (\d+) checks passed", out)
        ok = rc == 0
        failed += not ok
        rows.append(("Your Confluent Cloud cluster", "PASS" if ok else "FAIL", m.group(0) if m else "see output", f"{secs:.0f}s", "login, topics, produce with partition and offset"))
        print("PASS" if ok else "FAIL", m.group(0) if m else "")
        if not ok:
            print(out.strip()[-1500:])
    w = max(len(r[0]) for r in rows)
    print("\n" + "=" * (w + 52))
    for area, st, detail, secs, proves in rows:
        print(f"{st:8s} {area:{w}s}  {detail:16s} {secs:>4s}")
    n_pass = sum(r[1] == "PASS" for r in rows)
    print("=" * (w + 52))
    print(f"{n_pass} passed, {failed} failed, {sum(r[1] == 'SKIPPED' for r in rows)} skipped")
    print("\nNOT covered by any automated check: the pages in a real browser, real Streamlit rendering, Docker, Render, a real phone, live Claude calls,"
          "\nand DuckDB itself unless 'duckdb: yes' above. Use docs/FEATURES.md for the manual steps.")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
