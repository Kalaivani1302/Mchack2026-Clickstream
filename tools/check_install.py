#!/usr/bin/env python3
"""Is this folder a complete, current copy of the project? Looks for the files and command-line options each feature needs.

    python tools/check_install.py

Use it after unzipping an update, or when a command says 'unrecognized arguments' or 'No such file'.
"""
from __future__ import annotations

import importlib.util
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

FILES = {
    "the phone app": ["mobile/index.html"],
    "the gateway": ["gateway/server.py", "gateway/sim_client.py"],
    "the control tower": ["app.py", ".streamlit/config.toml"],
    "Kafka over REST and the connectivity checks": ["sentinel/kafka_rest.py", "tools/check_confluent.py"],
    "private settings (local.env loader)": ["sentinel/envfile.py"],
    "the DuckDB database": ["sql/schema.sql", "sql/views_duckdb.sql", "tools/create_duckdb.py"],
    "the Kafka to DuckDB loader": ["sentinel/sink.py", "sentinel/dbsource.py", "tools/run_sink.py"],
    "the Generate data panel": ["sentinel/traffic.py"],
    "the warehouse layer and live modules": ["sentinel/warehouse.py", "sentinel/service.py", "sentinel/livegov.py", "sentinel/livediscover.py", "sentinel/livetrust.py"],
    "the agents, monitor and approval queue": ["sentinel/agents.py", "sentinel/monitor.py", "sentinel/actions.py", "sentinel/audit.py"],
    "the new control tower pages": ["sentinel_ui/common.py", "sentinel_ui/p_command.py", "sentinel_ui/p_copilot.py", "app_synthetic.py"],
    "source connectors and demo data": ["sentinel/adapters.py", "sentinel/seed.py", "tools/seed_demo.py", "tools/run_monitor.py"],
    "the check runner": ["tools/run_all_checks.py", "tools/smoke_deployed.py"],
}
FLAGS = {
    "gateway/server.py": ["--no-kafka", "--sink", "--admin-token", "--events-topic", "--version"],
    "tools/seed_demo.py": ["--customers", "--no-faults", "--keep"],
    "tools/run_monitor.py": ["--interval", "--webhook", "--once"],
    "tools/run_sink.py": ["--db", "--once", "--group", "--gateway-url"],
    "tools/check_confluent.py": ["--rest", "--create-topics"],
    "tools/create_duckdb.py": ["--load-samples", "--load-live", "--recreate"],
    "tools/run_all_checks.py": ["--deployed", "--confluent"],
}


def help_text(rel: str) -> str:
    env = {**os.environ, "SENTINEL_ENV_FILE": "/nonexistent"}
    try:
        r = subprocess.run([sys.executable, str(ROOT / rel), "--help"], capture_output=True, text=True, timeout=30, env=env, cwd=ROOT)
        return r.stdout + r.stderr
    except Exception as e:
        return f"(could not run: {e})"


def main() -> int:
    sys.path.insert(0, str(ROOT))
    try:
        from sentinel import BUILD, __version__
        print(f"This folder: sentinel {__version__} ({BUILD})")
    except Exception:
        print("This folder: version unknown (the sentinel package is missing or very old)")
    print(f"Location:    {ROOT}\nPython:      {sys.version.split()[0]}\n")
    problems = []
    for feature, files in FILES.items():
        miss = [f for f in files if not (ROOT / f).exists()]
        print(f"  {'OK     ' if not miss else 'MISSING'}  {feature}" + (f"   (no {', '.join(miss)})" if miss else ""))
        problems += miss
    print()
    for rel, flags in FLAGS.items():
        if not (ROOT / rel).exists():
            continue
        out = help_text(rel)
        miss = [f for f in flags if f not in out]
        print(f"  {'OK     ' if not miss else 'OLD    '}  {rel}" + (f"   (does not know {', '.join(miss)})" if miss else ""))
        problems += [f"{rel} {m}" for m in miss]
    have = lambda m: importlib.util.find_spec(m) is not None
    print("\nPackages: " + ", ".join(f"{m} {'yes' if have(m) else 'NO'}" for m in ("pandas", "numpy", "sklearn", "streamlit", "duckdb", "confluent_kafka")))
    print("          (pandas, numpy, sklearn, streamlit are needed for the control tower; duckdb and confluent_kafka for the Kafka to DuckDB loader)")
    env_file = ROOT / "local.env"
    names = []
    if env_file.exists():
        from sentinel.envfile import parse
        names = sorted(k for k, v in parse(env_file.read_text()).items() if v)
    print(f"Settings: local.env {'found' if env_file.exists() else 'NOT found'}" + (f"; Kafka settings present: {all(k in names for k in ('KAFKA_REST_ENDPOINT', 'KAFKA_CLUSTER_ID', 'KAFKA_API_KEY', 'KAFKA_API_SECRET'))}" if names else ""))
    if problems:
        print(f"\nThis folder is OUT OF DATE or incomplete ({len(problems)} problem(s) above). Update it from the newest sentinel.zip:")
        print(f'  powershell -Command "Expand-Archive -Path \'%USERPROFILE%\\Downloads\\sentinel.zip\' -DestinationPath \'%TEMP%\\sentinel_new\' -Force; '
              f"Copy-Item '%TEMP%\\sentinel_new\\sentinel\\*' . -Recurse -Force\"")
        print("  (run it from this folder; your local.env and data are not in the zip, so they are left alone)")
        return 1
    print("\nEverything this project needs is here and current.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
