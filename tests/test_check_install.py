"""The install check: a complete copy passes; a stale or partial copy is named, with the fix."""
from __future__ import annotations

import os as _os

_os.environ["SENTINEL_ENV_FILE"] = "/nonexistent/none.env"

import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def run(folder):
    r = subprocess.run([sys.executable, str(Path(folder) / "tools" / "check_install.py")], capture_output=True, text=True, timeout=120, cwd=folder)
    return r.returncode, r.stdout


def copy():
    d = Path(tempfile.mkdtemp()) / "proj"
    shutil.copytree(ROOT, d, ignore=shutil.ignore_patterns("__pycache__", "*.duckdb", "store.pkl", "live", ".git", "samples"))
    return d


def test_a_complete_copy_passes_and_shows_its_version():
    import sys
    sys.path.insert(0, str(ROOT))
    code, out = run(ROOT)
    assert code == 0 and f"sentinel {__import__('sentinel').__version__}" in out and "Everything this project needs is here" in out and "OLD" not in out and "MISSING" not in out, out


def test_a_copy_from_before_the_no_kafka_option_is_recognised_as_old():
    d = copy()
    g = d / "gateway" / "server.py"
    g.write_text(g.read_text().replace("--no-kafka", "--zz-removed").replace('"--sink"', '"--zz-sink"'))               # what the stale copy looks like
    code, out = run(d)
    assert code == 1 and "OLD" in out and "does not know --no-kafka" in out and "OUT OF DATE" in out and "Expand-Archive" in out, out


def test_missing_files_are_named_by_the_feature_that_needs_them():
    d = copy()
    (d / "sentinel" / "sink.py").unlink(); (d / "tools" / "run_sink.py").unlink()
    code, out = run(d)
    assert code == 1 and "MISSING  the Kafka to DuckDB loader" in out and "sentinel/sink.py" in out and "tools/run_sink.py" in out, out


def test_the_secret_is_never_printed_only_whether_settings_exist():
    d = copy()
    (d / "local.env").write_text("KAFKA_REST_ENDPOINT=https://x\nKAFKA_CLUSTER_ID=lkc-1\nKAFKA_API_KEY=KEY123\nKAFKA_API_SECRET=cfltSUPERSECRETVALUE\n")
    code, out = run(d)
    assert "found; Kafka settings present: True" in out and "cfltSUPERSECRETVALUE" not in out and "KEY123" not in out


if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)]
    failed = 0
    for n, f in tests:
        try:
            f(); print(f"PASS  {n}")
        except Exception as e:
            import traceback; failed += 1; print(f"FAIL  {n}: {type(e).__name__}: {e}"); traceback.print_exc()
    print(f"\n{len(tests) - failed}/{len(tests)} passed")
    sys.exit(1 if failed else 0)
