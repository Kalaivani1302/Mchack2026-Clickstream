"""Start-up safety: the numpy thread limit is set BEFORE numpy loads, and the control tower only listens on this machine."""
from __future__ import annotations

import ast
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
HEAVY = {"numpy", "pandas", "scipy", "sklearn", "streamlit"}


def first_positions(path: Path):
    tree = ast.parse(path.read_text())
    heavy = env = None
    for i, node in enumerate(tree.body):
        src = ast.get_source_segment(path.read_text(), node) or ""
        if env is None and "OPENBLAS_NUM_THREADS" in src:
            env = i
        mods = [a.name.split(".")[0] for a in node.names] if isinstance(node, ast.Import) else [node.module.split(".")[0]] if isinstance(node, ast.ImportFrom) and node.module else []
        if heavy is None and HEAVY & set(mods):
            heavy = i
    return env, heavy


def test_entry_points_limit_threads_before_numpy_can_load():
    for f in ("app.py", "run_demo.py", "tools/make_samples.py"):
        env, heavy = first_positions(ROOT / f)
        assert env is not None and (heavy is None or env < heavy), f"{f}: thread limit must come before the first numpy/pandas/streamlit import"
    assert "OPENBLAS_NUM_THREADS" in (ROOT / "sentinel" / "__init__.py").read_text()


def test_importing_sentinel_sets_defaults_but_never_overrides_a_choice():
    code = "import os, sentinel; print(os.environ['OPENBLAS_NUM_THREADS'], os.environ['OMP_NUM_THREADS'], os.environ['MKL_NUM_THREADS'])"
    clean = {k: v for k, v in os.environ.items() if k not in ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS")}
    r = subprocess.run([sys.executable, "-c", code], cwd=ROOT, env=clean, capture_output=True, text=True)
    assert r.stdout.split() == ["1", "1", "1"], r.stdout + r.stderr
    r = subprocess.run([sys.executable, "-c", code], cwd=ROOT, env={**clean, "OPENBLAS_NUM_THREADS": "4"}, capture_output=True, text=True)
    assert r.stdout.split() == ["4", "1", "1"]                                    # the user's own choice wins


def test_control_tower_listens_on_this_machine_only_and_sends_no_telemetry():
    t = (ROOT / ".streamlit" / "config.toml").read_text()
    code = "\n".join(l for l in t.splitlines() if not l.strip().startswith("#"))
    assert re.search(r'address\s*=\s*"127\.0\.0\.1"', code) and re.search(r"gatherUsageStats\s*=\s*false", code)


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
