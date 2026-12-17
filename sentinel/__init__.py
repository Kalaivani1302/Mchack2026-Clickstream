"""Sentinel: an AI control tower for event/clickstream data (McHack C1)."""
import os

for _v in ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS"):          # numpy's math library reserves memory per CPU thread; on some Windows
    os.environ.setdefault(_v, "1")                                                # and virtual-desktop machines that fails at start-up. One thread is plenty here.
__version__ = "2.0.0"
BUILD = "2026-12-17 live-platform: governance, discovery, agents, approvals"
