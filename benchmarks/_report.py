"""Helpers shared by the ERA5 benchmarks."""

import json
import math
import sys
from pathlib import Path


def peak_rss_mb():
    """Peak resident memory of this process in MB, or None where it is not available."""
    status = Path("/proc/self/status")
    if status.exists():
        # ru_maxrss survives exec on Linux (it would report the parent's peak); VmHWM does not.
        for line in status.read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1]) / 1024
    try:
        import resource
    except ImportError:  # Windows
        return None
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak / (1024 * 1024 if sys.platform == "darwin" else 1024)


def to_json(value) -> str:
    """Strict JSON: numbers that are not finite become null."""

    def clean(v):
        if isinstance(v, dict):
            return {k: clean(x) for k, x in v.items()}
        if isinstance(v, (list, tuple)):
            return [clean(x) for x in v]
        return None if isinstance(v, float) and not math.isfinite(v) else v

    return json.dumps(clean(value), indent=2, allow_nan=False)
