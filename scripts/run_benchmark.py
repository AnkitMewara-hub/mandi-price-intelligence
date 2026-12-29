from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT))

from mandi_pipeline.query.analytics import MandiAnalytics


def main() -> None:
    analytics = MandiAnalytics()
    result = analytics.run_cost_benchmark(target_days=7)
    print("[BENCHMARK] Partition Pruning & AWS Athena Scan Cost Savings")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
