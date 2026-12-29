from __future__ import annotations

import sys
from pathlib import Path

import uvicorn

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT))

from config.settings import get_settings


def main() -> None:
    cfg = get_settings()
    print(f"[API] Starting Mandi Price Intelligence dashboard at http://{cfg.api_host}:{cfg.api_port}")
    uvicorn.run("mandi_pipeline.api.main:app", host=cfg.api_host, port=cfg.api_port, reload=False)


if __name__ == "__main__":
    main()
