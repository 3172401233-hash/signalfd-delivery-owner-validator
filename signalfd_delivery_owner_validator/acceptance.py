"""Acceptance report entry point."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .scenarios import run_all_scenarios


def run_acceptance(*, quick: bool = False, output: str | Path | None = None) -> dict[str, Any]:
    report = run_all_scenarios(quick=quick)
    report["tool"] = "signalfd-delivery-owner-validator"
    if output is not None:
        path = Path(output)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=False))
    return report
