"""
Overnight Self-Improvement Loop.
Reads every fill, measures calibration, proposes changes.
NEVER auto-deploys. Only writes proposals for operator approval.
"""

from __future__ import annotations

import json
from pathlib import Path
from datetime import datetime, timezone
from collections import defaultdict
from typing import List

import config as cfg
from schemas import CloseReason


def load_recent_fills(days: int = 7) -> List[dict]:
    fills = []
    if not cfg.FILLS_DIR.exists():
        return fills
    for f in sorted(cfg.FILLS_DIR.glob("fills_*.jsonl"))[-days:]:
        with open(f, encoding="utf-8") as fh:
            for line in fh:
                try:
                    fills.append(json.loads(line))
                except Exception:
                    continue
    return fills


def analyze(fills: List[dict]) -> dict:
    closed = [f for f in fills if "pnl_pct" in f]
    if not closed:
        return {"message": "No closed trades to analyze"}

    total = len(closed)
    wins = [f for f in closed if f.get("pnl_pct", 0) > 0]
    losses = [f for f in closed if f.get("pnl_pct", 0) <= 0]

    by_reason = defaultdict(list)
    for f in closed:
        by_reason[f.get("reason", "UNKNOWN")].append(f.get("pnl_pct", 0))

    report = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "total_closed": total,
        "win_rate": len(wins) / total if total else 0,
        "avg_win": sum(f["pnl_pct"] for f in wins) / len(wins) if wins else 0,
        "avg_loss": sum(f["pnl_pct"] for f in losses) / len(losses) if losses else 0,
        "total_pnl_pct": sum(f.get("pnl_pct", 0) for f in closed),
        "by_reason": {
            k: {
                "count": len(v),
                "avg_pnl": sum(v) / len(v),
                "win_rate": sum(1 for x in v if x > 0) / len(v),
            }
            for k, v in by_reason.items()
        },
    }

    # Simple proposals
    proposals = []
    giveback = report["by_reason"].get("REVERSAL_GIVEBACK") or report["by_reason"].get("REVERSAL_GIVEBACK".lower())
    if giveback and giveback["avg_pnl"] < 0 and giveback["count"] >= 3:
        proposals.append({
            "type": "TRAILING",
            "message": "High REVERSAL_GIVEBACK losses detected. Consider tighter trail_giveback (0.30–0.35) or earlier activation.",
            "priority": "high",
        })

    if report["win_rate"] < 0.38 and total >= 10:
        proposals.append({
            "type": "FILTER",
            "message": "Win rate below 38%. Tighten MIN_CONFIDENCE or add regime filter.",
            "priority": "medium",
        })

    report["proposals"] = proposals
    return report


def run_overnight_review() -> Path:
    cfg.PROPOSALS_DIR.mkdir(parents=True, exist_ok=True)
    fills = load_recent_fills(7)
    report = analyze(fills)

    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M")
    out = cfg.PROPOSALS_DIR / f"review_{ts}.json"
    with open(out, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, ensure_ascii=False)

    print(f"[Overnight] Review written → {out}")
    if report.get("proposals"):
        print("[Overnight] Proposals:")
        for p in report["proposals"]:
            print(f"  - [{p['priority']}] {p['message']}")
    else:
        print("[Overnight] No major proposals.")
    return out


if __name__ == "__main__":
    run_overnight_review()
