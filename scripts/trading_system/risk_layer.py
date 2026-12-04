"""
Hard deterministic Risk Layer.
This code owns every threshold. The model (BRAIN) can never override it.
"""

from __future__ import annotations

from typing import Optional
from pathlib import Path

from .schemas import Decision, Side, SystemState, Regime
from . import config as cfg


KILL_SWITCH_FILE = Path(os.getenv("KILL_SWITCH_FILE", "KILL_SWITCH"))
def is_kill_switch_active() -> bool:
    return cfg.KILL_SWITCH_FILE.exists()


def risk_gate(decision: Decision, state: SystemState) -> Optional[Decision]:
    """
    Final hard gate. Returns None → reject / go flat.
    Returns Decision with approved=True only if all checks pass.
    """

    # 1. Kill switch
    if state.kill_switch or is_kill_switch_active():
        decision.reason = "KILL_SWITCH"
        decision.approved = False
        return None

    # 2. Max drawdown
    if state.drawdown >= cfg.MAX_DRAWDOWN:
        decision.reason = "MAX_DRAWDOWN"
        decision.approved = False
        return None

    # 3. Daily loss limit
    if state.daily_pnl <= -cfg.MAX_DAILY_LOSS_PCT:
        decision.reason = "MAX_DAILY_LOSS"
        decision.approved = False
        return None

    # 4. Confidence floor
    if decision.confidence < cfg.MIN_CONFIDENCE:
        decision.reason = "LOW_CONFIDENCE"
        decision.approved = False
        return None

    # 5. Regime crisis → only allow FLAT or reduce
    if state.regime == Regime.CRASH and decision.side in (Side.BUY, Side.SELL):
        decision.reason = "REGIME_CRASH"
        decision.approved = False
        return None

    # 6. Position size hard clamp
    decision.size_pct = min(decision.size_pct, cfg.MAX_POSITION_SIZE_PCT)
    if decision.size_pct <= 0:
        decision.approved = False
        decision.reason = "ZERO_SIZE"
        return None

    # 7. Max open positions
    if decision.side in (Side.BUY, Side.SELL):
        if len(state.open_positions) >= cfg.MAX_OPEN_POSITIONS:
            # Allow only if it is reducing an existing position
            symbols = {p.symbol for p in state.open_positions}
            if decision.symbol not in symbols:
                decision.reason = "MAX_OPEN_POSITIONS"
                decision.approved = False
                return None

    # All checks passed
    decision.approved = True
    decision.reason = decision.reason or "RISK_OK"
    return decision


def update_drawdown(state: SystemState) -> SystemState:
    """Recalculate peak and drawdown after equity change."""
    if state.equity > state.peak_equity:
        state.peak_equity = state.equity
    if state.peak_equity > 0:
        state.drawdown = (state.peak_equity - state.equity) / state.peak_equity
    return state


def activate_kill_switch() -> None:
    cfg.KILL_SWITCH_FILE.parent.mkdir(parents=True, exist_ok=True)
    cfg.KILL_SWITCH_FILE.write_text("1", encoding="utf-8")


def deactivate_kill_switch() -> None:
    if cfg.KILL_SWITCH_FILE.exists():
        cfg.KILL_SWITCH_FILE.unlink()
