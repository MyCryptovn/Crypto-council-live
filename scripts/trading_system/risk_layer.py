"""
Hard deterministic Risk Layer.
This code owns every threshold. The model (BRAIN) can never override it.
"""

from __future__ import annotations
import os
from typing import Optional
from pathlib import Path

from .schemas import Decision, Side, SystemState, Regime
from . import config as cfg


def is_kill_switch_active() -> bool:
    monkeypatch.setattr("scripts.trading_system.config.KILL_SWITCH_FILE", kill_file)
    return cfg.KILL_SWITCH_FILE.exists()
    

def risk_gate(decision: Decision, state: SystemState) -> Optional[Decision]:
    """
    Final hard gate. Returns None → reject
    Returns Decision with approved=True only if all checks pass.
    """

    if decision.side == Side.HOLD:
        decision.reason = "HOLD_SIGNAL"
        decision.approved = False
        return None
    
    # 1. Kill switch
    if state.kill_switch or is_kill_switch_active():
        decision.reason = "KILL_SWITCH"
        decision.approved = False
        return None

    # Lệnh FLAT (thoát vị thế đang mở) không cần check drawdown/size/max_positions
    if decision.side == Side.FLAT:
        decision.approved = True
        decision.reason = "RISK_OK_FLAT"
        return decision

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

    # 7. Max open positions (chỉ cho phép nếu đang giảm/đảo chiều vị thế có sẵn)
    if decision.side in (Side.BUY, Side.SELL):
        existing_by_symbol = {p.symbol: p for p in state.open_positions}
        existing = existing_by_symbol.get(decision.symbol)
        is_reducing = existing is not None and existing.side != decision.side

        if not is_reducing and len(state.open_positions) >= cfg.MAX_OPEN_POSITIONS:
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
