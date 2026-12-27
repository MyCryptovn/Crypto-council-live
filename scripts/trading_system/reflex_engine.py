"""
REFLEX Engine – fast live decision layer.
Target: < 80–100ms. No LLM calls. Pure deterministic logic.
"""

from __future__ import annotations

from typing import Optional
import time

from .schemas import Signal, Decision, Side, Regime, SystemState, CloseReason

from .risk_layer import risk_gate
from .regime_detector import detect_regime
from . import config as cfg


def _size_from_confidence(confidence: float, regime: Regime) -> float:
    """Simple position sizing. Code-owned."""
    base = cfg.MAX_POSITION_SIZE_PCT * confidence

    if regime == Regime.CRASH:
        return 0.0
    if regime == Regime.VOLATILE:
        base *= 0.6
    if regime == Regime.CALM:
        base *= 0.8

    return min(base, cfg.MAX_POSITION_SIZE_PCT)


def _hard_stop(entry: float, side: Side, atr: float | None = None) -> float:
    """Initial hard stop. 1.5–2× ATR (clamped 1.5%–3.0%) or fixed 2.5%."""
    if atr and atr > 0:
        dist = max(entry * 0.015, min(atr * 1.8, entry * 0.03))
    else:
        dist = entry * 0.025

    if side == Side.BUY:
        return entry - dist
    return entry + dist


def reflex_decide(
    signal: Signal,
    state: SystemState,
    current_price: float,
    atr: float | None = None,
) -> Optional[Decision]:
    """
    Main Reflex entry point.
    Returns approved Decision or None.
    """
    t0 = time.perf_counter()

    # 1. Quick regime sanity (can be overridden by external detector)
    regime = signal.regime if signal.regime != Regime.UNKNOWN else state.regime

    # 2. Basic filters
    if signal.side == Side.HOLD or signal.side == Side.FLAT:
        return None

    if signal.confidence < cfg.MIN_CONFIDENCE:
        return None

    # 3. Build candidate decision
    size = _size_from_confidence(signal.confidence, regime)
    stop = signal.stop_hint or _hard_stop(current_price, signal.side, atr)

    decision = Decision(
        symbol=signal.symbol,
        side=signal.side,
        size_pct=size,
        confidence=signal.confidence,
        stop_price=stop,
        reason="REFLEX",
        regime=regime,
    )

    # 4. Hard risk gate (non-negotiable)
    approved = risk_gate(decision, state)

    elapsed_ms = (time.perf_counter() - t0) * 1000
    if elapsed_ms > cfg.REFLEX_TARGET_MS * 1.5:
        # Optional: log slow reflex
        pass

    return approved


def manage_open_position(
    pos,
    current_price: float,
    state: SystemState,
) -> Optional[str]:
    """
    Returns close_reason if position should be closed, else None.
    Implements dynamic trailing stop.
    """

    side = pos.side
    entry = pos.entry

    if side == Side.BUY:
        pnl = (current_price - entry) / entry
    else:
        pnl = (entry - current_price) / entry

    # Update peak
    highest = max(getattr(pos, "highest_pnl", 0.0), pnl)
    pos.highest_pnl = highest

    # Hard SL
    if side == Side.BUY and current_price <= pos.stop:
        return CloseReason.HARD_SL.value
    if side == Side.SELL and current_price >= pos.stop:
        return CloseReason.HARD_SL.value

    # Trailing (only after activation threshold)
    if highest >= 0.012:
        giveback = min(cfg.TRAIL_GIVEBACK, 0.35)
        protected = max(highest * (1 - cfg.TRAIL_GIVEBACK), 0.007)
        if side == Side.BUY:
            trail_stop = entry * (1 + protected)
            if current_price <= trail_stop:
                return CloseReason.TRAILING_STOP.value
        else:
            trail_stop = entry * (1 - protected)
            if current_price >= trail_stop:
                return CloseReason.TRAILING_STOP.value

    return None
