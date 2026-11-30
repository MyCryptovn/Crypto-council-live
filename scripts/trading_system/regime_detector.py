"""Deterministic regime detector – không dùng LLM."""

from __future__ import annotations
from typing import Sequence
import numpy as np
from .schemas import Regime

ATR_VOLATILE_MULT = 1.8
ATR_CRASH_MULT = 3.0
RANGE_LOOKBACK = 48


def detect_regime(
    closes: Sequence[float],
    atr: float | None = None,
    atr_baseline: float | None = None,
) -> Regime:
    if len(closes) < 20:
        return Regime.UNKNOWN

    closes = np.asarray(closes, dtype=float)
    returns = np.diff(closes) / closes[:-1]
    vol = float(np.std(returns[-24:])) if len(returns) >= 24 else float(np.std(returns))
    recent_ret = float((closes[-1] - closes[-12]) / closes[-12]) if len(closes) >= 12 else 0.0

    if recent_ret < -0.08 or (atr and atr_baseline and atr > atr_baseline * ATR_CRASH_MULT):
        return Regime.CRASH

    if vol > 0.025 or (atr and atr_baseline and atr > atr_baseline * ATR_VOLATILE_MULT):
        return Regime.VOLATILE

    high = float(np.max(closes[-RANGE_LOOKBACK:]))
    low = float(np.min(closes[-RANGE_LOOKBACK:]))
    range_pct = (high - low) / low if low > 0 else 0.0

    if range_pct < 0.035 and vol < 0.012:
        return Regime.CALM

    return Regime.RANGING
