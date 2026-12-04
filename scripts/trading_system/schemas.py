"""Typed schemas – dùng chung cho toàn bộ hệ thống."""

from __future__ import annotations
from dataclasses import dataclass, field, asdict
from enum import Enum
from typing import Optional
from datetime import datetime, timezone
import json


class Side(str, Enum):
    BUY = "LONG"
    SELL = "SHORT"
    HOLD = "HOLD"
    FLAT = "FLAT"


class Regime(str, Enum):
    CALM = "calm"
    RANGING = "ranging"
    VOLATILE = "volatile"
    CRASH = "crash"
    UNKNOWN = "unknown"


class CloseReason(str, Enum):
    TRAILING_STOP = "TRAILING_STOP"
    HARD_SL = "HARD_SL"
    TAKE_PROFIT = "TAKE_PROFIT"
    REVERSAL_CUT = "REVERSAL_CUT"
    REVERSAL_GIVEBACK = "REVERSAL_GIVEBACK"
    REVERSAL_PROFIT = "REVERSAL_PROFIT"
    TIME = "TIME"
    RISK_KILL = "RISK_KILL"
    MANUAL = "MANUAL"
    REGIME_FLIP = "REGIME_FLIP"


@dataclass
class Signal:
    symbol: str
    side: Side
    confidence: float
    strength: float
    regime: Regime = Regime.UNKNOWN
    thesis: str = ""
    entry_hint: Optional[float] = None
    stop_hint: Optional[float] = None
    size_pct: float = 0.0
    ts: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

    def to_dict(self) -> dict:
        d = asdict(self)
        d["side"] = self.side.value
        d["regime"] = self.regime.value
        return d


@dataclass
class Decision:
    symbol: str
    side: Side
    size_pct: float
    confidence: float
    stop_price: Optional[float] = None
    take_profit: Optional[float] = None
    reason: str = ""
    regime: Regime = Regime.UNKNOWN
    approved: bool = False
    ts: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

    def to_dict(self) -> dict:
        d = asdict(self)
        d["side"] = self.side.value
        d["regime"] = self.regime.value
        return d


@dataclass
class Position:
    symbol: str
    side: Side
    entry: float
    size_pct: float
    stop: float
    highest_pnl: float = 0.0
    opened_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    thesis: str = ""

    def to_dict(self) -> dict:
        d = asdict(self)
        d["side"] = self.side.value
        return d


@dataclass
class Fill:
    symbol: str
    side: Side
    entry: float
    exit: float
    size_pct: float
    pnl_pct: float
    reason: CloseReason
    confidence: float
    regime: Regime
    opened_at: str
    closed_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

    def to_dict(self) -> dict:
        d = asdict(self)
        d["side"] = self.side.value
        d["reason"] = self.reason.value
        d["regime"] = self.regime.value
        return d


@dataclass
class SystemState:
    equity: float = 10_000.0
    peak_equity: float = 10_000.0
    drawdown: float = 0.0
    daily_pnl: float = 0.0
    open_positions: list(Position) = field(default_factory=list)
    regime: Regime = Regime.UNKNOWN
    confidence_avg: float = 0.0
    kill_switch: bool = False
    last_update: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

    def to_dict(self) -> dict:
        d = asdict(self)
        d["regime"] = self.regime.value
        d["open_positions"] = [
            p.to_dict() if hasattr(p, "to_dict") else p for p in self.open_positions
        ]
        return d

    def save(self, path: str) -> None:
        import os
        from pathlib import Path

        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = f"{path}.tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self.to_dict(), f, indent=2, ensure_ascii=False)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
        except Exception:
            if os.path.exists(tmp):
                os.remove(tmp)
            raise

    @classmethod
    def load(cls, path: str) -> "SystemState":
        from pathlib import Path

        p = Path(path)
        if not p.exists():
            return cls()

        with open(p, encoding="utf-8") as f:
            raw = json.load(f)  # file JSON hỏng -> raise, không reset âm thầm

        if not isinstance(raw, dict):
            raise ValueError(f"Invalid SystemState payload in {path}: expected dict")

        positions = [
            Position(**{**pos, "side": Side(pos["side"])})
            for pos in raw.get("open_positions", [])
            if isinstance(pos, dict)
        ]

        return cls(
            equity=float(raw.get("equity", 10_000.0)),
            peak_equity=float(raw.get("peak_equity", 10_000.0)),
            drawdown=float(raw.get("drawdown", 0.0)),
            daily_pnl=float(raw.get("daily_pnl", 0.0)),
            open_positions=positions,
            regime=Regime(raw.get("regime", "unknown")),
            confidence_avg=float(raw.get("confidence_avg", 0.0)),
            kill_switch=bool(raw.get("kill_switch", False)),
            last_update=raw.get("last_update", datetime.now(timezone.utc).isoformat()),
        )
