"""State Engine – snapshot gọn cho Reflex."""

from __future__ import annotations
from pathlib import Path
from .schemas import SystemState, Position, Regime, CloseReason
from .risk_layer import update_drawdown
from .config import STATE_FILE

class StateEngine:
    def __init__(self, path: Path | None = None):
        self.path = path or STATE_FILE
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.state = SystemState.load(str(self.path))

    def save(self) -> None:
        self.state = update_drawdown(self.state)
        self.state.save(str(self.path))

    def snapshot(self) -> SystemState:
        return self.state

    def update_equity(self, new_equity: float) -> None:
        self.state.equity = new_equity
        self.state = update_drawdown(self.state)
        self.save()

    def add_position(self, pos: Position) -> None:
        self.state.open_positions = [p for p in self.state.open_positions if p.symbol != pos.symbol]
        self.state.open_positions.append(pos)
        self.save()

    def remove_position(self, symbol: str) -> Position | None:
        found = None
        remaining = []
        for p in self.state.open_positions:
            if p.symbol == symbol:
                found = p
            else:
                remaining.append(p)
        self.state.open_positions = remaining
        self.save()
        return found

    def set_regime(self, regime) -> None:
        self.state.regime = regime
        self.save()

    def set_kill(self, active: bool) -> None:
        self.state.kill_switch = active
        self.save()

    def apply_daily_pnl(self, pnl_pct: float) -> None:
        self.state.daily_pnl += pnl_pct
        self.save()
