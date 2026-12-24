"""State Engine - snapshot gọn cho Reflex (đồng bộ trực tiếp ledger.json)."""

from __future__ import annotations

import json
from pathlib import Path

from .config import STATE_FILE
from .risk_layer import update_drawdown
from .schemas import CloseReason, Position, Regime, SystemState

ROOT_DIR = Path(__file__).resolve().parents[2]
LEDGER_CANDIDATES = (
    ROOT_DIR / "paper-ledger-hl" / "ledger.json",
    Path("paper-ledger-hl/ledger.json"),
)


def _norm_coin(sym: str) -> str:
    s = str(sym or "").upper().strip()
    for suf in ("/USDT", "-USDT", "/USD", "-USD", "-PERP"):
        if s.endswith(suf):
            s = s[: -len(suf)]
    return s


class StateEngine:
    def __init__(self, path: Path | None = None):
        self.path = path or STATE_FILE
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.state = SystemState.load(str(self.path))
        self.sync_with_ledger()

    def sync_with_ledger(self) -> None:
        """Đồng bộ danh sách vị thế đang mở với sổ lệnh của hl-watch."""
        lp = next((p for p in LEDGER_CANDIDATES if p.exists()), None)
        if lp is None:
            return
        try:
            raw = json.loads(lp.read_text(encoding="utf-8"))
            trades = raw.get("trades", []) if isinstance(raw, dict) else raw
            if not isinstance(trades, list):
                return

            open_coins = set()
            for t in trades:
                if not isinstance(t, dict):
                    continue
                status = str(t.get("status", "")).upper()
                is_closed = bool(
                    t.get("exit_price")
                    or t.get("exit_time")
                    or status in ("CLOSED", "CANCELED", "CANCELLED")
                )
                if not is_closed:
                    open_coins.add(_norm_coin(t.get("symbol", "")))

            before = len(self.state.open_positions)
            self.state.open_positions = [
                p for p in self.state.open_positions
                if _norm_coin(p.symbol) in open_coins
            ]
            if len(self.state.open_positions) != before:
                self.save()
        except Exception:
            pass

    def save(self) -> None:
        self.state = update_drawdown(self.state)
        self.state.save(str(self.path))

    def snapshot(self) -> SystemState:
        self.sync_with_ledger()
        return self.state

    def update_equity(self, new_equity: float) -> None:
        self.state.equity = new_equity
        self.state = update_drawdown(self.state)
        self.save()

    def add_position(self, pos: Position) -> None:
        self.state.open_positions = [
            p for p in self.state.open_positions if p.symbol != pos.symbol
        ]
        self.state.open_positions.append(pos)
        self.save()

    def remove_position(self, symbol: str) -> Position | None:
        found, remaining = None, []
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
