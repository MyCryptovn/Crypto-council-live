"""Paper Trading Gate – chỉ chạy paper."""

from __future__ import annotations
from typing import Optional
from datetime import datetime, timezone
from pathlib import Path
import json

from .schemas import SystemState, Decision, Fill, Side, CloseReason, Position
from .state_engine import StateEngine
from .risk_layer import risk_gate
from .config import PAPER_MODE


class PaperGate:
    def __init__(self, state_engine: StateEngine):
        self.se = state_engine
        self.fills_path = Path("data/fills")
        self.fills_path.mkdir(parents=True, exist_ok=True)

    def execute(self, decision: Decision, price: float) -> Optional[dict]:
        if not decision or not decision.approved:
            return None
        if not PAPER_MODE:
            raise RuntimeError("PAPER_MODE=False – từ chối execute. An toàn trước.")

        pos = Position(
            symbol=decision.symbol,
            side=decision.side,
            entry=price,
            size_pct=decision.size_pct,
            stop=decision.stop_price or price * (0.975 if decision.side == Side.BUY else 1.025),
            thesis=decision.reason,
        )
        self.se.add_position(pos)

        record = {
            "event": "OPEN",
            "symbol": decision.symbol,
            "side": decision.side.value,
            "price": price,
            "size_pct": decision.size_pct,
            "confidence": decision.confidence,
            "ts": datetime.now(timezone.utc).isoformat(),
            "mode": "PAPER",
        }
        self._log(record)
        return record

    def close(self, symbol: str, price: float, reason: str) -> Optional[Fill]:
        pos = self.se.remove_position(symbol)
        if not pos:
            return None

        pnl = (price - pos.entry) / pos.entry if pos.side == Side.BUY else (pos.entry - price) / pos.entry
        new_equity = self.se.state.equity * (1 + pnl * pos.size_pct)
        self.se.update_equity(new_equity)
        self.se.apply_daily_pnl(pnl * pos.size_pct)

        fill = Fill(
            symbol=symbol,
            side=pos.side,
            entry=pos.entry,
            exit=price,
            size_pct=pos.size_pct,
            pnl_pct=pnl,
            reason=CloseReason(reason) if reason in CloseReason._value2member_map_ else CloseReason.MANUAL,
            confidence=0.0,
            regime=self.se.state.regime,
            opened_at=pos.opened_at,
        )
        self._log(fill.to_dict())
        return fill

    def _log(self, record: dict) -> None:
        day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        with open(self.fills_path / f"fills_{day}.jsonl", "a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")
