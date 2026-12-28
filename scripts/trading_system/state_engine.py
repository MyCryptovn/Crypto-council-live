"""State Engine - snapshot gọn cho Reflex (đồng bộ trực tiếp ledger.json)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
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
        self.auto_sync_ledger = path is None
        self.path = path or STATE_FILE
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.state = SystemState.load(str(self.path))
        if self.auto_sync_ledger:
            self.sync_with_ledger()

    def sync_with_ledger(self) -> None:
        """Đồng bộ vị thế mở và daily_pnl thực tế từ sổ lệnh ledger.json (hl-watch)."""
        if not self.auto_sync_ledger:
            return
        changed = False
        now_utc = datetime.now(timezone.utc)
        today_utc = now_utc.date()

        try:
            if self.path.exists() and self.state.daily_pnl != 0.0:
                last_day = datetime.fromtimestamp(
                    self.path.stat().st_mtime, tz=timezone.utc
                ).date()
                if last_day < today_utc:
                    self.state.daily_pnl = 0.0
                    changed = True
        except Exception:
            pass

        lp = next((p for p in LEDGER_CANDIDATES if p.exists()), None)
        if lp is not None:
            try:
                raw = json.loads(lp.read_text(encoding="utf-8"))
                trades = raw.get("trades", []) if isinstance(raw, dict) else raw
                if isinstance(trades, list):
                    open_by_coin = {}
                    today_pnl_ratio = 0.0

                    for t in trades:
                        if not isinstance(t, dict) or t.get("base"):
                            continue
                        act_u = str(t.get("action") or t.get("side") or t.get("direction") or "").upper()
                        if act_u == "HOLD":
                            continue

                        status = str(t.get("status", "")).upper()
                        is_closed = bool(
                            t.get("exit_price")
                            or t.get("exit_time")
                            or t.get("closed_at")
                            or status in ("CLOSED", "CANCELED", "CANCELLED")
                        )

                        if not is_closed:
                            coin = _norm_coin(t.get("symbol") or t.get("coin") or "")
                            if coin:
                                open_by_coin[coin] = t
                        else:
                            # Cộng dồn PnL các lệnh đã chốt trong ngày UTC từ ledger.json
                            raw_ts = t.get("t1") or t.get("exit_time") or t.get("closed_at") or t.get("close_ts")
                            close_dt = None
                            if isinstance(raw_ts, (int, float)) and not isinstance(raw_ts, bool) and raw_ts > 0:
                                ts_sec = float(raw_ts) / 1000.0 if raw_ts > 1e12 else float(raw_ts)
                                close_dt = datetime.fromtimestamp(ts_sec, tz=timezone.utc)
                            elif isinstance(raw_ts, str) and raw_ts.strip():
                                try:
                                    close_dt = datetime.fromisoformat(raw_ts.strip().replace("Z", "+00:00"))
                                    if close_dt.tzinfo is None:
                                        close_dt = close_dt.replace(tzinfo=timezone.utc)
                                except Exception:
                                    close_dt = None

                            if close_dt is not None and close_dt.astimezone(timezone.utc).date() == today_utc:
                                pnl_val = t.get("pnl_pct")
                                if isinstance(pnl_val, (int, float)) and not isinstance(pnl_val, bool):
                                    sz_pct = float(t.get("size_pct") or 0.05)
                                    if sz_pct > 1.0:
                                        sz_pct = sz_pct / 100.0
                                    sz_pct = max(0.01, min(sz_pct, 0.25))
                                    today_pnl_ratio += (float(pnl_val) / 100.0) * sz_pct

                    # 1. Xóa các vị thế đã đóng khỏi state.open_positions
                    before = len(self.state.open_positions)
                    self.state.open_positions = [
                        p for p in self.state.open_positions
                        if _norm_coin(p.symbol) in open_by_coin
                    ]
                    if len(self.state.open_positions) != before:
                        changed = True

                    # 2. Bổ sung vị thế đang mở từ ledger.json nếu state.json chưa có (vd VVV/USD)
                    existing_coins = {_norm_coin(p.symbol) for p in self.state.open_positions}
                    for coin, t in open_by_coin.items():
                        if coin in existing_coins:
                            continue
                        try:
                            from .schemas import Side
                            act_u = str(t.get("action") or t.get("side") or t.get("direction") or "BUY").upper()
                            side_enum = Side.SELL if act_u in ("S", "A", "SELL", "SHORT") else Side.BUY
                            ep = float(t.get("entry_price") or t.get("entry") or t.get("price") or 0.0)
                            sz = float(t.get("size_pct") or 0.05)
                            if sz > 1.0:
                                sz = sz / 100.0
                            sym_full = str(t.get("symbol") or f"{coin}/USD").replace("-", "/").upper()
                            if "/" not in sym_full:
                                sym_full = f"{sym_full}/USD"
                            self.state.open_positions.append(
                                Position(
                                    symbol=sym_full,
                                    side=side_enum,
                                    entry_price=ep,
                                    size_pct=sz,
                                )
                            )
                            changed = True
                        except Exception:
                            pass

                    # 3. Đồng bộ daily_pnl với sổ lệnh thực tế của ngày hôm nay
                    today_pnl_ratio = round(today_pnl_ratio, 6)
                    if abs(self.state.daily_pnl - today_pnl_ratio) > 1e-6:
                        self.state.daily_pnl = today_pnl_ratio
                        changed = True
            except Exception:
                pass

        if changed:
            self.save()

    def save(self) -> None:
        self.state = update_drawdown(self.state)
        self.state.save(str(self.path))

    def snapshot(self) -> SystemState:
        if self.auto_sync_ledger:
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
