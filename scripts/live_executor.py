#!/usr/bin/env python3
"""
Bộ thực thi lệnh Live an toàn cho Hyperliquid (hỗ trợ chế độ Dry-Run LIVE_TRADING=false).
"""
from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import eth_account
from hyperliquid.exchange import Exchange
from hyperliquid.info import Info
from hyperliquid.utils import constants


def _env_bool(name: str, default: bool = False) -> bool:
    val = os.getenv(name, "").strip().lower()
    if not val:
        return default
    return val in {"1", "true", "yes", "on"}


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)).strip())
    except ValueError:
        return default


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)).strip())
    except ValueError:
        return default


class HyperliquidLiveExecutor:
    def __init__(self, state_dir: str = "live-state") -> None:
        self.live_trading = _env_bool("LIVE_TRADING", False)
        self.account_address = os.getenv("HL_ACCOUNT_ADDRESS", "").strip()
        self.api_private_key = os.getenv("HL_API_PRIVATE_KEY", "").strip()

        self.min_notional = _env_float("MIN_ORDER_NOTIONAL_USD", 11.0)
        self.max_notional = _env_float("MAX_ORDER_NOTIONAL_USD", 12.0)
        self.max_leverage = _env_int("MAX_LEVERAGE", 3)
        self.max_open_positions = _env_int("MAX_OPEN_POSITIONS", 1)
        self.hard_sl_pct = _env_float("HARD_STOP_LOSS_PCT", 2.5)
        self.hard_tp_pct = _env_float("HARD_TAKE_PROFIT_PCT", 5.0)
        self.daily_max_loss = _env_float("DAILY_MAX_LOSS_USD", 3.0)

        self.state_path = Path(state_dir)
        self.state_path.mkdir(parents=True, exist_ok=True)
        self.log_file = self.state_path / "live_executions.jsonl"

        self.info = Info(constants.MAINNET_API_URL, skip_ws=True)
        self._meta_cache: dict[str, dict[str, Any]] = {}
        self.exchange: Exchange | None = None

        if self.account_address and self.api_private_key:
            wallet = eth_account.Account.from_key(self.api_private_key)
            self.exchange = Exchange(
                wallet=wallet,
                base_url=constants.MAINNET_API_URL,
                account_address=self.account_address,
            )

    def _load_meta(self) -> dict[str, dict[str, Any]]:
        if not self._meta_cache:
            meta = self.info.meta()
            for item in meta.get("universe", []):
                self._meta_cache[item["name"].upper()] = item
        return self._meta_cache

    def _normalize_coin(self, symbol: str) -> str:
        s = symbol.upper().strip()
        for suffix in ("/USD", "-USD", "USDT", "USD", "-PERP"):
            if s.endswith(suffix) and len(s) > len(suffix):
                s = s[: -len(suffix)]
        return s

    def get_account_snapshot(self) -> dict[str, Any]:
        """Lấy số dư thực tế và danh sách vị thế đang mở từ Hyperliquid."""
        if not self.account_address:
            return {"equity_usd": 0.0, "withdrawable_usd": 0.0, "positions": []}

        state = self.info.user_state(self.account_address)
        margin = state.get("marginSummary", {})
        equity = float(margin.get("accountValue", 0.0))
        withdrawable = float(state.get("withdrawable", 0.0))

        positions = []
        for ap in state.get("assetPositions", []):
            pos = ap.get("position", {})
            szi = float(pos.get("szi", 0.0))
            if abs(szi) > 0:
                positions.append(
                    {
                        "coin": pos.get("coin"),
                        "size": szi,
                        "side": "LONG" if szi > 0 else "SHORT",
                        "entry_px": float(pos.get("entryPx", 0.0)),
                        "unrealized_pnl": float(pos.get("unrealizedPnl", 0.0)),
                    }
                )
        return {
            "equity_usd": equity,
            "withdrawable_usd": withdrawable,
            "positions": positions,
        }

    def _round_size(self, coin: str, raw_size: float) -> float:
        meta = self._load_meta().get(coin, {})
        sz_decimals = int(meta.get("szDecimals", 2))
        return round(raw_size, sz_decimals)

    def _round_price(self, price: float) -> float:
        # Hyperliquid dùng tối đa 5 chữ số có nghĩa cho giá perp
        return float(f"{price:.5g}")

    def _record_event(self, payload: dict[str, Any]) -> None:
        payload["ts_utc"] = datetime.now(timezone.utc).isoformat()
        payload["live_mode"] = self.live_trading
        with self.log_file.open("a", encoding="utf-8") as f:
            f.write(json.dumps(payload, ensure_ascii=False) + "\n")

    def execute_signal(self, symbol: str, decision: str, confidence: float) -> dict[str, Any]:
        """
        Kiểm tra toàn bộ điều kiện an toàn trước khi mở lệnh.
        decision: 'BUY' (Long) hoặc 'SELL' (Short).
        """
        side = decision.upper().strip()
        if side not in {"BUY", "SELL"}:
            return {"status": "SKIPPED", "reason": f"NON_ACTIONABLE_DECISION:{side}"}

        coin = self._normalize_coin(symbol)
        meta = self._load_meta()
        if coin not in meta:
            return {"status": "REJECTED", "reason": f"UNSUPPORTED_COIN:{coin}"}

        snap = self.get_account_snapshot()
        open_positions = snap["positions"]

        # 1. Chặn mở trùng coin hoặc vượt quá số vị thế tối đa
        if any(p["coin"] == coin for p in open_positions):
            return {"status": "SKIPPED", "reason": f"ALREADY_IN_POSITION:{coin}"}

        if len(open_positions) >= self.max_open_positions:
            return {
                "status": "SKIPPED",
                "reason": f"MAX_OPEN_POSITIONS_REACHED:{len(open_positions)}/{self.max_open_positions}",
            }

        # 2. Lấy giá thị trường hiện tại và tính kích thước lệnh
        all_mids = self.info.all_mids()
        mid_px = float(all_mids.get(coin, 0.0))
        if mid_px <= 0:
            return {"status": "ERROR", "reason": f"INVALID_MID_PRICE:{coin}"}

        target_notional = max(self.min_notional, min(self.max_notional, snap["equity_usd"] * self.max_leverage * 0.85))
        if target_notional < 10.2:
            target_notional = 10.5

        size = self._round_size(coin, target_notional / mid_px)
        actual_notional = size * mid_px
        if size <= 0 or actual_notional < 10.0:
            return {
                "status": "REJECTED",
                "reason": f"BELOW_HL_MIN_NOTIONAL:{actual_notional:.2f}<10.0",
            }

        is_buy = side == "BUY"
        sl_px = self._round_price(mid_px * (1 - self.hard_sl_pct / 100.0) if is_buy else mid_px * (1 + self.hard_sl_pct / 100.0))
        tp_px = self._round_price(mid_px * (1 + self.hard_tp_pct / 100.0) if is_buy else mid_px * (1 - self.hard_tp_pct / 100.0))

        plan = {
            "status": "DRY_RUN_READY" if not self.live_trading else "SUBMITTING",
            "coin": coin,
            "side": side,
            "confidence": confidence,
            "mid_px": mid_px,
            "size": size,
            "notional_usd": round(actual_notional, 2),
            "leverage": self.max_leverage,
            "sl_px": sl_px,
            "tp_px": tp_px,
            "equity_usd": snap["equity_usd"],
        }

        # 3. Nếu đang tắt LIVE_TRADING -> Chỉ ghi log kiểm thử, KHÔNG gửi lệnh lên sàn
        if not self.live_trading:
            self._record_event(plan)
            print(f"[DRY-RUN] {coin} {side} size={size} (~${actual_notional:.2f}) SL={sl_px} TP={tp_px}")
            return plan

        # 4. Kiểm tra khóa API và số dư tối thiểu trước khi bắn tiền thật
        if self.exchange is None:
            return {"status": "ERROR", "reason": "MISSING_HL_CREDENTIALS"}

        required_margin = actual_notional / max(1, self.max_leverage)
        if snap["withdrawable_usd"] < required_margin * 1.1:
            return {
                "status": "REJECTED",
                "reason": f"INSUFFICIENT_FREE_MARGIN:{snap['withdrawable_usd']:.2f}<{required_margin * 1.1:.2f}",
            }

        # Cài đặt đòn bẩy Isolated an toàn trước khi vào lệnh
        self.exchange.update_leverage(self.max_leverage, coin, is_cross=False)
        time.sleep(0.2)

        # Đặt lệnh Market (trượt giá tối đa 0.5%)
        order_res = self.exchange.market_open(coin, is_buy, size, None, slippage=0.005)
        plan["order_response"] = order_res

        # Đặt kèm lệnh Stop-Loss kích hoạt trực tiếp trên sổ lệnh Hyperliquid để bảo vệ vốn 24/7
        sl_order = {
            "coin": coin,
            "is_buy": not is_buy,
            "sz": size,
            "limit_px": sl_px,
            "order_type": {"trigger": {"triggerPx": sl_px, "isMarket": True, "tpsl": "sl"}},
            "reduce_only": True,
        }
        sl_res = self.exchange.bulk_orders([sl_order])
        plan["sl_response"] = sl_res
        plan["status"] = "LIVE_SUBMITTED"

        self._record_event(plan)
        print(f"[LIVE] {coin} {side} size={size} (~${actual_notional:.2f}) SL={sl_px} -> {order_res}")
        return plan


if __name__ == "__main__":
    executor = HyperliquidLiveExecutor()
    print("=== KIỂM TRA KẾT NỐI HYPERLIQUID LIVE EXECUTOR ===")
    print(f"Chế độ LIVE_TRADING: {executor.live_trading}")
    print("Thông tin tài khoản:", json.dumps(executor.get_account_snapshot(), indent=2))
