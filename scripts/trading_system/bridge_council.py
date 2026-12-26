"""
Bridge: Kết nối pipeline hội đồng (crypto_council) hiện tại
với hệ thống BRAIN + REFLEX mới.

Luồng chuẩn:
  Gatekeeper → Filter → Council (BRAIN) → Signal → Reflex + Risk Gate → PaperGate
"""

from __future__ import annotations

import json
import os
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

# === Import hệ thống mới ===
from .schemas import Signal, Decision, Side, Regime, SystemState
from .state_engine import StateEngine
from .risk_layer import risk_gate
from .reflex_engine import reflex_decide, manage_open_position
from .paper_gate import PaperGate
from . import config as cfg


# ─────────────────────────────────────────────────────────────
# 1. Chuyển output của Council → Signal (schema mới)
# ─────────────────────────────────────────────────────────────

def council_to_signal(
    symbol: str,
    council_decision: str,
    confidence: float,
    strength: float,
    regime: str | Regime = Regime.UNKNOWN,
    thesis: str = "",
    scan_line: str = "",
) -> Signal:
    """
    Chuẩn hóa quyết định từ crypto_council thành Signal.
    """
    decision = (council_decision or "").strip().upper()

    if decision in ("BUY", "OVERWEIGHT", "LONG"):
        side = Side.BUY
    elif decision in ("SELL", "UNDERWEIGHT", "SHORT"):
        side = Side.SELL
    else:
        side = Side.HOLD

    # Parse thêm thông tin từ scan_line nếu có
    mtf = 0.0
    spread = 0.0
    if scan_line:
        m = re.search(r"mtf_score=([0-9.]+)", scan_line)
        if m:
            mtf = float(m.group(1))
        s = re.search(r"spread=([0-9.]+)", scan_line)
        if s:
            spread = float(s.group(1))

    # Confidence: ưu tiên số từ council, fallback theo strength/mtf
    conf = max(0.0, min(1.0, float(confidence)))
    if conf <= 0 and strength > 0:
        conf = min(0.85, strength / 100.0)

    reg = Regime(regime) if isinstance(regime, str) and regime in Regime._value2member_map_ else Regime.UNKNOWN

    return Signal(
        symbol=symbol if "/" in symbol else f"{symbol}/USD",
        side=side,
        confidence=conf,
        strength=float(strength),
        regime=reg,
        thesis=thesis or f"Council: {decision} | mtf={mtf:.3f} spread={spread:.1f}",
        size_pct=0.0,  # để Reflex tự tính
    )


# ─────────────────────────────────────────────────────────────
# 2. Lấy giá realtime đúng (Hyperliquid)
# ─────────────────────────────────────────────────────────────

def get_mark_price(symbol: str) -> float | None:
    """Lấy mark price từ Hyperliquid. Trả về None nếu lỗi."""
    try:
        import urllib.request
        coin = symbol.split("/")[0].split("-")[0].upper()
        if coin == "XBT":
            coin = "BTC"
        body = json.dumps({"type": "metaAndAssetCtxs"}).encode()
        req = urllib.request.Request(
            "https://api.hyperliquid.xyz/info",
            data=body,
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            data = json.load(resp)
        # data[0] = universe, data[1] = asset ctxs
        universe = data[0]["universe"]
        ctxs = data[1]
        for i, u in enumerate(universe):
            if u["name"] == coin:
                return float(ctxs[i]["markPx"])
    except Exception as e:
        print(f"[bridge] get_mark_price error {symbol}: {e}")
    return None


def compute_live_order_size(
    equity_usd: float,
    size_pct: float,
    mark_price: float,
    leverage: float = 3.0,
    min_notional_usd: float = 10.5,
    max_margin_pct: float = 0.35,
) -> dict:
    """
    Tính khối lượng lệnh chuẩn sàn Hyperliquid (tối thiểu $10 notional).
    - Tự động nâng nhẹ lệnh nhỏ lên $10.5 notional nếu vốn gốc vẫn nằm trong giới hạn an toàn (<= 35% tài khoản).
    - Chặn lệnh nếu tài khoản quá nhỏ không đủ ký quỹ an toàn.
    """
    if equity_usd <= 0 or mark_price <= 0 or size_pct <= 0 or leverage <= 0:
        return {"approved": False, "reason": "INVALID_INPUT_PARAMS", "qty": 0.0, "notional_usd": 0.0, "margin_usd": 0.0}

    raw_margin = equity_usd * size_pct
    raw_notional = raw_margin * leverage

    # Nếu giá trị lệnh đã đạt >= $10.5 thì giữ nguyên tỷ trọng AI đề xuất
    if raw_notional >= min_notional_usd:
        final_notional = raw_notional
        final_margin = raw_margin
        adjusted = False
    else:
        # Thử nâng lên mức sàn tối thiểu $10.5 notional
        required_margin = min_notional_usd / leverage
        if required_margin > equity_usd * max_margin_pct:
            return {
                "approved": False,
                "reason": f"INSUFFICIENT_EQUITY_FOR_MIN_ORDER(req_margin=${required_margin:.2f}>cap=${equity_usd * max_margin_pct:.2f})",
                "qty": 0.0,
                "notional_usd": round(raw_notional, 2),
                "margin_usd": round(raw_margin, 2),
            }
        final_notional = min_notional_usd
        final_margin = required_margin
        adjusted = True

    qty = final_notional / mark_price
    return {
        "approved": True,
        "reason": "MIN_NOTIONAL_BUMPED" if adjusted else "OK",
        "qty": round(qty, 6),
        "notional_usd": round(final_notional, 2),
        "margin_usd": round(final_margin, 2),
        "effective_size_pct": round(final_margin / equity_usd, 4),
    }


def check_smart_cooldown(
    symbol: str,
    side: str,
    current_price: float,
    ledger_path: str | Path = "paper-ledger-hl/ledger.json",
    now_ts: float | None = None,
) -> tuple[bool, str]:
    """
    Khóa thông minh chống vào lại ngay đáy/đỉnh hồi, nhưng vẫn mở cửa cho sóng 2:
    - Nếu lệnh gần nhất của mã này bị CẮT LỖ (pnl < 0): khóa cứng 30 phút.
    - Nếu lệnh gần nhất CHỐT LỜI (pnl >= 0):
      + Khóa tối thiểu 10 phút đầu để tránh nhiễu ngay sau khi Watch đóng lệnh.
      + Từ phút 10 đến phút 30: mở khóa ngay nếu giá phá tiếp vùng đóng lệnh cũ >= 0.25% (xác nhận sóng 2).
    """
    now_ts = now_ts or time.time()
    path = Path(ledger_path)
    if not path.exists():
        return True, "NO_LEDGER_HISTORY"

    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return True, "LEDGER_READ_SKIPPED"

    # Hỗ trợ cả cấu trúc list hoặc dict chứa key 'closed_trades' / 'trades' / 'history'
    if isinstance(data, list):
        trades = data
    elif isinstance(data, dict):
        trades = (
            data.get("closed_trades")
            or data.get("history")
            or data.get("trades")
            or []
        )
    else:
        return True, "UNKNOWN_LEDGER_FORMAT"

    clean_sym = str(symbol or "").upper().split("/")[0].split("-")[0].strip()
    clean_side = str(side or "").upper().strip()

    last_trade = None
    for t in reversed(trades):
        if not isinstance(t, dict):
            continue
        t_sym = str(t.get("symbol") or t.get("coin") or "").upper().split("/")[0].split("-")[0].strip()
        if t_sym == clean_sym and str(t.get("status") or "CLOSED").upper() in ("CLOSED", "DONE", "FILLED"):
            last_trade = t
            break

    if not last_trade:
        return True, "NO_RECENT_TRADE_FOR_SYMBOL"

    # Đọc thời điểm đóng lệnh (hỗ trợ cả timestamp số hoặc chuỗi ISO)
    closed_raw = last_trade.get("closed_at") or last_trade.get("exit_time") or last_trade.get("ts")
    closed_ts = 0.0
    if isinstance(closed_raw, (int, float)):
        closed_ts = float(closed_raw)
        if closed_ts > 1e10:  # mili-giây
            closed_ts /= 1000.0
    elif isinstance(closed_raw, str) and closed_raw.strip():
        try:
            dt = datetime.fromisoformat(closed_raw.replace("Z", "+00:00"))
            closed_ts = dt.timestamp()
        except ValueError:
            closed_ts = 0.0

    if closed_ts <= 0:
        return True, "NO_VALID_CLOSE_TIMESTAMP"

    elapsed_min = (now_ts - closed_ts) / 60.0
    if elapsed_min >= 30.0:
        return True, "COOLDOWN_EXPIRED_30M"

    pnl_pct = float(last_trade.get("pnl_pct") or last_trade.get("net_pnl_pct") or last_trade.get("pnl") or 0.0)
    exit_px = float(last_trade.get("exit_price") or last_trade.get("close_price") or 0.0)
    prev_side = str(last_trade.get("side") or last_trade.get("direction") or "").upper()

    # Trường hợp 1: Lệnh trước bị thua / cắt lỗ -> khóa đủ 30 phút tránh gỡ gạc
    if pnl_pct < 0:
        return False, f"LOSS_COOLDOWN_ACTIVE({elapsed_min:.1f}m/30m,prev_pnl={pnl_pct:+.2f}%)"

    # Trường hợp 2: Lệnh trước chốt lời -> khóa cứng 10 phút đầu chống nhiễu
    if elapsed_min < 10.0:
        return False, f"PROFIT_COOLING_10M({elapsed_min:.1f}m/10m)"

    # Từ phút 10 đến 30: kiểm tra phá vỡ tiếp diễn sóng 2 nếu đánh cùng chiều
    if exit_px > 0 and current_price > 0 and clean_side == prev_side:
        if clean_side in ("BUY", "LONG") and current_price >= exit_px * 1.0025:
            return True, f"WAVE2_BREAKOUT_LONG(px={current_price}>exit={exit_px})"
        if clean_side in ("SELL", "SHORT") and current_price <= exit_px * 0.9975:
            return True, f"WAVE2_BREAKDOWN_SHORT(px={current_price}<exit={exit_px})"

    return False, f"WAIT_WAVE2_CONFIRM({elapsed_min:.1f}m/45m,exit_px={exit_px})"


# ─────────────────────────────────────────────────────────────
# 3. Hàm chính: chạy 1 vòng Reflex từ kết quả Council
# ─────────────────────────────────────────────────────────────

def process_council_result(
    symbol: str,
    council_decision: str,
    confidence: float = 0.0,
    strength: float = 0.0,
    thesis: str = "",
    scan_line: str = "",
    regime: str = "unknown",
    current_price: float | None = None,
) -> dict[str, Any]:
    """
    Pipeline chuẩn:
    Council decision → Signal → Reflex → Risk Gate → PaperGate

    Trả về dict kết quả để ghi log / decisions.json
    """
    se = StateEngine()
    gate = PaperGate(se)
    state = se.snapshot()

    # 1. Tạo Signal
    signal = council_to_signal(
        symbol=symbol,
        council_decision=council_decision,
        confidence=confidence,
        strength=strength,
        regime=regime,
        thesis=thesis,
        scan_line=scan_line,
    )

    result = {
        "symbol": signal.symbol,
        "council_decision": council_decision,
        "signal_side": signal.side.value,
        "confidence": signal.confidence,
        "approved": False,
        "reason": "",
        "size_pct": 0.0,
        "ts": datetime.now(timezone.utc).isoformat(),
    }

    if signal.side == Side.HOLD:
        result["reason"] = "HOLD_FROM_COUNCIL"
        return result

    # 2. Lấy giá
    price = current_price or get_mark_price(signal.symbol)
    if price is None or price <= 0:
        result["reason"] = "NO_PRICE"
        return result

    # 3. Quản lý lệnh đang mở trước (lấy đúng giá của từng pos.symbol)
    for pos in list(state.open_positions):
        pos_price = price if pos.symbol == signal.symbol else get_mark_price(pos.symbol)
        if pos_price is None or pos_price <= 0:
            continue
        close_reason = manage_open_position(pos, pos_price, state)
        if close_reason:
            fill = gate.close(pos.symbol, pos_price, close_reason)
            if fill:
                print(f"[bridge] Closed {pos.symbol} → {close_reason} | pnl={fill.pnl_pct:.2%}")

    # 4. Reflex + Risk Gate
    decision = reflex_decide(signal, state, price)

    if decision is None or not decision.approved:
        result["reason"] = decision.reason if decision else "REJECTED_BY_REFLEX_OR_RISK"
        return result

    # 5. Paper execute
    record = gate.execute(decision, price)
    if record:
        result.update({
            "approved": True,
            "reason": decision.reason,
            "size_pct": decision.size_pct,
            "side": decision.side.value,
            "stop_price": decision.stop_price,
            "entry_price": price,
        })
        print(f"[bridge] APPROVED {decision.side.value} {decision.symbol} "
              f"size={decision.size_pct:.2%} conf={decision.confidence:.2f}")
    else:
        result["reason"] = "PAPER_GATE_REJECTED"

    se.save()
    return result


# ─────────────────────────────────────────────────────────────
# 4. Helper: batch xử lý danh sách decisions từ pipeline cũ
# ─────────────────────────────────────────────────────────────

def process_decisions_file(
    decisions_path: str | Path = "tradingagents-council-paper-results/decisions.json",
    scan_info: dict | None = None,
) -> list[dict]:
    """
    Đọc file decisions.json của pipeline cũ và mới,
    chạy qua Reflex + Risk cho từng lệnh BUY/SELL.
    """
    path = Path(decisions_path)
    if not path.exists():
        print(f"[bridge] File not found: {path}")
        return []

    raw = json.loads(path.read_text(encoding="utf-8"))
    results = []

    for item in raw:
        if not isinstance(item, dict):
            continue

        decision = str(item.get("decision", "")).upper()
        if decision not in ("BUY", "SELL", "OVERWEIGHT", "UNDERWEIGHT"):
            continue

        symbol = item.get("symbol") or item.get("tradingagents_ticker", "")
        if not symbol:
            continue

        # Lấy confidence / strength nếu có
        conf = float(item.get("confidence", 0) or 0)
        strength = 0.0
        if scan_info and symbol in scan_info:
            # có thể parse thêm từ scan line hoặc gatekeeper
            pass

        thesis = item.get("error") or ""
        scan_line = (scan_info or {}).get(symbol, "")

        res = process_council_result(
            symbol=symbol,
            council_decision=decision,
            confidence=conf if conf > 0 else 0.65,  # fallback
            strength=strength,
            thesis=str(thesis)[:300],
            scan_line=scan_line,
        )
        results.append(res)

    return results


if __name__ == "__main__":
    # Test nhanh
    print("Bridge module loaded successfully.")
    print("Example usage: from bridge_council import process_council_result")
