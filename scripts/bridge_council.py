"""
Bridge: Kết nối pipeline hội đồng (crypto_council) hiện tại
với hệ thống BRAIN + REFLEX mới.

Luồng chuẩn:
  Scanner → Filter → Council (BRAIN) → Signal → Reflex + Risk Gate → PaperGate
"""

from __future__ import annotations

import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

# === Import hệ thống mới ===
from schemas import Signal, Decision, Side, Regime, SystemState
from core.state_engine import StateEngine
from core.risk_layer import risk_gate
from reflex.engine import reflex_decide, manage_open_position
from paper.gate import PaperGate
import config as cfg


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
        conf = min(0.95, strength / 100.0)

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

    # 3. Quản lý lệnh đang mở trước
    for pos in list(state.open_positions):
        close_reason = manage_open_position(pos, price, state)
        if close_reason:
            fill = gate.close(pos.symbol, price, close_reason)
            print(f"[bridge] Closed {pos.symbol} → {close_reason} | pnl={fill.pnl_pct:.2%}" if fill else "")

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
    Đọc file decisions.json của pipeline cũ,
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
            # có thể parse thêm từ scan line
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


# ─────────────────────────────────────────────────────────────
# 5. Ví dụ tích hợp nhanh vào main() của pipeline cũ
# ─────────────────────────────────────────────────────────────

"""
Cách dùng trong tradingagents_paper_pipeline.py (hoặc file hội đồng của anh):

# Sau khi có item.decision từ run_with_retry(...)

from bridge_council import process_council_result

# ... bên trong vòng lặp for symbol ...
try:
    raw_decision = run_with_retry(ticker, trade_date)
    item.decision = raw_decision

    # → Đưa vào hệ thống mới
    bridge_result = process_council_result(
        symbol=symbol,
        council_decision=raw_decision,
        confidence=0.70,          # nếu council trả confidence thì truyền vào
        strength=_strength(symbol),
        thesis=REASONS.get(ticker, ""),
        scan_line=SCAN_INFO.get(symbol, ""),
    )
    print(f"BRIDGE: {bridge_result}")

except Exception as exc:
    ...
"""


if __name__ == "__main__":
    # Test nhanh
    print("Bridge module loaded successfully.")
    print("Example usage: from bridge_council import process_council_result")
