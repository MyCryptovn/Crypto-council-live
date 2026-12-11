from __future__ import annotations

import argparse
import json
import os
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, Mapping

# === Hợp nhất với hệ thống BRAIN + REFLEX ===
try:
    from scripts.trading_system.state_engine import StateEngine
    from scripts.trading_system.paper_gate import PaperGate
    from scripts.trading_system.reflex_engine import manage_open_position
    HAS_TRADING_SYSTEM = True
except Exception:
    HAS_TRADING_SYSTEM = False

from scripts.live_executor import close_live_position

LIVE_TRADING = os.getenv("LIVE_TRADING", "false").lower() == "true"

HL_INFO_URL = "https://api.hyperliquid.xyz/info"
ROUND_TRIP_COST_PCT = 0.62  # khớp chi phí khứ hồi trong sổ paper


# ---------------------------------------------------------------------------
# Cấu hình mặc định (có thể chỉnh qua ENV hoặc tham số khởi tạo)
# ---------------------------------------------------------------------------
@dataclass
class HLWatchConfig:
    watch_mode: str = "close"                  # "close" | "observe"
    ledger_path: str = "paper-ledger-hl/ledger.json"
    loop_minutes: float = 15.0                 # tổng thời gian chạy mỗi lần gọi watch
    interval_seconds: float = 60.0             # chu kỳ mỗi vòng quét
    trade_window_seconds: float = 60.0         # cửa sổ gom lệnh khớp gần nhất
    book_top_levels: int = 10                  # số tầng sổ lệnh L2 tính imbalance
    http_timeout: float = 10.0

    # Ngưỡng lọc dòng tiền & thoát lệnh
    default_large_trade_usd: float = 15_000.0
    large_trade_by_coin: dict[str, float] = field(
        default_factory=lambda: {
            "BTC": 50_000.0,
            "ETH": 30_000.0,
            "SOL": 20_000.0,
            "XRP": 15_000.0,
            "ARB": 10_000.0,
            "INJ": 10_000.0,
            "ONDO": 10_000.0,
            "AERO": 8_000.0,
        }
    )

    # Luật thoát lệnh ưu tiên dòng tiền (phân biệt rũ nhẹ vs bơm/xả ngược chiều)
    min_pnl_giveback: float = 0.8              # lãi tối thiểu để xét giveback (%)
    giveback_exit_pct: float = 1.5             # mức trả lại từ đỉnh lãi (%) khi dòng tiền xấu
    giveback_min_align: float = -0.25          # aligned_with_side <= -0.25 nghĩa là phe ngược đè rõ

    lock_profit_pnl_pct: float = 2.5           # vùng lãi tốt cần bảo vệ khi lực đẩy đảo chiều bùng lên
    lock_profit_giveback_pct: float = 1.0
    lock_profit_min_align: float = -0.35

    mild_loss_floor_pct: float = -1.8          # mở rộng vùng âm dễ thở lên -1.8% (đã bao gồm 0.62% phí)
    mild_loss_cut_align: float = -0.75         # nâng ngưỡng từ -0.45 <= -0.75 để chỉ cắt khi CẢ sổ lệnh L2 lẫn dòng tiền cùng xả cực mạnh
    mild_loss_burst_align: float = -0.50      # nâng lệnh lớn ngược chiều + align từ -0.20 > -0.50 để tránh nhiễu 10 lệnh nhỏ 1m
    min_age_before_flow_cut_sec: float = 420.0  # 7 phút đầu mở lệnh: chỉ cắt nếu chạm HARD SL, không cắt non HL_FLOW_CUT
    flow_cut_confirm_rounds: int = 6            # cần 6 vòng quét liên tiếp (~6 phút) dòng tiền xấu mới cắt ở vùng âm nhẹ

    
    @classmethod
    def from_env(cls) -> "HLWatchConfig":
        cfg = cls()
        cfg.watch_mode = os.getenv("WATCH_MODE", cfg.watch_mode).strip().lower()
        cfg.ledger_path = os.getenv("WATCH_LEDGER", cfg.ledger_path).strip()
        cfg.loop_minutes = float(os.getenv("WATCH_LOOP_MINUTES", cfg.loop_minutes))
        cfg.interval_seconds = float(os.getenv("WATCH_INTERVAL_SECONDS", cfg.interval_seconds))
        cfg.trade_window_seconds = float(os.getenv("HL_TRADE_WINDOW_SECONDS", cfg.trade_window_seconds))
        cfg.http_timeout = float(os.getenv("HL_HTTP_TIMEOUT", cfg.http_timeout))
        cfg.default_large_trade_usd = float(
            os.getenv("HL_LARGE_TRADE_USD", cfg.default_large_trade_usd)
        )
        return cfg


# ---------------------------------------------------------------------------
# Dữ liệu dòng tiền & chuẩn hóa vị thế
# ---------------------------------------------------------------------------
@dataclass
class HLFlowSnapshot:
    coin: str
    side: str
    taker_buy_notional: float = 0.0
    taker_sell_notional: float = 0.0
    taker_buy_share: float = 0.5       # 0.0 -> 1.0 (0.5 = cân bằng)
    net_taker_notional: float = 0.0    # buy - sell (USD)
    large_buy_notional: float = 0.0
    large_sell_notional: float = 0.0
    book_imbalance: float = 0.0        # -1.0 (đè bán) -> +1.0 (đè mua)
    pressure_score: float = 0.0        # -1.0 (áp lực giảm) -> +1.0 (áp lực tăng)
    aligned_with_side: float = 0.0     # > 0 ủng hộ lệnh; < 0 bơm/xả đè ngược lệnh
    trade_count: int = 0


def _to_float(val: Any, default: float = 0.0) -> float:
    if val is None or isinstance(val, bool):
        return default
    try:
        out = float(val)
        return default if out != out else out  # chặn NaN
    except (TypeError, ValueError):
        return default


def normalize_hl_coin(raw_coin: str) -> str:
    """Chuẩn hóa 'ARB/USD', 'XMR-PERP', 'aero_usd' -> 'ARB', 'XMR', 'AERO'."""
    s = (raw_coin or "").strip().upper()
    for sep in ("/", "-", ":", "_"):
        if sep in s:
            s = s.split(sep, 1)[0]
    for suf in ("USDT", "USDC", "USD"):
        if s.endswith(suf) and len(s) > len(suf) + 1:
            s = s[: -len(suf)]
            break
    return s


def normalize_side(raw_side: Any) -> str | None:
    """Chuẩn hóa mọi tên chiều lệnh về 'LONG' hoặc 'SHORT'."""
    s = str(raw_side or "").strip().upper()
    if s in {"BUY", "LONG", "B"}:
        return "LONG"
    if s in {"SELL", "SHORT", "A", "S"}:
        return "SHORT"
    return None


def extract_position_state(pos: Mapping[str, Any]) -> dict[str, Any]:
    raw_coin = (
        pos.get("coin")
        or pos.get("symbol")
        or pos.get("ticker")
        or pos.get("asset")
        or pos.get("market")
        or ""
    )
    coin = normalize_hl_coin(str(raw_coin))
    side = normalize_side(
        pos.get("action")
        or pos.get("side")
        or pos.get("direction")
        or pos.get("dir")
        or pos.get("pos_side")
    )

    pnl_pct = _to_float(
        pos.get("pnl_pct")
        if "pnl_pct" in pos
        else pos.get("pnl", pos.get("unrealized_pnl_pct", pos.get("roi_pct", 0.0)))
    )

    peak_pnl = _to_float(pos.get("peak_pnl_pct") or pos.get("max_pnl_pct"), default=max(0.0, pnl_pct))
    if pnl_pct > peak_pnl:
        peak_pnl = pnl_pct

    raw_give = pos.get("giveback_pct")
    if raw_give is None:
        raw_give = pos.get("give", pos.get("giveback"))

    if raw_give is not None:
        giveback_pct = max(0.0, _to_float(raw_give))
    else:
        giveback_pct = max(0.0, peak_pnl - pnl_pct)

    htf_val = pos.get("htf_same_direction")
    if htf_val is None:
        htf_val = pos.get("htf_aligned", pos.get("trend_aligned", True))
    htf_same_direction = bool(htf_val)

    flip_val = pos.get("minor_candle_flip")
    if flip_val is None:
        flip_val = pos.get("candle_flip", pos.get("flip_1m_15m", False))
    minor_candle_flip = bool(flip_val)

    return {
        "coin": coin,
        "side": side,
        "pnl_pct": pnl_pct,
        "peak_pnl_pct": peak_pnl,
        "giveback_pct": giveback_pct,
        "htf_same_direction": htf_same_direction,
        "minor_candle_flip": minor_candle_flip,
    }


# ---------------------------------------------------------------------------
# Gọi Hyperliquid Info API (l2Book + recentTrades + candleSnapshot)
# ---------------------------------------------------------------------------
def post_hl_info(payload: Mapping[str, Any], timeout: float = 6.0, retries: int = 2) -> Any:
    body = json.dumps(dict(payload)).encode("utf-8")
    last_err: Exception | None = None
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(
                HL_INFO_URL,
                data=body,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, ValueError) as exc:
            last_err = exc
            if attempt < retries:
                time.sleep(0.25 * (attempt + 1))
    raise RuntimeError(f"HL info request failed ({payload.get('type')}): {last_err}")


def fetch_hl_market_flow_inputs(
    coin: str,
    window_seconds: float = 60.0,
    timeout: float = 10.0,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    hl_coin = normalize_hl_coin(coin)
    book_raw = post_hl_info({"type": "l2Book", "coin": hl_coin}, timeout=timeout)
    trades_raw = post_hl_info({"type": "recentTrades", "coin": hl_coin}, timeout=timeout)

    now_ms = time.time() * 1000.0
    cutoff_ms = now_ms - max(10.0, window_seconds) * 1000.0

    recent_trades: list[dict[str, Any]] = []
    if isinstance(trades_raw, list):
        for tr in trades_raw:
            if not isinstance(tr, Mapping):
                continue
            ts = _to_float(tr.get("time") or tr.get("t"), default=now_ms)
            if ts >= cutoff_ms:
                recent_trades.append(dict(tr))

    return (dict(book_raw) if isinstance(book_raw, Mapping) else None), recent_trades


def compute_hl_book_imbalance(book: Mapping[str, Any] | None, top_levels: int = 10) -> float:
    if not book:
        return 0.0
    levels = book.get("levels")
    if not isinstance(levels, (list, tuple)) or len(levels) < 2:
        return 0.0

    bids = levels[0] or []
    asks = levels[1] or []

    bid_notional = 0.0
    ask_notional = 0.0

    for lvl in list(bids)[:top_levels]:
        if isinstance(lvl, Mapping):
            bid_notional += max(0.0, _to_float(lvl.get("px")) * _to_float(lvl.get("sz")))

    for lvl in list(asks)[:top_levels]:
        if isinstance(lvl, Mapping):
            ask_notional += max(0.0, _to_float(lvl.get("px")) * _to_float(lvl.get("sz")))

    denom = bid_notional + ask_notional
    if denom <= 0.0:
        return 0.0
    return max(-1.0, min(1.0, (bid_notional - ask_notional) / denom))


def compute_hl_flow_snapshot(
    coin: str,
    side: str,
    trades: Iterable[Mapping[str, Any]],
    book: Mapping[str, Any] | None,
    config: HLWatchConfig,
) -> HLFlowSnapshot:
    hl_coin = normalize_hl_coin(coin)
    norm_side = normalize_side(side)
    if norm_side is None:
        raise ValueError(f"Chiều không xác định: {side!r}")
    # SỬA BUG: normalize_side trả về "LONG" hoặc "SHORT"
    is_long = norm_side == "LONG"

    large_threshold = config.large_trade_by_coin.get(hl_coin, config.default_large_trade_usd)

    buy_notional = 0.0
    sell_notional = 0.0
    large_buy = 0.0
    large_sell = 0.0
    count = 0

    for tr in trades or []:
        raw_side = str(tr.get("side") or "").strip().upper()
        px = _to_float(tr.get("px"))
        sz = _to_float(tr.get("sz"))
        notional = px * sz
        if notional <= 0.0:
            continue
        count += 1

        if raw_side in {"B", "BUY", "LONG"}:
            buy_notional += notional
            if notional >= large_threshold:
                large_buy += notional
        elif raw_side in {"A", "S", "SELL", "SHORT"}:
            sell_notional += notional
            if notional >= large_threshold:
                large_sell += notional

    total = buy_notional + sell_notional
    buy_share = (buy_notional / total) if total > 0.0 else 0.5
    net_notional = buy_notional - sell_notional
    taker_imb = (net_notional / total) if total > 0.0 else 0.0
    book_imb = compute_hl_book_imbalance(book, top_levels=config.book_top_levels)

    # 75% dòng khớp chủ động trực tiếp (taker) + 25% độ lệch sổ lệnh (book)
    pressure = max(-1.0, min(1.0, 0.75 * taker_imb + 0.25 * book_imb))
    aligned = pressure if is_long else -pressure

    return HLFlowSnapshot(
        coin=hl_coin,
        side=norm_side,
        taker_buy_notional=round(buy_notional, 2),
        taker_sell_notional=round(sell_notional, 2),
        taker_buy_share=round(buy_share, 4),
        net_taker_notional=round(net_notional, 2),
        large_buy_notional=round(large_buy, 2),
        large_sell_notional=round(large_sell, 2),
        book_imbalance=round(book_imb, 4),
        pressure_score=round(pressure, 4),
        aligned_with_side=round(aligned, 4),
        trade_count=count,
    )


# ---------------------------------------------------------------------------
# Luật thoát lệnh thuần dòng tiền Hyperliquid
# ---------------------------------------------------------------------------
def evaluate_hl_exit(
    state: Mapping[str, Any],
    flow: HLFlowSnapshot,
    config: HLWatchConfig,
    pos_ref: dict[str, Any] | None = None,
) -> tuple[bool, str]:
    pnl_pct = _to_float(state.get("pnl_pct"))
    giveback_pct = max(0.0, _to_float(state.get("giveback_pct")))
    htf_same = bool(state.get("htf_same_direction", True))
    minor_flip = bool(state.get("minor_candle_flip", False))

    opposed_large_notional = (
        flow.large_sell_notional if flow.side == "LONG" else flow.large_buy_notional
    )
    has_big_counter_burst = opposed_large_notional > 0.0

    # 1. Đang có lãi tốt (>= min_pnl_giveback) và bị giật ngược + dòng tiền đè ngược rõ -> Giữ nguyên độ nhạy chốt lời
    if (
        pnl_pct >= config.min_pnl_giveback
        and giveback_pct >= config.giveback_exit_pct
        and flow.aligned_with_side <= config.giveback_min_align
    ):
        return (
            True,
            f"HL_GIVEBACK_EXIT pnl={pnl_pct:+.2f}% give={giveback_pct:.2f}% "
            f"align={flow.aligned_with_side:+.2f} share={flow.taker_buy_share:.2f}",
        )

    # 2. Đang có lãi lớn (>= lock_profit_pnl_pct, như XMR +7.4% -> +6.08%) -> Giữ nguyên độ nhạy khóa lãi
    if (
        pnl_pct >= config.lock_profit_pnl_pct
        and giveback_pct >= config.lock_profit_giveback_pct
        and (flow.aligned_with_side <= config.lock_profit_min_align or has_big_counter_burst)
    ):
        return (
            True,
            f"HL_LOCK_PROFIT_EXIT pnl={pnl_pct:+.2f}% give={giveback_pct:.2f}% "
            f"align={flow.aligned_with_side:+.2f} big={opposed_large_notional:.0f}",
        )

    # 3. Đang âm nhẹ (mild_loss_floor_pct -> 0%):
    #    - 7 phút đầu mở lệnh (age < 420s): để lệnh "thức" qua đủ 1-2 cây nến 5m, tránh cắt non lệnh mới vào
    #    - Sau 7 phút: cần đủ 6 vòng liên tiếp (~6 phút) dòng tiền đè ngược mới cắt HL_FLOW_CUT
    if config.mild_loss_floor_pct <= pnl_pct < 0.0:
        t0 = _to_float((pos_ref or {}).get("t0"))
        age_sec = (time.time() - t0) if t0 > 0 else 9999.0

        if age_sec < config.min_age_before_flow_cut_sec:
            remain_min = max(1, int((config.min_age_before_flow_cut_sec - age_sec) / 60) + 1)
            return (
                False,
                f"NEW_TRADE_WARMUP({remain_min}m_left) pnl={pnl_pct:+.2f}% align={flow.aligned_with_side:+.2f}",
            )

        is_severe_counter = flow.aligned_with_side <= config.mild_loss_cut_align or (
            has_big_counter_burst and flow.aligned_with_side <= config.mild_loss_burst_align
        )

        if is_severe_counter:
            strikes = int((pos_ref or {}).get("_flow_cut_strikes", 0)) + 1
            if pos_ref is not None:
                pos_ref["_flow_cut_strikes"] = strikes
            if strikes < config.flow_cut_confirm_rounds:
                return (
                    False,
                    f"FLOW_CUT_WAIT({strikes}/{config.flow_cut_confirm_rounds}) pnl={pnl_pct:+.2f}% "
                    f"align={flow.aligned_with_side:+.2f} big={opposed_large_notional:.0f}",
                )
            return (
                True,
                f"HL_FLOW_CUT pnl={pnl_pct:+.2f}% align={flow.aligned_with_side:+.2f} "
                f"big={opposed_large_notional:.0f} strikes={strikes}",
            )

        # Dòng tiền hồi phục -> reset bộ đếm về 0
        if pos_ref is not None and "_flow_cut_strikes" in pos_ref:
            pos_ref["_flow_cut_strikes"] = 0

        if htf_same and flow.aligned_with_side > config.mild_loss_cut_align and not has_big_counter_burst:
            tag = "MINOR_CANDLE_NOISE_HOLD" if minor_flip else "PULLBACK_HOLD"
            return False, f"{tag} align={flow.aligned_with_side:+.2f} share={flow.taker_buy_share:.2f}"

    else:
        if pos_ref is not None and "_flow_cut_strikes" in pos_ref:
            pos_ref["_flow_cut_strikes"] = 0

    return False, f"HOLD align={flow.aligned_with_side:+.2f} share={flow.taker_buy_share:.2f}"


def _ema(values: list[float], n: int) -> float | None:
    if not values:
        return None
    k = 2.0 / (n + 1)
    e = values[0]
    for v in values[1:]:
        e = v * k + e * (1.0 - k)
    return e


def _rsi(closes: list[float], n: int = 14) -> float | None:
    if len(closes) < n + 1:
        return None
    ch = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    gains = [max(c, 0.0) for c in ch]
    losses = [max(-c, 0.0) for c in ch]
    ag = sum(gains[:n]) / n
    al = sum(losses[:n]) / n
    for i in range(n, len(ch)):
        ag = (ag * (n - 1) + gains[i]) / n
        al = (al * (n - 1) + losses[i]) / n
    if al == 0:
        return 100.0 if ag > 0 else 50.0
    return 100.0 - 100.0 / (1.0 + ag / al)


def hl_candle_summary(coin: str, interval: str, minutes: int, now_ms: int) -> dict:
    """Nến đã đóng -> EMA9/EMA21/RSI14. Chỉ đọc."""
    start = now_ms - minutes * 60_000
    rows = post_hl_info(
        {
            "type": "candleSnapshot",
            "req": {
                "coin": coin,
                "interval": interval,
                "startTime": start,
                "endTime": now_ms,
            },
        },
        timeout=6.0,
    )
    if not isinstance(rows, list):
        return {"valid": False}
    closed = [
        r for r in rows
        if isinstance(r, dict) and _to_float(r.get("T")) <= now_ms
    ]
    closed.sort(key=lambda r: _to_float(r.get("t")))
    closes = [_to_float(r.get("c")) for r in closed]
    closes = [c for c in closes if c > 0]
    if len(closes) < 22:
        return {"valid": False, "n": len(closes)}
    e9 = _ema(closes[-60:], 9)
    e21 = _ema(closes[-60:], 21)
    if e9 is None or e21 is None:
        return {"valid": False, "n": len(closes)}
    return {
        "valid": True,
        "n": len(closes),
        "close": closes[-1],
        "ema9": e9,
        "ema21": e21,
        "rsi14": _rsi(closes),
        "trend": "UP" if e9 > e21 else "DOWN",
    }


def hl_market_context(coin: str, cache: dict, now_ms: int, timeout: float = 6.0) -> dict:
    """Mark, OI (USD), funding, volume 24h + nến 1m/15m/1h/4h. Cache theo vòng."""
    if "mids" not in cache:
        mids = post_hl_info({"type": "allMids"}, timeout=timeout)
        cache["mids"] = mids if isinstance(mids, dict) else {}
    if "meta" not in cache:
        data = post_hl_info({"type": "metaAndAssetCtxs"}, timeout=timeout)
        names = [u.get("name") for u in data[0].get("universe", [])] if isinstance(data, list) and len(data) > 0 and isinstance(data[0], dict) else []
        ctxs = data[1] if isinstance(data, list) and len(data) > 1 and isinstance(data[1], list) else []
        cache["meta"] = {n: c for n, c in zip(names, ctxs) if n and isinstance(c, dict)}

    hl_coin = normalize_hl_coin(coin)
    ctx = cache["meta"].get(hl_coin, {})
    mark = _to_float(cache["mids"].get(hl_coin)) or _to_float(ctx.get("markPx"))
    oi_units = _to_float(ctx.get("openInterest"))

    key = f"candles:{hl_coin}"
    if key not in cache:
        cache[key] = {
            "1m": hl_candle_summary(hl_coin, "1m", 180, now_ms),
            "15m": hl_candle_summary(hl_coin, "15m", 60 * 15 * 5, now_ms),
            "1h": hl_candle_summary(hl_coin, "1h", 60 * 24 * 10, now_ms),
            "4h": hl_candle_summary(hl_coin, "4h", 60 * 240 * 5, now_ms),
        }

    return {
        "mark": mark if mark > 0 else None,
        "oi_usd": oi_units * mark if mark > 0 else None,
        "funding": _to_float(ctx.get("funding")),
        "vol24h_usd": _to_float(ctx.get("dayNtlVlm")),
        "tf": cache[key],
    }


def pnl_pct_from(side: str, entry: float, px: float) -> float:
    """PnL ròng (%) sau chi phí khứ hồi, cùng cách ghi trong sổ."""
    d = 1.0 if normalize_side(side) == "LONG" else -1.0
    gross = d * (px / entry - 1.0) * 100.0
    return gross - ROUND_TRIP_COST_PCT


def _fmt_tf(name: str, t: dict | None) -> str:
    if not t or not t.get("valid"):
        return f"{name}=NA"
    rsi_val = t.get("rsi14")
    rsi_txt = f"{rsi_val:.0f}" if rsi_val is not None else "NA"
    return (
        f"{name}={t['trend']} rsi={rsi_txt} "
        f"px={t['close']:.6g} e9={t['ema9']:.6g} e21={t['ema21']:.6g}"
    )


def _sync_close_to_state_engine(coin: str, px: float, reason: str) -> None:
    """Đồng bộ đóng vị thế trên Hyperliquid Live/DryRun và StateEngine."""
    hl_coin = normalize_hl_coin(coin)
    try:
        close_res = close_live_position(
            symbol=hl_coin,
            reason=reason,
            dry_run=not LIVE_TRADING,
        )
        print(f"  -> [live_executor] Đóng {hl_coin} ({reason}): {close_res}", flush=True)
    except Exception as exc:
        print(f"  -> [live_executor] LỖI đóng {hl_coin}: {type(exc).__name__}: {exc}", flush=True)

    if not HAS_TRADING_SYSTEM:
        return
    try:
        se = StateEngine()
        gate = PaperGate(se)
        state = se.snapshot()
        target_sym = f"{hl_coin}/USD"
        for sp in list(state.open_positions):
            if normalize_hl_coin(sp.symbol) == hl_coin:
                gate.close(sp.symbol, px, reason)
                se.save()
                print(f"  -> [state_engine] Đã đồng bộ đóng {target_sym} ({reason})", flush=True)
    except Exception as exc:
        print(f"  -> [state_engine] warn đồng bộ đóng {coin}: {exc}", flush=True)


# ---------------------------------------------------------------------------
# Đọc / ghi Ledger an toàn & chạy vòng lặp Watch
# ---------------------------------------------------------------------------
def load_ledger_safe(path_str: str) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    p = Path(path_str)
    if not p.exists():
        return {"open_positions": [], "closed_positions": []}, []
    data = json.loads(p.read_text(encoding="utf-8"))
    if isinstance(data, list):
        return {"positions": data}, data
    if isinstance(data, dict):
        for key in ("open_positions", "positions", "trades"):
            if isinstance(data.get(key), list):
                return data, data[key]
    return {"open_positions": []}, []


def save_ledger_safe(path_str: str, ledger_obj: Any) -> None:
    p = Path(path_str)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = p.with_suffix(p.suffix + ".tmp")
    tmp_path.write_text(json.dumps(ledger_obj, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp_path, p)

    # Đồng bộ ngay các lệnh đã đóng sang trade_memory.json cho Hội đồng ghi nhớ
    try:
        trades = ledger_obj.get("trades") or ledger_obj.get("positions") or []
        closed = sorted(
            [
                t for t in trades
                if isinstance(t, dict)
                and str(t.get("status") or "").lower() == "closed"
                and normalize_side(t.get("action") or t.get("side")) in ("LONG", "SHORT")
                and not t.get("base")
            ],
            key=lambda x: float(x.get("t1") or 0),
        )
        recent_records = []
        for t in closed[-30:]:
            t1 = int(_to_float(t.get("t1"), default=time.time()))
            recent_records.append({
                "id": t.get("id"),
                "symbol": t.get("symbol"),
                "pair": normalize_hl_coin(str(t.get("pair") or t.get("symbol") or "")),
                "action": t.get("action") or t.get("side"),
                "entry": t.get("entry"),
                "exit": t.get("exit"),
                "pnl_pct": round(_to_float(t.get("pnl_pct")), 3),
                "reason": t.get("reason") or "UNKNOWN",
                "closed_ts": t1,
                "closed_at": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(t1)),
            })
        mem_path = p.parent / "trade_memory.json"
        mem_payload = {
            "updated_at": time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
            "total_closed": len(closed),
            "closed_trades": recent_records,
        }
        mem_tmp = mem_path.with_suffix(".tmp")
        mem_tmp.write_text(json.dumps(mem_payload, indent=2, ensure_ascii=False), encoding="utf-8")
        os.replace(mem_tmp, mem_path)
    except Exception as exc:
        print(f"  -> warn đồng bộ trade_memory.json: {exc}", flush=True)


def _is_active_trade(pos: Any) -> bool:
    if not isinstance(pos, dict):
        return False
    if str(pos.get("status") or "open").lower() != "open":
        return False
    if pos.get("base"):
        return False
    return normalize_side(pos.get("action") or pos.get("side")) in ("LONG", "SHORT")


def run_watch_cycle(
    positions: list[dict[str, Any]],
    config: HLWatchConfig,
    round_idx: int = 1,
) -> tuple[list[str], int, bool]:
    ts_utc = time.strftime("%H:%M:%S UTC", time.gmtime())
    open_n = sum(1 for p in positions if _is_active_trade(p))
    logs: list[str] = [f"WATCH VÒNG {round_idx} {ts_utc} | mode={config.watch_mode} | open={open_n}"]
    closed_this_round = 0
    any_updated = False
    cache: dict[str, Any] = {}          # mids + meta + nến, dùng chung cả vòng
    now_ms = int(time.time() * 1000)

    # Nạp StateEngine để đối chiếu luật SL/TP/Time-exit chung với bridge_council
    sys_positions: dict[str, Any] = {}
    sys_state = None
    if HAS_TRADING_SYSTEM:
        try:
            se = StateEngine()
            sys_state = se.snapshot()
            for sp in sys_state.open_positions:
                sys_positions[normalize_hl_coin(sp.symbol)] = sp
        except Exception:
            sys_state = None

    for pos in positions:
        # SỬA BUG: dùng chung _is_active_trade để khớp cả BUY/SELL lẫn LONG/SHORT
        if not _is_active_trade(pos):
            continue

        state = extract_position_state(pos)
        coin = state["coin"]
        side = state["side"]
        if side is None:
            logs.append(f"  [HL] {coin} warn=chiều không rõ (action={pos.get('action')!r}) -> GIỮ LỆNH AN TOÀN")
            continue

        entry = _to_float(pos.get("entry") or pos.get("entry_price") or pos.get("avg_entry"))

        try:
            ctx = hl_market_context(coin, cache, now_ms, timeout=config.http_timeout)
        except Exception as exc:
            logs.append(f"  [HL] {coin} {side} warn=ctx {exc} -> GIỮ LỆNH AN TOÀN")
            continue

        px = ctx["mark"]
        if entry <= 0 or not px:
            logs.append(f"  [HL] {coin} {side} PNL_UNKNOWN (entry={entry}, px={px}) -> GIỮ LỆNH AN TOÀN")
            continue

        # Ghi PnL thật vào vị thế rồi đọc lại state để có peak/giveback đúng
        cur_pnl = round(pnl_pct_from(side, entry, px), 3)
        pos["pnl_pct"] = cur_pnl
        state = extract_position_state({**pos, "side": side})
        pos["peak_pnl_pct"] = state["peak_pnl_pct"]
        any_updated = True

        # Bổ sung ngữ cảnh đa khung thật cho evaluate_hl_exit
        tf = ctx["tf"]
        htf_dir = tf.get("1h", {}).get("trend")
        if htf_dir in ("UP", "DOWN"):
            state["htf_same_direction"] = (side == "LONG" and htf_dir == "UP") or (side == "SHORT" and htf_dir == "DOWN")
        
        tf = ctx["tf"]
        htf_dir = tf.get("4h", {}).get("trend")
        if htf_dir in ("UP", "DOWN"):
            state["htf_same_direction"] = (side == "LONG" and htf_dir == "UP") or (side == "SHORT" and htf_dir == "DOWN")

        m1_dir = tf.get("1m", {}).get("trend")
        if m1_dir in ("UP", "DOWN"):
            state["minor_candle_flip"] = (side == "LONG" and m1_dir == "DOWN") or (side == "SHORT" and m1_dir == "UP")

        # 1. Kiểm tra trước bằng luật chuẩn của reflex_engine (HARD_SL / TP / MAX_HOLD)
        reflex_reason = None
        if sys_state is not None and coin in sys_positions:
            try:
                reflex_reason = manage_open_position(sys_positions[coin], px, sys_state)
                if se is not None:
                    se.save()
            except Exception:
                reflex_reason = None

        # 2. Kiểm tra tiếp bằng dòng tiền thực tế L2 + recentTrades
        try:
            book, trades = fetch_hl_market_flow_inputs(
                coin=coin,
                window_seconds=config.trade_window_seconds,
                timeout=config.http_timeout,
            )
            flow = compute_hl_flow_snapshot(
                coin=coin, side=side, trades=trades, book=book, config=config
            )
            if reflex_reason:
                should_exit, reason = True, f"REFLEX_{reflex_reason} pnl={cur_pnl:+.2f}%"
            else:
                should_exit, reason = evaluate_hl_exit(state=state, flow=flow, config=config, pos_ref=pos)
        except Exception as exc:
            if reflex_reason:
                should_exit, reason = True, f"REFLEX_{reflex_reason} pnl={cur_pnl:+.2f}%"
            else:
                logs.append(f"  [HL] {coin} {side} warn=flow {exc} -> GIỮ LỆNH AN TOÀN")
                continue

        oi_txt = f"{ctx['oi_usd']:,.0f}" if ctx["oi_usd"] else "NA"
        logs.append(
            f"  [HL] {coin} {side} px={px:.6g} pnl={state['pnl_pct']:+.2f}% "
            f"give={state['giveback_pct']:.2f}% peak={state['peak_pnl_pct']:+.2f}% "
            f"| OI=${oi_txt} fund={ctx['funding']:+.6f} vol24h=${ctx['vol24h_usd']:,.0f} "
            f"| {_fmt_tf('1m', tf['1m'])} | {_fmt_tf('15m', tf['15m'])} | {_fmt_tf('1h', tf['1h'])} | {_fmt_tf('4h', tf['4h'])} "
            f"| buy_share={flow.taker_buy_share:.2f} book={flow.book_imbalance:+.2f} "
            f"align={flow.aligned_with_side:+.2f} n_tr={flow.trade_count} -> {reason}"
        )

        if should_exit and config.watch_mode == "close":
            pos["status"] = "closed"
            pos["exit"] = px
            pos["t1"] = time.time()
            pos["pnl_pct"] = cur_pnl
            pos["reason"] = reason.split(" ")[0]
            pos["close_reason"] = reason
            closed_this_round += 1
            logs.append(f"  -> ĐÓNG LỆNH: {coin} {side} ({reason})")
            _sync_close_to_state_engine(coin, px, pos["reason"])

    return logs, closed_this_round, any_updated


def run_watch_loop(config: HLWatchConfig | None = None, max_rounds: int | None = None) -> None:
    cfg = config or HLWatchConfig.from_env()
    deadline = time.monotonic() + max(1.0, cfg.loop_minutes) * 60.0
    round_idx = 0

    while True:
        if max_rounds is not None and round_idx >= max_rounds:
            break
        if max_rounds is None and time.monotonic() >= deadline:
            break

        round_idx += 1
        ledger_obj, positions = load_ledger_safe(cfg.ledger_path)
        logs, closed_count, any_updated = run_watch_cycle(
            positions=positions, config=cfg, round_idx=round_idx
        )
        for line in logs:
            print(line, flush=True)

        if any_updated or closed_count > 0:
            save_ledger_safe(cfg.ledger_path, ledger_obj)
            print("  -> Đã lưu ledger Hyperliquid an toàn.", flush=True)

        remaining = deadline - time.monotonic()
        if max_rounds is None and remaining <= 0:
            break
        sleep_sec = cfg.interval_seconds if max_rounds is not None else min(cfg.interval_seconds, max(0.0, remaining))
        if sleep_sec > 0:
            time.sleep(sleep_sec)


def main() -> None:
    parser = argparse.ArgumentParser(description="Hyperliquid pure-flow position watcher")
    parser.add_argument("--ledger", default=None, help="Đường dẫn file ledger.json")
    parser.add_argument("--mode", choices=["close", "observe"], default=None, help="Chế độ chạy")
    parser.add_argument("--loop-minutes", type=float, default=None, help="Số phút chạy mỗi lần gọi")
    parser.add_argument("--interval-seconds", type=float, default=None, help="Giây nghỉ giữa các vòng")
    parser.add_argument("--once", action="store_true", help="Chỉ chạy đúng 1 vòng rồi thoát")
    args = parser.parse_args()

    cfg = HLWatchConfig.from_env()
    if args.ledger:
        cfg.ledger_path = args.ledger
    if args.mode:
        cfg.watch_mode = args.mode
    if args.loop_minutes is not None:
        cfg.loop_minutes = args.loop_minutes
    if args.interval_seconds is not None:
        cfg.interval_seconds = args.interval_seconds

    run_watch_loop(config=cfg, max_rounds=1 if args.once else None)


if __name__ == "__main__":
    main()
