from __future__ import annotations

import argparse
import json
import math
import os
import sqlite3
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
    HAS_TRADING_SYSTEM = True
except Exception:
    HAS_TRADING_SYSTEM = False

HL_INFO_URL = "https://api.hyperliquid.xyz/info"
ROUND_TRIP_COST_PCT = 0.62  # khớp chi phí khứ hồi trong sổ paper
LEVERAGE = float(os.getenv("HL_LEVERAGE", "3.0"))  # đồng bộ đòn bẩy 3x toàn hệ thống

# ---------------------------------------------------------------------------
# Cấu hình mặc định (có thể chỉnh qua ENV hoặc tham số khởi tạo)
# ---------------------------------------------------------------------------
@dataclass
class HLWatchConfig:
    watch_mode: str = "close"                  # "close" | "observe"
    ledger_path: str = "paper-ledger-hl/ledger.json"
    flow_db_path: str = "hl_gatekeeper.db"     # DB 1s nếu có sẵn trong workspace
    loop_minutes: float = 65.0                 # chạy 65 phút mỗi phiên để phủ kín giữa các cron
    interval_seconds: float = 30.0             # quét mỗi 30s thay vì 60s để không lỡ nhịp đảo chiều
    trade_window_seconds: float = 60.0         # cửa sổ gom lệnh khớp gần nhất
    book_top_levels: int = 10                  # số tầng sổ lệnh L2 tính imbalance
    http_timeout: float = 10.0

    # Ngưỡng cá voi động đồng bộ với FlowGatekeeper (0.015% vol 24h)
    whale_vol24h_factor: float = 0.00015
    min_whale_usd: float = 3_500.0
    max_whale_usd: float = 200_000.0
    default_large_trade_usd: float = 10_000.0
    large_trade_by_coin: dict[str, float] = field(
        default_factory=lambda: {
            "BTC": 200_000.0,
            "ETH": 150_000.0,
            "SOL": 60_000.0,
            "HYPE": 35_000.0,
            "XRP": 18_000.0,
            "DOGE": 12_000.0,
            "SUI": 10_000.0,
            "LINK": 8_000.0,
            "AVAX": 7_500.0,
            "NEAR": 4_000.0,
        }
    )

    # Tham số Hawkes Process (đo cường độ & gia tốc dồn lệnh)
    hawkes_half_life_sec: float = 15.0         # chu kỳ bán rã 15s khớp Gate 2
    hawkes_counter_exit_thr: float = 1.75      # cường độ xả ngược vượt 1.35x ngưỡng cá voi tránh nhiễu lệnh
    hawkes_lock_profit_thr: float = 1.65       # cường độ xả ngược khi đang có lãi tốt

    # Luật thoát lệnh ưu tiên dòng tiền + Hawkes (hiệu chỉnh an toàn cho đòn bẩy 3x)
    hard_sl_pnl_pct: float = -3.20             # cắt lỗ cứng -3.2% trên vốn 3x (= -1.07% giá sàn)
    min_pnl_giveback: float = 1.40             # lãi tối thiểu +1.4% để xét chốt lời khi dòng tiền xấu
    giveback_exit_pct: float = 1.35            # mức trả lại tối đa từ đỉnh lãi (%) khi dòng tiền xấu
    giveback_min_align: float = -0.25          # phe ngược đè rõ

    lock_profit_pnl_pct: float = 2.80          # vùng lãi tốt từ +2.8% cần khóa chặt lợi nhuận
    lock_profit_giveback_pct: float = 1.10
    lock_profit_min_align: float = -0.25

    mild_loss_floor_pct: float = -1.80         # vùng âm -1.8% giám sát dòng tiền cắt sớm
    mild_loss_cut_align: float = -0.45         # sổ lệnh + dòng tiền cùng đè ngược rõ
    mild_loss_burst_align: float = -0.30       # có cá voi đánh ngược hoặc Hawkes bùng lên
    min_age_before_flow_cut_sec: float = 300.0 # 5 phút đầu mở lệnh (vẫn cho cắt khẩn cấp nếu lệnh chết hẳn)
    flow_cut_confirm_rounds: int = 3           # 3 vòng xác nhận (~15-30s)
    fast_cut_confirm_rounds: int = 2           # 2 vòng xác nhận nhanh nếu gãy 1m + Hawkes ngược
    slow_bleed_pnl_pct: float = -1.85          # âm quá -1.85% mà dòng tiền/khung gãy -> cắt ngay
    stale_loser_age_sec: float = 3600.0        # mở quá 60 phút mà vẫn âm <= -1.50% -> cắt
    stale_loser_pnl_pct: float = -1.50

    
    @classmethod
    def from_env(cls) -> "HLWatchConfig":
        cfg = cls()
        cfg.watch_mode = os.getenv("WATCH_MODE", cfg.watch_mode).strip().lower()
        cfg.ledger_path = os.getenv("WATCH_LEDGER", cfg.ledger_path).strip()
        cfg.flow_db_path = os.getenv("HL_FLOW_DB", cfg.flow_db_path).strip()
        cfg.loop_minutes = float(os.getenv("WATCH_LOOP_MINUTES", cfg.loop_minutes))
        cfg.interval_seconds = float(os.getenv("WATCH_INTERVAL_SECONDS", cfg.interval_seconds))
        cfg.trade_window_seconds = float(os.getenv("HL_TRADE_WINDOW_SECONDS", cfg.trade_window_seconds))
        cfg.http_timeout = float(os.getenv("HL_HTTP_TIMEOUT", cfg.http_timeout))
        cfg.default_large_trade_usd = float(
            os.getenv("HL_LARGE_TRADE_USD", cfg.default_large_trade_usd)
        )
        return cfg

    def get_whale_threshold(self, coin: str, vol24h_usd: float = 0.0) -> float:
        hl_coin = normalize_hl_coin(coin)
        if vol24h_usd > 0.0:
            dyn = vol24h_usd * self.whale_vol24h_factor
            return max(self.min_whale_usd, min(self.max_whale_usd, round(dyn, 2)))
        return self.large_trade_by_coin.get(hl_coin, self.default_large_trade_usd)


# ---------------------------------------------------------------------------
# Dữ liệu dòng tiền, Hawkes & chuẩn hóa vị thế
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
    whale_threshold_usd: float = 10_000.0
    hawkes_buy: float = 0.0            # cường độ mua Hawkes hiện tại (đơn vị: bội số whale_thr)
    hawkes_sell: float = 0.0           # cường độ bán Hawkes hiện tại
    hawkes_counter: float = 0.0        # cường độ đánh ngược chiều lệnh đang giữ
    hawkes_accel: float = 0.0          # gia tốc xả/đẩy ngược so với 15s trước (>0 là đang dồn dập)
    oi_delta_pct: float = 0.0          # % thay đổi OI so với vòng quét trước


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
        "mid_tf_broken": bool(pos.get("mid_tf_broken", False)),
        "minor_candle_flip": minor_candle_flip,
    }


# ---------------------------------------------------------------------------
# Gọi Hyperliquid Info API (l2Book + recentTrades + candleSnapshot) & SQLite 1s
# ---------------------------------------------------------------------------
_HL_INFO_CACHE: dict[Any, tuple[float, Any]] = {}
_HL_429_COOLDOWN_UNTIL: float = 0.0


def post_hl_info(payload: Mapping[str, Any], timeout: float = 6.0, retries: int = 2) -> Any:
    global _HL_429_COOLDOWN_UNTIL
    now_ts = time.time()
    req_type = str(payload.get("type") or "")
    cache_key: Any = None
    ttl = 0.0

    if req_type == "candleSnapshot":
        req = payload.get("req") if isinstance(payload.get("req"), Mapping) else {}
        coin = str(req.get("coin") or "")
        interval = str(req.get("interval") or "")
        span_min = round((int(req.get("endTime", 0)) - int(req.get("startTime", 0))) / 60000)
        cache_key = ("candleSnapshot", coin, interval, span_min)
        ttl_map = {"1m": 12.0, "3m": 20.0, "5m": 30.0, "15m": 60.0, "30m": 90.0, "1h": 180.0, "4h": 300.0}
        ttl = ttl_map.get(interval, 15.0)
        if cache_key in _HL_INFO_CACHE:
            cached_ts, cached_val = _HL_INFO_CACHE[cache_key]
            if (now_ts - cached_ts) <= ttl:
                return cached_val

    if now_ts < _HL_429_COOLDOWN_UNTIL:
        if cache_key is not None and cache_key in _HL_INFO_CACHE:
            cached_ts, cached_val = _HL_INFO_CACHE[cache_key]
            if (now_ts - cached_ts) <= 600.0:
                return cached_val
        raise RuntimeError(f"HL info cooldown 429 ({req_type})")

    body = json.dumps(dict(payload)).encode("utf-8")
    last_err: Exception | None = None
    for attempt in range(retries + 1):
        try:
            req_obj = urllib.request.Request(
                HL_INFO_URL,
                data=body,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req_obj, timeout=timeout) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                if cache_key is not None:
                    if len(_HL_INFO_CACHE) > 200:
                        _HL_INFO_CACHE.clear()
                    _HL_INFO_CACHE[cache_key] = (time.time(), data)
                return data
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, ValueError) as exc:
            last_err = exc
            is_429 = (getattr(exc, "code", None) == 429) or ("429" in str(exc))
            if is_429:
                _HL_429_COOLDOWN_UNTIL = time.time() + 25.0
                if cache_key is not None and cache_key in _HL_INFO_CACHE:
                    cached_ts, cached_val = _HL_INFO_CACHE[cache_key]
                    if (time.time() - cached_ts) <= 600.0:
                        return cached_val
                break
            if attempt < retries:
                time.sleep(0.25 * (attempt + 1))
    raise RuntimeError(f"HL info request failed ({req_type}): {last_err}")


def _load_db_fallback_trades(
    db_path: str,
    coin: str,
    cutoff_ms: float,
    now_ms: float,
) -> list[dict[str, Any]]:
    """Đọc bổ sung các thanh 15s gần nhất từ hl_gatekeeper.db nếu có sẵn và còn tươi (< 3 phút)."""
    p = Path(db_path)
    if not p.exists():
        return []
    try:
        cutoff_sec = int(cutoff_ms / 1000.0)
        now_sec = int(now_ms / 1000.0)
        conn = sqlite3.connect(str(p), timeout=2.0)
        try:
            cur = conn.execute(
                """
                SELECT ts_sec, close_px, buy_vol_usd, sell_vol_usd
                FROM flow_3s
                WHERE coin = ? AND ts_sec >= ? AND ts_sec <= ?
                ORDER BY ts_sec ASC
                """,
                (coin, cutoff_sec, now_sec),
            )
            rows = cur.fetchall()
        finally:
            conn.close()

        if not rows or (now_sec - int(rows[-1][0])) > 180:
            return []

        synthetic: list[dict[str, Any]] = []
        for ts_s, px, buy_usd, sell_usd in rows:
            px_f = _to_float(px)
            if px_f <= 0:
                continue
            ts_m = float(ts_s) * 1000.0
            b_u = _to_float(buy_usd)
            s_u = _to_float(sell_usd)
            if b_u > 0:
                synthetic.append({"side": "B", "px": px_f, "sz": b_u / px_f, "time": ts_m})
            if s_u > 0:
                synthetic.append({"side": "A", "px": px_f, "sz": s_u / px_f, "time": ts_m})
        return synthetic
    except Exception:
        return []


def fetch_hl_market_flow_inputs(
    coin: str,
    window_seconds: float = 60.0,
    timeout: float = 10.0,
    flow_db_path: str = "hl_gatekeeper.db",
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

    # Nếu REST recentTrades chỉ có quá ít mẫu (< 12 lệnh), bổ sung từ SQLite 3s nếu tươi
    if len(recent_trades) < 12 and flow_db_path:
        db_trades = _load_db_fallback_trades(flow_db_path, hl_coin, cutoff_ms, now_ms)
        if len(db_trades) > len(recent_trades):
            recent_trades = db_trades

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

    for i, lvl in enumerate(list(bids)[:top_levels]):
        if isinstance(lvl, Mapping):
            w = 1.0 / (1.0 + 0.35 * i)
            bid_notional += w * max(0.0, _to_float(lvl.get("px")) * _to_float(lvl.get("sz")))

    for i, lvl in enumerate(list(asks)[:top_levels]):
        if isinstance(lvl, Mapping):
            w = 1.0 / (1.0 + 0.35 * i)
            ask_notional += w * max(0.0, _to_float(lvl.get("px")) * _to_float(lvl.get("sz")))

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
    vol24h_usd: float = 0.0,
    oi_delta_pct: float = 0.0,
    now_ms: float | None = None,
) -> HLFlowSnapshot:
    hl_coin = normalize_hl_coin(coin)
    norm_side = normalize_side(side)
    if norm_side is None:
        raise ValueError(f"Chiều không xác định: {side!r}")
    is_long = norm_side == "LONG"

    whale_thr = config.get_whale_threshold(hl_coin, vol24h_usd=vol24h_usd)
    ref_ms = now_ms if now_ms is not None else (time.time() * 1000.0)
    prev_ref_ms = ref_ms - 15_000.0
    beta = math.log(2.0) / max(1.0, config.hawkes_half_life_sec)

    buy_notional = 0.0
    sell_notional = 0.0
    large_buy = 0.0
    large_sell = 0.0
    hawkes_buy = 0.0
    hawkes_sell = 0.0
    hawkes_buy_prev = 0.0
    hawkes_sell_prev = 0.0
    count = 0

    for tr in trades or []:
        raw_side = str(tr.get("side") or "").strip().upper()
        px = _to_float(tr.get("px"))
        sz = _to_float(tr.get("sz"))
        notional = px * sz
        if notional <= 0.0:
            continue
        count += 1

        ts_ms = _to_float(tr.get("time") or tr.get("t"), default=ref_ms)
        dt_now = max(0.0, (ref_ms - ts_ms) / 1000.0)
        w_now = math.exp(-beta * dt_now)
        norm_unit = notional / max(1.0, whale_thr)

        has_prev = ts_ms <= prev_ref_ms
        w_prev = math.exp(-beta * ((prev_ref_ms - ts_ms) / 1000.0)) if has_prev else 0.0

        if raw_side in {"B", "BUY", "LONG"}:
            buy_notional += notional
            hawkes_buy += norm_unit * w_now
            if has_prev:
                hawkes_buy_prev += norm_unit * w_prev
            if notional >= whale_thr:
                large_buy += notional
        elif raw_side in {"A", "S", "SELL", "SHORT"}:
            sell_notional += notional
            hawkes_sell += norm_unit * w_now
            if has_prev:
                hawkes_sell_prev += norm_unit * w_prev
            if notional >= whale_thr:
                large_sell += notional

    total = buy_notional + sell_notional
    buy_share = (buy_notional / total) if total > 0.0 else 0.5
    net_notional = buy_notional - sell_notional
    raw_taker_imb = (net_notional / total) if total > 0.0 else 0.0

    # Bayesian volume damping: chống nhiễu khi mẫu ít (n_tr=3..10, tổng volume quá mỏng)
    vol_confidence = min(1.0, total / max(1.0, whale_thr * 0.75))
    effective_taker_imb = raw_taker_imb * vol_confidence

    book_imb = compute_hl_book_imbalance(book, top_levels=config.book_top_levels)

    # Thành phần Hawkes chuẩn hóa (-1 -> +1) đo xung lực tức thời của dòng tiền
    hawkes_total = hawkes_buy + hawkes_sell
    hawkes_imb = ((hawkes_buy - hawkes_sell) / hawkes_total) * min(1.0, hawkes_total / 1.2) if hawkes_total > 0 else 0.0

    # 50% taker có trọng số thanh khoản + 25% Hawkes xung lực + 25% sổ lệnh L2
    pressure = max(-1.0, min(1.0, 0.50 * effective_taker_imb + 0.25 * hawkes_imb + 0.25 * book_imb))
    aligned = pressure if is_long else -pressure

    hawkes_counter = hawkes_sell if is_long else hawkes_buy
    hawkes_counter_prev = hawkes_sell_prev if is_long else hawkes_buy_prev
    hawkes_accel = hawkes_counter - hawkes_counter_prev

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
        whale_threshold_usd=round(whale_thr, 1),
        hawkes_buy=round(hawkes_buy, 3),
        hawkes_sell=round(hawkes_sell, 3),
        hawkes_counter=round(hawkes_counter, 3),
        hawkes_accel=round(hawkes_accel, 3),
        oi_delta_pct=round(oi_delta_pct, 4),
    )


# ---------------------------------------------------------------------------
# Luật thoát lệnh thuần dòng tiền Hyperliquid + Hawkes Process
# ---------------------------------------------------------------------------
def evaluate_hl_exit(
    state: Mapping[str, Any],
    flow: HLFlowSnapshot,
    config: HLWatchConfig,
    pos_ref: dict[str, Any] | None = None,
) -> tuple[bool, str]:
    pnl_pct = _to_float(state.get("pnl_pct"))
    peak_pnl = _to_float(state.get("peak_pnl_pct"))
    giveback_pct = max(0.0, _to_float(state.get("giveback_pct")))
    htf_same = bool(state.get("htf_same_direction", True))
    htf_live_broken = bool(state.get("htf_live_broken", False))
    mid_tf_broken = bool(state.get("mid_tf_broken", False))
    minor_flip = bool(state.get("minor_candle_flip", False))

    opposed_large_notional = (
        flow.large_sell_notional if flow.side == "LONG" else flow.large_buy_notional
    )
    has_big_counter_burst = opposed_large_notional > 0.0
    has_hawkes_surge = (
        flow.hawkes_counter >= config.hawkes_counter_exit_thr and flow.hawkes_accel > 0.15
    )

    # 0. Cắt lỗ cứng bảo vệ tài khoản vốn nhỏ (3x: -5.0% PnL = -2.0% giá gốc)
    if pnl_pct <= config.hard_sl_pnl_pct:
        return (
            True,
            f"HL_HARD_SL_CUT pnl={pnl_pct:+.2f}% peak={peak_pnl:+.2f}% "
            f"align={flow.aligned_with_side:+.2f} big={opposed_large_notional:.0f}",
        )

    # 0b. Chốt hòa vốn tự động: đã từng lãi >= +2.50% (3x) mà tụt về +0.65% -> đóng giữ vốn
    if peak_pnl >= 2.50 and pnl_pct <= 0.65:
        return (
            True,
            f"HL_BREAKEVEN_EXIT pnl={pnl_pct:+.2f}% peak={peak_pnl:+.2f}% align={flow.aligned_with_side:+.2f}",
        )

    # 0c. Khóa lãi theo từng nấc đỉnh (không để lệnh lãi >= +1.80% biến thành lệnh lỗ)
    if peak_pnl >= 4.00:
        max_allow_giveback = max(1.50, peak_pnl * 0.40)
        if (giveback_pct >= max_allow_giveback and flow.aligned_with_side < 0.0) or (
            giveback_pct >= peak_pnl * 0.50
        ):
            return (
                True,
                f"HL_HARD_TRAILING_EXIT pnl={pnl_pct:+.2f}% peak={peak_pnl:+.2f}% "
                f"give={giveback_pct:.2f}% align={flow.aligned_with_side:+.2f} hk={flow.hawkes_counter:.2f}",
            )
    elif peak_pnl >= 2.60:
        # Đã lãi >= +2.60% (vd +3.02%, +3.73%): giữ tối thiểu 52% đỉnh lãi khi dòng tiền quay đầu
        protect_floor = round(peak_pnl * 0.52, 2)
        if pnl_pct <= protect_floor and (flow.aligned_with_side <= -0.15 or mid_tf_broken or has_hawkes_surge):
            return (
                True,
                f"HL_PROTECT_PROFIT_EXIT pnl={pnl_pct:+.2f}% peak={peak_pnl:+.2f}% "
                f"floor={protect_floor:+.2f}% align={flow.aligned_with_side:+.2f}",
            )
    elif peak_pnl >= 1.80:
        # Đã lãi >= +1.80% (như NEAR +2.26%): cấm tuyệt đối để tụt thành lệnh lỗ
        if pnl_pct <= 0.35 or (
            pnl_pct <= 0.70 and (flow.aligned_with_side <= -0.25 or mid_tf_broken or has_hawkes_surge)
        ):
            return (
                True,
                f"HL_BREAKEVEN_EXIT pnl={pnl_pct:+.2f}% peak={peak_pnl:+.2f}% align={flow.aligned_with_side:+.2f}",
            )

    # 1. Đang có lãi và bị giật ngược: hạ sàn xét giveback xuống +0.85% để bắt trọn kèo đỉnh +2.2%..+2.8%
    atr_pct_1m = _to_float(state.get("atr_pct_1m"))
    base_giveback_thr = 1.65 if peak_pnl >= 4.00 else config.giveback_exit_pct
    if has_big_counter_burst or has_hawkes_surge:
        dyn_giveback_thr = base_giveback_thr
    else:
        dyn_giveback_thr = min(2.60, max(base_giveback_thr, atr_pct_1m * 2.10))

    if (
        pnl_pct >= min(config.min_pnl_giveback, 0.85)
        and giveback_pct >= dyn_giveback_thr
        and (mid_tf_broken or has_big_counter_burst)
        and (flow.aligned_with_side <= config.giveback_min_align or has_hawkes_surge)
    ):
        return (
            True,
            f"HL_GIVEBACK_EXIT pnl={pnl_pct:+.2f}% give={giveback_pct:.2f}%(thr={dyn_giveback_thr:.2f}%) "
            f"align={flow.aligned_with_side:+.2f} hk={flow.hawkes_counter:.2f}({flow.hawkes_accel:+.2f}) big={opposed_large_notional:.0f}",
        )
            
    # 2. Đang có lãi lớn (>= +4.5% ở 3x) -> Khóa lãi linh hoạt theo ATR% khi big=0, siết chặt ngay khi có cá voi ngược chiều
    dyn_lock_giveback = (
        config.lock_profit_giveback_pct
        if (has_big_counter_burst or has_hawkes_surge)
        else min(3.50, max(config.lock_profit_giveback_pct, atr_pct_1m * 2.40))
    )
    if (
        pnl_pct >= config.lock_profit_pnl_pct
        and giveback_pct >= dyn_lock_giveback
        and (
            (has_big_counter_burst and flow.aligned_with_side <= -0.15)
            or (mid_tf_broken and flow.aligned_with_side <= config.lock_profit_min_align)
            or (mid_tf_broken and flow.hawkes_counter >= config.hawkes_lock_profit_thr and flow.hawkes_accel > 0.15)
        )
    ):
        return (
            True,
            f"HL_LOCK_PROFIT_EXIT pnl={pnl_pct:+.2f}% give={giveback_pct:.2f}%(thr={dyn_lock_giveback:.2f}%) "
            f"align={flow.aligned_with_side:+.2f} hk={flow.hawkes_counter:.2f} big={opposed_large_notional:.0f}",
        )

    # 3. Đang âm (từ Hard SL tới 0%): kết hợp Hawkes + cấu trúc 1m/15m/1h + biến động OI
    if config.hard_sl_pnl_pct < pnl_pct < 0.0:
        t0 = _to_float((pos_ref or {}).get("t0"))
        age_sec = (time.time() - t0) if t0 > 0 else 9999.0

        # Cắt khẩn cấp ngay cả trong 5 phút đầu nếu lệnh chết hẳn (chưa từng xanh > +0.25%) và đang bị xả/bơm ngược
        if (
            age_sec >= 90.0
            and peak_pnl <= 0.25
            and pnl_pct <= -1.65
            and (flow.aligned_with_side <= -0.20 or flow.hawkes_counter >= 1.40 or htf_live_broken)
        ):
            return (
                True,
                f"HL_DEAD_BLEED_CUT(early) pnl={pnl_pct:+.2f}% peak={peak_pnl:+.2f}% "
                f"align={flow.aligned_with_side:+.2f} hk={flow.hawkes_counter:.2f}",
            )

        if age_sec < config.min_age_before_flow_cut_sec:
            remain_min = max(1, int((config.min_age_before_flow_cut_sec - age_sec) / 60) + 1)
            return (
                False,
                f"NEW_TRADE_WARMUP({remain_min}m_left) pnl={pnl_pct:+.2f}% align={flow.aligned_with_side:+.2f}",
            )

        # 3a. Chống cưa chân bàn & lệnh chết lâm sàng (peak <= +0.80%): cắt sớm quanh -1.65%..-2.10%
        if peak_pnl <= 0.80:
            if pnl_pct <= -1.65 and (htf_live_broken or mid_tf_broken or flow.aligned_with_side <= -0.20):
                return (
                    True,
                    f"HL_DEAD_BLEED_CUT pnl={pnl_pct:+.2f}% peak={peak_pnl:+.2f}% "
                    f"align={flow.aligned_with_side:+.2f} hk={flow.hawkes_counter:.2f}",
                )
            if pnl_pct <= -2.10 and flow.aligned_with_side <= 0.05:
                return (
                    True,
                    f"HL_UNSUPPORTED_BLEED_CUT pnl={pnl_pct:+.2f}% peak={peak_pnl:+.2f}% "
                    f"align={flow.aligned_with_side:+.2f} n_tr={flow.trade_count}",
                )
        elif (
            pnl_pct <= config.slow_bleed_pnl_pct
            and (htf_live_broken or mid_tf_broken or flow.aligned_with_side <= -0.20)
        ):
            return (
                True,
                f"HL_SLOW_BLEED_CUT pnl={pnl_pct:+.2f}% peak={peak_pnl:+.2f}% "
                f"align={flow.aligned_with_side:+.2f} hk={flow.hawkes_counter:.2f}",
            )

        # 3b. Cắt lệnh lì quá giờ: giữ > 60 phút mà vẫn âm <= -1.50%
        if (
            t0 > 0
            and age_sec >= config.stale_loser_age_sec
            and pnl_pct <= config.stale_loser_pnl_pct
            and (mid_tf_broken or flow.aligned_with_side <= 0.05)
        ):
            mins_open = int(age_sec // 60)
            return (
                True,
                f"HL_STALE_LOSER_CUT age={mins_open}m pnl={pnl_pct:+.2f}% peak={peak_pnl:+.2f}% "
                f"align={flow.aligned_with_side:+.2f}")

        # 3c. Trần thời gian tối đa: giữ quá 2 tiếng mà vẫn âm <= -1.50% -> đóng dứt khoát
        if t0 > 0 and age_sec >= 7200.0 and pnl_pct <= -1.50:
            mins_open = int(age_sec // 60)
            return (
                True,
                f"HL_MAX_HOLD_CUT age={mins_open}m pnl={pnl_pct:+.2f}% peak={peak_pnl:+.2f}%",
            )

        oi_bleeding = flow.oi_delta_pct <= -0.15
        is_severe_counter = (
            flow.aligned_with_side <= config.mild_loss_cut_align
            or (has_big_counter_burst and flow.aligned_with_side <= config.mild_loss_burst_align)
            or (has_hawkes_surge and (mid_tf_broken or flow.book_imbalance * (1 if flow.side == "LONG" else -1) <= -0.25))
            or (mid_tf_broken and oi_bleeding and flow.aligned_with_side <= -0.20)
        )

        sw_info = state.get("smart_wallet_info") or {}
        sw_hold = bool(sw_info.get("has_elite_same"))
        sw_warn = bool(sw_info.get("has_elite_opp"))

        needed_rounds = (
            max(config.fast_cut_confirm_rounds, 4)
            if (htf_live_broken and mid_tf_broken and (has_hawkes_surge or oi_bleeding or has_big_counter_burst))
            else max(config.flow_cut_confirm_rounds, 6)
        )
        if sw_hold and not sw_warn:
            needed_rounds += 2
        elif sw_warn and pnl_pct < 0:
            needed_rounds = max(2, needed_rounds - 2)

        if is_severe_counter:
            strikes = int((pos_ref or {}).get("_flow_cut_strikes", 0)) + 1
            if pos_ref is not None:
                pos_ref["_flow_cut_strikes"] = strikes
            if strikes < needed_rounds:
                return (
                    False,
                    f"FLOW_CUT_WAIT({strikes}/{needed_rounds}) pnl={pnl_pct:+.2f}% "
                    f"align={flow.aligned_with_side:+.2f} hk={flow.hawkes_counter:.2f}({flow.hawkes_accel:+.2f}) "
                    f"big={opposed_large_notional:.0f}",
                )
            return (
                True,
                f"HL_FLOW_CUT pnl={pnl_pct:+.2f}% align={flow.aligned_with_side:+.2f} "
                f"hk={flow.hawkes_counter:.2f}({flow.hawkes_accel:+.2f}) big={opposed_large_notional:.0f} strikes={strikes}",
            )

        if pos_ref is not None and "_flow_cut_strikes" in pos_ref:
            cur_s = int(pos_ref.get("_flow_cut_strikes", 0))
            pos_ref["_flow_cut_strikes"] = max(0, cur_s - 1) if mid_tf_broken else 0

        if htf_same and flow.aligned_with_side > config.mild_loss_cut_align and not has_big_counter_burst and not has_hawkes_surge:
            tag = "MINOR_CANDLE_NOISE_HOLD" if (minor_flip or mid_tf_broken) else "PULLBACK_HOLD"
            return False, f"{tag} align={flow.aligned_with_side:+.2f} hk={flow.hawkes_counter:.2f}"

    else:
        if pos_ref is not None and "_flow_cut_strikes" in pos_ref:
            pos_ref["_flow_cut_strikes"] = 0

    return False, f"HOLD align={flow.aligned_with_side:+.2f} hk={flow.hawkes_counter:.2f}({flow.hawkes_accel:+.2f})"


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
    """Nến đã đóng -> EMA9/EMA21/RSI14/ATR%. Chỉ đọc."""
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

    tr_pcts: list[float] = []
    for idx in range(1, len(closed)):
        prev_c = _to_float(closed[idx - 1].get("c"))
        hi = _to_float(closed[idx].get("h"))
        lo = _to_float(closed[idx].get("l"))
        cur_c = _to_float(closed[idx].get("c"))
        if prev_c > 0 and hi > 0 and lo > 0 and cur_c > 0:
            tr = max(hi - lo, abs(hi - prev_c), abs(lo - prev_c))
            tr_pcts.append((tr / prev_c) * 100.0 * LEVERAGE)
    atr_window = tr_pcts[-14:]
    atr_pct = (sum(atr_window) / len(atr_window)) if atr_window else 0.0

    return {
        "valid": True,
        "n": len(closes),
        "close": closes[-1],
        "ema9": e9,
        "ema21": e21,
        "rsi14": _rsi(closes),
        "atr_pct": round(atr_pct, 4),
        "trend": "UP" if e9 > e21 else "DOWN",
    }


_GLOBAL_HL_CACHE: dict[str, Any] = {}


def _read_live_bar_from_sqlite(hl_coin: str, max_age_sec: int = 12) -> dict[str, float]:
    """Đọc giá close_px, OI, funding mới nhất từ SQLite flow_3s của hl-live (0 REST request)."""
    import sqlite3

    db_candidates = [
        os.getenv("HL_FLOW_DB", "").strip(),
        "/root/bot/brain_memory/hl_gatekeeper.db",
        "/root/bot_data/hl_gatekeeper.db",
        "/root/bot/hl_gatekeeper.db",
    ]
    now_s = int(time.time())
    for db_p in db_candidates:
        if not db_p or not os.path.exists(db_p):
            continue
        try:
            with sqlite3.connect(f"file:{db_p}?mode=ro", uri=True, timeout=1.5) as conn:
                row = conn.execute(
                    "SELECT ts_sec, close_px, oi_coins, funding FROM flow_3s WHERE coin = ? ORDER BY ts_sec DESC LIMIT 1",
                    (hl_coin,),
                ).fetchone()
                if row and (now_s - int(row[0])) <= max_age_sec and float(row[1]) > 0:
                    return {
                        "mark": float(row[1]),
                        "oi_units": float(row[2] or 0.0),
                        "funding": float(row[3] or 0.0),
                    }
        except Exception:
            continue
    return {}


def hl_market_context(coin: str, cache: dict, now_ms: int, timeout: float = 6.0) -> dict:
    """Ưu tiên giá live từ SQLite flow_3s + cache toàn cục theo TTL để triệt tiêu lỗi 429."""
    now_s = time.time()
    hl_coin = normalize_hl_coin(coin)

    # 1. Đọc trực tiếp giá live 3s từ hl-live (không tốn request API)
    live_sql = _read_live_bar_from_sqlite(hl_coin, max_age_sec=12)
    mark = _to_float(live_sql.get("mark"))

    # 2. Chỉ gọi allMids dự phòng khi SQLite trễ > 12s, cache chung 8s
    if mark <= 0:
        mids_entry = _GLOBAL_HL_CACHE.get("mids_entry")
        if not mids_entry or (now_s - mids_entry[0]) > 8.0:
            mids = post_hl_info({"type": "allMids"}, timeout=timeout)
            if isinstance(mids, dict) and mids:
                mids_entry = (now_s, mids)
                _GLOBAL_HL_CACHE["mids_entry"] = mids_entry
        mids_dict = mids_entry[1] if mids_entry else {}
        mark = _to_float(mids_dict.get(hl_coin))

    # 3. Cache metaAndAssetCtx toàn cục 30s (giảm >85% tải API nặng)
    meta_entry = _GLOBAL_HL_CACHE.get("meta_entry")
    if not meta_entry or (now_s - meta_entry[0]) > 30.0:
        data = post_hl_info({"type": "metaAndAssetCtxs"}, timeout=timeout)
        names = [u.get("name") for u in data[0].get("universe", [])] if isinstance(data, list) and len(data) > 0 and isinstance(data[0], dict) else []
        ctxs = data[1] if isinstance(data, list) and len(data) > 1 and isinstance(data[1], list) else []
        if names and ctxs:
            meta_entry = (now_s, {n: c for n, c in zip(names, ctxs) if n and isinstance(c, dict)})
            _GLOBAL_HL_CACHE["meta_entry"] = meta_entry
    meta_dict = meta_entry[1] if meta_entry else {}

    ctx = meta_dict.get(hl_coin, {})
    if mark <= 0:
        mark = _to_float(ctx.get("markPx"))
    oi_units = _to_float(live_sql.get("oi_units")) or _to_float(ctx.get("openInterest"))
    funding_val = _to_float(live_sql.get("funding")) or _to_float(ctx.get("funding"))

    # 4. Cache nến theo đúng chu kỳ khung (1m=15s, 15m=45s, 1h=120s, 4h=300s)
    tf_box: dict[str, Any] = {}
    tf_specs = (
        ("1m", 180, 15.0),
        ("15m", 60 * 15 * 5, 45.0),
        ("1h", 60 * 24 * 10, 120.0),
        ("4h", 60 * 240 * 5, 300.0),
    )
    for tf_name, lookback_min, ttl_sec in tf_specs:
        c_key = f"candle:{hl_coin}:{tf_name}"
        c_entry = _GLOBAL_HL_CACHE.get(c_key)
        if not c_entry or (now_s - c_entry[0]) > ttl_sec:
            res = hl_candle_summary(hl_coin, tf_name, lookback_min, now_ms)
            if isinstance(res, dict) and res.get("valid"):
                c_entry = (now_s, res)
                _GLOBAL_HL_CACHE[c_key] = c_entry
        tf_box[tf_name] = c_entry[1] if c_entry else {"valid": False}

    return {
        "mark": mark if mark > 0 else None,
        "oi_usd": oi_units * mark if mark > 0 else None,
        "funding": funding_val,
        "vol24h_usd": _to_float(ctx.get("dayNtlVlm")),
        "tf": tf_box,
    }


def pnl_pct_from(side: str, entry: float, px: float) -> float:
    """PnL ròng (%) sau chi phí khứ hồi theo đòn bẩy 3x."""
    d = 1.0 if normalize_side(side) == "LONG" else -1.0
    gross = d * (px / entry - 1.0) * 100.0
    return (gross * LEVERAGE) - ROUND_TRIP_COST_PCT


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
    """Đồng bộ đóng vị thế sang StateEngine / PaperGate nếu đang mở trong state."""
    if not HAS_TRADING_SYSTEM:
        return
    try:
        se = StateEngine()
        gate = PaperGate(se)
        state = se.snapshot()
        target_sym = f"{normalize_hl_coin(coin)}/USD"
        for sp in list(state.open_positions):
            if normalize_hl_coin(sp.symbol) == normalize_hl_coin(coin):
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

    for pos in positions:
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

        # Tính % biến động OI so với vòng trước (lưu bền vào pos để không mất qua các run)
        oi_now = _to_float(ctx.get("oi_usd"))
        oi_prev = _to_float(pos.get("_last_oi_usd"))
        oi_delta_pct = ((oi_now - oi_prev) / oi_prev * 100.0) if (oi_now > 0 and oi_prev > 0) else 0.0
        if oi_now > 0:
            pos["_last_oi_usd"] = round(oi_now, 2)

        # Bổ sung ngữ cảnh đa khung thật (kết hợp cả 1h và 4h thay vì 4h ghi đè 1h)
        tf = ctx["tf"]
        dir_1h = tf.get("1h", {}).get("trend")
        dir_4h = tf.get("4h", {}).get("trend")
        dir_15m = tf.get("15m", {}).get("trend")
        m1_dir = tf.get("1m", {}).get("trend")
        if dir_15m in ("UP", "DOWN"):
            state["mid_tf_broken"] = (side == "LONG" and dir_15m == "DOWN") or (side == "SHORT" and dir_15m == "UP")

        if m1_dir in ("UP", "DOWN"):
            state["minor_candle_flip"] = (side == "LONG" and m1_dir == "DOWN") or (side == "SHORT" and m1_dir == "UP")

        e21_15m = _to_float(tf.get("15m", {}).get("ema21"))
        if e21_15m > 0 and px > 0 and state.get("minor_candle_flip"):
            if (side == "LONG" and px < e21_15m * 0.9992) or (side == "SHORT" and px > e21_15m * 1.0008):
                state["mid_tf_broken"] = True
        
        htf_checks = [d for d in (dir_1h, dir_4h) if d in ("UP", "DOWN")]
        if htf_checks:
            expected = "UP" if side == "LONG" else "DOWN"
            state["htf_same_direction"] = all(d == expected for d in htf_checks)

        e21_1h = _to_float(tf.get("1h", {}).get("ema21"))
        htf_live_broken = False
        if e21_1h > 0 and px > 0:
            htf_live_broken = (side == "LONG" and px < e21_1h) or (side == "SHORT" and px > e21_1h)
        state["htf_live_broken"] = htf_live_broken
        if htf_live_broken:
            state["htf_same_direction"] = False
        state["atr_pct_1m"] = _to_float(tf.get("1m", {}).get("atr_pct"))
        state["atr_pct_15m"] = _to_float(tf.get("15m", {}).get("atr_pct"))

        # Kiểm tra bằng dòng tiền thực tế L2 + recentTrades + Hawkes Process
        try:
            book, trades = fetch_hl_market_flow_inputs(
                coin=coin,
                window_seconds=config.trade_window_seconds,
                timeout=config.http_timeout,
                flow_db_path=config.flow_db_path,
            )
            flow = compute_hl_flow_snapshot(
                coin=coin,
                side=side,
                trades=trades,
                book=book,
                config=config,
                vol24h_usd=_to_float(ctx.get("vol24h_usd")),
                oi_delta_pct=oi_delta_pct,
                now_ms=float(now_ms),
            )
            try:
                from scripts.smart_wallet_memory import evaluate_watch_smart_wallets
            except ImportError:
                from smart_wallet_memory import evaluate_watch_smart_wallets
            state["smart_wallet_info"] = evaluate_watch_smart_wallets(trades, side)

            should_exit, reason = evaluate_hl_exit(state=state, flow=flow, config=config, pos_ref=pos)
        except Exception as exc:
            logs.append(f"  [HL] {coin} {side} warn=flow {exc} -> GIỮ LỆNH AN TOÀN")
            continue

        oi_txt = f"{ctx['oi_usd']:,.0f}" if ctx["oi_usd"] else "NA"
        logs.append(
            f"  [HL] {coin} {side} px={px:.6g} pnl={state['pnl_pct']:+.2f}% "
            f"give={state['giveback_pct']:.2f}% peak={state['peak_pnl_pct']:+.2f}% "
            f"| OI=${oi_txt}({oi_delta_pct:+.2f}%) fund={ctx['funding']:+.6f} "
            f"vol24h=${ctx['vol24h_usd']:,.0f}(wThr=${flow.whale_threshold_usd:,.0f}) "
            f"| {_fmt_tf('1m', tf['1m'])} | {_fmt_tf('15m', tf['15m'])} | {_fmt_tf('1h', tf['1h'])} | {_fmt_tf('4h', tf['4h'])} "
            f"| share={flow.taker_buy_share:.2f} book={flow.book_imbalance:+.2f} "
            f"align={flow.aligned_with_side:+.2f} hk={flow.hawkes_counter:.2f}({flow.hawkes_accel:+.2f}) "
            f"n_tr={flow.trade_count} -> {reason}"
        )

        if should_exit and config.watch_mode == "close":
            pos["status"] = "closed"
            pos["exit"] = px
            pos["t1"] = time.time()
            pos["pnl_pct"] = cur_pnl
            if pos.get("reason") and not str(pos.get("entry_reason") or "").strip():
                pos["entry_reason"] = pos["reason"]
            pos["reason"] = reason.split(" ")[0]
            pos["close_reason"] = reason
            closed_this_round += 1
            logs.append(f"  -> ĐÓNG LỆNH: {coin} {side} ({reason})")
            _sync_close_to_state_engine(coin, px, pos["reason"])

    return logs, closed_this_round, any_updated


def run_watch_loop(config: HLWatchConfig | None = None, max_rounds: int | None = None) -> None:
    cfg = config or HLWatchConfig.from_env()
    is_github_actions = bool(__import__("os").environ.get("GITHUB_ACTIONS"))
    deadline = time.monotonic() + max(1.0, cfg.loop_minutes) * 60.0
    round_idx = 0

    while True:
        if max_rounds is not None and round_idx >= max_rounds:
            break
        if is_github_actions and max_rounds is None and time.monotonic() >= deadline:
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

        still_open = sum(1 for p in positions if _is_active_trade(p))
        if still_open == 0 and round_idx >= 1:
            if is_github_actions or max_rounds is not None:
                print("  -> Không còn vị thế mở, kết thúc sớm phiên watch.", flush=True)
                break
            time.sleep(5.0)
            continue

        remaining = deadline - time.monotonic()
        if is_github_actions and max_rounds is None and remaining <= 0:
            break
        sleep_sec = (
            cfg.interval_seconds
            if (max_rounds is not None or not is_github_actions)
            else min(cfg.interval_seconds, max(0.0, remaining))
        )
        if sleep_sec > 0:
            time.sleep(sleep_sec)


def main() -> None:
    parser = argparse.ArgumentParser(description="Hyperliquid pure-flow + Hawkes position watcher")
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

