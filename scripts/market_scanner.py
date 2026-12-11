"""
Hyperliquid-first Long/Short Market Scanner (Trend & Real-Flow Edition).

Architecture:
- Discover the complete available Hyperliquid perp universe first.
- Apply a liquidity & anti-manipulation gate ($2M+ 24h volume floor).
- Deep-analyze a diversified sample prioritizing liquid trend leaders.
- Enforce multi-timeframe alignment (15m + 1h), sustained volume, and anti-chasing filters.
- Export structured JSON and backward-compatible console output.

READ ONLY. NO WALLET. NO LIVE ORDERS.
"""

from __future__ import annotations

import json
import math
import os
import time
import tempfile
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from scripts.hl_feeder import (
    discover_perp_markets,
    compute_market_features,
)
from scripts.hl_rich_note import hl_rich_note

# ============================================================
# CONFIGURATION
# ============================================================

OUT_DIR = Path("tradingagents-council-paper-results")
RESULT_FILE = OUT_DIR / "scanner.json"
OI_STATE_FILE = OUT_DIR / "hl_oi_snapshots.json"

TOP_N_PER_SIDE = 5

# Nâng sàn thanh khoản 24h lên $2M để loại bỏ coin thanh khoản ảo/rút thanh khoản sau 1 phút
MIN_DAY_VOLUME_USD = float(
    os.getenv("SCANNER_MIN_DAY_VOLUME_USD", "2000000")
)

MAX_DETAILED_MARKETS = int(
    os.getenv("SCANNER_MAX_DETAILED_MARKETS", "25")
)

TOP_LIQUID_SAMPLE = int(
    os.getenv("SCANNER_TOP_LIQUID_SAMPLE", "10")
)

# Ngưỡng cho coin LARGE
MAX_SPREAD_BPS = float(
    os.getenv("SCANNER_MAX_SPREAD_BPS", "16")
)
MIN_DEPTH_10BPS_USD = float(
    os.getenv("SCANNER_MIN_DEPTH_10BPS_USD", "30000")
)

# Ngưỡng siết chặt hơn cho MID_ALT và MEME để tránh rỗng thanh khoản khi vào 3m Confirm
ALT_MAX_SPREAD_BPS = float(
    os.getenv("SCANNER_ALT_MAX_SPREAD_BPS", "28")
)
ALT_MIN_DEPTH_10BPS_USD = float(
    os.getenv("SCANNER_ALT_MIN_DEPTH_10BPS_USD", "10000")
)

MIN_QUALITY_SCORE = float(
    os.getenv("SCANNER_MIN_QUALITY_SCORE", "32")
)

MIN_DIRECTION_SCORE = float(
    os.getenv("SCANNER_MIN_DIRECTION_SCORE", "48")
)

MIN_DIRECTION_GAP = float(
    os.getenv("SCANNER_MIN_DIRECTION_GAP", "10")
)

WATCHLIST_MIN_SCORE = float(
    os.getenv("SCANNER_WATCHLIST_MIN_SCORE", "43")
)

# Ngưỡng lọc xu hướng bền vững trước khi đẩy sang Hội đồng AI
MIN_SCAN_VOL_RATIO = float(
    os.getenv("SCANNER_MIN_VOL_RATIO", "0.92")
)
MIN_HTF_ALIGNMENT = float(
    os.getenv("SCANNER_MIN_HTF_ALIGNMENT", "0.08")
)

OI_MAX_AGE_SECONDS = 24 * 60 * 60

TIMEFRAME_WEIGHTS = {
    "1m": 0.08,
    "5m": 0.16,
    "15m": 0.34,
    "1h": 0.38,
}

TIMEFRAME_TREND_SCALES = {
    "1m": 0.002,
    "5m": 0.004,
    "15m": 0.008,
    "1h": 0.015,
}

TIMEFRAME_MOMENTUM_SCALES = {
    "1m": 0.004,
    "5m": 0.008,
    "15m": 0.015,
    "1h": 0.025,
}

INTERVAL_MS = {
    "1m": 60_000,
    "5m": 300_000,
    "15m": 900_000,
    "1h": 3_600_000,
}

# ============================================================
# GENERAL HELPERS
# ============================================================


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def clamp(value: float, low: float = -1.0, high: float = 1.0) -> float:
    return max(low, min(high, value))


def safe_float(value: Any, default: float = 0.0) -> float:
    try:
        result = float(value)
        if math.isfinite(result):
            return result
    except (TypeError, ValueError):
        pass
    return default


def normalized(value: float, scale: float) -> float:
    if scale <= 0:
        return 0.0
    return clamp(value / scale)


def atomic_json_write(path: Path, payload: Any) -> None:
    """Avoid leaving partially written JSON files."""
    path.parent.mkdir(parents=True, exist_ok=True)

    fd, temporary = tempfile.mkstemp(
        prefix=path.stem + "_",
        suffix=".tmp",
        dir=str(path.parent),
    )

    try:
        with os.fdopen(fd, "w", encoding="utf-8") as file:
            json.dump(
                payload,
                file,
                indent=2,
                ensure_ascii=False,
                allow_nan=False,
            )

        os.replace(temporary, path)

    except Exception:
        try:
            os.unlink(temporary)
        except OSError:
            pass
        raise


SNAPSHOT_FILE = OUT_DIR / "scanner_snapshots.jsonl"


def append_scanner_snapshots(rows: list[dict], path: Path = SNAPSHOT_FILE, now: float | None = None) -> int:
    """Ghi một dòng JSON cho mỗi coin đã phân tích sâu (kể cả coin không được chọn)."""
    now = now or time.time()
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with path.open("a", encoding="utf-8") as f:
        for row in rows:
            scores = row.get("scores") or {}
            quality = row.get("quality") or {}
            feats = row.get("features") or {}
            tf = feats.get("timeframes") or {}
            book = feats.get("book") or {}
            rec = {
                "ts": now,
                "symbol": row.get("symbol"),
                "mark": safe_float(row.get("mark_price")),
                "direction": scores.get("direction"),
                "long_score": scores.get("long_score"),
                "short_score": scores.get("short_score"),
                "passed": bool(row.get("passed_quality")),
                "oi": safe_float(row.get("open_interest")),
                "funding": safe_float(row.get("funding")),
                "imbalance": safe_float(book.get("imbalance_usd")),
                "spread_bps": quality.get("spread_bps"),
                "depth10": quality.get("depth_10bps_usd"),
                "vol24h": safe_float(row.get("day_volume_usd")),
                "trend_1m": safe_float((tf.get("1m") or {}).get("trend")),
                "trend_5m": safe_float((tf.get("5m") or {}).get("trend")),
            }
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
            count += 1
    return count


def load_recent_snapshot_momentum(
    path: Path = SNAPSHOT_FILE,
    now: float | None = None,
    window_seconds: int = 3600,
) -> dict[str, dict]:
    """Đọc lịch sử quét 15-60 phút gần nhất để phát hiện coin đang tích lũy sóng liên tục."""
    now = now or time.time()
    if not path.exists():
        return {}

    history_by_sym: dict[str, list[dict]] = {}
    try:
        lines = path.read_text(encoding="utf-8").splitlines()[-500:]
        for line in lines:
            if not line.strip():
                continue
            rec = json.loads(line)
            ts = safe_float(rec.get("ts"))
            if now - ts > window_seconds:
                continue
            sym = str(rec.get("symbol") or "").upper()
            if sym:
                history_by_sym.setdefault(sym, []).append(rec)
    except (OSError, ValueError):
        return {}

    momentum_map: dict[str, dict] = {}
    for sym, recs in history_by_sym.items():
        if len(recs) < 2:
            continue
        recs.sort(key=lambda r: safe_float(r.get("ts")))
        first, last = recs[0], recs[-1]
        old_oi = safe_float(first.get("oi"))
        new_oi = safe_float(last.get("oi"))
        oi_drift = (new_oi / old_oi - 1.0) if old_oi > 0 and new_oi > 0 else 0.0
        long_drift = safe_float(last.get("long_score")) - safe_float(first.get("long_score"))
        short_drift = safe_float(last.get("short_score")) - safe_float(first.get("short_score"))
        momentum_map[sym] = {
            "samples": len(recs),
            "oi_drift_pct": round(oi_drift * 100, 3),
            "long_score_drift": round(long_drift, 2),
            "short_score_drift": round(short_drift, 2),
        }
    return momentum_map


def load_oi_state() -> dict:
    try:
        data = json.loads(OI_STATE_FILE.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            return data
    except (OSError, ValueError):
        pass
    return {}


# ============================================================
# OI SNAPSHOTS
# ============================================================


def calculate_oi_change(
    market: dict,
    previous_state: dict,
    now: float,
) -> float | None:
    coin = market["coin"]
    current = safe_float(market.get("open_interest"))

    if current <= 0:
        return None

    previous = previous_state.get(coin)

    if not isinstance(previous, dict):
        return None

    old_value = safe_float(previous.get("open_interest"))
    old_time = safe_float(previous.get("timestamp"))

    age = now - old_time
    max_age = max(OI_MAX_AGE_SECONDS, 21600)

    if old_value <= 0:
        return None

    if age < 60 or age > max_age:
        return None

    return current / old_value - 1.0


def update_oi_state(
    markets: list[dict],
    previous_state: dict,
    now: float,
) -> dict:
    updated = dict(previous_state)

    for market in markets:
        coin = market["coin"]
        oi = safe_float(market.get("open_interest"))

        if oi <= 0:
            continue

        updated[coin] = {
            "open_interest": oi,
            "timestamp": now,
        }

    cutoff = now - 7 * 24 * 60 * 60

    return {
        coin: value
        for coin, value in updated.items()
        if isinstance(value, dict)
        and safe_float(value.get("timestamp")) >= cutoff
    }


# ============================================================
# UNIVERSE AND DEEP-SCAN SELECTION
# ============================================================

# Ưu tiên nhóm thanh khoản tốt & mid-alt có sóng bền, hạn chế meme thanh khoản ảo
MID_ALT_MIN_VOLUME_USD = float(os.getenv("SCANNER_MID_ALT_MIN_VOLUME_USD", "1500000"))
MID_ALT_MAX_VOLUME_USD = float(os.getenv("SCANNER_MID_ALT_MAX_VOLUME_USD", "100000000"))
MID_ALT_SLOTS = int(os.getenv("SCANNER_MID_ALT_SLOTS", "12"))

MEME_COINS = {
    c.strip().upper()
    for c in os.getenv(
        "SCANNER_MEME_COINS",
        "PEPE,DOGE,AI,WIF,BONK,FARTCOIN,TRUMP,PUMP,MYRO,POPCAT,MEW,BRETT,FLOKI,PNUT,BANANA,SPX,PENGU,BOME,NEIRO,",
    ).split(",")
    if c.strip()
}
MEME_MIN_VOLUME_USD = float(os.getenv("SCANNER_MEME_MIN_VOLUME_USD", "3500000"))
MEME_SLOTS = int(os.getenv("SCANNER_MEME_SLOTS", "3"))


def _calc_surge_bonus(row: dict) -> float:
    """Tính điểm thưởng gia tốc dòng tiền thực tế + phạt bẫy bơm xả/thanh khoản ảo."""
    scores = row.get("scores") or {}
    feats = row.get("features") or {}
    tf = feats.get("timeframes") or {}
    micro = row.get("microstructure") or feats.get("microstructure") or {}

    direction = str(scores.get("direction") or "").upper()
    tier = str(row.get("tier") or "LARGE").upper()

    t1m = safe_float((tf.get("1m") or {}).get("trend"))
    t5m = safe_float((tf.get("5m") or {}).get("trend"))

    ob_imb = safe_float(scores.get("orderbook_imbalance"))
    vol_ratio = safe_float(
        scores.get("volume_ratio_confirmation")
        or feats.get("volume_ratio_confirmation")
        or (tf.get("15m") or {}).get("volume_ratio")
    )
    oi_chg = safe_float(row.get("oi_change"))
    taker_buy_pct = safe_float(micro.get("taker_buy_pct"), 0.5)

    bonus = 0.0

    # 1. Thưởng khi volume duy trì bền bỉ trên trung bình
    if vol_ratio >= 2.2:
        bonus += 11.0
    elif vol_ratio >= 1.5:
        bonus += 7.0
    elif vol_ratio >= 1.15:
        bonus += 3.0

    # 2. Thưởng khi đồng thuận ngắn hạn + sổ lệnh L2
    if direction == "LONG":
        if t1m > 0 and t5m > 0:
            bonus += 5.0
        if ob_imb >= 0.22:
            bonus += 8.0
        elif ob_imb >= 0.14:
            bonus += 4.0

        if taker_buy_pct >= 0.60:
            bonus += 7.0
        elif taker_buy_pct <= 0.44:
            bonus -= 12.0  # Cảnh báo bull-trap

        if oi_chg >= 0.015:
            bonus += 6.0
        elif oi_chg <= -0.02:
            bonus -= 6.0

    elif direction == "SHORT":
        if t1m < 0 and t5m < 0:
            bonus += 5.0
        if ob_imb <= -0.22:
            bonus += 8.0
        elif ob_imb <= -0.14:
            bonus += 4.0

        if taker_buy_pct <= 0.40:
            bonus += 7.0
        elif taker_buy_pct >= 0.56:
            bonus -= 12.0  # Cảnh báo bear-trap

        if oi_chg >= 0.015:
            bonus += 6.0
        elif oi_chg <= -0.02:
            bonus -= 6.0

    # Chỉ thưởng thêm cho MID_ALT khi có dòng tiền thực sự
    if tier == "MID_ALT" and vol_ratio >= 1.35 and abs(ob_imb) >= 0.15 and bonus > 0:
        bonus += 3.0

    return round(bonus, 2)


BLOCKED_SCAN_COINS = {"KPEPE"}


def _extract_row_vol_ratio(row: dict) -> float:
    """Ưu tiên volume bền bỉ ở khung 5m/15m/1h thay vì bị đánh lừa bởi 1 cây nến 1m giật ảo."""
    scores = row.get("scores") or {}
    feats = row.get("features") or {}
    tf = feats.get("timeframes") or {}

    v_conf = safe_float(scores.get("volume_ratio_confirmation") or feats.get("volume_ratio_confirmation"))
    if v_conf > 0:
        return v_conf

    ratios = [
        safe_float((tf.get(k) or {}).get("volume_ratio"))
        for k in ("5m", "15m", "1h")
        if safe_float((tf.get(k) or {}).get("volume_ratio")) > 0
    ]
    if ratios:
        return sum(ratios) / len(ratios)
    return 1.0


def _passes_trend_and_flow_gate(row: dict) -> tuple[bool, str]:
    """
    Cổng lọc xu hướng thực tế trước khi gửi sang Hội đồng AI:
    1. Đồng thuận khung 15m và 1h cùng chiều (chống phân kỳ như FARTCOIN).
    2. Volume đa khung bền bỉ >= MIN_SCAN_VOL_RATIO (chống rướn ảo 1 cây nến như PUMP).
    3. Không mua/bán đuổi khi giá đã chạy quá xa hoặc RSI quá nóng.
    4. Dòng tiền chủ động (Taker) không đi ngược chiều lệnh.
    """
    scores = row.get("scores") or {}
    feats = row.get("features") or {}
    tf = feats.get("timeframes") or {}
    tf_sigs = scores.get("timeframe_signals") or {}
    micro = row.get("microstructure") or {}

    direction = str(scores.get("direction") or "").upper()
    if direction not in ("LONG", "SHORT"):
        return False, "NO_DIRECTION"

    sig_5m = safe_float(tf_sigs.get("5m"))
    sig_15m = safe_float(tf_sigs.get("15m"))
    sig_1h = safe_float(tf_sigs.get("1h"))
    rsi_ref = safe_float(scores.get("rsi_reference"), 50.0)
    vol_ratio = _extract_row_vol_ratio(row)
    taker_valid = bool(micro.get("valid"))
    taker_buy = safe_float(micro.get("taker_buy_pct"), 0.5)
    trend_15m = abs(safe_float((tf.get("15m") or {}).get("trend")))

    if vol_ratio < MIN_SCAN_VOL_RATIO:
        return False, f"WEAK_SUSTAINED_VOL({vol_ratio:.2f}<{MIN_SCAN_VOL_RATIO})"

    vol_5m = safe_float((tf.get("5m") or {}).get("volume_ratio"), 1.0)
    if vol_5m < 0.75:
        return False, f"DEAD_RECENT_5M_VOL({vol_5m:.2f}<0.75)"

    vol_1m = safe_float((tf.get("1m") or {}).get("volume_ratio"), 1.0)
    if vol_1m < 0.65:
        return False, f"DEAD_RECENT_1M_VOL({vol_1m:.2f}<0.65)"

    ob_imb = safe_float(scores.get("orderbook_imbalance"), 0.0)
    if direction == "LONG" and ob_imb < -0.15:
        return False, f"HEAVY_SELL_WALL_OB({ob_imb:+.2f}<-0.15)"
    if direction == "SHORT" and ob_imb > 0.15:
        return False, f"HEAVY_BUY_WALL_OB({ob_imb:+.2f}>+0.15)"
    
    # Chống mua đuổi khi giá đã chạy quá xa nền 15m (> 4.5%)
    if trend_15m > 0.035:
        return False, f"OVEREXTENDED_15M({trend_15m*100:.2f}%)"

    if direction == "LONG":
        if sig_15m < MIN_HTF_ALIGNMENT or sig_1h < MIN_HTF_ALIGNMENT:
            return False, f"HTF_NOT_ALIGNED_LONG(15m={sig_15m:+.2f},1h={sig_1h:+.2f})"
        if sig_5m < -0.05:
            return False, f"PULLBACK_AGAINST_5M({sig_5m:+.2f})"
        if rsi_ref > 74.0:
            return False, f"OVERBOUGHT_RSI({rsi_ref:.1f})"
        if taker_valid and taker_buy < 0.48:
            return False, f"WEAK_TAKER_BUY({taker_buy*100:.1f}%)"

    elif direction == "SHORT":
        if sig_15m > -MIN_HTF_ALIGNMENT or sig_1h > -MIN_HTF_ALIGNMENT:
            return False, f"HTF_NOT_ALIGNED_SHORT(15m={sig_15m:+.2f},1h={sig_1h:+.2f})"
        if sig_5m > 0.05:
            return False, f"BOUNCE_AGAINST_5M({sig_5m:+.2f})"
        if rsi_ref < 26.0:
            return False, f"OVERSOLD_RSI({rsi_ref:.1f})"
        if taker_valid and taker_buy > 0.52:
            return False, f"STRONG_TAKER_ABSORB({taker_buy*100:.1f}%)"

    return True, "OK"


def rank_candidates(rows: list[dict]) -> tuple[list, list, list]:
    momentum_map = load_recent_snapshot_momentum(window_seconds=3600)

    valid = []
    for row in rows:
        if not row.get("passed_quality"):
            continue
        sym = str(row.get("symbol") or row.get("coin") or "").upper().split("/")[0].split("-")[0]
        if sym in BLOCKED_SCAN_COINS:
            continue

        # Áp dụng cổng lọc xu hướng bền vững & dòng tiền thật
        gate_ok, gate_reason = _passes_trend_and_flow_gate(row)
        if not gate_ok:
            row["gate_rejection"] = gate_reason
            continue

        bonus = _calc_surge_bonus(row)
        mom = momentum_map.get(f"{sym}/USD") or momentum_map.get(sym) or {}
        if mom.get("samples", 0) >= 2:
            oi_drift = safe_float(mom.get("oi_drift_pct"))
            if oi_drift > 0.3:
                bonus += min(oi_drift * 1.5, 4.0)
            direction = (row.get("scores") or {}).get("direction")
            if direction == "LONG" and safe_float(mom.get("long_score_drift")) > 2.0:
                bonus += 2.5
            elif direction == "SHORT" and safe_float(mom.get("short_score_drift")) > 2.0:
                bonus += 2.5

        row["surge_bonus"] = round(bonus, 2)
        if bonus < -2.0:
            row["gate_rejection"] = f"NEGATIVE_FLOW_BONUS({bonus})"
            continue

        valid.append(row)

    long_rows = [
        row for row in valid
        if row["scores"]["direction"] == "LONG"
    ]

    short_rows = [
        row for row in valid
        if row["scores"]["direction"] == "SHORT"
    ]

    watchlist = [
        row for row in rows
        if row.get("passed_quality") and row.get("status") == "WATCHLIST"
    ]

    long_rows.sort(
        key=lambda x: (
            x["scores"]["long_score"] + x.get("surge_bonus", 0.0),
            x["quality"]["quality_score"],
        ),
        reverse=True,
    )

    short_rows.sort(
        key=lambda x: (
            x["scores"]["short_score"] + x.get("surge_bonus", 0.0),
            x["quality"]["quality_score"],
        ),
        reverse=True,
    )

    watchlist.sort(
        key=lambda x: max(
            x["scores"]["long_score"],
            x["scores"]["short_score"],
        ),
        reverse=True,
    )

    return (
        long_rows[:TOP_N_PER_SIDE],
        short_rows[:TOP_N_PER_SIDE],
        watchlist[:20],
    )


def select_deep_scan_markets(
    markets: list[dict],
) -> tuple[list[dict], list[dict]]:
    eligible = []
    rejected = []

    for market in markets:
        coin = str(market.get("coin") or "")
        base_upper = str(market.get("base_coin") or coin).upper()
        volume = safe_float(market.get("day_volume_usd"))
        price = safe_float(market.get("mark_price"))
        prev_price = safe_float(market.get("previous_day_price"))
        oi_usd = safe_float(market.get("open_interest_usd") or market.get("oi_usd"))
        funding = abs(safe_float(market.get("funding")))

        reasons = []
        if not coin:
            reasons.append("MISSING_MARKET_ID")
        if base_upper in BLOCKED_SCAN_COINS:
            reasons.append("BLOCKED_ASSET")
        if ":" in coin:
            reasons.append("SKIP_HIP3_MARKET")
        if price <= 0:
            reasons.append("INVALID_MARK_PRICE")
        if volume < MIN_DAY_VOLUME_USD:
            reasons.append("DAY_VOLUME_BELOW_DISCOVERY_FLOOR")

        if reasons:
            rejected.append({
                "coin": coin,
                "day_volume_usd": volume,
                "reasons": reasons,
            })
            continue

        ret_24h = abs(price / prev_price - 1.0) if prev_price > 0 else 0.0
        abs_ret_24h = abs(ret_24h)

        # Cân bằng giữa thanh khoản sâu và biến động có xu hướng (tránh coin giật ảo thanh khoản mỏng)
        ratio_score = math.log10(max(volume, 1.0)) - math.log10(max(MIN_DAY_VOLUME_USD, 1.0))
        move_score = min(abs(ret_24h), 0.35) * 24.0
        
        # Sóng bơm/xả từ cá mập/KOL luôn đẩy tỷ lệ xoay vòng Volume/OI tăng đột biến
        turnover_bonus = min(volume / max(oi_usd, 1.0), 8.0) * 0.85 if oi_usd > 0 else 0.0
        funding_bonus = min(funding * 10000.0, 3.0) * 0.35

        priority = ratio_score * 0.35 + move_score + turnover_bonus + funding_bonus

        eligible.append({
            "market": market,
            "volume": volume,
            "abs_change_24h": abs_ret_24h,
            "priority": priority,
        })

    limit = max(1, MAX_DETAILED_MARKETS)

    def _is_meme(item: dict) -> bool:
        base = str(item["market"].get("base_coin") or item["market"].get("coin") or "").upper()
        return base in MEME_COINS and item["volume"] >= MEME_MIN_VOLUME_USD

    meme = sorted(
        [i for i in eligible if _is_meme(i)],
        key=lambda x: x["priority"],
        reverse=True,
    )[:min(MEME_SLOTS, limit)]
    meme_ids = {id(i) for i in meme}

    mid_room = max(0, limit - len(meme))
    mid_alt = sorted(
        [
            i for i in eligible
            if id(i) not in meme_ids
            and MID_ALT_MIN_VOLUME_USD <= i["volume"] <= MID_ALT_MAX_VOLUME_USD
        ],
        key=lambda x: x["priority"],
        reverse=True,
    )[:min(MID_ALT_SLOTS, mid_room)]
    mid_ids = {id(i) for i in mid_alt}

    large_slots = max(0, limit - len(meme) - len(mid_alt))
    taken = meme_ids | mid_ids
    large = sorted(
        [i for i in eligible if id(i) not in taken],
        key=lambda x: x["priority"],
        reverse=True,
    )[:large_slots]

    selected = []
    for tier, group in (("LARGE", large), ("MID_ALT", mid_alt), ("MEME", meme)):
        for item in group:
            item["market"]["tier"] = tier
            selected.append(item["market"])

    return selected[:limit], rejected


# ============================================================
# DATA QUALITY
# ============================================================


def check_freshness(
    feature: dict,
    timeframe: str,
    now_ms: float,
) -> bool:
    close_time = safe_float(feature.get("last_candle_close_time"))

    if close_time <= 0:
        return False

    max_age = INTERVAL_MS[timeframe] * 3 + 60_000

    return -5_000 <= now_ms - close_time <= max_age


def assess_quality(
    market: dict,
    features: dict,
    now_ms: float,
) -> dict:
    reasons = []
    warnings = []

    timeframes = features.get("timeframes", {})
    book = features.get("book", {})

    required = ("15m", "1h")

    for timeframe in required:
        row = timeframes.get(timeframe, {})

        if not row.get("valid"):
            reasons.append(f"MISSING_{timeframe.upper()}_DATA")
            continue

        if not check_freshness(row, timeframe, now_ms):
            reasons.append(f"STALE_{timeframe.upper()}_DATA")

        if row.get("has_gaps"):
            warnings.append(f"{timeframe.upper()}_DATA_GAPS")

    one_minute = timeframes.get("1m", {})

    if not one_minute.get("valid"):
        warnings.append("OPTIONAL_1M_DATA_UNAVAILABLE")

    elif not check_freshness(one_minute, "1m", now_ms):
        warnings.append("OPTIONAL_1M_DATA_STALE")

    elif one_minute.get("has_gaps"):
        warnings.append("OPTIONAL_1M_DATA_GAPS")

    tier = str(market.get("tier") or "LARGE").upper()
    max_spread_limit = ALT_MAX_SPREAD_BPS if tier in ("MID_ALT", "MEME") else MAX_SPREAD_BPS
    min_depth_limit = ALT_MIN_DEPTH_10BPS_USD if tier in ("MID_ALT", "MEME") else MIN_DEPTH_10BPS_USD

    if not book.get("book_valid"):
        reasons.append("INVALID_ORDERBOOK")

    spread_raw = book.get("spread_bps")
    spread: float | None = None
    if spread_raw is None:
        reasons.append("MISSING_SPREAD")
    else:
        spread = safe_float(spread_raw, default=-1.0)
        if spread < 0:
            reasons.append("INVALID_SPREAD")
        elif spread > max_spread_limit:
            reasons.append("SPREAD_TOO_WIDE")

    depth = max(0.0, safe_float(book.get("depth_10bps_usd")))
    if depth < min_depth_limit:
        reasons.append("INSUFFICIENT_10BPS_DEPTH")

    volume = max(0.0, safe_float(market.get("day_volume_usd")))

    spread_score = 0.0

    if spread is not None and max_spread_limit > 0:
        spread_score = clamp(
            1.0 - safe_float(spread) / max_spread_limit,
            0.0,
            1.0,
        )

    depth_score = clamp(
        math.log10(
            max(depth, 1.0) / max(min_depth_limit, 1.0) + 1
        ) / 1.5,
        0.0,
        1.0,
    )

    volume_score = clamp(
        math.log10(
            max(volume, 1.0) / max(MIN_DAY_VOLUME_USD, 1.0) + 1
        ) / 1.5,
        0.0,
        1.0,
    )

    timeframe_quality_weights = {
        "1m": 0.08,
        "5m": 0.16,
        "15m": 0.34,
        "1h": 0.38,
    }

    completeness = 0.0

    for timeframe, weight in timeframe_quality_weights.items():
        row = timeframes.get(timeframe, {})

        if (
            row.get("valid")
            and check_freshness(row, timeframe, now_ms)
        ):
            completeness += weight

    quality_score = (
        30.0 * spread_score
        + 30.0 * depth_score
        + 20.0 * volume_score
        + 20.0 * completeness
    )

    if quality_score < MIN_QUALITY_SCORE:
        reasons.append("QUALITY_SCORE_TOO_LOW")

    return {
        "quality_score": round(quality_score, 2),
        "spread_bps": (
            round(safe_float(spread), 4)
            if spread is not None else None
        ),
        "depth_10bps_usd": round(depth, 2),
        "day_volume_usd": round(volume, 2),
        "data_completeness": round(completeness, 2),
        "passed": not reasons,
        "reasons": reasons,
        "warnings": warnings,
    }


# ============================================================
# DIRECTIONAL FEATURES
# ============================================================


def timeframe_direction(row: dict, timeframe: str) -> float:
    if not row.get("valid"):
        return 0.0

    trend = safe_float(row.get("trend"))
    momentum = safe_float(row.get("momentum_10"))

    trend_signal = normalized(
        trend,
        TIMEFRAME_TREND_SCALES[timeframe],
    )

    momentum_signal = normalized(
        momentum,
        TIMEFRAME_MOMENTUM_SCALES[timeframe],
    )

    if timeframe in ("1m", "5m"):
        return clamp(0.40 * trend_signal + 0.60 * momentum_signal)
    else:
        return clamp(0.60 * trend_signal + 0.40 * momentum_signal)


def directional_composite(features: dict) -> tuple[float, dict]:
    timeframes = features.get("timeframes", {})

    components = {}
    total_weight = 0.0
    composite = 0.0

    for timeframe, weight in TIMEFRAME_WEIGHTS.items():
        row = timeframes.get(timeframe, {})

        usable = (
            row.get("valid")
            and not row.get("is_stale", False)
        )

        if not usable:
            components[timeframe] = None
            continue

        signal = timeframe_direction(row, timeframe)

        components[timeframe] = round(signal, 4)

        composite += signal * weight
        total_weight += weight

    if total_weight <= 0:
        return 0.0, components

    return clamp(composite / total_weight), components


# ============================================================
# LONG AND SHORT SCORING
# ============================================================


def fetch_live_taker_flow(coin: str, lookback_ms: int = 300_000) -> dict:
    """Kéo trực tiếp giao dịch khớp lệnh thật (recentTrades) từ Hyperliquid để đo Taker Buy/Sell Delta."""
    import urllib.request

    clean_coin = str(coin or "").split(":")[-1].strip()
    try:
        req = urllib.request.Request(
            "https://api.hyperliquid.xyz/info",
            data=json.dumps({"type": "recentTrades", "coin": clean_coin}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=6) as resp:
            trades = json.loads(resp.read().decode("utf-8"))
    except Exception:
        trades = []

    if not isinstance(trades, list) or not trades:
        return {"valid": False, "taker_buy_pct": 0.5, "net_delta_usd": 0.0, "trade_count": 0}

    now_ms = int(time.time() * 1000)
    cutoff = now_ms - lookback_ms
    whale_buy_usd = 0.0
    whale_sell_usd = 0.0
    buy_usd = 0.0
    sell_usd = 0.0
    count = 0

    for t in trades:
        ts = int(t.get("time") or 0)
        if ts < cutoff:
            continue
        px = safe_float(t.get("px"))
        sz = safe_float(t.get("sz"))
        notional = px * sz
        if notional <= 0:
            continue
        side = str(t.get("side") or "").upper()
        if notional >= 1000.0:
            if side == "B":
                whale_buy_usd += notional
            elif side == "A":
                whale_sell_usd += notional
        if side == "B":
            buy_usd += notional
        elif side == "A":
            sell_usd += notional
        count += 1

    total_usd = buy_usd + sell_usd
    if total_usd <= 0:
        return {"valid": False, "taker_buy_pct": 0.5, "net_delta_usd": 0.0, "whale_net_usd": 0.0, "trade_count": count}

    return {
        "valid": True,
        "taker_buy_pct": round(buy_usd / total_usd, 4),
        "net_delta_usd": round(buy_usd - sell_usd, 2),
        "whale_net_usd": round(whale_buy_usd - whale_sell_usd, 2),
        "buy_usd": round(buy_usd, 2),
        "sell_usd": round(sell_usd, 2),
        "trade_count": count,
    }


def calculate_direction_scores(
    market: dict,
    features: dict,
    oi_change_pct: float | None,
) -> dict:
    composite, timeframe_signals = directional_composite(features)

    timeframes = features.get("timeframes", {})
    book = features.get("book", {})
    micro = features.get("microstructure") or {}

    imbalance = clamp(safe_float(book.get("imbalance_usd")))
    funding = safe_float(market.get("funding"))
    funding_signal = clamp(funding / 0.00045)

    # Đo độ bền khối lượng đa khung (5m, 15m, 1h) thay vì chỉ nhìn 1m dễ bị giật ảo
    volume_ratios = [
        safe_float(timeframes.get(tf, {}).get("volume_ratio"))
        for tf in ("5m", "15m", "1h")
        if timeframes.get(tf, {}).get("valid") and safe_float(timeframes.get(tf, {}).get("volume_ratio")) > 0
    ]
    volume_ratio = sum(volume_ratios) / len(volume_ratios) if volume_ratios else 1.0
    volume_bonus = min(8.0, max(0.0, (volume_ratio - 1.0) * 4.0))

    long_score = 50.0 + 30.0 * composite
    short_score = 50.0 - 30.0 * composite

    # Orderbook imbalance
    long_score += 9.0 * imbalance
    short_score -= 9.0 * imbalance

    # Funding
    long_score -= 5.0 * funding_signal
    short_score += 5.0 * funding_signal

    # Volume bonus theo chiều xu hướng bền vững
    if composite > 0.05:
        long_score += volume_bonus
    elif composite < -0.05:
        short_score += volume_bonus

    # Phạt nhẹ nếu volume đa khung quá yếu (< 0.85x)
    if volume_ratio < 0.85:
        penalty = (0.85 - volume_ratio) * 12.0
        long_score -= penalty
        short_score -= penalty

    # Taker Flow thực tế từ recentTrades
    taker_valid = bool(micro.get("valid"))
    taker_buy_pct = safe_float(micro.get("taker_buy_pct"), 0.5)
    if taker_valid:
        taker_skew = clamp((taker_buy_pct - 0.5) / 0.25)
        long_score += 8.0 * taker_skew
        short_score -= 8.0 * taker_skew

    # Dòng tiền cá mập
    whale_net = safe_float(micro.get("whale_net_usd"))
    if taker_valid and abs(whale_net) >= 15000.0:
        whale_bonus = min(4.0, (abs(whale_net) / 50000.0) * 4.0)
        if whale_net > 0:
            long_score += whale_bonus
        else:
            short_score += whale_bonus

    # RSI extreme
    rsi_5m = safe_float(timeframes.get("5m", {}).get("rsi14"), 50.0)
    rsi_15m = safe_float(timeframes.get("15m", {}).get("rsi14"), 50.0)
    rsi_reference = (rsi_5m + rsi_15m) / 2.0

    if rsi_reference > 76:
        long_score -= 9.0
    elif rsi_reference > 70:
        long_score -= 4.0

    if rsi_reference < 24:
        short_score -= 9.0
    elif rsi_reference < 30:
        short_score -= 4.0

    # Bơm/xả 1m: chỉ thưởng khi khung 15m/1h đã đồng thuận
    sig_15m = safe_float(timeframe_signals.get("15m"))
    sig_1h = safe_float(timeframe_signals.get("1h"))
    one_min = features.get("one_minute") or timeframes.get("1m") or {}
    one_minute_label = one_min.get("bom_xa_label") or "TRUNG_TINH"

    if one_minute_label == "BOM_MANH" and rsi_reference <= 70 and sig_15m > 0 and sig_1h > 0:
        if not taker_valid or taker_buy_pct >= 0.56:
            long_score += 5.0
            short_score -= 2.0
        else:
            long_score -= 4.0
    elif one_minute_label == "XA_MANH" and rsi_reference >= 30 and sig_15m < 0 and sig_1h < 0:
        if not taker_valid or taker_buy_pct <= 0.44:
            short_score += 5.0
            long_score -= 2.0
        else:
            short_score -= 4.0

    # OI confirmation
    oi_confirmation = 0.0
    if oi_change_pct is not None:
        oi_confirmation = clamp(oi_change_pct / 0.03)
        if composite > 0 and oi_confirmation > 0:
            long_score += min(6.0, oi_confirmation * 6.0)
        elif composite < 0 and oi_confirmation > 0:
            short_score += min(6.0, oi_confirmation * 6.0)

    long_score = clamp(long_score, 0.0, 100.0)
    short_score = clamp(short_score, 0.0, 100.0)

    if long_score >= MIN_DIRECTION_SCORE and (long_score - short_score) >= MIN_DIRECTION_GAP:
        direction = "LONG"
    elif short_score >= MIN_DIRECTION_SCORE and (short_score - long_score) >= MIN_DIRECTION_GAP:
        direction = "SHORT"
    else:
        direction = "WATCH"

    return {
        "direction": direction,
        "long_score": round(long_score, 2),
        "short_score": round(short_score, 2),
        "direction_gap": round(abs(long_score - short_score), 2),
        "directional_composite": round(composite, 4),
        "timeframe_signals": timeframe_signals,
        "taker_buy_pct": round(taker_buy_pct, 4),
        "net_taker_delta_usd": safe_float(micro.get("net_delta_usd")),
        "whale_net_usd": safe_float(micro.get("whale_net_usd")),
        "volume_ratio_confirmation": round(volume_ratio, 4),
        "rsi_reference": round(rsi_reference, 2),
        "funding": funding,
        "oi_change_pct": round(oi_change_pct * 100, 4) if oi_change_pct is not None else None,
        "oi_confirmation": round(oi_confirmation, 4),
        "orderbook_imbalance": round(imbalance, 4),
        "one_minute_label": one_minute_label,
    }


# ============================================================
# CANDIDATE ANALYSIS
# ============================================================


def analyze_market(
    market: dict,
    previous_oi: dict,
    now: float,
) -> dict:
    coin = str(market["coin"])

    features = compute_market_features(coin)
    features["microstructure"] = fetch_live_taker_flow(coin)

    oi_change = calculate_oi_change(
        market,
        previous_oi,
        now,
    )

    quality = assess_quality(
        market,
        features,
        now * 1000,
    )

    scores = calculate_direction_scores(
        market,
        features,
        oi_change,
    )

    row = {
        "symbol": coin,
        "dex": market.get("dex") or "native",
        "is_native": bool(market.get("is_native")),
        "mark_price": safe_float(market.get("mark_price")),
        "day_volume_usd": safe_float(
            market.get("day_volume_usd")
        ),
        "open_interest": safe_float(
            market.get("open_interest")
        ),
        "previous_day_price": safe_float(
            market.get("previous_day_price")
        ),
        "funding": safe_float(market.get("funding")),
        "tier": market.get("tier", "LARGE"),
        "oi_change": oi_change,
        "microstructure": features["microstructure"],
        "quality": quality,
        "scores": scores,
        "features": features,
        "analyzed_at": utc_now(),
    }

    row["passed_quality"] = quality["passed"]

    if not quality["passed"]:
        row["status"] = "REJECTED"
        row["rejection_reasons"] = quality["reasons"]

    elif scores["direction"] == "LONG":
        row["status"] = "LONG_CANDIDATE"
        row["rejection_reasons"] = []

    elif scores["direction"] == "SHORT":
        row["status"] = "SHORT_CANDIDATE"
        row["rejection_reasons"] = []

    elif max(
        scores["long_score"],
        scores["short_score"],
    ) >= WATCHLIST_MIN_SCORE:
        row["status"] = "WATCHLIST"
        row["rejection_reasons"] = []

    else:
        row["status"] = "NO_CLEAR_DIRECTION"
        row["rejection_reasons"] = [
            "DIRECTIONAL_SCORE_BELOW_WATCHLIST_THRESHOLD"
        ]

    return row


# ============================================================
# CANDIDATE & REPORTING
# ============================================================


def format_candidate_line(rank: int, row: dict, direction: str) -> str:
    scores = row["scores"]
    quality = row["quality"]

    score = (
        scores["long_score"]
        if direction == "LONG"
        else scores["short_score"]
    )
    oi_str = f"{scores['oi_change_pct']:+.2f}%" if scores.get("oi_change_pct") is not None else "n/a"

    return (
        f"{rank:02d} {row['symbol']}/USD "
        f"direction={direction} "
        f"score={score:.2f} "
        f"long_score={scores['long_score']:.2f} "
        f"short_score={scores['short_score']:.2f} "
        f"mtf_score={score / 100:.4f} "
        f"vr={scores['volume_ratio_confirmation']:.2f} "
        f"ob={scores['orderbook_imbalance']:+.2f} "
        f"taker_buy={scores['taker_buy_pct']*100:.1f}% "
        f"whale=${scores.get('whale_net_usd', 0.0):+,.0f} "
        f"oi_chg={oi_str} "
        f"vol24h=${row['day_volume_usd']:,.0f} "
        f"spread={quality['spread_bps']:.3f} "
        f"depth10bps=${quality['depth_10bps_usd']:,.0f}"
    )


def print_report(
    all_rows: list[dict],
    long_rows: list[dict],
    short_rows: list[dict],
    watchlist: list[dict],
    rejected: list[dict],
    discovery_count: int,
    eligible_count: int,
    detailed_count: int,
    discovery_rejected: list[dict],
) -> None:
    print("\n============================================")
    print("HYPERLIQUID LONG / SHORT MARKET SCANNER")
    print("MODE: READ ONLY / PAPER ONLY")
    print("LIVE TRADING: DISABLED")
    print("============================================")

    print(f"MARKETS DISCOVERED: {discovery_count}")
    print(f"MARKETS ABOVE VOLUME FLOOR: {eligible_count}")
    print(f"MARKETS DEEP ANALYZED: {detailed_count}")

    print(
        f"QUALITY PASSED: "
        f"{sum(1 for x in all_rows if x['passed_quality'])}"
    )

    for row in all_rows:
        if not row.get("passed_quality"):
            print(
                f"REJECT_QUALITY {row['symbol']}: "
                f"{','.join(row['quality'].get('reasons', []))}"
            )
        elif row.get("gate_rejection"):
            print(
                f"FILTERED_OUT {row['symbol']}: "
                f"{row['gate_rejection']}"
            )

    if not long_rows and not short_rows:
        print("MARKET_REGIME: CHOPPY_OR_NO_CLEAR_TREND (0 CANDIDATES -> ZERO API CALL)")

    print("\nREJECTED REASONS:")
    print(f"REJECTED: {len(rejected) + len(discovery_rejected)}")

    print("\nTOP LONG CANDIDATES:")

    if not long_rows:
        print("NONE")

    for rank, row in enumerate(long_rows, 1):
        print(format_candidate_line(rank, row, "LONG"))

    print("\nTOP SHORT CANDIDATES:")

    if not short_rows:
        print("NONE")

    for rank, row in enumerate(short_rows, 1):
        print(format_candidate_line(rank, row, "SHORT"))

    print("\nWATCHLIST:")

    for rank, row in enumerate(watchlist, 1):
        print(
            f"{rank:02d} {row['symbol']} "
            f"long={row['scores']['long_score']:.2f} "
            f"short={row['scores']['short_score']:.2f}"
        )

    print("\nREJECTED REASONS:")

    for row in (discovery_rejected + rejected)[:40]:
        print(
            f"REJECT {row.get('coin', row.get('symbol'))}: "
            f"{','.join(row.get('reasons', row.get('rejection_reasons', [])))}"
        )

    compatibility = []

    for row in long_rows + short_rows:
        if row.get("is_native"):
            compatibility.append(row)

    compatibility.sort(
        key=lambda x: max(
            x["scores"]["long_score"],
            x["scores"]["short_score"],
        ),
        reverse=True,
    )

    compatibility = compatibility[:10]

    print("\nTOP CANDIDATES:")

    if not compatibility:
        print("NONE")

    for rank, row in enumerate(compatibility, 1):
        direction = row["scores"]["direction"]
        print(format_candidate_line(rank, row, direction))

    print("NEXT GATE: TRADINGAGENTS PAPER ANALYSIS")


COST_PCT = 0.62


def measure_scanner_outcomes(
    path: Path = SNAPSHOT_FILE,
    horizons_min: tuple[int, ...] = (5, 10, 30),
    tol_min: float = 2.0,
) -> dict:
    if not path.exists():
        print("MEASURE: chưa có snapshot")
        return {}

    recs = [json.loads(l) for l in path.read_text(encoding="utf-8").splitlines() if l.strip()]

    series = defaultdict(list)
    for r in recs:
        if r.get("mark", 0) > 0:
            series[r["symbol"]].append((r["ts"], r["mark"]))
    for sym in series:
        series[sym].sort()

    def price_after(sym: str, t0: float, h: int) -> float | None:
        lo, hi = t0 + h * 60, t0 + (h + tol_min) * 60
        for ts, px in series.get(sym, []):
            if lo <= ts <= hi:
                return px
        return None

    report = {}
    for h in horizons_min:
        picks, base = [], []
        for r in recs:
            if r.get("mark", 0) <= 0:
                continue
            p1 = price_after(r["symbol"], r["ts"], h)
            if p1 is None:
                continue
            raw = (p1 / r["mark"] - 1.0) * 100.0
            base.append((r.get("direction"), raw))
            if r.get("passed") and r.get("direction") in ("LONG", "SHORT"):
                signed = raw if r["direction"] == "LONG" else -raw
                picks.append((r["direction"], signed - COST_PCT))

        if not picks:
            report[h] = {"n": 0}
            continue

        base_long = [raw for _, raw in base]
        base_short = [-raw for _, raw in base]
        pick_long = [s for d, s in picks if d == "LONG"]
        pick_short = [s for d, s in picks if d == "SHORT"]

        def mean(xs):
            return sum(xs) / len(xs) if xs else None

        report[h] = {
            "n": len(picks),
            "n_long": len(pick_long),
            "n_short": len(pick_short),
            "hit_rate": round(sum(1 for _, s in picks if s > 0) / len(picks), 3),
            "mean_net_pct": round(mean([s for _, s in picks]), 3),
            "mean_net_long": round(mean(pick_long), 3) if pick_long else None,
            "mean_net_short": round(mean(pick_short), 3) if pick_short else None,
            "base_mean_long_pct": round(mean(base_long), 3) if base_long else None,
            "base_mean_short_pct": round(mean(base_short), 3) if base_short else None,
        }
        report[h]["edge_pct"] = round(
            report[h]["mean_net_pct"] - (
                (mean(base_long) if pick_long and not pick_short else
                 mean(base_short) if pick_short and not pick_long else
                 mean(base_long)) or 0.0
            ), 3
        )

    for h, rep in report.items():
        print(f"MEASURE h={h}m: {rep}")
    return report


# ============================================================
# MAIN
# ============================================================


def main() -> int:
    started = time.time()
    now = time.time()

    print("HYPERLIQUID MARKET DISCOVERY")
    print("READ ONLY: TRUE")
    print("LIVE ORDERS: DISABLED")

    try:
        markets = discover_perp_markets()
    except Exception as exc:
        print(
            f"FATAL DISCOVERY ERROR: "
            f"{type(exc).__name__}: {exc}"
        )
        return 1

    if not markets:
        print("FATAL: No Hyperliquid perpetual markets discovered")
        return 1

    selected, discovery_rejected = select_deep_scan_markets(
        markets
    )

    eligible_count = len(markets) - len(discovery_rejected)

    print(f"DISCOVERED: {len(markets)}")
    print(f"ELIGIBLE: {eligible_count}")
    print(f"DEEP SCAN SAMPLE: {len(selected)}")

    previous_oi = load_oi_state()

    rows = []
    rejected = []

    for index, market in enumerate(selected, 1):
        coin = market["coin"]

        print(
            f"\n[{index}/{len(selected)}] "
            f"ANALYZING {coin} "
            f"VOL24H=${safe_float(market.get('day_volume_usd')):,.0f}"
        )

        try:
            row = analyze_market(
                market,
                previous_oi,
                now,
            )

            rows.append(row)

            scores = row["scores"]

            print(
                f"RESULT {coin}: "
                f"LONG={scores['long_score']:.2f} "
                f"SHORT={scores['short_score']:.2f} "
                f"QUALITY={row['quality']['quality_score']:.2f} "
                f"STATUS={row['status']}"
            )

            if not row["passed_quality"]:
                rejected.append({
                    "coin": coin,
                    "reasons": row["quality"]["reasons"],
                })

        except Exception as exc:
            message = f"{type(exc).__name__}: {exc}"

            print(f"ANALYSIS ERROR {coin}: {message}")

            rejected.append({
                "coin": coin,
                "reasons": ["ANALYSIS_ERROR"],
                "error": message,
            })

    long_rows, short_rows, watchlist = rank_candidates(rows)
    append_scanner_snapshots(rows)
    updated_oi = update_oi_state(
        markets,
        previous_oi,
        now,
    )

    atomic_json_write(OI_STATE_FILE, updated_oi)

    payload = {
        "schema_version": 1,
        "scanner": "hyperliquid_long_short",
        "generated_at": utc_now(),
        "mode": "READ_ONLY_PAPER",
        "live_trading_enabled": False,
        "universe": {
            "discovered": len(markets),
            "above_volume_floor": eligible_count,
            "deep_analyzed": len(selected),
            "max_deep_scan": MAX_DETAILED_MARKETS,
            "min_day_volume_usd": MIN_DAY_VOLUME_USD,
        },
        "config": {
            "max_spread_bps": MAX_SPREAD_BPS,
            "min_depth_10bps_usd": MIN_DEPTH_10BPS_USD,
            "min_quality_score": MIN_QUALITY_SCORE,
            "min_direction_score": MIN_DIRECTION_SCORE,
            "min_direction_gap": MIN_DIRECTION_GAP,
            "min_scan_vol_ratio": MIN_SCAN_VOL_RATIO,
            "min_htf_alignment": MIN_HTF_ALIGNMENT,
        },
        "summary": {
            "quality_passed": sum(
                1 for row in rows if row.get("passed_quality")
            ),
            "long_candidates": len(long_rows),
            "short_candidates": len(short_rows),
            "watchlist": len(watchlist),
            "rejected": len(rejected) + len(discovery_rejected),
            "analysis_errors": sum(1 for r in rejected if "error" in r),
        },
        "top_long": long_rows,
        "top_short": short_rows,
        "watchlist": watchlist,
        "analyzed_markets": rows,
        "rejected": rejected,
        "discovery_rejected": discovery_rejected,
        "oi_state_file": str(OI_STATE_FILE),
        "duration_seconds": round(time.time() - started, 2),
    }

    atomic_json_write(RESULT_FILE, payload)

    print_report(
        rows,
        long_rows,
        short_rows,
        watchlist,
        rejected,
        len(markets),
        eligible_count,
        len(selected),
        discovery_rejected,
    )

    print(f"\nRESULT FILE: {RESULT_FILE}")
    print(f"OI STATE FILE: {OI_STATE_FILE}")
    print(f"DURATION: {time.time() - started:.1f}s")
    print("LIVE TRADING GATE: DISABLED")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
