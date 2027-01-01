"""Connect the 3s HyperliquidFlowGatekeeper (Gate 1/Gate 2) & Hot-Slot radar to TradingAgents council analysis for paper-only evaluation.

Data sources:
- Hyperliquid perp: 3s WebSocket trades & wallet bursts, l2Book (OBI), HTTP metaAndAssetCtxs (open interest, funding, 24h volume), 1m candle baseline, SQLite 3s flow DB, and the paper outcome evaluator.
- Liquidity & flow context in the prompt: SCAN_INFO (3s/15s/30s Z-score, CVD, whale net flow, OBI, OI%, and rolling 30s flow history).

The pinned TradingAgents council analysis source remains unchanged. BUY=LONG/SELL=SHORT are paper decisions only;
live orders stay disabled.
"""

from pathlib import Path
import re
import json
import math
import os
import re
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from scripts.trading_system.bridge_council import process_council_result
from scripts.flow_gatekeeper import HyperliquidFlowGatekeeper, FlowSignal

# === CẤU HÌNH LỌC ALTCOIN NHỎ ===
SMALL_ALT_VOLUME_USD = 100_000      # volume 24h dưới mức này coi là alt nhỏ
SMALL_ALT_TAKER_BUY = 0.52            # yêu cầu taker buy cao hơn
NORMAL_TAKER_BUY = 0.47

TOP_N = 5
OUT_DIR = Path("tradingagents-council-paper-results")
INTERVAL_MINUTES = 60
INTERVAL_SECONDS = INTERVAL_MINUTES * 60
HYPER_API = "https://api.hyperliquid.xyz/info"
MODEL_USED: dict[str, str] = {} 
CONFIDENCE_USED: dict[str, float] = {}
MAX_SESSION_SECONDS = int(os.getenv("MAX_SESSION_SECONDS", "3900"))  # Mặc định quét live 65 phút mỗi phiên


@dataclass
class Decision:
    rank: int
    symbol: str
    tradingagents_ticker: str
    decision: str
    analyzed_at: str
    entry_time: str | None = None
    entry_price: float | None = None
    outcome_time: str | None = None
    outcome_price: float | None = None
    return_pct: float | None = None
    outcome_status: str = "PENDING"
    error: str | None = None


def hl_coin_from_symbol(symbol: str) -> str:
    """Chuẩn hóa symbol về đúng tên coin trên Hyperliquid."""
    raw = str(symbol or "").strip()

    if not raw:
        raise ValueError("Empty trading symbol")

    # Hỗ trợ BTC/USD và BTC-USD
    base = raw.split("/", 1)[0]
    if "/" not in raw and "-" in base:
        base = base.split("-", 1)[0]

    base = base.strip()

    aliases = {
        "XBT": "BTC",
        "XDG": "DOGE",
    }

    return aliases.get(base.upper(), base)
  

import threading

WATCHLIST_CORE = ["BTC", "ETH", "SOL", "HYPE", "SUI", "AVAX", "LINK", "NEAR", "DOGE", "XRP"]
WHALE_THRESHOLDS = {
    "BTC": 200_000.0,
    "ETH": 150_000.0,
    "SOL": 60_000.0,
    "HYPE": 35_000.0,
}


class HyperliquidMarketRadar:
    """Radar vòng ngoài: Quét toàn bộ mã trên Hyperliquid mỗi 15s để nạp nóng altcoin mới bơm/xả."""
    def __init__(self, gatekeeper: HyperliquidFlowGatekeeper, max_hot_slots: int = 10, poll_interval: float = 15.0):
        self.gatekeeper = gatekeeper
        self.max_hot_slots = max_hot_slots
        self.poll_interval = poll_interval
        self.prev_snapshot: dict[str, tuple[float, float, float]] = {}
        self.latest_day_vol: dict[str, float] = {}  # Lưu volume 24h cho is_small_alt()
        self._stop = threading.Event()

    def start(self):
        threading.Thread(target=self._loop, daemon=True, name="HL-WideRadar").start()

    def stop(self):
        self._stop.set()

    def _loop(self):
        while not self._stop.is_set():
            try:
                self.gatekeeper.cleanup_expired_hot_coins()
                payload = json.dumps({"type": "metaAndAssetCtxs"}).encode("utf-8")
                req = urllib.request.Request(
                    HYPER_API,
                    data=payload,
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=4.0) as resp:
                    data = json.loads(resp.read().decode("utf-8"))

                candidates = []
                for meta, ctx in zip(data[0]["universe"], data[1]):
                    if meta.get("isDelisted"):
                        continue
                    coin = meta["name"]
                    mark_px = float(ctx.get("markPx") or 0.0)
                    prev_day_px = float(ctx.get("prevDayPx") or 0.0)
                    day_vol = float(ctx.get("dayNtlVlm") or 0.0)
                    oi_usd = float(ctx.get("openInterest") or 0.0) * mark_px

                    # Cập nhật volume 24h cho toàn bộ mã để is_small_alt() và Hội đồng đọc chuẩn
                    self.latest_day_vol[coin] = day_vol

                    if mark_px <= 0 or day_vol < 10_000_000.0:
                        continue

                    chg_24h_pct = abs((mark_px - prev_day_px) / prev_day_px) * 100.0 if prev_day_px > 0 else 0.0

                    prev = self.prev_snapshot.get(coin)
                    self.prev_snapshot[coin] = (mark_px, day_vol, oi_usd)
                    if prev is None:
                        # Ngay vòng đầu tiên: nạp sẵn các mã đang có sóng 24h >= 4% và OI >= $3M
                        if chg_24h_pct >= 4.0 and oi_usd >= 3_000_000.0:
                            candidates.append((chg_24h_pct * (day_vol / 1_000_000.0), coin, day_vol))
                        continue

                    prev_px, _, prev_oi = prev
                    px_jump_5s = abs((mark_px - prev_px) / prev_px) * 100.0
                    oi_jump_5s = ((oi_usd - prev_oi) / prev_oi) * 100.0 if prev_oi > 0 else 0.0

                    # Nạp nếu đang thuộc nhóm sóng 24h mạnh (>= 4%) HOẶC vừa có nhịp đẩy 5s (>= 0.22% kèm tăng OI)
                    is_trending_24h = chg_24h_pct >= 4.0 and oi_usd >= 3_000_000.0
                    is_impulse_5s = px_jump_5s >= 0.22 and oi_jump_5s > 0.015

                    if is_trending_24h or is_impulse_5s:
                        score = (chg_24h_pct + px_jump_5s * 10.0) * (day_vol / 1_000_000.0)
                        candidates.append((score, coin, day_vol))

                candidates.sort(reverse=True)
                for _, coin, day_vol in candidates:
                    if len(self.gatekeeper.hot_coin_expiry) >= self.max_hot_slots:
                        break
                    self.gatekeeper.add_hot_coin(coin=coin, day_volume_usd=day_vol)
            except Exception as exc:
                msg = str(exc)
                if "429" in msg or "Too Many Requests" in msg:
                    print("[RADAR WARN] Hyperliquid giới hạn 429, tạm nghỉ 60s để hồi hạn mức...")
                    time.sleep(60.0)
                    continue
                print(f"[RADAR WARN] Lỗi quét Hot-Slot: {exc}")
            time.sleep(max(15.0, float(self.poll_interval)))



SESSION_OPENED_SYMBOLS: set[str] = set()

def _get_open_symbols() -> list[str]:
    """Đọc danh sách vị thế đang mở từ ledger.json theo thời gian thực."""
    ledger_path = os.getenv("LEDGER_FILE") or os.getenv("WATCH_LEDGER") or "paper-ledger-hl/ledger.json"
    try:
        with open(ledger_path, "r", encoding="utf-8") as f:
            ledger_data = json.load(f)
        raw_trades = ledger_data.get("trades")
        if raw_trades is None:
            raw_open = ledger_data.get("open_positions")
            if isinstance(raw_open, dict):
                trades = [
                    {"symbol": k, **(v if isinstance(v, dict) else {}), "status": "open"}
                    for k, v in raw_open.items()
                ]
            elif isinstance(raw_open, list):
                trades = raw_open
            else:
                trades = []
        else:
            trades = raw_trades if isinstance(raw_trades, list) else []

        open_syms = [
            str(t["symbol"])
            for t in trades
            if isinstance(t, dict)
            and str(t.get("status", "")).lower() == "open"
            and t.get("action") != "HOLD"
            and t.get("symbol")
        ]
        expanded = list(open_syms)
        for s in open_syms:
            for variant in (s, s.replace("-", "/"), s.replace("/", "-")):
                if variant and variant not in expanded:
                    expanded.append(variant)
        
        for s in SESSION_OPENED_SYMBOLS:
            if s not in expanded:
                expanded.append(s)

        return expanded
    except Exception:
        return []


def build_flow_scan_line(signal: FlowSignal, day_vol_usd: float = 0.0) -> str:
    """Format dữ liệu dòng tiền 3s + vol24h chuẩn cho Hội đồng, Bridge và is_small_alt()."""
    vol_part = f"vol24h=${day_vol_usd:,.0f} " if day_vol_usd > 0 else ""
    return (
        f"[3S-WHALE-FLOW {signal.trigger_mode}] dir={signal.direction} "
        f"{vol_part}mtf_score={signal.confidence_score:.2f} z30s={signal.z_score_30s:+.2f} "
        f"cvd15s=${signal.cvd_15s_usd:,.0f} cvd30s=${signal.cvd_30s_usd:,.0f} "
        f"oi_chg={signal.oi_change_pct:+.4f}% whales={signal.whale_count}(net=${signal.whale_net_usd:,.0f}) "
        f"smart_wallets={len(signal.smart_wallets_involved)} obi={signal.obi:+.2f}"
    )


BLOCKED_TRADE_ASSETS: set[str] = set()

def is_blocked_asset(symbol: str) -> bool:
    return hl_coin_from_symbol(symbol).upper() in BLOCKED_TRADE_ASSETS


def hyper_post(body: dict):
    req = urllib.request.Request(
        HYPER_API,
        data=json.dumps(body).encode("utf-8"),
        headers={"Content-Type": "application/json", "User-Agent": "TradingAgents/1.0"},
    )
    with urllib.request.urlopen(req, timeout=30) as response:
        return json.load(response)


def hyper_candles(coin: str, interval: str = "1h", count: int = 200):
    ms = {"1m": 60000, "5m": 300000, "15m": 900000, "1h": 3600000, "4h": 14400000, "1d": 86400000}[interval]
    end = int(time.time() * 1000)
    start = end - count * ms
    rows = hyper_post({"type": "candleSnapshot", "req": {"coin": coin, "interval": interval, "startTime": start, "endTime": end}})
    return [
        {"time": r["t"], "open": float(r["o"]), "high": float(r["h"]),
         "low": float(r["l"]), "close": float(r["c"]), "volume": float(r["v"])}
        for r in rows]


def hyper_live_price(symbol: str) -> float:
    """Lấy giá trực tiếp (mid price) thời gian thực từ Hyperliquid API."""
    coin = hl_coin_from_symbol(symbol)
    mids = hyper_post({"type": "allMids"})
    if isinstance(mids, dict) and mids.get(coin) is not None:
        px = float(mids[coin])
        if px > 0:
            return px
    return 0.0

SCAN_INFO = {} 
MAX_LLM_CANDIDATES = int(os.getenv("MAX_LLM_CANDIDATES", "5"))
REQUIRE_DIRECTION = os.getenv("REQUIRE_DIRECTION", "1") == "1"
SCAN_ROWS = {}
REASONS = {}
SHORT_NOTE = (
    "TRADING HORIZON: intraday momentum & trap-reversal perp triggered by 3s-30s Botpro/whale orderflow, "
    "typical hold 15m to 4h (max 12h), structural hard stop -5.0% PnL (3x), breakeven lock at +2.5% PnL. "
    "BUY = LONG, SELL = SHORT, HOLD = no new position. "
    "Combine higher-timeframe structure (15m/1h/RSI) with real-time microstructure (smart_wallets, whale net, CVD 15s/30s, OI flush, L2 OBI): "
    "trade with trend when clean, or execute fast counter-trend trap reversals when smart money/whales absorb liquidity and flip orderflow."
)

SHORT_RULES = (
    "LUẬT TÁC CHIẾN LINH HOẠT CỦA HỘI ĐỒNG (THUẬN SÓNG & LẬT KÈO BẪY CÁ MẬP):\n"
    "1. Nguyên tắc 2 chế độ vào lệnh:\n"
    "   - Chế độ A (Thuận xu hướng): Ưu tiên khi 15m/1h đồng thuận, OI tăng kèm dòng tiền chủ động và RSI 1h chưa kiệt sức.\n"
    "   - Chế độ B (Đánh huyệt / Lật kèo bắt bẫy Bull-Bear Trap): ĐƯỢC PHÉP đánh ngược khung 1h hoặc vào lệnh tại vùng RSI 1h cực đoan (>= 74 hoặc <= 27) khi phát hiện market-maker/cá mập vừa quét thanh khoản (stop-hunt / liquidation) và đảo chiều thực sự:\n"
    "     + Có ví thông minh (`smart_wallets >= 1`) tham gia ngược chiều sóng cũ, HOẶC\n"
    "     + Dòng tiền cá voi 30s (`whale_net`) bùng nổ mạnh (>= 1.3x ngưỡng) kèm `|z30s| >= 2.8`, `CVD 15s` & `CVD 30s` cùng đảo chiều mới, và sổ lệnh `OBI` hấp thụ chặn đứng phe cũ (hoặc `oi_chg < 0` cho thấy phe đuổi đỉnh/đáy vừa bị thanh lý).\n"
    "   - Nếu KHÔNG có bằng chứng bẫy/cá voi đảo chiều mạnh như trên, cấm chặn đầu tàu ngược xu hướng 15m/1h.\n"
    "2. Nhận diện bẫy thanh khoản & dòng tiền (`z30s`, `cvd15s`, `cvd30s`, `oi_chg`, `whales`, `smart_wallets`, `obi`):\n"
    "   - Bẫy Kéo xả / Hụt hơi (Fakeout): Giá giật mạnh nhưng `CVD 15s` đã quay đầu ngược hướng với `CVD 30s` -> trả về HOLD.\n"
    "   - Bẫy Tường hấp thụ (Absorption): Giá đâm vào tường kê dày (`OBI <= -0.45` khi định BUY, hoặc `OBI >= +0.45` khi định SELL) mà cá voi không ăn xuyên qua -> trả về HOLD (hoặc cân nhắc lật kèo nếu cá voi quay xe).\n"
    "3. Kỷ luật đầu ra & Tốc độ phản ứng:\n"
    "   - Trả về HOLD ngay nếu cả `allow_long_abc=False` và `allow_short_abc=False`.\n"
    "   - Bắt buộc viết ít nhất 2 câu phân tích rõ dấu hiệu dòng tiền/bẫy trước khi chốt. `FINAL_DECISION` phải khớp 100% với hướng kết luận trong phần lập luận.\n"
    "   - Chấm `CONFIDENCE` 0.82–0.95 cho các pha lật kèo có `smart_wallets >= 1` hoặc quét thanh lý + cá voi đảo chiều rõ nét."
)


def to_crypto_ticker(symbol: str) -> str:
    base = symbol.split("/", 1)[0].upper()
    base = {"XBT": "BTC", "XDG": "DOGE"}.get(base, base)
    return f"{base}-USD"


def hl_perp_note(symbol: str) -> str:
    row = SCAN_ROWS.get(symbol.replace("-", "/"))
    if not row:
        return ""
    q = row.get("quality", {})
    return (
        f" HYPERLIQUID PERP (the market where the paper trade is recorded): "
        f"24h volume ${row.get('day_volume_usd', 0):,.0f}, "
        f"open interest ${row.get('open_interest', 0) * row.get('mark_price', 0):,.0f}, "
        f"mark price {row.get('mark_price', 0):.6g}, "
        f"funding {row.get('funding', 0):+.5f}, "
        f"spread {q.get('spread_bps', 0)} bps, "
        f"10bps depth ${q.get('depth_10bps_usd', 0):,.0f}, "
        f"tier {row.get('tier', 'LARGE')}."
    )


ACTIVE_GATEKEEPER = None


def _pull_live_flowgate(coin: str) -> dict:
    """Lấy trực tiếp snapshot dòng tiền & giá live mới nhất từ FlowGatekeeper."""
    gk = ACTIVE_GATEKEEPER
    if gk is None:
        return {}
    snap = {}
    for meth in ("get_live_snapshot", "get_coin_snapshot", "get_snapshot", "snapshot", "get_metrics"):
        fn = getattr(gk, meth, None)
        if callable(fn):
            try:
                res = fn(coin)
                if isinstance(res, dict) and res:
                    snap.update(res)
                    break
            except Exception:
                pass
    if not snap:
        for attr in ("latest_metrics", "metrics", "live_state", "coin_state", "states", "flow_state"):
            box = getattr(gk, attr, None)
            if isinstance(box, dict):
                item = box.get(coin) or box.get(coin.upper()) or box.get(f"{coin}/USD")
                if isinstance(item, dict):
                    snap.update(item)
                    break
                elif hasattr(item, "__dict__"):
                    snap.update({k: v for k, v in vars(item).items() if not k.startswith("_")})
                    break
    if snap:
        snap["_source"] = "FLOWGATE_LIVE_3S"
        snap["_fetched_at_ts"] = round(time.time(), 3)
    return snap


def _build_trade_memory_summary(coin_only: str) -> dict:
    """Tổng hợp lịch sử thắng/thua từ trade_memory.json để Hội đồng tự rút kinh nghiệm trước khi vào lệnh."""
    mem_data = _sync_trade_memory()
    closed = mem_data.get("closed_trades") or []
    if not closed:
        return {"total_closed": 0, "note": "Chưa có dữ liệu lịch sử đóng lệnh."}

    now_ts = time.time()
    recent_15 = closed[-15:]
    wins_15 = sum(1 for t in recent_15 if float(t.get("pnl_pct") or 0.0) > 0)
    losses_15 = sum(1 for t in recent_15 if float(t.get("pnl_pct") or 0.0) < 0)
    net_pnl_15 = round(sum(float(t.get("pnl_pct") or 0.0) for t in recent_15), 2)

    # Đếm chuỗi thua liên tiếp gần nhất & lý do cắt lỗ phổ biến
    loss_streak = 0
    for t in reversed(recent_15):
        if float(t.get("pnl_pct") or 0.0) < 0:
            loss_streak += 1
        else:
            break

    reason_counts: dict[str, int] = {}
    for t in recent_15:
        if float(t.get("pnl_pct") or 0.0) < 0:
            rsn = str(t.get("reason") or "UNKNOWN")
            reason_counts[rsn] = reason_counts.get(rsn, 0) + 1

    # Thống kê riêng đồng coin đang xét
    coin_trades = [
        t for t in closed
        if str(t.get("symbol") or t.get("pair") or "").upper().replace("/USD", "") == coin_only
    ]
    coin_recent = coin_trades[-5:]
    coin_wins = sum(1 for t in coin_trades if float(t.get("pnl_pct") or 0.0) > 0)
    coin_losses = sum(1 for t in coin_trades if float(t.get("pnl_pct") or 0.0) < 0)
    coin_net = round(sum(float(t.get("pnl_pct") or 0.0) for t in coin_trades), 2)

    avoid_repeat_side = None
    coin_last_list = []
    for t in coin_recent:
        act = str(t.get("action") or "").upper()
        pnl = round(float(t.get("pnl_pct") or 0.0), 2)
        rsn = str(t.get("reason") or "")
        t_ts = float(t.get("closed_ts") or 0.0)
        mins_ago = int((now_ts - t_ts) / 60) if t_ts > 0 else 9999
        coin_last_list.append({
            "side": act,
            "pnl_pct": pnl,
            "reason": rsn,
            "mins_ago": mins_ago,
        })
        # Nếu mã này vừa cắt lỗ (<= -1.8%) trong vòng 4 tiếng gần đây -> cảnh báo lặp lại cùng chiều
        if pnl <= -1.80 and mins_ago <= 240 and act in {"BUY", "SELL"}:
            avoid_repeat_side = act

    lessons = []
    if loss_streak >= 3:
        lessons.append(f"CẢNH BÁO CHUỖI THUA: Đang thua {loss_streak} lệnh liên tiếp -> siết chặt chọn lọc, chỉ vào kèo có dòng tiền cá voi đồng thuận đa khung.")
    if reason_counts.get("HL_SLOW_BLEED_CUT", 0) + reason_counts.get("HL_STALE_LOSER_CUT", 0) >= 2:
        lessons.append("BÀI HỌC CƯA CHÂN BÀN: Nhiều lệnh gần đây bị dính SLOW_BLEED/STALE_LOSER do thiếu xung lực tiếp diễn -> tránh vào khi volume_ratio yếu hoặc đi ngang.")
    if avoid_repeat_side:
        lessons.append(f"VẾT XE ĐỔ TRÊN {coin_only}: Mã này vừa thua chiều {avoid_repeat_side} trong 4h qua -> không lặp lại {avoid_repeat_side} nếu chưa đảo chiều cấu trúc rõ rệt.")

    return {
        "total_closed": len(closed),
        "global_last_15": {
            "wins": wins_15,
            "losses": losses_15,
            "win_rate_pct": round((wins_15 / len(recent_15)) * 100.0, 1),
            "net_pnl_pct": net_pnl_15,
            "loss_streak": loss_streak,
            "loss_reasons": reason_counts,
        },
        "coin_history": {
            "coin": coin_only,
            "total": len(coin_trades),
            "wins": coin_wins,
            "losses": coin_losses,
            "net_pnl_pct": coin_net,
            "avoid_repeat_side": avoid_repeat_side,
            "last_trades": coin_last_list,
        },
        "lessons": lessons,
    }


def _analyze_n1_vs_n_candles(coin_only: str) -> dict:
    """So sánh nến 1m vừa đóng (N-1) với nến 1m đang chạy (N) để phát hiện râu từ chối & bẫy phá vỡ giả."""
    now_ts = time.time()
    cur_m = (int(now_ts) // 60) * 60
    prev_m = cur_m - 60
    elapsed_n = max(1.0, now_ts - cur_m)

    n1 = None
    n0 = None

    gk = ACTIVE_GATEKEEPER
    if gk is not None and hasattr(gk, "bars"):
        try:
            with gk._lock:
                hist_bars = list(gk.bars.get(coin_only, []))
                cur_bar = gk.current_bar.get(coin_only)
                all_bars = hist_bars + ([cur_bar] if cur_bar is not None else [])
            b_n1 = [b for b in all_bars if prev_m <= b.ts_sec < cur_m]
            b_n0 = [b for b in all_bars if b.ts_sec >= cur_m]
            if len(b_n1) >= 3 and len(b_n0) >= 1:
                n1 = {
                    "o": b_n1[0].open_px,
                    "c": b_n1[-1].close_px,
                    "h": max(b.high_px for b in b_n1 if b.high_px > 0),
                    "l": min(b.low_px for b in b_n1 if b.low_px < float("inf")),
                    "vol": sum(b.total_vol_usd for b in b_n1),
                    "cvd": sum(b.delta_usd for b in b_n1),
                }
                n0 = {
                    "o": b_n0[0].open_px,
                    "c": b_n0[-1].close_px,
                    "h": max(b.high_px for b in b_n0 if b.high_px > 0),
                    "l": min(b.low_px for b in b_n0 if b.low_px < float("inf")),
                    "vol": sum(b.total_vol_usd for b in b_n0),
                    "cvd": sum(b.delta_usd for b in b_n0),
                }
        except Exception:
            n1 = n0 = None

    if n1 is None or n0 is None:
        try:
            rows = hyper_post({
                "type": "candleSnapshot",
                "req": {
                    "coin": coin_only,
                    "interval": "1m",
                    "startTime": int((now_ts - 240) * 1000),
                    "endTime": int(now_ts * 1000),
                },
            })
            if isinstance(rows, list) and len(rows) >= 2:
                rows.sort(key=lambda r: float(r.get("t") or 0))
                r1, r0 = rows[-2], rows[-1]
                n1 = {
                    "o": float(r1["o"]), "c": float(r1["c"]),
                    "h": float(r1["h"]), "l": float(r1["l"]),
                    "vol": float(r1.get("v") or 0) * float(r1["c"]), "cvd": 0.0,
                }
                n0 = {
                    "o": float(r0["o"]), "c": float(r0["c"]),
                    "h": float(r0["h"]), "l": float(r0["l"]),
                    "vol": float(r0.get("v") or 0) * float(r0["c"]), "cvd": 0.0,
                }
        except Exception:
            return {"valid": False}

    if not n1 or not n0 or n1["o"] <= 0 or n0["o"] <= 0:
        return {"valid": False}

    rng_n1 = max(1e-12, n1["h"] - n1["l"])
    upper_wick_n1 = max(0.0, n1["h"] - max(n1["o"], n1["c"])) / rng_n1
    lower_wick_n1 = max(0.0, min(n1["o"], n1["c"]) - n1["l"]) / rng_n1
    mid_body_n1 = (n1["o"] + n1["c"]) / 2.0

    n1_bull = n1["c"] > n1["o"]
    n1_bear = n1["c"] < n1["o"]

    # Bẫy tăng giá (bull trap): N-1 rút râu trên >= 55% HOẶC N-1 xanh nhưng nến N thủng 50% thân N-1 kèm CVD âm
    upper_wick_trap = upper_wick_n1 >= 0.55
    bull_breakout_failed = n1_bull and (n0["c"] < mid_body_n1) and (n0["cvd"] <= 0.0)

    # Bẫy giảm giá (bear trap): N-1 rút râu dưới >= 55% HOẶC N-1 đỏ nhưng nến N bật vượt 50% thân N-1 kèm CVD dương
    lower_wick_trap = lower_wick_n1 >= 0.55
    bear_breakdown_failed = n1_bear and (n0["c"] > mid_body_n1) and (n0["cvd"] >= 0.0)

    vol_pace_ratio = round(((n0["vol"] / elapsed_n) / (n1["vol"] / 60.0)), 2) if n1["vol"] > 0 else 1.0

    return {
        "valid": True,
        "elapsed_n_sec": round(elapsed_n, 1),
        "n1_dir": "UP" if n1_bull else ("DOWN" if n1_bear else "FLAT"),
        "n1_chg_pct": round(((n1["c"] - n1["o"]) / n1["o"]) * 100.0, 3),
        "n0_chg_pct": round(((n0["c"] - n0["o"]) / n0["o"]) * 100.0, 3),
        "upper_wick_n1_pct": round(upper_wick_n1 * 100.0, 1),
        "lower_wick_n1_pct": round(lower_wick_n1 * 100.0, 1),
        "cvd_n1_usd": round(n1["cvd"], 0),
        "cvd_n0_usd": round(n0["cvd"], 0),
        "vol_pace_n0_vs_n1": vol_pace_ratio,
        "upper_wick_trap": upper_wick_trap,
        "lower_wick_trap": lower_wick_trap,
        "bull_breakout_failed": bull_breakout_failed,
        "bear_breakdown_failed": bear_breakdown_failed,
    }


def run_tradingagents(ticker: str, trade_date: str) -> str:
    """Run crypto-native multi-agent council over Hyperliquid market context."""
    from scripts.crypto_council import run_crypto_council
    import re

    norm = ticker.replace("-", "/").strip().upper()
    alt_sym = norm if "/" in norm else f"{norm}/USD"
    coin_only = alt_sym.split("/")[0]

    # Dùng trực tiếp context đầy đủ (identity, 4 hàm note và anti_trap_gate)
    context = _build_rich_council_context(ticker, alt_sym)

    # Bổ sung thêm snapshot dòng tiền live trực tiếp từ FlowGatekeeper nếu có
    live_fg = _pull_live_flowgate(coin_only)
    if live_fg and isinstance(context, dict):
        context["flowgate_live"] = live_fg
        context["candle_transition_15s_5s"] = {
            "vol_15s_usd": live_fg.get("vol_15s"),
            "cvd_15s_usd": live_fg.get("cvd_15s"),
            "vol_5s_usd": live_fg.get("vol_5s"),
            "cvd_5s_usd": live_fg.get("cvd_5s"),
            "px_move_5s_pct": live_fg.get("px_move_5s_pct"),
            "note": "Số liệu 15s cuối nến & 5s đầu nến mới gửi kèm để Hội đồng xét đồng thời trước khi chốt lệnh.",
        }

    # Nối trí nhớ lịch sử giao dịch & cấu trúc nến N-1 vs N cho Hội đồng
    mem_summary = _build_trade_memory_summary(coin_only)
    candle_n1_n = _analyze_n1_vs_n_candles(coin_only)
    if isinstance(context, dict):
        context["trade_memory_insights"] = mem_summary
        context["candle_n1_vs_n"] = candle_n1_n

    res = run_crypto_council(
        symbol=alt_sym,
        trade_date=trade_date,
        market_context=context,
    )
    decision = str(res.get("decision", "HOLD")).strip().upper()
    verdict = str(res.get("judge_verdict", ""))

    # Chốt chặn cứng: chống bắt đỉnh/đáy ngược sóng 15m/1h + bẫy nến N-1 vs N + lặp chiều vừa SL
    try:
        def _norm_dir(val: object) -> str | None:
            s = str(val or "").strip().upper()
            if s in {"UP", "BULL", "BULLISH", "LONG"}:
                return "UP"
            if s in {"DOWN", "BEAR", "BEARISH", "SHORT"}:
                return "DOWN"
            return None

        t15m = t1h = None
        rsi1h: float | None = None

        if isinstance(context, dict):
            gate = context.get("anti_trap_gate") if isinstance(context.get("anti_trap_gate"), dict) else {}
            t15m = _norm_dir(gate.get("tf_15m"))
            t1h = _norm_dir(gate.get("tf_1h"))
            if gate.get("rsi_1h") is not None:
                try:
                    rsi1h = float(gate["rsi_1h"])
                except Exception:
                    pass

        if t15m is None or t1h is None or rsi1h is None:
            raw_ctx = json.dumps(context, ensure_ascii=False) if isinstance(context, dict) else str(context)
            if t15m is None:
                m15 = re.search(r'(?:trend[_]?15m|tf[_]?15m|15m)\s*[:=]\s*["\']?(UP|DOWN|BULL|BEAR|LONG|SHORT)', raw_ctx, re.I)
                if m15:
                    t15m = _norm_dir(m15.group(1))
            if t1h is None:
                m1h = re.search(r'(?:trend[_]?1h|tf[_]?1h|1h)\s*[:=]\s*["\']?(UP|DOWN|BULL|BEAR|LONG|SHORT)', raw_ctx, re.I)
                if m1h:
                    t1h = _norm_dir(m1h.group(1))
            if rsi1h is None:
                m_rsi = re.search(r'(?:rsi[_]?1h|rsi14[_]?1h|RSI\s*1h)\s*[:=]?\s*([0-9]+(?:\.[0-9]+)?)', raw_ctx, re.I)
                if m_rsi:
                    rsi1h = float(m_rsi.group(1))

        veto_msg = ""
        avoid_side = ((mem_summary.get("coin_history") or {}).get("avoid_repeat_side")) if isinstance(mem_summary, dict) else None
        elite_long = int(gate.get("elite_smart_wallets_long") or 0)
        elite_short = int(gate.get("elite_smart_wallets_short") or 0)
        trap_long = int(gate.get("trap_fomo_wallets_long") or 0)
        trap_short = int(gate.get("trap_fomo_wallets_short") or 0)

        if decision in {"SELL", "UNDERWEIGHT"} and t1h == "UP" and t15m != "DOWN" and (rsi1h is None or rsi1h < 74.0) and elite_short == 0:
            rsi_txt = f"{rsi1h:.1f}" if rsi1h is not None else "?"
            veto_msg = f"[Chốt chặn 15m/1h]: VETO SELL ngược sóng 1h=UP (15m={t15m or '?'}, RSI1h={rsi_txt}, elite_short=0)"
        elif decision in {"BUY", "OVERWEIGHT"} and t1h == "DOWN" and t15m != "UP" and (rsi1h is None or rsi1h > 26.0) and elite_long == 0:
            rsi_txt = f"{rsi1h:.1f}" if rsi1h is not None else "?"
            veto_msg = f"[Chốt chặn 15m/1h]: VETO BUY ngược sóng 1h=DOWN (15m={t15m or '?'}, RSI1h={rsi_txt}, elite_long=0)"
        elif decision in {"BUY", "OVERWEIGHT"} and trap_long >= 2 and elite_long == 0:
            veto_msg = f"[Chốt chặn Ví Bẫy]: VETO BUY theo cụm {trap_long} ví FOMO/thua lỗ (elite_long=0)"
        elif decision in {"SELL", "UNDERWEIGHT"} and trap_short >= 2 and elite_short == 0:
            veto_msg = f"[Chốt chặn Ví Bẫy]: VETO SELL theo cụm {trap_short} ví bán tháo/thua lỗ (elite_short=0)"
        elif decision in {"BUY", "OVERWEIGHT"} and avoid_side == "BUY":
            veto_msg = f"[Chốt chặn Trí nhớ]: VETO lặp lại BUY trên {coin_only} (vừa cắt lỗ chiều BUY trong 4h gần đây)"
        elif decision in {"SELL", "UNDERWEIGHT"} and avoid_side == "SELL":
            veto_msg = f"[Chốt chặn Trí nhớ]: VETO lặp lại SELL trên {coin_only} (vừa cắt lỗ chiều SELL trong 4h gần đây)"
        elif decision in {"BUY", "OVERWEIGHT"} and isinstance(candle_n1_n, dict) and candle_n1_n.get("valid"):
            if candle_n1_n.get("upper_wick_trap") or candle_n1_n.get("bull_breakout_failed"):
                veto_msg = (
                    f"[Bộ lọc nến N-1/N]: VETO BUY bẫy đỉnh (râu trên N-1={candle_n1_n.get('upper_wick_n1_pct')}%, "
                    f"CVD_N={candle_n1_n.get('cvd_n0_usd'):+,.0f}$)"
                )
        elif decision in {"SELL", "UNDERWEIGHT"} and isinstance(candle_n1_n, dict) and candle_n1_n.get("valid"):
            if candle_n1_n.get("lower_wick_trap") or candle_n1_n.get("bear_breakdown_failed"):
                veto_msg = (
                    f"[Bộ lọc nến N-1/N]: VETO SELL bẫy đáy (râu dưới N-1={candle_n1_n.get('lower_wick_n1_pct')}%, "
                    f"CVD_N={candle_n1_n.get('cvd_n0_usd'):+,.0f}$)"
                )

        if veto_msg:
            decision = "HOLD"
            verdict = f"{veto_msg}\n{verdict}"
    except Exception:
        pass

    REASONS[ticker] = verdict[:1500]
    print(f"REASON {ticker}: {REASONS[ticker][:600]}")
    return decision


def is_small_alt(symbol: str) -> bool:
    """Nhận diện altcoin nhỏ dựa trên volume 24h từ scanner."""
    scan_line = SCAN_INFO.get(symbol, "") or SCAN_INFO.get(symbol.replace("-", "/"), "") or SCAN_INFO.get(symbol.replace("/", "-"), "")
    # Ví dụ dòng scanner: ... vol24h=$1,234,567 ...
    import re
    m = re.search(r"vol24h=\$([0-9,]+(?:\.[0-9]+)?)", scan_line)
    if not m:
        return False
    try:
        vol = float(m.group(1).replace(",", ""))
        return vol < SMALL_ALT_VOLUME_USD
    except Exception:
        return False
           
def realtime_long_candles(pair: str, resolution: str = "1m", limit: int = 50) -> list[list[float]]:
    """
    Lấy dữ liệu nến ngắn hạn (1m hoặc 15m) bao gồm cả nến đang chạy (real-time) 
    để AI bắt các cú bơm xả hoặc biến động khối lượng đột biến.
    """
    coin = hl_coin_from_symbol(pair)
    # Gọi trực tiếp Hyperliquid với interval ngắn ('1m', '15m', '1h')
    rows = hyper_candles(coin, resolution, limit)

    out = [
        [
            r["time"] / 1000,
            r["open"],
            r["high"],
            r["low"],
            r["close"],
            r["volume"],
        ]
        for r in rows
    ]
    
    # Không loại bỏ nến cuối cùng, giữ lại toàn bộ để bắt sóng real-time mới nhất!
    return out

def realtime_short_candles(pair: str, resolution: str = "1m", limit: int = 100) -> list[list[float]]:
    """
    Lấy dữ liệu nến ngắn hạn (1m hoặc 15m) bao gồm cả nến đang chạy (real-time) 
    để AI bắt các cú bơm xả hoặc biến động khối lượng đột biến.
    """
    coin = hl_coin_from_symbol(pair)
    # Gọi trực tiếp Hyperliquid với interval ngắn ('1m', '15m', '1h')
    rows = hyper_candles(coin, resolution, limit)

    out = [
        [
            r["time"] / 1000,
            r["open"],
            r["high"],
            r["low"],
            r["close"],
            r["volume"],
        ]
        for r in rows
    ]
    
    # Không loại bỏ nến cuối cùng, giữ lại toàn bộ để bắt sóng real-time mới nhất!
    return out

def completed_ohlc(pair: str) -> list[list[float]]:
    coin = hl_coin_from_symbol(pair)
    rows = hyper_candles(coin, "1h", 200)

    out = [
        [
            r["time"] / 1000,
            r["open"],
            r["high"],
            r["low"],
            r["close"],
            r["volume"],
        ]
        for r in rows
    ]

    # không loại nến chưa đóng, không loại nến cuối một cách vô điều kiện.
    now_ts = time.time()
    return [
        row for row in out
        if row[0] + INTERVAL_SECONDS <= now_ts
    ]


def first_future_candle(pair: str, analyzed_at: str) -> list[float] | None:
    analyzed_ts = datetime.fromisoformat(analyzed_at).timestamp()
    for row in completed_ohlc(pair):
        if float(row[0]) > analyzed_ts:
            return row
    return None


def evaluate_decision(
    pair: str, decision: str, analyzed_at: str
) -> tuple[str | None, float | None, str | None, float | None, str, float | None]:
    if decision not in {"BUY", "OVERWEIGHT", "SELL", "UNDERWEIGHT"}:
        return None, None, None, None, "NON_EXECUTABLE_DECISION", None
    candle = first_future_candle(pair, analyzed_at)
    if candle is None:
        return None, None, None, None, "PENDING_NEXT_CANDLE", None
    ts = float(candle[0])
    if ts > 1e11:
        ts = ts / 1000.0
    entry_time = datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()
    entry_price = float(candle[1])
    outcome_time = datetime.fromtimestamp(ts + INTERVAL_SECONDS, tz=timezone.utc).isoformat()
    outcome_price = float(candle[4])
    raw_return = outcome_price / entry_price - 1.0
    signed_return = raw_return if decision in {"BUY", "OVERWEIGHT"} else -raw_return
    return entry_time, entry_price, outcome_time, outcome_price, "MEASURED", signed_return


def _sync_trade_memory() -> dict:
    """Đồng bộ các lệnh đã đóng từ ledger.json sang trade_memory.json để giữ trí nhớ Cooldown & trần lỗ ngày."""
    mem_path = Path("paper-ledger-hl/trade_memory.json")
    ledger_path = Path(os.getenv("LEDGER_FILE") or "paper-ledger-hl/ledger.json")
    mem_data: dict = {"closed_trades": [], "updated_at": datetime.now(timezone.utc).isoformat()}
    if mem_path.exists():
        try:
            loaded = json.loads(mem_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                mem_data.update(loaded)
        except Exception:
            pass

    if ledger_path.exists():
        try:
            led = json.loads(ledger_path.read_text(encoding="utf-8"))
            trades = led.get("trades") if isinstance(led, dict) else []
            known_ids = {str(t.get("id")) for t in mem_data.get("closed_trades", []) if isinstance(t, dict)}
            changed = False
            for t in (trades or []):
                if not isinstance(t, dict) or str(t.get("status", "")).lower() != "closed":
                    continue
                tid = str(t.get("id") or f"{t.get('symbol')}-{t.get('t0')}")
                if tid in known_ids:
                    continue
                t1 = float(t.get("t1") or time.time())
                mem_data["closed_trades"].append({
                    "id": tid,
                    "symbol": str(t.get("symbol") or ""),
                    "action": str(t.get("action") or ""),
                    "pnl_pct": float(t.get("pnl_pct") or 0.0),
                    "reason": str(t.get("reason") or ""),
                    "closed_ts": t1,
                    "closed_at": datetime.fromtimestamp(t1, tz=timezone.utc).isoformat(),
                })
                known_ids.add(tid)
                changed = True
            if changed or not mem_path.exists():
                mem_path.parent.mkdir(parents=True, exist_ok=True)
                mem_data["updated_at"] = datetime.now(timezone.utc).isoformat()
                mem_path.write_text(json.dumps(mem_data, indent=2, ensure_ascii=False), encoding="utf-8")
        except Exception as exc:
            print(f"WARN sync trade_memory: {exc}")
    return mem_data


def confirm_1m_price_action(
    symbol: str,
    decision: str,
    initial_price: float,
    gatekeeper=None,
    wait_sec: int = 60,
) -> tuple[bool, float, str]:
    """Giám sát luồng sống 3s theo trọn nhịp cây nến 1m và soi 5s đầu nến 1m kế tiếp đồng bộ ngưỡng thanh khoản."""
    if decision not in {"BUY", "OVERWEIGHT", "SELL", "UNDERWEIGHT"}:
        return True, initial_price, "NON_EXECUTABLE"

    coin = hl_coin_from_symbol(symbol)
    is_long = decision in {"BUY", "OVERWEIGHT"}
    ref_px = initial_price

    if ref_px <= 0 and gatekeeper is not None:
        ref_px = float(gatekeeper.latest_px.get(coin, 0.0))

    if ref_px <= 0:
        try:
            init_c = hyper_post({
                "type": "candleSnapshot",
                "req": {
                    "coin": coin,
                    "interval": "1m",
                    "startTime": int((time.time() - 300) * 1000),
                    "endTime": int(time.time() * 1000),
                },
            })
            if init_c:
                ref_px = float(init_c[-1]["c"])
        except Exception:
            pass

    if ref_px <= 0:
        return False, 0.0, "FAIL_CLOSED_NO_INITIAL_PRICE"

    if gatekeeper is not None and hasattr(gatekeeper, "bars"):
        start_ts = time.time()
        start_bar_ts = int(start_ts)

        # Chốt xác nhận tại 5s đầu cây nến 1m kế tiếp (đồng bộ nhịp quét Gate 3s-5s)
        secs_to_candle_close = 60.0 - (start_ts % 60.0)
        if wait_sec <= 15:
            target_duration = float(wait_sec)
        elif secs_to_candle_close >= 52.0:
            # Đang ở 8s đầu của nến 1m mới -> xác nhận nhanh 5s thay vì chờ hết 1 phút
            target_duration = 5.0
        else:
            target_duration = secs_to_candle_close + 5.0

        mode_tag = f"5s đầu nến 1m mới ({target_duration:.0f}s)"
        print(f"[1M LIVE] Giám sát từng giây {symbol} ({decision}) {mode_tag} | Giá gốc: {ref_px:.6g}")

        live_px = ref_px
        while True:
            time.sleep(1.0)
            now_eval = time.time()
            elapsed = now_eval - start_ts

            with gatekeeper._lock:
                px_now = float(gatekeeper.latest_px.get(coin, 0.0))
                if px_now > 0:
                    live_px = px_now
                live_obi = float(gatekeeper.latest_obi.get(coin, 0.0))
                hist_bars = list(gatekeeper.bars.get(coin, []))
                cur_bar = gatekeeper.current_bar.get(coin)
                all_bars = hist_bars + ([cur_bar] if cur_bar is not None else [])

            live_bars = [b for b in all_bars if b.ts_sec >= start_bar_ts]
            drift_pct = ((live_px - ref_px) / ref_px) * 100.0
            cvd_live = sum(b.delta_usd for b in live_bars)
            vol_live = sum(b.total_vol_usd for b in live_bars)

            whale_thr = gatekeeper._get_whale_threshold(coin)
            h_buy, h_sell, accel_buy, accel_sell = gatekeeper._compute_hawkes_metrics(
                all_bars[-20:], whale_thr, half_life_sec=10.0, accel_lag_sec=6.0
            )
            hk_dom = h_buy if is_long else h_sell
            hk_opp = h_sell if is_long else h_buy
            accel_opp = accel_sell if is_long else accel_buy

            # 1. Cắt bẫy ngay giữa phút nếu giá đảo chiều > 0.35%
            if (is_long and drift_pct < -0.35) or (not is_long and drift_pct > 0.35):
                return False, live_px, f"REJECT_LIVE_REVERSAL: Đảo chiều {drift_pct:+.2f}% ở giây {int(elapsed)}s"

            # 2. Cắt bẫy ngay nếu cá voi quay đầu xả/gom ngược tăng tốc mạnh
            counter_cvd = (cvd_live < -(whale_thr * 0.8)) if is_long else (cvd_live > (whale_thr * 0.8))
            if hk_opp >= 1.50 and accel_opp > 0.30 and counter_cvd:
                return False, live_px, f"REJECT_LIVE_HAWKES_TRAP: Đảo dòng tiền (HkOpp={hk_opp:.2f}, CVD=${cvd_live:+,.0f})"

            # 3. Chặn đuổi giá nếu phóng quá xa > 1.85%
            if (is_long and drift_pct > 1.85) or (not is_long and drift_pct < -1.85):
                return False, live_px, f"REJECT_OVEREXTENDED_LIVE: Giá chạy quá xa ({drift_pct:+.2f}%)"

            # 4. Đánh giá tổng hợp tại 5s đầu của cây nến 1m kế tiếp
            if elapsed >= target_duration:
                eval_sec = int(now_eval)
                # Đúng 5-6s đầu nến 1m kế tiếp (2 thanh 3s) & đúng 15s chốt (5 thanh 3s khớp Gate 2)
                close_5s_bars = [b for b in all_bars if b.ts_sec >= (eval_sec - 6)]
                recent_15s_bars = [b for b in all_bars if b.ts_sec >= (eval_sec - 18)]

                vol_5s = sum(b.total_vol_usd for b in close_5s_bars)
                vol_15s = sum(b.total_vol_usd for b in recent_15s_bars)

                # Thanh khoản 15s/5s đã được Gate 1 & Hội đồng xét trước; hậu kiểm chỉ chặn xả/bơm rút râu ngược chiều tại giây khớp lệnh
                cvd_close_5s = sum(b.delta_usd for b in close_5s_bars)
                px_5s_ago = close_5s_bars[0].open_px if close_5s_bars else live_px
                px_close_move_pct = ((live_px - px_5s_ago) / px_5s_ago * 100.0) if px_5s_ago > 0 else 0.0

                if is_long and (
                    cvd_close_5s < -(whale_thr * 0.55)
                    or px_close_move_pct < -0.22
                ):
                    return (
                        False,
                        live_px,
                        f"REJECT_1M_CLOSE_PUMP: Xả 5s đầu nến 1m (CVD5s=${cvd_close_5s:+,.0f}, ΔPx5s={px_close_move_pct:+.2f}%)",
                )

                if not is_long and (
                    cvd_close_5s > (whale_thr * 0.55)
                    or px_close_move_pct > 0.22
                ):
                    return (
                        False,
                        live_px,
                        f"REJECT_1M_CLOSE_PUMP: Bơm rút râu 5s đầu nến 1m (CVD5s=${cvd_close_5s:+,.0f}, ΔPx5s={px_close_move_pct:+.2f}%)",
                    )

                # Tính tốc độ thanh khoản nền theo trung vị 15 phút trước đó (5 thanh 3s = 15s)
                base_bars = [b for b in all_bars if (start_bar_ts - 900) <= b.ts_sec < start_bar_ts]
                bucket_rates = [
                    sum(x.total_vol_usd for x in base_bars[i : i + 5]) / 15.0
                    for i in range(0, len(base_bars) - 4, 5)
                ]
                median_rate = sorted(bucket_rates)[len(bucket_rates) // 2] if bucket_rates else 0.0
                live_rate = vol_live / max(1.0, elapsed)
                vol_mult = (live_rate / median_rate) if median_rate > 1e-6 else 1.0

                price_ok = (live_px >= ref_px * 0.9985) if is_long else (live_px <= ref_px * 1.0015)
                flow_ok = (cvd_live >= -(whale_thr * 0.25)) if is_long else (cvd_live <= (whale_thr * 0.25))
                obi_ok = (live_obi >= -0.35) if is_long else (live_obi <= 0.35)
                strong_follow = (drift_pct >= 0.15 and flow_ok) if is_long else (drift_pct <= -0.15 and flow_ok)

                if (price_ok and flow_ok and obi_ok and (vol_mult >= 0.45 or hk_dom >= 0.65)) or strong_follow:
                    return (
                        True,
                        live_px,
                        f"CONFIRMED_1M_CLOSE(px={drift_pct:+.2f}%, Vol5s=${vol_5s:,.0f}, Vol15s=${vol_15s:,.0f}, vol={vol_mult:.2f}x, Hk={hk_dom:.2f})",
                    )


def confirm_3m_price_action(
    symbol: str,
    decision: str,
    initial_price: float,
    gatekeeper=None,
    wait_sec: int = 45,
) -> tuple[bool, float, str]:
    """Wrapper tương thích ngược: chuyển tiếp sang xác nhận luồng sống 3s theo đóng nến 1m."""
    return confirm_1m_price_action(
        symbol=symbol,
        decision=decision,
        initial_price=initial_price,
        gatekeeper=gatekeeper,
        wait_sec=wait_sec,
    )


def wait_for_pending_candles(decisions: list[Decision]) -> None:
    """Giữ tương thích giao diện cũ; việc xác nhận nến 1m thực tế đã chạy trực tiếp trước Bridge."""
    return


def _build_rich_council_context(ticker: str, alt_sym: str) -> dict:
    """Gộp đầy đủ dữ liệu 3s Whale Flow + Orderbook + Funding + OI + Nến + Luật vào cho Hội đồng."""
    norm = alt_sym.upper()
    row = SCAN_ROWS.get(norm) or SCAN_ROWS.get(ticker.replace("-", "/").upper()) or {}
    scan_line = SCAN_INFO.get(norm) or SCAN_INFO.get(ticker.replace("-", "/").upper()) or ""
    scores = row.get("scores") or {}
    feats = row.get("features") or {}
    tf = feats.get("timeframes") or {}

    context: dict = {
        "scanner_summary": scan_line,
        "tier": row.get("tier", "LARGE"),
        "scores": scores,
        "quality": row.get("quality", {}),
        "hl_perp_note": hl_perp_note(ticker),
        "trading_horizon_note": SHORT_NOTE,
        "decision_rules": SHORT_RULES,
    }

    try:
        from scripts.market_data import crypto_identity
        context["identity"] = crypto_identity(alt_sym)
    except Exception:
        pass

    for mod_name, fn_name in (
        ("scripts.candle_note", "candle_note"),
        ("scripts.hl_note", "hl_note"),
        ("scripts.hl_rich_note", "hl_rich_note"),
        ("scripts.hl_feeder", "hl_feeder"),
    ):
        try:
            mod = __import__(mod_name, fromlist=[fn_name])
            note = getattr(mod, fn_name)(ticker)
            if note:
                context[fn_name] = note
        except Exception:
            pass

    def _dir_from_trend(val) -> str:
        try:
            v = float(val)
            if v > 0:
                return "UP"
            if v < 0:
                return "DOWN"
        except Exception:
            pass
        s = str(val or "UNKNOWN").upper()
        return s if s in {"UP", "DOWN"} else "UNKNOWN"

    # Đọc chính xác Orderbook Imbalance, Volume Ratio và chỉ số dòng tiền 3s
    ob_imb = float(scores.get("orderbook_imbalance", row.get("orderbook_imbalance", 0.0)))
    vol_ratio = float(scores.get("volume_ratio_confirmation", row.get("volume_ratio_confirmation", 0.0)))
    z_30s = float(scores.get("z_score_30s", 0.0))
    oi_chg = float(scores.get("oi_change_pct", 0.0))
    whale_dir = str(scores.get("direction", "UNKNOWN")).upper()

    if vol_ratio <= 0.05 and scan_line:
        m_vr = re.search(r"\bvr=([0-9.]+)", scan_line)
        if m_vr:
            vol_ratio = float(m_vr.group(1))
    if ob_imb == 0.0 and scan_line:
        m_ob = re.search(r"\b(?:obi|ob)=([+-]?[0-9.]+)", scan_line)
        if m_ob:
            ob_imb = float(m_ob.group(1))
    if z_30s == 0.0 and scan_line:
        m_z = re.search(r"\bz30s=([+-]?[0-9.]+)", scan_line)
        if m_z:
            z_30s = float(m_z.group(1))
    if oi_chg == 0.0 and scan_line:
        m_oi = re.search(r"\boi_chg=([+-]?[0-9.]+)%", scan_line)
        if m_oi:
            oi_chg = float(m_oi.group(1))
    if whale_dir == "UNKNOWN" and scan_line:
        m_dir = re.search(r"\bdir=(LONG|SHORT)\b", scan_line)
        if m_dir:
            whale_dir = m_dir.group(1)

    tf_1m = _dir_from_trend((tf.get("1m") or {}).get("trend") or row.get("tf_1m_dir"))
    tf_5m = _dir_from_trend((tf.get("5m") or {}).get("trend") or row.get("tf_5m_dir"))
    tf_15m = _dir_from_trend((tf.get("15m") or {}).get("trend") or row.get("tf_15m_dir"))
    tf_1h = _dir_from_trend((tf.get("1h") or {}).get("trend") or row.get("tf_1h_dir"))
    rsi_1h = float((tf.get("1h") or {}).get("rsi") or row.get("rsi_1h", 50.0))
    symbol_clean = str(row.get("symbol") or row.get("coin") or alt_sym).upper().replace("/USD", "")

    # Đồng bộ & kiểm tra trí nhớ giao dịch (Cooldown 2h sau cắt lỗ & trần lỗ ngày -10%)
    memory_block_reason = None
    daily_pnl_pct = 0.0
    try:
        mem_data = _sync_trade_memory()
        now_ts = time.time()
        today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        recent_trades = mem_data.get("closed_trades") or []
        for t in recent_trades:
            t_pnl = float(t.get("pnl_pct") or 0.0)
            t_date = str(t.get("closed_at") or "")[:10]
            if t_date == today_str:
                daily_pnl_pct += t_pnl
            t_sym = str(t.get("symbol") or "").upper().replace("/USD", "")
            t_ts = float(t.get("closed_ts") or 0.0)
            if t_sym == symbol_clean and t_pnl < 0 and (now_ts - t_ts) < 7200:
                mins_left = int((7200 - (now_ts - t_ts)) / 60)
                memory_block_reason = f"COOLDOWN_2H: {symbol_clean} vừa cắt lỗ ({t_pnl:.2f}%), khóa thêm {mins_left} phút."
        if daily_pnl_pct <= -10.0:
            memory_block_reason = f"DAILY_LOSS_HALT: Lỗ trong ngày đã chạm {daily_pnl_pct:.2f}% <= -10.0%."
    except Exception:
        pass

    taker_buy_pct = 50.0
    if scan_line:
        m_tb = re.search(r"\btaker_buy=([0-9.]+)%", scan_line)
        if m_tb:
            taker_buy_pct = float(m_tb.group(1))

    surge_long = (
        vol_ratio >= 1.45
        and tf_5m == "UP"
        and tf_15m == "UP"
        and rsi_1h <= 72.0
        and (ob_imb >= 0.05 or taker_buy_pct >= 65.0)
    )
    surge_short = (
        vol_ratio >= 1.45
        and tf_5m == "DOWN"
        and tf_15m == "DOWN"
        and rsi_1h >= 28.0
        and (ob_imb <= -0.05 or taker_buy_pct <= 35.0)
    )

    early_long = (
        tf_1m == "UP"
        and tf_5m == "UP"
        and tf_15m == "UP"
        and vol_ratio >= 1.35
        and ob_imb >= 0.08
        and rsi_1h <= 72.0
    )
    early_short = (
        tf_1m == "DOWN"
        and tf_5m == "DOWN"
        and tf_15m == "DOWN"
        and vol_ratio >= 1.35
        and ob_imb <= -0.08
        and rsi_1h >= 28.0
    )

    full_align_up = (tf_1m == "UP" and tf_5m == "UP" and tf_15m == "UP" and tf_1h == "UP" and vol_ratio >= 1.15)
    full_align_dn = (tf_1m == "DOWN" and tf_5m == "DOWN" and tf_15m == "DOWN" and tf_1h == "DOWN" and vol_ratio >= 1.15)

    trend_long = (vol_ratio >= 0.75 and tf_15m == "UP" and tf_1h != "DOWN" and ob_imb >= (-0.26 if full_align_up else -0.05))
    trend_short = (vol_ratio >= 0.75 and tf_15m == "DOWN" and tf_1h != "UP" and ob_imb <= (0.26 if full_align_dn else 0.05))

    # Cửa mở riêng cho Xung lực Cá voi (đã khóa bẫy dao rơi, tường kê ảo & bán ngược sóng)
    spoof_long = ob_imb >= 0.85 and oi_chg <= 0.015
    spoof_short = ob_imb <= -0.85 and oi_chg <= 0.015
    falling_knife = tf_1h == "DOWN" and rsi_1h < 28.0 and oi_chg < 0.05
    strong_uptrend = tf_1h == "UP" and tf_15m == "UP"

    whale_long = (
        whale_dir == "LONG"
        and z_30s >= 1.8
        and oi_chg > 0.002
        and tf_1m == "UP"
        and (vol_ratio <= 0 or vol_ratio >= 0.50)
        and not spoof_long
        and not falling_knife
        and ob_imb >= (-0.25 if z_30s >= 5.0 else -0.15)
        and rsi_1h <= 72.0
    )
    whale_short = (
        whale_dir == "SHORT"
        and z_30s <= -1.8
        and oi_chg > 0.002
        and tf_1m == "DOWN"
        and (vol_ratio <= 0 or vol_ratio >= 0.50)
        and not spoof_short
        and not strong_uptrend
        and ob_imb <= (0.25 if z_30s <= -5.0 else 0.15)
        and rsi_1h >= 28.0
    )

    long_ok = (memory_block_reason is None)
    short_ok = (memory_block_reason is None)

    elite_long_cnt = elite_short_cnt = trap_long_cnt = trap_short_cnt = 0
    try:
        from scripts.smart_wallet_memory import SMART_WALLET_MEM
        gk = ACTIVE_GATEKEEPER
        if gk is not None and hasattr(gk, "bars"):
            bars_c = list(gk.bars.get(norm) or [])[-12:]
            if bars_c:
                b_set = set().union(*(b.whale_buyers for b in bars_c))
                s_set = set().union(*(b.whale_sellers for b in bars_c))
                e_pool = SMART_WALLET_MEM.elite_wallets
                t_pool = SMART_WALLET_MEM.trap_wallets
                elite_long_cnt = sum(1 for w in b_set if w in e_pool)
                elite_short_cnt = sum(1 for w in s_set if w in e_pool)
                trap_long_cnt = sum(1 for w in b_set if w in t_pool)
                trap_short_cnt = sum(1 for w in s_set if w in t_pool)
    except Exception:
        pass

    if trap_long_cnt >= 2 and elite_long_cnt == 0:
        trap_warnings.append(f"BẪY FOMO LONG: {trap_long_cnt} ví thua lỗ lao vào mua nhưng 0 ví Smart Wallet tham gia -> Cấm đuổi LONG.")
    if trap_short_cnt >= 2 and elite_short_cnt == 0:
        trap_warnings.append(f"BẪY BÁN THÁO SHORT: {trap_short_cnt} ví thua lỗ bán tháo nhưng 0 ví Smart Wallet bán -> Cấm đuổi SHORT.")
    if elite_long_cnt >= 1:
        trap_warnings.append(f"SMART WALLET GOM LONG: Có {elite_long_cnt} ví tỷ lệ thắng cao (>=62%) đang mua trong 30s.")
    if elite_short_cnt >= 1:
        trap_warnings.append(f"SMART WALLET XẢ SHORT: Có {elite_short_cnt} ví tỷ lệ thắng cao (>=62%) đang bán trong 30s.")

    context["anti_trap_gate"] = {
        "tf_1m": tf_1m,
        "tf_5m": tf_5m,
        "tf_15m": tf_15m,
        "tf_1h": tf_1h,
        "orderbook_imbalance": round(ob_imb, 4),
        "volume_ratio_confirmation": round(vol_ratio, 4),
        "rsi_1h": round(rsi_1h, 2),
        "whale_3s_z10s": round(z_30s, 2),
        "whale_3s_oi_chg": round(oi_chg, 4),
        "elite_smart_wallets_long": elite_long_cnt,
        "elite_smart_wallets_short": elite_short_cnt,
        "trap_fomo_wallets_long": trap_long_cnt,
        "trap_fomo_wallets_short": trap_short_cnt,
        "daily_pnl_pct": round(daily_pnl_pct, 2),
        "allow_long_abc": long_ok,
        "allow_short_abc": short_ok,
        "warnings": trap_warnings or ["KHÔNG CÓ BẪY RÕ RÀNG"],
        "mandatory_instruction": (
            "Ưu tiên bảo toàn vốn: đánh thuận sóng 15m/1h khi dòng tiền đồng thuận. "
            "Cấm bắt đáy/đỉnh ngược khung 1h khi khung 15m đang đi ngang/điều chỉnh nếu elite_smart_wallets = 0. "
            "Cấm xuất quyết định mâu thuẫn với phần lập luận."
        ),
    }

    return context


def _extract_live_microstructure(alt_sym: str, norm: str, rich_context: dict) -> dict[str, float]:
    """Trích xuất chỉ số dòng tiền 3s-30s từ flowgate_live, SCAN_ROWS hoặc scanner_summary."""
    import json as _json
    import re as _re

    metrics: dict[str, float] = {
        "smart_wallets": 0.0,
        "whale_net": 0.0,
        "whale_thr": 15000.0,
        "z_30s": 0.0,
        "cvd_15s": 0.0,
        "cvd_30s": 0.0,
        "oi_chg": 0.0,
        "obi": 0.0,
    }

    fg = rich_context.get("flowgate_live") if isinstance(rich_context, dict) else {}
    if isinstance(fg, dict):
        for k_src, k_dst in (
            ("smart_wallets", "smart_wallets"),
            ("whale_net", "whale_net"),
            ("whale_threshold", "whale_thr"),
            ("whale_thr", "whale_thr"),
            ("z_30s", "z_30s"),
            ("z30s", "z_30s"),
            ("cvd_15s", "cvd_15s"),
            ("cvd_30s", "cvd_30s"),
            ("oi_pct", "oi_chg"),
            ("oi_chg", "oi_chg"),
            ("obi_now", "obi"),
            ("obi", "obi"),
        ):
            val = fg.get(k_src)
            if isinstance(val, (int, float)) and not isinstance(val, bool):
                metrics[k_dst] = float(val)

    scan_txt = str(rich_context.get("scanner_summary") or "") if isinstance(rich_context, dict) else ""
    if not scan_txt and isinstance(rich_context, dict):
        scan_txt = _json.dumps(rich_context, ensure_ascii=False)

    patterns = {
        "smart_wallets": r"smart_wallets\s*=\s*([0-9]+)",
        "whale_net": r"net\s*=\s*([+-]?[0-9,]+(?:\.[0-9]+)?)",
        "z_30s": r"z(?:_)?30s\s*=\s*([+-]?[0-9]+(?:\.[0-9]+)?)",
        "cvd_15s": r"cvd15s\s*=\s*([+-]?[0-9,]+(?:\.[0-9]+)?)",
        "cvd_30s": r"cvd30s\s*=\s*([+-]?[0-9,]+(?:\.[0-9]+)?)",
        "oi_chg": r"oi_chg\s*=\s*([+-]?[0-9]+(?:\.[0-9]+)?)",
        "obi": r"obi\s*=\s*([+-]?[0-9]+(?:\.[0-9]+)?)",
    }
    for key, pat in patterns.items():
        if metrics[key] == 0.0:
            m = _re.search(pat, scan_txt, _re.I)
            if m:
                try:
                    metrics[key] = float(m.group(1).replace(",", ""))
                except ValueError:
                    pass
    return metrics


def _apply_python_council_guards(
    alt_sym: str,
    norm: str,
    decision: str,
    reason_txt: str,
    rich_context: dict,
) -> tuple[str, str]:
    """Chốt chặn vệ sinh & mở khóa linh hoạt cho các pha lật kèo Botpro/Whale/Trap."""
    import json as _json
    import re as _re

    if decision not in {"BUY", "OVERWEIGHT", "SELL", "UNDERWEIGHT"}:
        return decision, reason_txt

    is_buy = decision in {"BUY", "OVERWEIGHT"}
    is_sell = decision in {"SELL", "UNDERWEIGHT"}
    side_dir = "LONG" if is_buy else "SHORT"
    veto_reason = ""

    # 1. Chặn lý do trống hoặc rác (như TAO/USD '-')
    clean_rsn = _re.sub(r"^[\s\-–—.:]+$", "", reason_txt or "").strip()
    if len(clean_rsn) < 20:
        veto_reason = "Lý do Hội đồng trống hoặc quá ngắn (<20 ký tự)"

    # 2. Chặn mâu thuẫn giữa lập luận và quyết định (như PUMP/USD phân tích tăng nhưng xuất SELL)
    if not veto_reason:
        rsn_low = clean_rsn.lower()
        if is_sell and any(k in rsn_low for k in ("duy trì xu hướng tăng", "đồng thuận xu hướng tăng", "xu hướng tăng mạnh", "cơ hội mua", "ưu tiên buy", "ưu tiên long")) and not any(k in rsn_low for k in ("đảo chiều giảm", "lật kèo", "bẫy tăng", "bull trap", "xả mạnh")):
            veto_reason = "Mâu thuẫn: lập luận nhận định xu hướng tăng nhưng xuất SELL"
        elif is_buy and any(k in rsn_low for k in ("duy trì xu hướng giảm", "đồng thuận xu hướng giảm", "xu hướng giảm mạnh", "cơ hội bán", "ưu tiên sell", "ưu tiên short")) and not any(k in rsn_low for k in ("đảo chiều tăng", "lật kèo", "bẫy giảm", "bear trap", "gom mạnh")):
            veto_reason = "Mâu thuẫn: lập luận nhận định xu hướng giảm nhưng xuất BUY"

    # 3. Kiểm tra bằng chứng bẫy thanh khoản / ví Botpro / Whale đảo chiều để mở khóa lật kèo
    m = _extract_live_microstructure(alt_sym, norm, rich_context)
    whale_floor = max(15000.0, m["whale_thr"] * 1.25)

    has_trap_flip_proof = False
    if is_buy:
        active_buy_flow = m["z_30s"] >= 2.6 and m["cvd_15s"] > 0 and (m["cvd_30s"] >= 0 or m["cvd_15s"] > abs(m["cvd_30s"]) * 0.6)
        smart_or_whale_buy = m["smart_wallets"] >= 1 or (m["whale_net"] >= whale_floor and (m["obi"] >= -0.15 or m["oi_chg"] <= -0.015 or m["oi_chg"] >= 0.015))
        has_trap_flip_proof = active_buy_flow and smart_or_whale_buy
    elif is_sell:
        active_sell_flow = m["z_30s"] <= -2.6 and m["cvd_15s"] < 0 and (m["cvd_30s"] <= 0 or abs(m["cvd_15s"]) > abs(m["cvd_30s"]) * 0.6)
        smart_or_whale_sell = m["smart_wallets"] >= 1 or (m["whale_net"] <= -whale_floor and (m["obi"] <= 0.15 or m["oi_chg"] <= -0.015 or m["oi_chg"] >= 0.015))
        has_trap_flip_proof = active_sell_flow and smart_or_whale_sell

    # 4. Chỉ khóa ngược sóng 15m/1h nếu KHÔNG có bằng chứng bẫy/Botpro/Whale lật kèo
    if not veto_reason and not has_trap_flip_proof:
        rsi_1h: float | None = None
        trend_1h: str | None = None
        trend_15m: str | None = None

        row = SCAN_ROWS.get(alt_sym) or SCAN_ROWS.get(norm) or {}
        feats = row.get("features") if isinstance(row, dict) else {}
        tf = feats.get("timeframes") if isinstance(feats, dict) else {}
        if isinstance(tf, dict):
            tf1h = tf.get("1h") if isinstance(tf.get("1h"), dict) else {}
            tf15m = tf.get("15m") if isinstance(tf.get("15m"), dict) else {}
            if tf1h.get("rsi") is not None:
                try:
                    rsi_1h = float(tf1h["rsi"])
                except Exception:
                    pass
            if tf1h.get("trend"):
                trend_1h = str(tf1h["trend"]).upper()
            if tf15m.get("trend"):
                trend_15m = str(tf15m["trend"]).upper()

        ctx_blob = _json.dumps(rich_context, ensure_ascii=False) if isinstance(rich_context, dict) else str(rich_context)
        if rsi_1h is None:
            m_rsi = _re.search(r'(?:RSI1h=|RSI 1h[^0-9]{0,12}|"rsi_1h"\s*:\s*)([0-9]+(?:\.[0-9]+)?)', ctx_blob)
            if m_rsi:
                rsi_1h = float(m_rsi.group(1))
        if not trend_1h:
            m_1h = _re.search(r'1H=(UP|DOWN|FLAT)', ctx_blob)
            if m_1h:
                trend_1h = m_1h.group(1)
        if not trend_15m:
            m_15m = _re.search(r'15M=(UP|DOWN|FLAT)', ctx_blob)
            if m_15m:
                trend_15m = m_15m.group(1)

        if is_buy:
            if rsi_1h is not None and rsi_1h >= 76.0:
                veto_reason = f"Đuổi đỉnh RSI 1h={rsi_1h:.1f} >= 76 mà thiếu dấu hiệu bẫy/Botpro bứt phá"
            elif trend_1h == "DOWN" and trend_15m == "DOWN":
                veto_reason = "Bắt đáy ngược sóng 15m+1h DOWN mà chưa có xác nhận Botpro/Whale lật kèo"
        elif is_sell:
            if rsi_1h is not None and rsi_1h <= 25.0:
                veto_reason = f"Bán đuổi đáy RSI 1h={rsi_1h:.1f} <= 25 mà thiếu dấu hiệu xả tháo/Botpro"
            elif trend_1h == "UP" and trend_15m == "UP":
                veto_reason = "Chặn đầu tàu ngược sóng 15m+1h UP mà chưa có xác nhận Botpro/Whale lật kèo"
            elif trend_1h == "UP" and rsi_1h is not None and rsi_1h >= 70.0 and trend_15m != "DOWN":
                veto_reason = f"SELL ngược 1H UP (RSI 1h={rsi_1h:.1f}) thiếu cụm cá voi/Botpro xác nhận đỉnh"

    if veto_reason:
        print(f"-> DOWNGRADE TO HOLD ({veto_reason})")
        updated_rsn = f"{reason_txt}\n[PYTHON_VETO]: {veto_reason}".strip()
        return "HOLD", updated_rsn

    tag = " [TRAP_FLIP_UNLOCKED]" if has_trap_flip_proof else ""
    return decision, f"{reason_txt}{tag}".strip()


def run_with_retry(ticker: str, trade_date: str) -> tuple[str, float]:
    from scripts.crypto_council import run_crypto_council

    norm = ticker.replace("-", "/").strip().upper()
    alt_sym = norm if "/" in norm else f"{norm}/USD"
    rich_context = _build_rich_council_context(ticker, alt_sym)

    transient = ("429", "RESOURCE_EXHAUSTED", "503", "UNAVAILABLE", "high demand", "DEADLINE_EXCEEDED", "HTTP 429", "HTTP 503")
    for attempt in range(2):  # Chỉ retry tối đa 1 lần để không trễ sóng cá voi
        try:
            res = run_crypto_council(
                symbol=alt_sym,
                trade_date=trade_date,
                market_context=rich_context,
            )
            if isinstance(res, dict) and res.get("decision"):
                decision = str(res["decision"]).strip().upper()
                MODEL_USED[norm] = str(res.get("model_used") or "unknown")
                raw_rsn = str(res.get("judge_verdict") or res.get("reason") or "")[:1500]
                decision, final_rsn = _apply_python_council_guards(alt_sym, norm, decision, raw_rsn, rich_context)
                REASONS[ticker] = final_rsn[:1500]
                if REASONS[ticker]:
                    print(f"REASON {ticker}: {REASONS[ticker][:400]}")

                # Lấy confidence từ council; nếu chưa có thì lấy từ điểm Gatekeeper (thang 0-100)
                raw_conf = res.get("confidence")
                if raw_conf is not None:
                    conf = float(raw_conf)
                else:
                    row = SCAN_ROWS.get(alt_sym) or {}
                    sc = row.get("scores") or {}
                    top_sc = max(float(sc.get("long_score", 0)), float(sc.get("short_score", 0)))
                    norm_sc = top_sc if top_sc <= 1.0 else (top_sc / 100.0)
                    conf = round(min(0.95, max(0.55, norm_sc)), 4)

                CONFIDENCE_USED[norm] = conf
                return decision, conf

            if isinstance(res, str) and res.strip():
                decision = res.strip().upper()
                decision, final_rsn = _apply_python_council_guards(alt_sym, norm, decision, "", rich_context)
                REASONS[ticker] = final_rsn
                CONFIDENCE_USED[norm] = 0.70
                return decision, 0.70

            raise ValueError(f"Unexpected council result: {res!r}")
        except Exception as exc:
            msg = str(exc)
            if attempt < 1 and any(k in msg for k in transient):
                wait = 4
                print(f"Gemini tạm lỗi ({msg[:80]}...), chờ {wait}s rồi thử lại nhanh (1/1)")
                time.sleep(wait)
                continue
            raise


def scanner_direction(symbol: str) -> str:
    row = SCAN_ROWS.get(symbol) or SCAN_ROWS.get(symbol.replace("-", "/"))
    if not row:
        return "UNKNOWN"
    return (row.get("scores") or {}).get("direction", "UNKNOWN")


def main() -> int:
    provider = os.getenv("TRADINGAGENTS_LLM_PROVIDER", "google")
    if provider == "google" and not os.getenv("GOOGLE_API_KEY"):
        print("TRADINGAGENTS PAPER: GOOGLE_API_KEY has not been configured")
        print("PAPER BUY = LONG/SELL = SHORT: RUN — LLM provider credential is required")
        print("PAPER DECISIONS: executable BUY/SELL-like decisions")
        print("LIVE TRADING GATE: DISABLED")
        OUT_DIR.mkdir(exist_ok=True)
        (OUT_DIR / "decisions.json").write_text("[]", encoding="utf-8")
        return 0

    OUT_DIR.mkdir(parents=True, exist_ok=True)

    def _strength(sym: str) -> float:
        row = SCAN_ROWS.get(sym) or SCAN_ROWS.get(sym.replace("-", "/")) or {}
        sc = row.get("scores") or {}
        return max(float(sc.get("long_score", 0)), float(sc.get("short_score", 0)))
  
    # Khởi chạy bộ quét cá voi 3s (tự nạp lại 12h từ SQLite) + Radar toàn sàn
    gatekeeper = HyperliquidFlowGatekeeper(
        coins=WATCHLIST_CORE,
        whale_min_usd=WHALE_THRESHOLDS,
        default_whale_usd=25_000.0,
        db_path="hl_gatekeeper.db",
    )
    gatekeeper.seed_baseline_from_candles(WATCHLIST_CORE, lookback_minutes=15)
    gatekeeper.start_background()
    globals()["ACTIVE_GATEKEEPER"] = gatekeeper

    radar = HyperliquidMarketRadar(gatekeeper=gatekeeper, max_hot_slots=10, poll_interval=5.0)
    radar.start()

    MAX_OPEN_POSITIONS = 5
    COOLDOWN_PER_COIN_SEC = 180  # Không phân tích lại cùng 1 mã khi thanh khoản yếu trong 3 phút
    last_council_ts: dict[str, float] = {}
    decisions: list[Decision] = []

    print("TRADINGAGENTS LIVE 3S-GATEKEEPER PAPER")
    print("DATA: HYPERLIQUID WEBSOCKET (3s trades/wallets/oi/book + 24h SQLite baseline)")
    print("AI: IN CRYPTO_COUNCIL(SUBAGENTS)")
    print(f"LLM PROVIDER: {provider}")
    print("PAPER BUY/SELL: ENABLED | REAL ORDERS: DISABLED")

    session_start = time.time()
    last_diag_ts = time.time()
    try:
        while True:
            if MAX_SESSION_SECONDS > 0 and (time.time() - session_start) >= MAX_SESSION_SECONDS:
                print(f"[SESSION END] Đã hết phiên quét {MAX_SESSION_SECONDS}s, chuyển sang lưu ledger...")
                break

            # TẦNG 1: Chờ tín hiệu bơm/xả thật từ FlowGatekeeper
            signal = gatekeeper.poll_signal(timeout=3.0)
            if signal is None:
                if time.time() - last_diag_ts >= 30.0:
                    gatekeeper.report_30s_diagnostics()
                    last_diag_ts = time.time()
                continue

            # Lọc tín hiệu quá hạn (> 8s) do Hội đồng vừa bận xử lý mã trước
            latency = time.time() - signal.timestamp
            if latency > 35.0:
                print(f"SKIP {signal.coin}: tín hiệu trễ {latency:.1f}s > 35s")
                continue

            symbol = f"{signal.coin}/USD"
            norm_sym = symbol.replace("-", "/")
            open_syms = _get_open_symbols()
            is_open = symbol in open_syms or norm_sym in open_syms or signal.coin in open_syms

            # Giới hạn tối đa 5 vị thế mở (vẫn cho phép theo dõi nếu mã đang mở)
            unique_open_count = len({s.replace("-", "/").split("/")[0] for s in open_syms})
            if unique_open_count >= MAX_OPEN_POSITIONS and not is_open:
                print(f"SKIP {symbol}: max open positions ({MAX_OPEN_POSITIONS})")
                continue

            # Cooldown từng mã (bỏ qua cooldown nếu đang có vị thế mở cần canh)
            if not is_open and (time.time() - last_council_ts.get(signal.coin, 0.0) < COOLDOWN_PER_COIN_SEC):
                continue

            trade_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

            # Bơm dữ liệu dòng tiền 3s + vol24h + Hawkes vào SCAN_INFO để Hội đồng và is_small_alt đọc được
            hk_val = getattr(signal, "hawkes_intensity", 0.0)
            hk_acc = getattr(signal, "hawkes_accel", 0.0)
            day_vol = radar.latest_day_vol.get(signal.coin, 0.0)
            scan_line = build_flow_scan_line(signal, day_vol_usd=day_vol)
            scan_line = (
                f"{scan_line}\n"
                f"- Cường độ dồn lệnh Hawkes: {hk_val:.2f}x ngưỡng cá voi (gia tốc {hk_acc:+.2f})"
            )
            flow_ctx = gatekeeper.get_recent_flow_context(signal.coin)
            if flow_ctx:
                scan_line = f"{scan_line}\n{flow_ctx}"

            SCAN_INFO[symbol] = scan_line
            SCAN_INFO[signal.coin] = scan_line

            if is_small_alt(symbol) and signal.confidence_score < 0.75:
                print(f"SKIP SMALL ALT {symbol}: confidence {signal.confidence_score:.2f} < 0.75")
                continue

            # Chỉ đánh dấu cooldown 15 phút sau khi tín hiệu đã vượt qua vòng lọc
            last_council_ts[signal.coin] = time.time()

            SCAN_ROWS[symbol] = {
                "mark_price": signal.price,
                "scores": {
                    "direction": signal.direction,
                    "long_score": signal.confidence_score if signal.direction == "LONG" else 0.0,
                    "short_score": signal.confidence_score if signal.direction == "SHORT" else 0.0,
                    "orderbook_imbalance": signal.obi,
                    "z_score_30s": signal.z_score_30s,
                    "oi_change_pct": signal.oi_change_pct,
                    "hawkes_intensity": hk_val,
                    "hawkes_accel": hk_acc,
                },
                "features": {"timeframes": {}},
            }

            rank = len(decisions) + 1
            ticker = to_crypto_ticker(symbol)
            item = Decision(rank, symbol, ticker, "REVIEW", datetime.now(timezone.utc).isoformat())

            print(
                f"[GATE 1] #{rank:02d} {signal.coin}/USD -> {signal.direction} ({signal.trigger_mode}) "
                f"| Z={signal.z_score_30s:+.2f} | OI={signal.oi_change_pct:+.4f}% "
                f"| WhaleNet=${signal.whale_net_usd:,.0f} | Hk={hk_val:.2f}({hk_acc:+.2f})"
            )

            # 1. Kéo giá & dữ liệu nến 1m/5m/15m/1h LIVE trực tiếp từ Hyperliquid
            scan_row = SCAN_ROWS[symbol]
            try:
                live_px = hyper_live_price(symbol)
                if live_px > 0:
                    scan_row["mark_price"] = live_px
                    coin = hl_coin_from_symbol(symbol)
                    c1m = hyper_candles(coin, "1m", 15)
                    c5m = hyper_candles(coin, "5m", 15)
                    c15m = hyper_candles(coin, "15m", 10)
                    c1h = hyper_candles(coin, "1h", 20)

                    feats = scan_row.setdefault("features", {}).setdefault("timeframes", {})
                    if len(c1m) >= 5:
                        feats["1m"] = {"trend": 1 if c1m[-1]["close"] > c1m[-3]["close"] else -1}
                    if len(c5m) >= 12:
                        feats["5m"] = {"trend": 1 if c5m[-2]["close"] > c5m[-4]["close"] else -1}
                        vols = [x["volume"] for x in c5m[-12:-2]]
                        avg_v = (sum(vols) / len(vols)) if vols else 0.0
                        if avg_v > 0:
                            closed_5m_vr = c5m[-2]["volume"] / avg_v
                            recent_1m_pace = ((c1m[-2]["volume"] + c1m[-3]["volume"]) * 2.5) / avg_v
                            scan_row["scores"]["volume_ratio_confirmation"] = round(max(closed_5m_vr, recent_1m_pace), 4)
                    if len(c15m) >= 4:
                        feats["15m"] = {"trend": 1 if c15m[-1]["close"] > c15m[-3]["close"] else -1}
                    if len(c1h) >= 15:
                        closes_1h = [x["close"] for x in c1h]
                        diffs = [closes_1h[i] - closes_1h[i - 1] for i in range(1, len(closes_1h))][-14:]
                        gains = sum(d for d in diffs if d > 0) / 14.0
                        losses = sum(-d for d in diffs if d < 0) / 14.0
                        rsi_val = 100.0 if losses == 0 else round(100.0 - (100.0 / (1.0 + gains / losses)), 2)
                        feats["1h"] = {
                            "trend": 1 if c1h[-1]["close"] > c1h[-3]["close"] else -1,
                            "rsi": rsi_val,
                        }
                mark_px = live_px or float(scan_row.get("mark_price") or 0.0)
            except Exception:
                mark_px = float(scan_row.get("mark_price") or 0.0)

            # 2. Gọi Hội đồng phân tích cấu trúc
            conf = 0.0
            try:
                item.decision, conf = run_with_retry(ticker, trade_date)
                print(f"{rank:02d} {symbol:12} -> {item.decision} (conf={conf:.2f}, live_px={mark_px:.6g})")
            except Exception as exc:
                item.error = f"{type(exc).__name__}: {exc}"
                item.outcome_status = "ERROR"
                print(f"{rank:02d} {symbol:12} -> ERROR -> {item.error}")

            # 3. Kiểm tra đồng thuận hướng + Chốt chặn Tầng 2 (Pre-Trade Veto / Trap Flip) + Xác nhận 3m
            if item.decision in {"BUY", "OVERWEIGHT", "SELL", "UNDERWEIGHT"}:
                intended_side = "LONG" if item.decision in {"BUY", "OVERWEIGHT"} else "SHORT"
                coin_hl = hl_coin_from_symbol(symbol)

                has_open_pos = False
                try:
                    for _cand in ("/root/bot/paper-ledger-hl/ledger.json", "paper-ledger-hl/ledger.json"):
                        if os.path.exists(_cand):
                            with open(_cand, "r", encoding="utf-8") as _f:
                                _ld = json.load(_f)
                            _trs = _ld.get("trades", _ld) if isinstance(_ld, dict) else _ld
                            for _t in _trs:
                                if not isinstance(_t, dict):
                                    continue
                                _st = str(_t.get("status", "")).lower()
                                _ac = str(_t.get("action") or _t.get("decision") or "").upper()
                                _sy = str(_t.get("symbol") or _t.get("pair") or "").upper()
                                if _ac in {"BUY", "SELL"} and _st not in {"closed", "settled", "cancelled"}:
                                    if hl_coin_from_symbol(_sy) == coin_hl:
                                        has_open_pos = True
                                        break
                            break
                    else:
                        has_open_pos = coin_hl in globals().get("SESSION_OPENED_SYMBOLS", set())
                except Exception:
                    has_open_pos = coin_hl in globals().get("SESSION_OPENED_SYMBOLS", set())

                if not has_open_pos:
                    globals().get("SESSION_OPENED_SYMBOLS", set()).discard(coin_hl)

                if has_open_pos:
                    print(f"{rank:02d} {symbol:12} -> SKIP (Đang có vị thế mở {coin_hl}, chống mở 2 đầu)")
                    item.decision = "HOLD"
                    conf = 0.0

                if coin_hl in globals().get("SESSION_OPENED_SYMBOLS", set()):
                    print(f"{rank:02d} {symbol:12} -> SKIP (Đã mở lệnh {coin_hl} trong phiên này, chống mở 2 đầu)")
                    item.decision = "HOLD"
                    conf = 0.0
                elif intended_side != signal.direction and not is_open:
                    print(f"{rank:02d} {symbol:12} -> DOWNGRADE TO HOLD (Hội đồng {item.decision} ngược sóng cá voi {signal.direction})")
                else:
                    passed, veto_reason = gatekeeper.verify_before_execution(
                        coin_hl,
                        intended_side,
                        signal_whale_net=signal.whale_net_usd,
                        signal_price=signal.price,
                    )

                    # Nếu phát hiện bẫy cá voi đảo chiều (FLIP_SHORT / FLIP_LONG) khi chưa có vị thế mở
                    if False and not passed and not is_open and veto_reason.startswith(("FLIP_SHORT", "FLIP_LONG")):
                        flipped_decision = "SELL" if veto_reason.startswith("FLIP_SHORT") else "BUY"
                        intended_side = "SHORT" if flipped_decision == "SELL" else "LONG"
                        item.decision = flipped_decision
                        conf = round(max(conf * 0.9, 0.72), 2)
                        if symbol in SCAN_ROWS and "scores" in SCAN_ROWS[symbol]:
                            SCAN_ROWS[symbol]["scores"]["direction"] = intended_side
                        REASONS[ticker] = f"{REASONS.get(ticker, '')} | [{veto_reason}]".strip()
                        print(f"{rank:02d} {symbol:12} -> FLIP TO {item.decision} ({veto_reason})")
                        passed = True

                    if not passed:
                        print(f"{rank:02d} {symbol:12} -> DOWNGRADE TO HOLD ({veto_reason})")
                        item.decision = "HOLD"
                        conf = 0.0
                        REASONS[ticker] = f"{REASONS.get(ticker, '')} | [{veto_reason}]".strip()
                    else:
                        is_flipped = veto_reason.startswith(("FLIP_SHORT", "FLIP_LONG"))
                        flip_anchor_px = mark_px
                        ok_1m, confirmed_px, note_1m = confirm_3m_price_action(symbol, item.decision, mark_px, gatekeeper=gatekeeper)
                        if not ok_1m:
                            print(f"{rank:02d} {symbol:12} -> DOWNGRADE TO HOLD ({note_1m})")
                            item.decision = "HOLD"
                            conf = 0.0
                            REASONS[ticker] = f"{REASONS.get(ticker, '')} | [1M_GATE: {note_1m}]".strip()
                        else:
                            # Chốt chặn 15s cuối bằng Gate 2 Hawkes sau khi qua nến 1m
                            passed_final, final_veto = gatekeeper.verify_before_execution(
                                coin_hl,
                                intended_side,
                                signal_whale_net=signal.whale_net_usd,
                                signal_price=signal.price,
                            )

                            # Cho phép lật kèo ở nhịp kiểm tra cuối nếu cá voi úp bô ngay sau khi đóng nến 1m
                            if False and not passed_final and not is_open and final_veto.startswith(("FLIP_SHORT", "FLIP_LONG")):
                                flipped_decision = "SELL" if final_veto.startswith("FLIP_SHORT") else "BUY"
                                new_side = "SHORT" if flipped_decision == "SELL" else "LONG"
                                confirm_fn = globals().get("confirm_1m_price_action")
                                if callable(confirm_fn):
                                    ok_1m_flip, confirmed_px_flip, note_1m_flip = confirm_fn(
                                        symbol, flipped_decision, confirmed_px, gatekeeper=gatekeeper, wait_sec=20
                                    )
                                else:
                                    ok_1m_flip, confirmed_px_flip, note_1m_flip = confirm_3m_price_action(
                                        symbol, flipped_decision, confirmed_px, gatekeeper=gatekeeper
                                    )
                                if ok_1m_flip:
                                    flip_anchor_px = confirmed_px
                                    intended_side = new_side
                                    item.decision = flipped_decision
                                    confirmed_px = confirmed_px_flip
                                    note_1m = note_1m_flip
                                    conf = round(max(conf * 0.9, 0.72), 2)
                                    is_flipped = True

                                    if symbol in SCAN_ROWS and "scores" in SCAN_ROWS[symbol]:
                                        SCAN_ROWS[symbol]["scores"]["direction"] = intended_side
                                    REASONS[ticker] = f"{REASONS.get(ticker, '')} | [{final_veto}]".strip()
                                    print(f"{rank:02d} {symbol:12} -> FLIP TO {item.decision} ({final_veto})")
                                    passed_final = True

                            ref_drift_px = flip_anchor_px if is_flipped else signal.price
                            max_drift = 0.010 if is_flipped else 0.008
                            price_drift_pct = (
                                abs(confirmed_px - ref_drift_px) / ref_drift_px if ref_drift_px > 0 else 0.0
                            )

                            if not passed_final:
                                print(f"{rank:02d} {symbol:12} -> DOWNGRADE TO HOLD ({final_veto})")
                                item.decision = "HOLD"
                                conf = 0.0
                                REASONS[ticker] = f"{REASONS.get(ticker, '')} | [{final_veto}]".strip()
                            elif price_drift_pct > max_drift:
                                print(f"{rank:02d} {symbol:12} -> DOWNGRADE TO HOLD (Giá đã chạy xa {price_drift_pct*100:.2f}% > {max_drift*100:.1f}%, tránh đuổi)")
                                item.decision = "HOLD"
                                conf = 0.0
                            else:
                                print(f"{rank:02d} {symbol:12} -> CONFIRMED {item.decision} @ {confirmed_px:.6g} ({note_1m} | {final_veto})")
                                mark_px = confirmed_px
                                item.entry_price = confirmed_px
                                item.entry_time = datetime.now(timezone.utc).isoformat()
                                globals().setdefault("SESSION_OPENED_SYMBOLS", set()).add(coin_hl)

            # 4. Đưa sang Bridge nếu lệnh vượt qua toàn bộ chốt chặn
            try:
                bridge_result = process_council_result(
                    symbol=symbol,
                    council_decision=item.decision,
                    confidence=conf,
                    current_price=mark_px,
                    strength=_strength(symbol),
                    thesis=REASONS.get(ticker, ""),
                    scan_line=SCAN_INFO.get(symbol, ""),
                )
                print(f"BRIDGE: {bridge_result}")
            except Exception as exc:
                print(f"BRIDGE ERROR {symbol}: {type(exc).__name__}: {exc}")

            decisions.append(item)

            # Chấm điểm nến đóng trên luồng ngầm để không làm nghẽn vòng lặp bắt cá voi
            threading.Thread(target=wait_for_pending_candles, args=([item],), daemon=True).start()

            # Cập nhật decisions.json ngay sau mỗi tín hiệu
            payload = [asdict(d) for d in decisions]
            for p in payload:
                sym_norm = p["symbol"].replace("-", "/").upper()
                alt_key = sym_norm.split("/")[0]
                p["scan"] = SCAN_INFO.get(alt_key) or SCAN_INFO.get(sym_norm, "")
                p["model_used"] = MODEL_USED.get(sym_norm, "unknown")

            (OUT_DIR / "decisions.json").write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")

            if item.decision in {"BUY", "OVERWEIGHT", "SELL", "UNDERWEIGHT"}:
                try:
                    import subprocess, sys
                    subprocess.run([sys.executable, "scripts/paper_ledger.py", "record"], check=False)
                except Exception as exc:
                    print(f"LEDGER RECORD ERROR {symbol}: {exc}")

            measured = [d for d in decisions if d.return_pct is not None]
            wins = [d for d in measured if d.return_pct > 0]
            executable = [d for d in decisions if d.decision in {"BUY", "OVERWEIGHT", "SELL", "UNDERWEIGHT"}]
            print(f"PAPER DECISIONS: {len(executable)} executable | MEASURED: {len(measured)}")
            if measured:
                print(f"PAPER WIN RATE: {len(wins) / len(measured):.2%}")

    except KeyboardInterrupt:
        print("\n[SHUTDOWN] Đang dừng hệ thống và lưu dữ liệu 3s xuống SQLite...")
    finally:
        radar.stop()
        gatekeeper.stop()

    if not (OUT_DIR / "decisions.json").exists():
        (OUT_DIR / "decisions.json").write_text("[]", encoding="utf-8")

    print("REVIEW DECISIONS: NEVER EXECUTED")
    print("LIVE TRADING GATE: DISABLED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
