import asyncio
import atexit
import json
import math
import queue
import sqlite3
import threading
import time
import urllib.request
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple
import numpy as np
import websockets

WS_URL = "wss://api.hyperliquid.xyz/ws"
WINDOW_24H_SEC = 86_400
WARMUP_LOAD_SEC = 43_200   # Nạp lại 12 giờ (43,200 giây) từ SQLite khi khởi động
MIN_HISTORY_SEC = 15       # Tối thiểu 15 giây dữ liệu nếu chạy mới hoàn toàn chưa có DB
DB_FLUSH_INTERVAL = 5.0    # Ghi lô xuống SQLite mỗi 5 giây

# Danh sách chặn các mã meme biến động dị không cho chiếm suất Hot-Slot
BLOCKED_HOT_COINS = {"USELESS", "MELANIA"}
MIN_HOT_DAY_VOL_USD = 10_000_000.0

@dataclass
class FlowSignal:
    """Gói dữ liệu chuẩn hóa truyền từ Gatekeeper sang module phân tích."""
    coin: str
    direction: str                  # "LONG" hoặc "SHORT"
    trigger_mode: str               # "SMART_MONEY_FAST_15S" hoặc "WHALE_CLUSTER_30S"
    timestamp: int
    price: float
    px_change_pct: float
    z_score_30s: float
    cvd_15s_usd: float
    cvd_30s_usd: float
    oi_change_pct: float
    obi: float
    whale_count: int
    whale_net_usd: float
    smart_wallets_involved: List[str]
    confidence_score: float
    hawkes_intensity: float = 0.0
    hawkes_accel: float = 0.0


@dataclass
class SecondBar:
    ts_sec: int
    open_px: float = 0.0
    close_px: float = 0.0
    high_px: float = 0.0
    low_px: float = float("inf")
    buy_vol_usd: float = 0.0
    sell_vol_usd: float = 0.0
    whale_buy_usd: float = 0.0
    whale_sell_usd: float = 0.0
    whale_buyers: set = field(default_factory=set)
    whale_sellers: set = field(default_factory=set)
    oi_coins: float = 0.0
    funding: float = 0.0
    obi: float = 0.0

    @property
    def delta_usd(self) -> float:
        return self.buy_vol_usd - self.sell_vol_usd

    @property
    def total_vol_usd(self) -> float:
        return self.buy_vol_usd + self.sell_vol_usd

    def to_db_row(self, coin: str) -> tuple:
        return (
            coin,
            self.ts_sec,
            self.open_px,
            self.close_px,
            self.high_px,
            self.low_px if self.low_px != float("inf") else self.close_px,
            self.buy_vol_usd,
            self.sell_vol_usd,
            self.whale_buy_usd,
            self.whale_sell_usd,
            json.dumps(list(self.whale_buyers)),
            json.dumps(list(self.whale_sellers)),
            self.oi_coins,
            self.funding,
            self.obi,
        )


class SmartMoneyTracker:
    """Theo dõi hiệu suất ví cá voi sau 10 phút để lọc nhóm Smart Money."""
    MAJOR_COINS = {"BTC", "ETH", "SOL", "BNB"}

    def __init__(self, db_path: str):
        self.db_path = db_path
        self.pending_evals: deque = deque()
        self.smart_wallets: Dict[str, float] = {}
        self._recent_trade_ts: Dict[tuple, int] = {}  # Chống nhân bản lệnh quét nhiều mức giá
        self._last_reload_ts: int = 0
        self._init_table()
        self._reload_cache(force=True)

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=10.0)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        return conn

    def _init_table(self):
        with self._connect() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS wallet_stats (
                    wallet TEXT PRIMARY KEY,
                    wins INTEGER DEFAULT 0,
                    losses INTEGER DEFAULT 0,
                    total_vol_usd REAL DEFAULT 0.0,
                    last_updated INTEGER
                )
            """)

    def _reload_cache(self, force: bool = False):
        now = int(time.time())
        if not force and (now - self._last_reload_ts) < 15:
            return
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT wallet, wins, losses
                FROM wallet_stats
                WHERE (wins + losses) >= 6
                  AND total_vol_usd >= 50000.0
                """
            ).fetchall()
        updated = {}
        for wallet, wins, losses in rows:
            wr = wins / (wins + losses)
            if wr >= 0.65:
                updated[wallet.lower()] = wr
        self.smart_wallets = updated
        self._last_reload_ts = now

    def record_whale_trade(self, ts_sec: int, wallet: str, coin: str, side: str, px: float, notional: float):
        if not wallet or px <= 0 or notional <= 0:
            return
        w_norm = wallet.strip().lower()
        c_norm = coin.strip().upper()
        s_raw = str(side).strip().upper()
        if s_raw in ("B", "BUY", "LONG"):
            s_norm = "B"
        elif s_raw in ("A", "S", "SELL", "SHORT"):
            s_norm = "A"
        else:
            return

        # Gom cụm các fill cùng ví + coin + chiều trong vòng 30s thành 1 lần vào lệnh duy nhất
        dedup_key = (w_norm, c_norm, s_norm)
        last_ts = self._recent_trade_ts.get(dedup_key, 0)
        if (ts_sec - last_ts) < 30:
            return
        self._recent_trade_ts[dedup_key] = ts_sec

        # Dọn rác dict chống phình RAM
        if len(self._recent_trade_ts) > 5000:
            cutoff = ts_sec - 60
            self._recent_trade_ts = {k: v for k, v in self._recent_trade_ts.items() if v >= cutoff}

        self.pending_evals.append((ts_sec + 600, w_norm, c_norm, s_norm, px, notional))

    def evaluate_matured(self, current_ts: int, current_prices: Dict[str, float]):
        updates = []
        while self.pending_evals and self.pending_evals[0][0] <= current_ts:
            _, wallet, coin, side, entry_px, notional = self.pending_evals.popleft()
            now_px = current_prices.get(coin, 0.0)
            if now_px <= 0 or entry_px <= 0:
                continue

            pct_move = (now_px - entry_px) / entry_px
            # Phân tách ngưỡng kỳ vọng: coin lớn 0.25%, altcoin biến động cao 0.45%
            win_thr = 0.0025 if coin in self.MAJOR_COINS else 0.0045
            loss_thr = -0.0020 if coin in self.MAJOR_COINS else -0.0035

            signed_move = pct_move if side == "B" else -pct_move
            if signed_move >= win_thr:
                updates.append((wallet, 1, 0, notional, current_ts))
            elif signed_move <= loss_thr:
                updates.append((wallet, 0, 1, notional, current_ts))
            # Lệnh đi ngang yếu (dưới +0.05%) sau 10p không đạt kỳ vọng xung lực -> tính 1 loss nhẹ bằng cách bỏ qua hoặc phạt vào lần sau
            elif signed_move < 0.0005:
                updates.append((wallet, 0, 1, notional, current_ts))

        if updates:
            with self._connect() as conn:
                conn.executemany("""
                    INSERT INTO wallet_stats (wallet, wins, losses, total_vol_usd, last_updated)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(wallet) DO UPDATE SET
                        wins = wins + excluded.wins,
                        losses = losses + excluded.losses,
                        total_vol_usd = total_vol_usd + excluded.total_vol_usd,
                        last_updated = excluded.last_updated
                """, updates)
            self._reload_cache(force=False)


from typing import Any

class WavePositionGuard:
    """Đo vị thế sóng 4h/24h, cấu trúc 1h và nhịp đảo chiều/giãn biên 15m."""

    def __init__(self) -> None:
        self._cache_1h: dict[str, tuple[float, dict[str, Any]]] = {}
        self._cache_15m: dict[str, tuple[float, dict[str, Any]]] = {}

    @staticmethod
    def _fetch_candles(coin: str, interval: str, lookback_sec: int, now: float) -> list[dict[str, Any]]:
        import json as _json
        import urllib.request as _req

        payload = _json.dumps({
            "type": "candleSnapshot",
            "req": {
                "coin": coin,
                "interval": interval,
                "startTime": int((now - lookback_sec) * 1000),
                "endTime": int(now * 1000),
            },
        }).encode("utf-8")
        req = _req.Request(
            "https://api.hyperliquid.xyz/info",
            data=payload,
            headers={"Content-Type": "application/json"},
        )
        with _req.urlopen(req, timeout=2.5) as resp:
            data = _json.loads(resp.read().decode("utf-8"))
        return data if isinstance(data, list) else []

    @staticmethod
    def _calc_ema(closes: list[float]) -> tuple[float, float]:
        ema9 = closes[0]
        ema21 = closes[0]
        for c in closes[1:]:
            ema9 = c * (2.0 / 10.0) + ema9 * (1.0 - 2.0 / 10.0)
            ema21 = c * (2.0 / 22.0) + ema21 * (1.0 - 2.0 / 22.0)
        return ema9, ema21

    @staticmethod
    def _calc_rsi(closes: list[float], period: int = 14) -> float:
        if len(closes) <= period:
            return 50.0
        diffs = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
        avg_gain = sum(max(d, 0.0) for d in diffs[:period]) / period
        avg_loss = sum(max(-d, 0.0) for d in diffs[:period]) / period
        for d in diffs[period:]:
            gain = max(d, 0.0)
            loss = max(-d, 0.0)
            avg_gain = (avg_gain * (period - 1) + gain) / period
            avg_loss = (avg_loss * (period - 1) + loss) / period
        if avg_loss <= 1e-9:
            return 100.0 if avg_gain > 0 else 50.0
        rs = avg_gain / avg_loss
        return 100.0 - (100.0 / (1.0 + rs))

    def _get_1h(self, coin: str, now: float) -> dict[str, Any] | None:
        cached = self._cache_1h.get(coin)
        if cached and (now - cached[0]) < 180.0:
            return dict(cached[1])
        candles = self._fetch_candles(coin, "1h", 32 * 3600, now)
        if len(candles) < 16:
            return None
        closes = [float(c["c"]) for c in candles]
        highs = [float(c["h"]) for c in candles]
        lows = [float(c["l"]) for c in candles]
        ema9, ema21 = self._calc_ema(closes)
        data = {
            "ema9": ema9,
            "ema21": ema21,
            "rsi_1h": self._calc_rsi(closes, 14),
            "hi_24": max(highs[-24:]),
            "lo_24": min(lows[-24:]),
            "hi_4": max(highs[-4:]),
            "lo_4": min(lows[-4:]),
        }
        self._cache_1h[coin] = (now, data)
        return dict(data)

    def _get_15m(self, coin: str, now: float) -> dict[str, Any] | None:
        cached = self._cache_15m.get(coin)
        if cached and (now - cached[0]) < 60.0:
            return dict(cached[1])
        candles = self._fetch_candles(coin, "15m", 10 * 3600, now)
        if len(candles) < 16:
            return None
        closes = [float(c["c"]) for c in candles]
        highs = [float(c["h"]) for c in candles]
        lows = [float(c["l"]) for c in candles]
        ema9, ema21 = self._calc_ema(closes)
        data = {
            "ema9_15m": ema9,
            "ema21_15m": ema21,
            "rsi_15m": self._calc_rsi(closes, 14),
            "hi_1h": max(highs[-4:]),
            "lo_1h": min(lows[-4:]),
        }
        self._cache_15m[coin] = (now, data)
        return dict(data)

    def inspect(self, coin: str, px_now: float) -> dict[str, Any]:
        default = {
            "valid": False,
            "trend_1h": "FLAT",
            "trend_15m": "FLAT",
            "rsi_1h": 50.0,
            "rsi_15m": 50.0,
            "range_24h_pct": 50.0,
            "range_4h_pct": 50.0,
            "range_1h_pct": 50.0,
            "dist_ema21_pct": 0.0,
            "dist_ema21_15m_pct": 0.0,
            "wave_state": "NEUTRAL",
            "summary": "MACRO_1H:N/A",
        }
        if px_now <= 0:
            return default

        now = time.time()
        try:
            d1h = self._get_1h(coin, now)
            if not d1h:
                return default
            d15m = self._get_15m(coin, now)
        except Exception:
            return default

        hi_24 = max(float(d1h["hi_24"]), px_now)
        lo_24 = min(float(d1h["lo_24"]), px_now)
        hi_4 = max(float(d1h["hi_4"]), px_now)
        lo_4 = min(float(d1h["lo_4"]), px_now)
        ema9 = float(d1h["ema9"])
        ema21 = float(d1h["ema21"])
        rsi_1h = float(d1h["rsi_1h"])

        r24 = ((px_now - lo_24) / (hi_24 - lo_24) * 100.0) if (hi_24 - lo_24) > 1e-9 else 50.0
        r4 = ((px_now - lo_4) / (hi_4 - lo_4) * 100.0) if (hi_4 - lo_4) > 1e-9 else 50.0
        dist_ema21 = ((px_now - ema21) / ema21 * 100.0) if ema21 > 0 else 0.0

        if px_now > ema21 and ema9 >= ema21 * 0.999:
            trend_1h = "UP"
        elif px_now < ema21 and ema9 <= ema21 * 1.001:
            trend_1h = "DOWN"
        else:
            trend_1h = "FLAT"

        if d15m:
            ema9_15 = float(d15m["ema9_15m"])
            ema21_15 = float(d15m["ema21_15m"])
            rsi_15m = float(d15m["rsi_15m"])
            hi_1h = max(float(d15m["hi_1h"]), px_now)
            lo_1h = min(float(d15m["lo_1h"]), px_now)
            r1 = ((px_now - lo_1h) / (hi_1h - lo_1h) * 100.0) if (hi_1h - lo_1h) > 1e-9 else 50.0
            dist_ema21_15m = ((px_now - ema21_15) / ema21_15 * 100.0) if ema21_15 > 0 else 0.0
            if px_now > ema21_15 and ema9_15 >= ema21_15 * 0.9992:
                trend_15m = "UP"
            elif px_now < ema21_15 and ema9_15 <= ema21_15 * 1.0008:
                trend_15m = "DOWN"
            else:
                trend_15m = "FLAT"
        else:
            rsi_15m = rsi_1h
            r1 = r4
            dist_ema21_15m = dist_ema21
            trend_15m = trend_1h

        if rsi_15m >= 76.0 or dist_ema21_15m >= 2.2 or (r24 >= 92.0 and rsi_1h >= 70.0):
            wave_state = "OVEREXTENDED_TOP"
        elif rsi_15m <= 24.0 or dist_ema21_15m <= -2.2 or (r24 <= 8.0 and rsi_1h <= 30.0):
            wave_state = "FALLING_KNIFE"
        elif trend_1h in ("DOWN", "FLAT") and r24 <= 32.0 and trend_15m == "UP" and 42.0 <= rsi_15m <= 64.0:
            wave_state = "EARLY_REVERSAL_UP"
        elif trend_1h in ("UP", "FLAT") and r24 >= 68.0 and trend_15m == "DOWN" and 36.0 <= rsi_15m <= 58.0:
            wave_state = "EARLY_REVERSAL_DOWN"
        elif trend_1h == "UP" and trend_15m == "UP":
            wave_state = "TREND_UP"
        elif trend_1h == "DOWN" and trend_15m == "DOWN":
            wave_state = "TREND_DOWN"
        else:
            wave_state = "NEUTRAL"

        return {
            "valid": True,
            "trend_1h": trend_1h,
            "trend_15m": trend_15m,
            "rsi_1h": round(rsi_1h, 1),
            "rsi_15m": round(rsi_15m, 1),
            "range_24h_pct": round(r24, 1),
            "range_4h_pct": round(r4, 1),
            "range_1h_pct": round(r1, 1),
            "dist_ema21_pct": round(dist_ema21, 3),
            "dist_ema21_15m_pct": round(dist_ema21_15m, 3),
            "wave_state": wave_state,
            "summary": (
                f"1H={trend_1h}|15M={trend_15m}|State={wave_state}|"
                f"R24={r24:.0f}%|R4={r4:.0f}%|R1={r1:.0f}%|"
                f"RSI1h={rsi_1h:.1f}|RSI15m={rsi_15m:.1f}|dEMA15m={dist_ema21_15m:+.2f}%"
            ),
        }


class BotProfiler:
    """Nhận diện bẫy Stop-Hunt quét SL, tường kê ảo Spoof Wall và rửa volume MM trên Hyperliquid."""

    def detect_trap(
        self,
        side: str,
        z_30s: float,
        oi_pct: float,
        obi_now: float,
        cvd_15s: float,
        px_pct: float,
        hk_intensity: float,
    ) -> tuple[bool, str]:
        # 1. Bẫy quét SL (Stop-Hunt): Xung lực giật cực đoan nhưng OI không tăng/giảm (đóng lệnh cũ, không có tiền mới)
        if (abs(z_30s) >= 8.0 or hk_intensity >= 12.0) and oi_pct <= 0.002:
            return True, f"STOP_HUNT_TRAP(z={z_30s:+.1f}, hk={hk_intensity:.1f}, oi={oi_pct:+.4f}%)"

        # 2. Bẫy tường kê ảo (Spoof Wall): OBI lệch cực đại nhưng OI đứng im hoặc CVD 15s đi ngược
        if side == "LONG" and obi_now >= 0.85 and (oi_pct <= 0.01 or cvd_15s <= 0):
            return True, f"SPOOF_WALL_LONG(obi={obi_now:+.2f}, oi={oi_pct:+.4f}%)"
        if side == "SHORT" and obi_now <= -0.85 and (oi_pct <= 0.01 or cvd_15s >= 0):
            return True, f"SPOOF_WALL_SHORT(obi={obi_now:+.2f}, oi={oi_pct:+.4f}%)"

        # 3. Rửa volume MM (Wash Churn): Volume nhảy vọt nhưng giá đi ngang và OI không mở thêm
        if abs(px_pct) < 0.09 and abs(z_30s) >= 4.0 and oi_pct <= 0.001:
            return True, f"MM_WASH_CHURN(px={px_pct:+.2f}%, oi={oi_pct:+.4f}%)"

        return False, ""


class HyperliquidFlowGatekeeper:
    """Nút lọc đầu vào chạy ngầm, tự động lưu & nạp lại 12h dữ liệu từ SQLite khi restart."""
    def _adaptive_gate(
        self, coin: str, now_ts: float, w_thr: float,
        z30: float, c15: float, c30: float,
        px: float, oi: float, obi: float, wnet: float, absb: bool
    ) -> tuple[bool, bool, float, float]:
        """Tự hiệu chỉnh ngưỡng cá voi & nhận diện sóng bền 5m từ lịch sử lệnh."""
        import json, os

        cache = getattr(self, "_ac", None)
        if not cache or (now_ts - cache[0]) > 60.0:
            wm, wc, mc = 0.85, 35_000.0, 1.15
            ledger_paths = (
                "/root/bot/paper-ledger-hl/ledger.json",
                "/root/bot_data/paper-ledger-hl/ledger.json",
                "paper-ledger-hl/ledger.json",
            )
            try:
                for lp in ledger_paths:
                    if os.path.exists(lp):
                        with open(lp, "r", encoding="utf-8") as f:
                            data = json.load(f)
                        raw = data.get("trades", []) if isinstance(data, dict) else data
                        closed = [
                            t for t in raw
                            if isinstance(t, dict) and (t.get("exit_price") or t.get("exit_time"))
                        ][-15:]
                        if len(closed) >= 4:
                            wins = sum(
                                1 for t in closed
                                if float(t.get("pnl_pct") or t.get("net_pnl_pct") or 0) > 0
                            )
                            wr = wins / len(closed)
                            if wr < 0.45:
                                wm, wc, mc = 0.90, 45_000.0, 0.85
                            elif wr >= 0.60:
                                wm, wc, mc = 0.75, 32_000.0, 1.25
                        break
            except Exception:
                pass
            cache = (now_ts, (wm, wc, mc))
            self._ac = cache

        wm, wc, mc = cache[1]
        cap = min(wc, w_thr * wm)
        if absb or oi < -0.005:
            return False, False, mc, cap

        bars = getattr(self, "bars", {}).get(coin, [])
        b5 = [b for b in bars if (now_ts - getattr(b, "ts_sec", 0.0)) <= 300.0]
        v5 = sum(float(getattr(b, "total_vol_usd", 0.0)) for b in b5)
        if len(b5) < 20 or v5 <= 1_000.0:
            return False, False, mc, cap

        d5 = sum(float(getattr(b, "delta_usd", 0.0)) for b in b5)
        is_hot = coin in getattr(self, "hot_coin_expiry", {})
        rq = 0.08 if is_hot else 0.11
        md = max(8_000.0, w_thr * 0.6)

        if v5 <= 0:
            return False, False, mc, cap

        trend_long = (
            (d5 / v5) >= rq and d5 >= md
            and c30 > 0 and c15 > 0 and z30 >= 0.75
            and 0.08 <= px <= mc and obi >= -0.25 and wnet >= 0
        )
        trend_short = (
            (d5 / v5) <= -rq and d5 <= -md
            and c30 < 0 and c15 < 0 and z30 <= -0.75
            and -mc <= px <= -0.08 and obi <= 0.25 and wnet <= 0
        )
        return trend_long, trend_short, mc, cap

    def __init__(
        self,
        coins: List[str],
        whale_min_usd: Dict[str, float],
        default_whale_usd: float = 50_000.0,
        db_path: str = "hl_gatekeeper.db",
        max_queue_size: int = 50,
    ):
        self.coins = coins
        self.whale_min_usd = whale_min_usd
        self.default_whale_usd = default_whale_usd
        self.db_path = db_path
        self.boot_ts = int(time.time())

        self.bars: Dict[str, deque[SecondBar]] = {c: deque(maxlen=WINDOW_24H_SEC) for c in coins}
        self.current_bar: Dict[str, Optional[SecondBar]] = {c: None for c in coins}
        self.latest_px: Dict[str, float] = {c: 0.0 for c in coins}
        self.latest_oi: Dict[str, float] = {c: 0.0 for c in coins}
        self.latest_funding: Dict[str, float] = {c: 0.0 for c in coins}
        self.latest_obi: Dict[str, float] = {c: 0.0 for c in coins}

        self.seen_tids: deque = deque(maxlen=50_000)
        self.seen_tid_set: set = set()
        self.last_alert_ts: Dict[str, int] = defaultdict(int)

        # Bộ đệm ghi lô SQLite
        self._db_buffer: List[tuple] = []
        self._db_lock = threading.Lock()
        self._last_prune_ts = self.boot_ts

        # Giao tiếp Thread-Safe với pipeline chính
        self.signal_queue: queue.Queue[FlowSignal] = queue.Queue(maxsize=max_queue_size)
        self._lock = threading.RLock()
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._sub_commands: queue.Queue = queue.Queue()
        self.hot_coin_expiry: Dict[str, float] = {}

        self._init_db()
        self.tracker = SmartMoneyTracker(db_path)
        self._load_history_from_db()
        atexit.register(self.stop)

    def add_hot_coin(self, coin: str, day_volume_usd: float, ttl_sec: int = 7200):
        """Nạp nóng altcoin/meme thanh khoản tốt đang biến động mạnh vào luồng quét 3s."""
        if coin in BLOCKED_HOT_COINS or day_volume_usd < MIN_HOT_DAY_VOL_USD:
            return
        with self._lock:
            if coin in self.bars:
                if coin in self.hot_coin_expiry:
                    self.hot_coin_expiry[coin] = time.time() + ttl_sec
                return

            # Tự động tính ngưỡng cá voi = 0.015% volume 24h (tối thiểu $4,500)
            dynamic_threshold = max(4_500.0, min(100_000.0, day_volume_usd * 0.00015))
            self.whale_min_usd[coin] = dynamic_threshold
            self.bars[coin] = deque(maxlen=WINDOW_24H_SEC)
            self.current_bar[coin] = None
            self.latest_px[coin] = 0.0
            self.latest_oi[coin] = 0.0
            self.latest_funding[coin] = 0.0
            self.latest_obi[coin] = 0.0
            self.hot_coin_expiry[coin] = time.time() + ttl_sec
            threading.Thread(target=self.seed_baseline_from_candles, args=([coin], 15), daemon=True).start()
            self._sub_commands.put(("SUBSCRIBE", coin))
            print(f"[Hot-Slot ADD] Nạp nóng {coin} vào quét 3s | Ngưỡng cá voi: ${dynamic_threshold:,.0f}")

    def cleanup_expired_hot_coins(self):
        """Gỡ các altcoin đã nguội sau 2 giờ để giải phóng tài nguyên."""
        now = time.time()
        with self._lock:
            expired = [c for c, exp in self.hot_coin_expiry.items() if now > exp]
            for coin in expired:
                self.hot_coin_expiry.pop(coin, None)
                self.bars.pop(coin, None)
                self.current_bar.pop(coin, None)
                self._sub_commands.put(("UNSUBSCRIBE", coin))
                print(f"[Hot-Slot REMOVE] Gỡ {coin} do đã hạ nhiệt")

    def _init_db(self):
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS flow_3s (
                    coin TEXT,
                    ts_sec INTEGER,
                    open_px REAL,
                    close_px REAL,
                    high_px REAL,
                    low_px REAL,
                    buy_vol_usd REAL,
                    sell_vol_usd REAL,
                    whale_buy_usd REAL,
                    whale_sell_usd REAL,
                    whale_buyers_json TEXT,
                    whale_sellers_json TEXT,
                    oi_coins REAL,
                    funding REAL,
                    obi REAL,
                    PRIMARY KEY (coin, ts_sec)
                )
            """)
            conn.execute("CREATE INDEX IF NOT EXISTS idx_flow_3s_coin_ts ON flow_3s (coin, ts_sec);")

    def _load_history_from_db(self):
        """Nạp tối đa 12 giờ dữ liệu lịch sử từ SQLite vào RAM khi khởi động."""
        BAR_SEC = 3 
        cutoff_ts = int(time.time()) - WARMUP_LOAD_SEC
        empty_set = set()

        with sqlite3.connect(self.db_path, timeout=10.0) as conn:
            conn.execute("CREATE INDEX IF NOT EXISTS idx_flow_3s_coin_ts ON flow_3s(coin, ts_sec)")

            for coin in self.coins:
                max_bars = getattr(self.bars[coin], "maxlen", None)
                if max_bars:
                    rows = conn.execute(
                        """
                        SELECT ts_sec, open_px, close_px, high_px, low_px,
                               buy_vol_usd, sell_vol_usd, whale_buy_usd, whale_sell_usd,
                               whale_buyers_json, whale_sellers_json, oi_coins, funding, obi
                        FROM flow_3s
                        WHERE coin = ? AND ts_sec >= ?
                        ORDER BY ts_sec DESC
                        LIMIT ?
                        """,
                        (coin, cutoff_ts, max_bars),
                    ).fetchall()
                    rows.reverse()
                else:
                    rows = conn.execute(
                        """
                        SELECT ts_sec, open_px, close_px, high_px, low_px,
                               buy_vol_usd, sell_vol_usd, whale_buy_usd, whale_sell_usd,
                               whale_buyers_json, whale_sellers_json, oi_coins, funding, obi
                        FROM flow_3s
                        WHERE coin = ? AND ts_sec >= ?
                        ORDER BY ts_sec ASC
                        """,
                        (coin, cutoff_ts),
                    ).fetchall()

                if not rows:
                    print(f"[Warm-Start] {coin}: Chưa có dữ liệu lịch sử trong SQLite (sẽ warm-up sau {MIN_HISTORY_SEC}s).")
                    continue

                # Parse dữ liệu ngoài _lock và lọc trùng ts_sec
                parsed_bars = []
                last_ts = -1
                for r in rows:
                    ts_val = r[0]
                    if ts_val <= last_ts:
                        continue
                    last_ts = ts_val

                    buyers = set(json.loads(r[9])) if (r[9] and r[9] != "[]") else empty_set
                    sellers = set(json.loads(r[10])) if (r[10] and r[10] != "[]") else empty_set

                    parsed_bars.append(
                        SecondBar(
                            ts_sec=ts_val,
                            open_px=r[1],
                            close_px=r[2],
                            high_px=r[3],
                            low_px=r[4],
                            buy_vol_usd=r[5],
                            sell_vol_usd=r[6],
                            whale_buy_usd=r[7],
                            whale_sell_usd=r[8],
                            whale_buyers=buyers,
                            whale_sellers=sellers,
                            oi_coins=r[11],
                            funding=r[12],
                            obi=r[13],
                        )
                    )

                if not parsed_bars:
                    continue

                with self._lock:
                    self.bars[coin].extend(parsed_bars)
                    last_bar = self.bars[coin][-1]
                    self.latest_px[coin] = last_bar.close_px
                    self.latest_oi[coin] = last_bar.oi_coins
                    self.latest_funding[coin] = last_bar.funding
                    self.latest_obi[coin] = last_bar.obi
                    bar_cnt = len(self.bars[coin])

                loaded_sec = bar_cnt * BAR_SEC
                status = (
                    "SẴN SÀNG CHẠY NGAY"
                    if loaded_sec >= MIN_HISTORY_SEC
                    else f"Còn thiếu {MIN_HISTORY_SEC - loaded_sec}s"
                )
                print(
                    f"[Warm-Start] {coin}: Đã nạp {bar_cnt:,} nến (~{loaded_sec / 3600:.2f}h) từ SQLite "
                    f"| Smart Wallets: {len(self.tracker.smart_wallets)} -> {status}"
                )

    def _enqueue_db_bar(self, coin: str, bar: SecondBar):
        row = bar.to_db_row(coin)
        with self._db_lock:
            self._db_buffer.append(row)

    def _flush_db_buffer(self):
        """Ghi toàn bộ lô dữ liệu 3s đang chờ xuống SQLite trong 1 transaction."""
        with self._db_lock:
            if not self._db_buffer:
                return
            batch = self._db_buffer
            self._db_buffer = []

        try:
            with sqlite3.connect(self.db_path, timeout=10.0) as conn:
                conn.executemany(
                    "INSERT OR REPLACE INTO flow_3s VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    batch,
                )
                now_ts = int(time.time())
                if now_ts - self._last_prune_ts >= 3600:
                    conn.execute("DELETE FROM flow_3s WHERE ts_sec < ?", (now_ts - WINDOW_24H_SEC,))
                    self._last_prune_ts = now_ts
        except Exception as e:
            print(f"[SQLite Flush Error] {e}")

    def start_background(self):
        """Khởi chạy WebSocket sensor trong background thread riêng biệt."""
        if self._thread and self._thread.is_alive():
            return
        self.boot_ts = int(time.time())
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._run_event_loop, daemon=True, name="HL-Gatekeeper")
        self._thread.start()

    def stop(self):
        """Dừng bot an toàn và xả nốt dữ liệu còn nằm trên RAM xuống SQLite."""
        if not self._stop_event.is_set():
            self._stop_event.set()
            with self._lock:
                for coin, bar in self.current_bar.items():
                    if bar is not None:
                        self._enqueue_db_bar(coin, bar)
                        self.current_bar[coin] = None
            self._flush_db_buffer()

    def poll_signal(self, timeout: float = 0.5) -> Optional[FlowSignal]:
        """Lấy tín hiệu đã qua bộ lọc để đánh thức module phân tích."""
        try:
            return self.signal_queue.get(timeout=timeout)
        except queue.Empty:
            return None

    def _compute_hawkes_metrics(
        self,
        bars_window: List[SecondBar],
        whale_thr: float,
        half_life_sec: float = 15.0,
        accel_lag_sec: float = 8.0,
    ) -> Tuple[float, float, float, float]:
        """
        Mô hình Hawkes Process tự kích thích trên các thanh 3s:
        Trả về (hawkes_buy, hawkes_sell, accel_buy, accel_sell) tính theo bội số ngưỡng cá voi.
        """
        if not bars_window:
            return 0.0, 0.0, 0.0, 0.0

        ref_ts = float(bars_window[-1].ts_sec)
        prev_ts = ref_ts - accel_lag_sec
        beta = math.log(2.0) / max(1.0, half_life_sec)
        denom = max(1.0, whale_thr)

        h_buy = 0.0
        h_sell = 0.0
        h_buy_prev = 0.0
        h_sell_prev = 0.0

        for b in bars_window:
            b_ts = float(b.ts_sec)
            dt_now = max(0.0, ref_ts - b_ts)
            w_now = math.exp(-beta * dt_now)

            # Lệnh cá voi được nhân hệ số 1.5x trọng số kích thích sóng
            buy_unit = (b.buy_vol_usd + 0.5 * b.whale_buy_usd) / denom
            sell_unit = (b.sell_vol_usd + 0.5 * b.whale_sell_usd) / denom

            h_buy += buy_unit * w_now
            h_sell += sell_unit * w_now

            if b_ts <= prev_ts:
                w_prev = math.exp(-beta * (prev_ts - b_ts))
                h_buy_prev += buy_unit * w_prev
                h_sell_prev += sell_unit * w_prev

        return h_buy, h_sell, (h_buy - h_buy_prev), (h_sell - h_sell_prev)

    
    def verify_before_execution(
        self,
        coin: str,
        intended_side: str,
        signal_whale_net: float = 0.0,
        signal_price: float = 0.0,
    ) -> Tuple[bool, str]:
        """TẦNG 2 (PRE-TRADE VETO + SMART WALLET FOLLOW + MULTI-LEADER WAVE)."""
        try:
            from scripts.smart_wallet_memory import SMART_WALLET_MEM, check_multi_leader_wave
        except ImportError:
            from smart_wallet_memory import SMART_WALLET_MEM, check_multi_leader_wave

        with self._lock:
            now_sec = int(time.time())
            if (now_sec - self.boot_ts) < 15:
                return False, "VETO: Dữ liệu 15s cuối chưa liên tục sau khi kết nối lại"

            btc_bars = self.bars.get("BTC")
            ws_alive = bool(btc_bars and (now_sec - btc_bars[-1].ts_sec) <= 15)
            if not ws_alive:
                return False, "VETO: Luồng WebSocket tạm gián đoạn (>15s)"

            history = self.bars.get(coin)
            is_hot_coin = coin in self.hot_coin_expiry
            if not history or (not is_hot_coin and len(history) < 6):
                return False, "Thiếu dữ liệu 3s để xác minh 15s cuối & 5s đầu nến"

            recent_15s = [b for b in history if b.ts_sec >= (now_sec - 18)]
            if not is_hot_coin and len(recent_15s) < 5:
                return False, "VETO: Dữ liệu 15s cuối chưa liên tục sau khi kết nối lại"

            cvd_15s = sum(b.delta_usd for b in recent_15s)
            vol_15s = sum(b.total_vol_usd for b in recent_15s)
            if recent_15s:
                px_start = recent_15s[0].open_px
                px_now = recent_15s[-1].close_px
                obi_now = recent_15s[-1].obi
            else:
                px_start = float(self.latest_px.get(coin, signal_price))
                px_now = px_start
                obi_now = float(self.latest_obi.get(coin, 0.0))

            px_move_15s = ((px_now - px_start) / px_start) * 100.0 if px_start > 0 else 0.0

            # Tách riêng 5s-6s gần nhất (đầu nến 1m mới khi quét ở giây 12) để chống pha quay xe ngay mở nến
            recent_5s = [b for b in recent_15s if b.ts_sec >= (now_sec - 6)]
            if not recent_5s and recent_15s:
                recent_5s = recent_15s[-2:]
            cvd_5s = sum(b.delta_usd for b in recent_5s)
            vol_5s = sum(b.total_vol_usd for b in recent_5s)
            px_start_5s = recent_5s[0].open_px if recent_5s else px_now
            px_move_5s = ((px_now - px_start_5s) / px_start_5s) * 100.0 if px_start_5s > 0 else 0.0

            side = intended_side.upper()
            whale_thr = self._get_whale_threshold(coin)
            base_net = abs(float(signal_whale_net))

            # 1. Bộ lọc sóng đa đầu tàu (BTC, ETH, SOL, HYPE, BNB) & hệ sinh thái
            wave_ok, eco_boost, wave_note = check_multi_leader_wave(
                self.bars, coin, side, now_sec
            )
            if not wave_ok:
                return False, wave_note

            # 2. Quét & chấm điểm ví thông minh tỷ lệ thắng cao (lưu brain_memory)
            same_wallets_set = set()
            opp_wallets_set = set()
            whale_bar_hits = 0
            for b in recent_15s:
                b_buyers = getattr(b, "whale_buyers", None) or ()
                b_sellers = getattr(b, "whale_sellers", None) or ()
                if side == "LONG":
                    same_wallets_set.update(b_buyers)
                    opp_wallets_set.update(b_sellers)
                    if b.delta_usd <= -whale_thr:
                        whale_bar_hits += 1
                else:
                    same_wallets_set.update(b_sellers)
                    opp_wallets_set.update(b_buyers)
                    if b.delta_usd >= whale_thr:
                        whale_bar_hits += 1

            tracker_dict = getattr(getattr(self, "tracker", None), "smart_wallets", None)
            elite_same, elite_opp, trap_same, trap_opp = SMART_WALLET_MEM.inspect_with_traps(
                list(same_wallets_set), list(opp_wallets_set), tracker_dict
            )

            # Nếu ví win-rate cao (>= 65%) đang đánh ngược chiều trong 15s cuối -> VETO ngay
            if elite_opp and elite_opp[0][1].get("win_rate", 0.0) >= 65.0:
                top_addr, top_info = elite_opp[0]
                return (
                    False,
                    f"VETO: Ví Smart Wallet win-rate cao đánh ngược chiều ({top_addr[:8]}.. WR={top_info['win_rate']}%)",
                )

            # Nếu chỉ có cụm ví FOMO/bẫy (>= 2 ví WR <= 36%) lao vào mà không có ví thắng đi cùng -> VETO
            if len(trap_same) >= 2 and not elite_same:
                t_addr, t_info = trap_same[0]
                return (
                    False,
                    f"VETO: Bẫy FOMO ({len(trap_same)} ví bot/thua lỗ lao vào, vd {t_addr[:8]}.. WR={t_info['win_rate']}%)",
                )

            whale_counter_cnt = len(opp_wallets_set) if opp_wallets_set else whale_bar_hits

            # Cường độ & gia tốc Hawkes trong 15s cuối
            h_buy, h_sell, accel_buy, accel_sell = self._compute_hawkes_metrics(
                recent_15s, whale_thr, half_life_sec=8.0, accel_lag_sec=6.0
            )

            veto_limit = max(whale_thr * 1.2, base_net * 0.25)
            flip_limit = max(whale_thr * 2.0, base_net * 0.40)
            abs_vol_limit = max(100_000.0, whale_thr * 6.5)

            obi_start = recent_15s[0].obi if recent_15s else obi_now
            obi_shift = obi_now - obi_start

            flow_norm = abs(cvd_15s) / max(whale_thr, 1.0)
            kyle_lambda = abs(px_move_15s) / max(flow_norm, 0.05)

            pow_buy = pow_sell = 0.0
            if recent_15s:
                t_end = float(recent_15s[-1].ts_sec)
                for b in recent_15s:
                    dt = max(0.0, t_end - float(b.ts_sec))
                    w_pow = (1.0 + dt / 2.0) ** (-1.35)
                    pow_buy += ((b.buy_vol_usd + 0.5 * b.whale_buy_usd) / max(whale_thr, 1.0)) * w_pow
                    pow_sell += ((b.sell_vol_usd + 0.5 * b.whale_sell_usd) / max(whale_thr, 1.0)) * w_pow
            tail_ratio = (pow_buy / max(h_buy, 1e-4)) if side == "LONG" else (pow_sell / max(h_sell, 1e-4))

            # Kiểm tra điều kiện đánh theo ví thông minh (phải thuận chỉ số thực tế)
            smart_follow_tag = ""
            if elite_same:
                best_addr, best_info = elite_same[0]
                indicators_aligned = (
                    (side == "LONG" and px_move_15s > 0.01 and obi_now >= -0.25 and tail_ratio >= 0.50)
                    or (side == "SHORT" and px_move_15s < -0.01 and obi_now <= 0.25 and tail_ratio >= 0.50)
                )
                if indicators_aligned:
                    wr_val = best_info.get("win_rate", 0.0)
                    pf_val = best_info.get("profit_factor", 0.0)
                    smart_follow_tag = f" | SMART_FOLLOW={best_addr[:8]}..(WR={wr_val}%,PF={pf_val})"
                    veto_limit *= 1.35

            if side == "LONG":
                # Kiểm tra 5s đầu nến mới: nếu vừa sang nến đã bị xả ngược & giá sập -> VETO ngay
                if cvd_5s <= -(whale_thr * 0.45) and px_move_5s <= -0.05:
                    return (
                        False,
                        f"VETO: Đảo chiều xả ngay 5s đầu nến mới (CVD5s=${cvd_5s:+,.0f}, dPx5s={px_move_5s:+.2f}%)",
                    )
                if (
                    whale_counter_cnt >= 2
                    and cvd_15s <= -flip_limit
                    and signal_price > 0
                    and px_now < signal_price
                    and h_sell >= 1.25
                    and accel_sell > 0.15
                ):
                    return (
                        False,
                        f"VETO: Bẫy tăng ({whale_counter_cnt} ví cá voi xả ${abs(cvd_15s):,.0f}, "
                        f"HkSell={h_sell:.2f}({accel_sell:+.2f}), giá gãy {px_now:.6g} < {signal_price:.6g})",
                    )
                if cvd_15s < -veto_limit or (h_sell >= 1.65 and accel_sell > 0.35 and cvd_15s < -(veto_limit * 0.65)):
                    return (
                        False,
                        f"VETO: Cá voi quay đầu xả mạnh 15s cuối (CVD15s=${cvd_15s:,.0f}, HkSell={h_sell:.2f}({accel_sell:+.2f}))",
                    )
                if vol_15s > abs_vol_limit and px_move_15s < 0.01:
                    return False, "VETO: Tường Ask đang hấp thụ toàn bộ lực mua (Absorption Trap)"
                if tail_ratio < 0.40 and cvd_15s < -(whale_thr * 0.25):
                    return False, f"VETO: Nến phân phối đỉnh, lực bán đè ngược ở đuôi (R={tail_ratio:.2f}, CVD15s=${cvd_15s:+,.0f})"
                if px_move_15s > 0.25 and vol_15s < (whale_thr * 0.8) and kyle_lambda > 0.55:
                    return False, f"VETO: Quét giá thanh khoản mỏng (Kyle={kyle_lambda:.2f}, Vol15s=${vol_15s:,.0f})"

                retrace_ratio = abs(cvd_15s) / max(abs(signal_whale_net), 1.0)
                if cvd_15s < -(whale_thr * 0.35) and h_buy < 0.35 and (retrace_ratio > 0.15 or h_sell >= 0.65):
                    return False, f"VETO: Lực bán quay lại áp đảo sau khi đóng nến (CVD15s=${cvd_15s:+,.0f}, HkSell={h_sell:.2f})"
                extra = f" | {wave_note}" if wave_note else ""
                return True, (
                    f"PASS: Dòng tiền 15s+5s ủng hộ Long (CVD15s=${cvd_15s:+,.0f}, CVD5s=${cvd_5s:+,.0f}, "
                    f"Hk={h_buy:.2f}/{h_sell:.2f}, Kyle={kyle_lambda:.2f}, dOBI={obi_shift:+.2f}, R={tail_ratio:.2f}{smart_follow_tag}{extra})"
                )

            elif side == "SHORT":
                # Kiểm tra 5s đầu nến mới: nếu vừa sang nến đã bị gom ngược & giá bật -> VETO ngay
                if cvd_5s >= (whale_thr * 0.45) and px_move_5s >= 0.05:
                    return (
                        False,
                        f"VETO: Đảo chiều gom mạnh ngay 5s đầu nến mới (CVD5s=${cvd_5s:+,.0f}, dPx5s={px_move_5s:+.2f}%)",
                    )
                if (
                    whale_counter_cnt >= 2
                    and cvd_15s >= flip_limit
                    and signal_price > 0
                    and px_now > signal_price
                    and h_buy >= 1.25
                    and accel_buy > 0.15
                ):
                    return (
                        False,
                        f"VETO: Bẫy giảm ({whale_counter_cnt} ví cá voi gom +${cvd_15s:,.0f}, "
                        f"HkBuy={h_buy:.2f}({accel_buy:+.2f}), giá vượt {px_now:.6g} > {signal_price:.6g})",
                    )
                if cvd_15s > veto_limit or (h_buy >= 1.65 and accel_buy > 0.35 and cvd_15s > (veto_limit * 0.65)):
                    return (
                        False,
                        f"VETO: Lực mua bắt đáy hấp thụ ngược 15s cuối (CVD15s=+${cvd_15s:,.0f}, HkBuy={h_buy:.2f}({accel_buy:+.2f}))",
                    )
                if vol_15s > abs_vol_limit and px_move_15s > -0.01:
                    return False, "VETO: Tường Bid đang đỡ giá cứng (Absorption Trap)"
                if tail_ratio < 0.40 and cvd_15s > (whale_thr * 0.25):
                    return False, f"VETO: Nến rút chân đáy, lực mua đè ngược ở đuôi (R={tail_ratio:.2f}, CVD15s=+${cvd_15s:,.0f})"
                if px_move_15s < -0.25 and vol_15s < (whale_thr * 0.8) and kyle_lambda > 0.55:
                    return False, f"VETO: Đạp giá thanh khoản mỏng (Kyle={kyle_lambda:.2f}, Vol15s=${vol_15s:,.0f})"

                retrace_ratio = abs(cvd_15s) / max(abs(signal_whale_net), 1.0)
                if cvd_15s > (whale_thr * 0.35) and h_sell < 0.35 and (retrace_ratio > 0.15 or h_buy >= 0.65):
                    return False, f"VETO: Lực mua quay lại áp đảo sau khi đóng nến (CVD15s=+${cvd_15s:,.0f}, HkBuy={h_buy:.2f})"
                extra = f" | {wave_note}" if wave_note else ""
                return True, (
                    f"PASS: Dòng tiền 15s+5s ủng hộ Short (CVD15s=${cvd_15s:+,.0f}, CVD5s=${cvd_5s:+,.0f}, "
                    f"Hk={h_buy:.2f}/{h_sell:.2f}, Kyle={kyle_lambda:.2f}, dOBI={obi_shift:+.2f}, R={tail_ratio:.2f}{smart_follow_tag}{extra})"
                )

            else:
                return False, f"VETO: Hướng lệnh không hợp lệ ({side})"

    def _get_whale_threshold(self, coin: str) -> float:
        whale_map = getattr(self, "whale_min_usd", {})
        if coin in whale_map:
            return float(whale_map[coin])

        day_vol = getattr(self, "latest_day_vol", {}).get(coin, 0.0)
        if day_vol > 0:
            dyn_thr = day_vol * 0.00015
            return float(min(max(dyn_thr, 3_500.0), 150_000.0))

        history = self.bars.get(coin)
        if history and len(history) >= 30:
            vols = np.array([b.total_vol_usd for b in list(history)[-300:] if b.total_vol_usd > 0], dtype=np.float64)
            if len(vols) >= 10:
                p95 = float(np.percentile(vols, 95)) * 2.5
                return float(min(max(p95, 3_500.0), 100_000.0))

        is_hot = coin in getattr(self, "hot_coin_expiry", {})
        return 5_000.0 if is_hot else 10_000.0

    def _build_coin_diag(self, coin: str, now_ts: float) -> dict | None:
        """Tính toán nhanh các chỉ số 3s->30s + Hawkes và lý do cụ thể mã chưa kích hoạt Gate 1."""
        history = self.bars.get(coin)
        if not history:
            return None

        bars_list = list(history)
        hist_len = len(bars_list)
        hot_map = getattr(self, "hot_coin_expiry", {})
        hot_exp = hot_map.get(coin, 0.0)
        is_hot = hot_exp > now_ts
        hot_rem_sec = int(hot_exp - now_ts) if is_hot else 0

        whale_thr = self._get_whale_threshold(coin)
        req_hist = 15 if is_hot else int(globals().get("MIN_HISTORY_SEC", 15))

        if hist_len < 5:
            return {
                "coin": coin,
                "is_hot": is_hot,
                "hot_rem_sec": hot_rem_sec,
                "z_30s": 0.0,
                "cvd_30s": 0.0,
                "whale_30s": 0.0,
                "obi": 0.0,
                "px_chg_30s": 0.0,
                "hk_dom": 0.0,
                "hk_accel": 0.0,
                "reason": f"Đang khởi tạo dữ liệu 3s ({hist_len}/5s)",
            }

        recent_30 = bars_list[-10:]
        cvd_30s = sum(b.delta_usd for b in recent_30)
        vol_15s = sum(b.total_vol_usd for b in recent_30[-5:])
        whale_30s = sum((b.whale_buy_usd - b.whale_sell_usd) for b in recent_30)
        px_start = recent_30[0].open_px
        px_now = recent_30[-1].close_px
        px_chg_30s = ((px_now - px_start) / px_start * 100.0) if px_start > 0 else 0.0
        obi_now = recent_30[-1].obi

        h_buy, h_sell, accel_buy, accel_sell = self._compute_hawkes_metrics(
            recent_30, whale_thr, half_life_sec=15.0, accel_lag_sec=8.0
        )
        if cvd_30s >= 0:
            hk_dom, hk_accel = h_buy, accel_buy
        else:
            hk_dom, hk_accel = h_sell, accel_sell

        win = bars_list[-300:]
        cvd_15s = sum(b.delta_usd for b in win[-15:])
        z_30s = 0.0
        if len(win) >= 25:
            buckets = [sum(b.delta_usd for b in win[i : i + 10]) for i in range(0, len(win) - 9, 5)]
            if len(buckets) >= 3:
                mean_b = sum(buckets) / len(buckets)
                var_b = sum((x - mean_b) ** 2 for x in buckets) / len(buckets)
                std_b = var_b ** 0.5
                if std_b > 1e-6:
                    z_30s = (cvd_30s - mean_b) / std_b

        abs_vol_limit = max(50_000.0, whale_thr * 4.0)
        min_whale_net = whale_thr * 1.2

        if hist_len < req_hist:
            reason = f"Chờ đủ nền dữ liệu ({hist_len}/{req_hist}s)"
        elif abs(whale_30s) < min_whale_net:
            reason = f"Thiếu cụm cá voi (Whale30s=${whale_30s:+,.0f}, ngưỡng=${min_whale_net:,.0f})"
        elif abs(z_30s) < 2.1:
            reason = f"Xung lực chưa đột biến (Z30s={z_30s:+.2f} < 2.60)"
        elif hk_dom < 1.05 or hk_accel < -0.25:
            reason = f"Nhịp lệnh đang nguội dần (Hk={hk_dom:.2f}, accel={hk_accel:+.2f})"
        elif (cvd_30s > 0 and obi_now < -0.35) or (cvd_30s < 0 and obi_now > 0.35):
            reason = f"Sổ lệnh ngược dòng tiền (OBI={obi_now:+.2f})"
        elif vol_15s > abs_vol_limit and abs(px_chg_30s) < 0.08:
            reason = f"Giá bị hấp thụ/đi ngang (ΔPx={px_chg_30s:+.2f}%, Vol15s=${vol_15s:,.0f})"
        elif abs(px_chg_30s) < 0.12:
            reason = f"Biên độ giá chưa đủ thoát nền (ΔPx={px_chg_30s:+.2f}%)"
        elif abs(px_chg_30s) > 1.35:
            reason = f"Tránh đuổi đỉnh sóng giật quá nóng (ΔPx={px_chg_30s:+.2f}%)"
        else:
            reason = f"Chờ đồng thuận OI/bước sóng cuối (Z30s={z_30s:+.2f}, Hk={hk_dom:.2f})"

        return {
            "coin": coin,
            "is_hot": is_hot,
            "hot_rem_sec": hot_rem_sec,
            "z_30s": z_30s,
            "cvd_30s": cvd_30s,
            "whale_30s": whale_30s,
            "obi": obi_now,
            "px_chg_30s": px_chg_30s,
            "hk_dom": hk_dom,
            "hk_accel": hk_accel,
            "reason": reason,
        }

    def report_30s_diagnostics(self) -> None:
        """In báo cáo mỗi 30s và lưu lịch sử trượt 5 phút cho Hội đồng AI."""
        now_ts = time.time()
        ts_str = time.strftime("%H:%M:%S", time.gmtime(now_ts))
        with self._lock:
            if not hasattr(self, "_diag_history"):
                self._diag_history = {}

            all_diags = []
            for coin in list(self.bars.keys()):
                d = self._build_coin_diag(coin, now_ts)
                if not d:
                    continue
                all_diags.append(d)

                hist_q = self._diag_history.setdefault(coin, [])
                hist_q.append(
                    f"- [{ts_str} UTC] Z30s={d['z_30s']:+.2f} | Hk={d['hk_dom']:.2f}({d['hk_accel']:+.2f}) | "
                    f"CVD30s=${d['cvd_30s']:+,.0f} | Whale30s=${d['whale_30s']:+,.0f} | "
                    f"OBI={d['obi']:+.2f} | ΔPx30s={d['px_chg_30s']:+.2f}% -> {d['reason']}"
                )
                if len(hist_q) > 30:
                    del hist_q[:-30]

            if not all_diags:
                return

            hot_diags = [d for d in all_diags if d["is_hot"]]
            core_diags = sorted(
                [d for d in all_diags if not d["is_hot"]],
                key=lambda x: (abs(x["z_30s"]), x["hk_dom"], abs(x["cvd_30s"])),
                reverse=True,
            )[:3]

        print(f"[SCAN 30S | {ts_str} UTC] Đang quét {len(all_diags)} mã ({len(hot_diags)} Hot-Slot):")
        for d in hot_diags + core_diags:
            rem = max(0, int(d.get("hot_rem_sec", 0)))
            tag = f"HOT còn {rem // 60}m{rem % 60:02d}s" if d["is_hot"] else "CORE"
            print(
                f"  • {d['coin']:6} [{tag}] Z30s={d['z_30s']:+.2f} | Hk={d['hk_dom']:.2f}({d['hk_accel']:+.2f}) | "
                f"CVD30s=${d['cvd_30s']:+,.0f} | Whale30s=${d['whale_30s']:+,.0f} | "
                f"OBI={d['obi']:+.2f} | ΔPx={d['px_chg_30s']:+.2f}% => {d['reason']}"
            )

    def get_recent_flow_context(self, coin: str, max_items: int = 8) -> str:
        """Trích xuất diễn biến dòng tiền 30s gần nhất để Hội đồng AI có thêm bối cảnh."""
        with self._lock:
            hist_q = getattr(self, "_diag_history", {}).get(coin, [])
            if not hist_q:
                return ""
            recent_lines = "\n".join(hist_q[-max_items:])
            return f"LỊCH SỬ TÍCH LŨY DÒNG TIỀN 30S TRƯỚC ĐÓ ({coin}):\n{recent_lines}"

    def seed_baseline_from_candles(self, coins: List[str], lookback_minutes: int = 15) -> None:
        """Nạp bù dữ liệu nền từ nến 1m Hyperliquid để Z-score chuẩn ngay từ giây đầu."""
        now_ms = int(time.time() * 1000)
        start_ms = now_ms - (lookback_minutes + 1) * 60_000

        for coin in coins:
            try:
                payload = json.dumps({
                    "type": "candleSnapshot",
                    "req": {
                        "coin": coin,
                        "interval": "1m",
                        "startTime": start_ms,
                        "endTime": now_ms,
                    },
                }).encode("utf-8")
                req = urllib.request.Request(
                    "https://api.hyperliquid.xyz/info",
                    data=payload,
                    headers={"Content-Type": "application/json"},
                )
                with urllib.request.urlopen(req, timeout=4.0) as resp:
                    candles = json.loads(resp.read().decode("utf-8"))

                if not isinstance(candles, list) or not candles:
                    continue

                seeded_bars: List[SecondBar] = []
                for c in candles:
                    c_open = float(c.get("o", 0.0))
                    c_close = float(c.get("c", 0.0))
                    c_high = float(c.get("h", 0.0))
                    c_low = float(c.get("l", 0.0))
                    c_vol_coin = float(c.get("v", 0.0))
                    t_sec = int(c.get("t", 0)) // 1000
                    if c_close <= 0 or t_sec <= 0:
                        continue

                    min_usd = c_vol_coin * c_close
                    span = c_high - c_low
                    buy_ratio = (c_close - c_low) / span if span > 0 else 0.5
                    buy_ratio = max(0.75, min(0.25, buy_ratio))
                    sec_buy = (min_usd / 60.0) * buy_ratio
                    sec_sell = (min_usd / 60.0) * (1.0 - buy_ratio)

                    for s in range(60):
                        ts_s = t_sec + s
                        if ts_s >= self.boot_ts:
                            break
                        px_step = c_open + (c_close - c_open) * (s / 59.0)
                        seeded_bars.append(
                            SecondBar(
                                ts_sec=ts_s,
                                open_px=px_step,
                                close_px=px_step,
                                high_px=max(px_step, c_high if s == 30 else px_step),
                                low_px=min(px_step, c_low if s == 30 else px_step),
                                buy_vol_usd=sec_buy,
                                sell_vol_usd=sec_sell,
                            )
                        )

                if not seeded_bars:
                    continue

                with self._lock:
                    existing = self.bars.get(coin)
                    if not existing:
                        self.bars[coin] = deque(seeded_bars, maxlen=WARMUP_LOAD_SEC)
                    else:
                        first_ts = existing[0].ts_sec
                        older = [b for b in seeded_bars if b.ts_sec < first_ts]
                        if older:
                            merged = older + list(existing)
                            self.bars[coin] = deque(merged[-WARMUP_LOAD_SEC:], maxlen=WARMUP_LOAD_SEC)
            except Exception:
                continue

    def _rotate_bar(self, coin: str, ts_sec: int, px: float) -> SecondBar:
        """Đóng gói nến 3s cũ khi sang giây mới, đẩy vào SQLite và kích hoạt Gate 1."""
        completed_bar: Optional[SecondBar] = None

        with self._lock:
            cur = self.current_bar.get(coin)
            if cur is None:
                new_bar = SecondBar(
                    ts_sec=ts_sec,
                    open_px=px,
                    close_px=px,
                    high_px=px,
                    low_px=px,
                    oi_coins=self.latest_oi.get(coin, 0.0),
                    funding=self.latest_funding.get(coin, 0.0),
                    obi=self.latest_obi.get(coin, 0.0),
                )
                self.current_bar[coin] = new_bar
                return new_bar

            if ts_sec < cur.ts_sec:
                return cur

            if ts_sec == cur.ts_sec:
                cur.oi_coins = self.latest_oi.get(coin, cur.oi_coins)
                cur.funding = self.latest_funding.get(coin, cur.funding)
                cur.obi = self.latest_obi.get(coin, cur.obi)
                return cur

            cur.oi_coins = self.latest_oi.get(coin, cur.oi_coins)
            cur.funding = self.latest_funding.get(coin, cur.funding)
            cur.obi = self.latest_obi.get(coin, cur.obi)
            self.bars[coin].append(cur)
            completed_bar = cur

            gap = ts_sec - cur.ts_sec
            if 3 < gap <= 15:
                for fill_ts in range(cur.ts_sec + 3, ts_sec):
                    flat_bar = SecondBar(
                        ts_sec=fill_ts,
                        open_px=cur.close_px,
                        close_px=cur.close_px,
                        high_px=cur.close_px,
                        low_px=cur.close_px,
                        oi_coins=self.latest_oi.get(coin, cur.oi_coins),
                        funding=self.latest_funding.get(coin, cur.funding),
                        obi=self.latest_obi.get(coin, cur.obi),
                    )
                    self.bars[coin].append(flat_bar)
                    self._enqueue_db_bar(coin, flat_bar)

            new_bar = SecondBar(
                ts_sec=ts_sec,
                open_px=px,
                close_px=px,
                high_px=px,
                low_px=px,
                oi_coins=self.latest_oi.get(coin, 0.0),
                funding=self.latest_funding.get(coin, 0.0),
                obi=self.latest_obi.get(coin, 0.0),
            )
            self.current_bar[coin] = new_bar

        if completed_bar is not None:
            self._enqueue_db_bar(coin, completed_bar)
            self.tracker.evaluate_matured(ts_sec, self.latest_px)
            self._evaluate_gate(coin)

        return new_bar

    def _handle_trades(self, trades: List[dict]):
        for t in trades:
            coin = t.get("coin")
            if coin not in self.bars:
                continue

            tid = (coin, t.get("time"), t.get("tid"))
            if tid in self.seen_tid_set:
                continue
            self.seen_tid_set.add(tid)
            self.seen_tids.append(tid)
            if len(self.seen_tid_set) > 50_000:
                self.seen_tid_set.discard(self.seen_tids.popleft())

            px = float(t["px"])
            sz = float(t["sz"])
            notional = px * sz
            side = t["side"]
            ts_sec = int(t["time"] // 1000)
            users = t.get("users", ["", ""])
            buyer = users[0] if len(users) > 0 else ""
            seller = users[1] if len(users) > 1 else ""

            self.latest_px[coin] = px
            bar = self._rotate_bar(coin, ts_sec, px)
            bar.close_px = px
            bar.high_px = max(bar.high_px, px)
            bar.low_px = min(bar.low_px, px)

            whale_limit = self._get_whale_threshold(coin)
            wallet = buyer if side == "B" else seller
            if not hasattr(self, "_wallet_burst"):
                self._wallet_burst = {}

            if wallet:
                w_key = (coin, wallet, side)
                prev_ts, prev_usd = self._wallet_burst.get(w_key, (ts_sec, 0.0))
                acc_usd = (prev_usd + notional) if (ts_sec - prev_ts) <= 15 else notional
                self._wallet_burst[w_key] = (ts_sec, acc_usd)
                if len(self._wallet_burst) > 10_000:
                    self._wallet_burst.clear()
            else:
                prev_usd, acc_usd = 0.0, notional

            is_whale_hit = notional >= whale_limit or acc_usd >= whale_limit
            credit_usd = notional if (notional >= whale_limit or prev_usd >= whale_limit) else acc_usd

            if side == "B":
                bar.buy_vol_usd += notional
                if is_whale_hit:
                    bar.whale_buy_usd += credit_usd
                    if wallet:
                        bar.whale_buyers.add(wallet)
                        self.tracker.record_whale_trade(ts_sec, wallet, coin, "B", px, credit_usd)
            else:
                bar.sell_vol_usd += notional
                if is_whale_hit:
                    bar.whale_sell_usd += credit_usd
                    if wallet:
                        bar.whale_sellers.add(wallet)
                        self.tracker.record_whale_trade(ts_sec, wallet, coin, "A", px, credit_usd)

    def _evaluate_gate(self, coin: str):
        """TẦNG 1 (WAKE-UP GATE + HAWKES): Nền 3h + đo gia tốc dồn lệnh tự kích thích."""
        with self._lock:
            history = self.bars[coin]
            now_check = time.time()
            is_hot_coin = self.hot_coin_expiry.get(coin, 0.0) > now_check
            min_required = 10 if is_hot_coin else MIN_HISTORY_SEC  # 10 nến 3s = 30s

            if len(history) < min_required:
                return

            bars_slice = list(history)[-1000:]  # Lấy tối đa 3h (1000 nến 3s) để tránh giữ lock lâu
            recent_30s = bars_slice[-10:]
            recent_15s = recent_30s[-5:]

            # DOWNTIME GAP GUARD: 10 nến 3s chuẩn dài 30s (cho phép trễ tối đa 33s)
            if recent_30s[0].ts_sec < self.boot_ts:
                return
            if (recent_30s[-1].ts_sec - recent_30s[0].ts_sec) > 33:
                return

            deltas_3s = np.array([b.delta_usd for b in bars_slice], dtype=np.float64)

        now_ts = recent_15s[-1].ts_sec
        if now_ts - self.last_alert_ts[coin] < 25:
            return

        cvd_15s = sum(b.delta_usd for b in recent_15s)
        cvd_30s = sum(b.delta_usd for b in recent_30s)
        buy_15s = sum(b.buy_vol_usd for b in recent_15s)
        sell_15s = sum(b.sell_vol_usd for b in recent_15s)
        total_15s = buy_15s + sell_15s
        vol_15s = sum(b.total_vol_usd for b in recent_15s)

        try:
            from scripts.smart_wallet_memory import SMART_WALLET_MEM
        except ImportError:
            from smart_wallet_memory import SMART_WALLET_MEM

        has_full_baseline = len(deltas_3s) >= MIN_HISTORY_SEC
        if has_full_baseline:
            # Dùng cửa sổ 15 phút gần nhất (400 nến 3s) & giới hạn biên độ nhiễu để Z30s không bị xẹp sau cú sập lớn
            deltas_local = deltas_3s[-300:]
            rolling_30s = np.convolve(deltas_local, np.ones(10), mode="valid")
            mean_30s = float(np.mean(rolling_30s))
            raw_std = float(np.std(rolling_30s))
            robust_std = float(np.percentile(np.abs(rolling_30s - mean_30s), 85)) * 1.65
            std_30s = (min(raw_std, robust_std) if robust_std > 1e-6 else raw_std) + 1e-6
            z_30s = (cvd_30s - mean_30s) / std_30s
            buy_dominance = (buy_15s / total_15s) if total_15s > 0 else 0.5
        else:
            buy_dominance = (buy_15s / total_15s) if total_15s > 0 else 0.5
            z_30s = (buy_dominance - 0.5) * 30.0 if total_15s > 0 else 0.0

        whale_thr = self._get_whale_threshold(coin)
        h_buy, h_sell, accel_buy, accel_sell = self._compute_hawkes_metrics(
            recent_30s, whale_thr, half_life_sec=15.0, accel_lag_sec=8.0
        )

        buyers_15s = set().union(*(b.whale_buyers for b in recent_15s))
        sellers_15s = set().union(*(b.whale_sellers for b in recent_15s))
        buyers_30s = set().union(*(b.whale_buyers for b in recent_30s))
        sellers_30s = set().union(*(b.whale_sellers for b in recent_30s))

        elite_pool = SMART_WALLET_MEM.elite_wallets
        trap_pool = SMART_WALLET_MEM.trap_wallets

        smart_buyers = [w for w in buyers_15s if w in self.tracker.smart_wallets or w in elite_pool]
        smart_sellers = [w for w in sellers_15s if w in self.tracker.smart_wallets or w in elite_pool]
        smart_buyers_30s = [w for w in buyers_30s if w in self.tracker.smart_wallets or w in elite_pool]
        smart_sellers_30s = [w for w in sellers_30s if w in self.tracker.smart_wallets or w in elite_pool]
        trap_buyers_30s = [w for w in buyers_30s if w in trap_pool]
        trap_sellers_30s = [w for w in sellers_30s if w in trap_pool]

        hawkes_fast_long = (h_buy >= 1.15 and accel_buy >= -0.15) or (h_buy >= 2.0 and accel_buy > 0.25)
        hawkes_fast_short = (h_sell >= 1.15 and accel_sell >= -0.15) or (h_sell >= 2.0 and accel_sell > 0.25)

        use_fast_long = (
            ((len(smart_buyers) >= 1 and z_30s >= 1.8) or (not has_full_baseline and buy_dominance >= 0.72))
            and hawkes_fast_long
        )
        use_fast_short = (
            ((len(smart_sellers) >= 1 and z_30s <= -1.8) or (not has_full_baseline and buy_dominance <= 0.26))
            and hawkes_fast_short
        )

        window = recent_15s if (use_fast_long or use_fast_short) else recent_30s
        px_start, px_now = window[0].open_px, window[-1].close_px
        px_pct = ((px_now - px_start) / px_start) * 100.0 if px_start > 0 else 0.0

        oi_start, oi_now = window[0].oi_coins, window[-1].oi_coins
        oi_pct = ((oi_now - oi_start) / oi_start) * 100.0 if oi_start > 0 else 0.0

        unique_buyers = set().union(*(b.whale_buyers for b in window))
        unique_sellers = set().union(*(b.whale_sellers for b in window))
        whale_net = sum(b.whale_buy_usd - b.whale_sell_usd for b in window)
        obi_now = recent_15s[-1].obi

        # Kiểm tra hấp thụ trên đúng khung 15s (không mâu thuẫn với px_pct của window 30s)
        px_15s_start = recent_15s[0].open_px
        px_pct_15s = ((px_now - px_15s_start) / px_15s_start) * 100.0 if px_15s_start > 0 else 0.0
        abs_vol_limit = max(20_000.0, whale_thr * 4.0)
        is_absorbed = (vol_15s > abs_vol_limit) and (abs(px_pct_15s) < 0.06)

        min_whale_net = whale_thr * (1.0 if not has_full_baseline else 1.2)
        has_whale_long = (
            (len(unique_buyers) >= 2 and whale_net >= min_whale_net)
            or (len(unique_buyers) >= 1 and whale_net >= whale_thr * 2.2)
        )
        has_whale_short = (
            (len(unique_sellers) >= 2 and whale_net <= -min_whale_net)
            or (len(unique_sellers) >= 1 and whale_net <= -(whale_thr * 2.2))
        )

        hawkes_cluster_long = h_buy >= 1.05 and accel_buy >= -0.25
        hawkes_cluster_short = h_sell >= 1.05 and accel_sell >= -0.25

        signal: Optional[FlowSignal] = None

        # Sàn $2,500 cho coin nhỏ, trần $3,500 cho coin lớn (tránh phạt oan ZEC/BTC lúc giao nến)
        min_vol_15s = min(3_500.0, max(2_500.0, whale_thr * 0.25))

        if not hasattr(self, "_wave_guard"):
            self._wave_guard = WavePositionGuard()
        if not hasattr(self, "_bot_profiler"):
            self._bot_profiler = BotProfiler()

        wave = self._wave_guard.inspect(coin, px_now)
        long_trap, _ = self._bot_profiler.detect_trap("LONG", z_30s, oi_pct, obi_now, cvd_15s, px_pct, h_buy)
        short_trap, _ = self._bot_profiler.detect_trap("SHORT", z_30s, oi_pct, obi_now, cvd_15s, px_pct, h_sell)

        # Khóa vĩ mô 1H + 15M: cấm đuổi đỉnh sóng/giãn biên 15m & cấm bắt dao rơi
        block_top_long = wave["valid"] and (
            (wave["range_24h_pct"] >= 76.0 and wave["range_4h_pct"] >= 80.0)
            or wave.get("wave_state") == "OVEREXTENDED_TOP"
            or wave.get("rsi_15m", 50.0) >= 76.0
            or wave.get("dist_ema21_15m_pct", 0.0) >= 2.2
        )
        block_knife_long = wave["valid"] and (
            (wave["trend_1h"] == "DOWN" and wave["rsi_1h"] <= 46.0 and wave.get("wave_state") != "EARLY_REVERSAL_UP")
            or (wave.get("wave_state") == "FALLING_KNIFE" and wave.get("trend_15m") != "UP")
        )
        block_early_short = wave["valid"] and (
            (wave["trend_1h"] == "UP" and wave["rsi_1h"] >= 54.0 and wave.get("wave_state") != "EARLY_REVERSAL_DOWN")
            or (wave["trend_1h"] == "UP" and wave["range_4h_pct"] >= 70.0 and px_pct > -0.35 and wave.get("trend_15m") != "DOWN")
            or wave.get("wave_state") == "FALLING_KNIFE"
            or wave.get("rsi_15m", 50.0) <= 24.0
            or wave.get("dist_ema21_15m_pct", 0.0) <= -2.2
        )

        # Cổng 1: Nhịp hồi thuận xu hướng 1H được 15M xác nhận bật lại
        trend_pullback_long = (
            wave["valid"]
            and wave["trend_1h"] == "UP"
            and wave.get("trend_15m") != "DOWN"
            and 25.0 <= wave["range_24h_pct"] <= 72.0
            and -0.50 <= wave["dist_ema21_pct"] <= 0.85
            and 40.0 <= wave.get("rsi_15m", 50.0) <= 68.0
            and wave.get("dist_ema21_15m_pct", 0.0) <= 1.35
            and oi_pct > 0.002
            and cvd_15s > 0
            and obi_now >= -0.15
        )
        # Cổng 2: Bắt chân sóng đảo chiều sớm trên 15M ở vùng đáy 24H (không phải đợi 1H quay đầu)
        early_bottom_long = (
            wave["valid"]
            and wave.get("wave_state") == "EARLY_REVERSAL_UP"
            and -0.65 <= wave.get("dist_ema21_15m_pct", 0.0) <= 0.85
            and oi_pct > -0.08
            and cvd_15s > 0
            and obi_now >= -0.15
        )
        pullback_long = trend_pullback_long or early_bottom_long

        trend_pullback_short = (
            wave["valid"]
            and wave["trend_1h"] == "DOWN"
            and wave.get("trend_15m") != "UP"
            and 28.0 <= wave["range_24h_pct"] <= 75.0
            and -0.85 <= wave["dist_ema21_pct"] <= 0.50
            and 32.0 <= wave.get("rsi_15m", 50.0) <= 60.0
            and wave.get("dist_ema21_15m_pct", 0.0) >= -1.35
            and oi_pct > 0.002
            and cvd_15s < 0
            and obi_now <= 0.15
        )
        early_top_short = (
            wave["valid"]
            and wave.get("wave_state") == "EARLY_REVERSAL_DOWN"
            and -0.85 <= wave.get("dist_ema21_15m_pct", 0.0) <= 0.65
            and oi_pct > -0.08
            and cvd_15s < 0
            and obi_now <= 0.15
        )
        pullback_short = trend_pullback_short or early_top_short

        # Cổng 3: Sóng gom/xả bền bỉ (Grind-up/down) có Ví thắng cao tham gia (không cần 1 lệnh cá voi đơn lẻ khổng lồ)
        grind_flow_min = max(3_000.0, whale_thr * 0.22)
        smart_grind_long = (
            len(smart_buyers_30s) >= 1
            and len(smart_buyers_30s) > len(trap_buyers_30s)
            and z_30s >= 2.1
            and cvd_30s >= grind_flow_min
            and cvd_15s > 0
            and h_buy >= 0.75
            and obi_now >= -0.15
            and (not wave["valid"] or wave["trend_1h"] != "DOWN" or wave.get("trend_15m") == "UP")
        )
        smart_grind_short = (
            len(smart_sellers_30s) >= 1
            and len(smart_sellers_30s) > len(trap_sellers_30s)
            and z_30s <= -2.1
            and cvd_30s <= -grind_flow_min
            and cvd_15s < 0
            and h_sell >= 0.75
            and obi_now <= 0.15
            and (not wave["valid"] or wave["trend_1h"] != "UP" or wave.get("trend_15m") == "DOWN")
        )

        trap_fomo_long = len(trap_buyers_30s) >= 2 and len(smart_buyers_30s) == 0
        trap_fomo_short = len(trap_sellers_30s) >= 2 and len(smart_sellers_30s) == 0

        if (
            (use_fast_long or pullback_long or smart_grind_long or (z_30s >= 2.6 and has_whale_long and hawkes_cluster_long))
            and 0.06 <= px_pct <= 1.35
            and oi_pct > 0.002
            and vol_15s >= min_vol_15s
            and (
                whale_net >= min_whale_net
                or (pullback_long and cvd_15s >= min_vol_15s * 0.45)
                or (smart_grind_long and cvd_30s >= grind_flow_min)
            )
            and not is_absorbed
            and not long_trap
            and not trap_fomo_long
            and not block_top_long
            and not block_knife_long
            and not (obi_now < -0.60 and cvd_30s > 0)
        ):
            mode = (
                "HOT_ALTCOIN_FAST"
                if not has_full_baseline
                else ("SMART_MONEY_FAST_15S" if use_fast_long else ("SMART_MONEY_GRIND_30S" if smart_grind_long else "WHALE_CLUSTER_30S"))
            )
            hk_bonus = min(0.06, max(0.0, accel_buy * 0.03))
            conf = min(0.95, 0.65 + (0.15 if smart_buyers_30s else 0.0) + min(0.15, max(0.0, (z_30s - 2.1) * 0.04)) + hk_bonus)
            signal = FlowSignal(
                coin=coin,
                direction="LONG",
                trigger_mode=mode,
                timestamp=now_ts,
                price=px_now,
                px_change_pct=round(px_pct, 3),
                z_score_30s=round(z_30s, 2),
                cvd_15s_usd=round(cvd_15s, 1),
                cvd_30s_usd=round(cvd_30s, 1),
                oi_change_pct=round(oi_pct, 4),
                obi=round(obi_now, 3),
                whale_count=len(unique_buyers),
                whale_net_usd=round(whale_net, 1),
                smart_wallets_involved=smart_buyers_30s,
                confidence_score=round(conf, 2),
                hawkes_intensity=round(h_buy, 2),
                hawkes_accel=round(accel_buy, 2),
            )

        elif (
            (use_fast_short or pullback_short or smart_grind_short or (z_30s <= -2.1 and has_whale_short and hawkes_cluster_short))
            and -1.35 <= px_pct <= -0.06
            and oi_pct > -0.15
            and vol_15s >= min_vol_15s
            and (
                whale_net <= -min_whale_net
                or (pullback_short and cvd_15s <= -min_vol_15s * 0.45)
                or (smart_grind_short and cvd_30s <= -grind_flow_min)
            )
            and not is_absorbed
            and not short_trap
            and not trap_fomo_short
            and not block_early_short
            and not (obi_now > 0.60 and cvd_30s < 0)
        ):
            mode = (
                "HOT_ALTCOIN_FAST"
                if not has_full_baseline
                else ("SMART_MONEY_FAST_15S" if use_fast_short else ("SMART_MONEY_GRIND_30S" if smart_grind_short else "WHALE_CLUSTER_30S"))
            )
            hk_bonus = min(0.06, max(0.0, accel_sell * 0.03))
            conf = min(0.95, 0.65 + (0.15 if smart_sellers_30s else 0.0) + min(0.15, max(0.0, (abs(z_30s) - 2.1) * 0.04)) + hk_bonus)
            signal = FlowSignal(
                coin=coin,
                direction="SHORT",
                trigger_mode=mode,
                timestamp=now_ts,
                price=px_now,
                px_change_pct=round(px_pct, 3),
                z_score_30s=round(z_30s, 2),
                cvd_15s_usd=round(cvd_15s, 1),
                cvd_30s_usd=round(cvd_30s, 1),
                oi_change_pct=round(oi_pct, 4),
                obi=round(obi_now, 3),
                whale_count=len(unique_sellers),
                whale_net_usd=round(whale_net, 1),
                smart_wallets_involved=smart_sellers_30s,
                confidence_score=round(conf, 2),
                hawkes_intensity=round(h_sell, 2),
                hawkes_accel=round(accel_sell, 2),
            )
            
        if signal is not None:
            self.last_alert_ts[coin] = now_ts
            if self.signal_queue.full():
                try:
                    self.signal_queue.get_nowait()
                except queue.Empty:
                    pass
            self.signal_queue.put_nowait(signal)


    def _run_event_loop(self):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(self._ws_worker())
        finally:
            self._flush_db_buffer()
            loop.close()

    async def _ws_worker(self):
        last_err_log = 0.0
        last_obi_calc: Dict[str, float] = {}
        max_l2_subs = 8
        valid_hl_coins: set = set()

        def _fetch_oi_sync():
            import urllib.request
            req = urllib.request.Request(
                "https://api.hyperliquid.xyz/info",
                data=json.dumps({"type": "metaAndAssetCtxs"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=5) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
            if isinstance(payload, list) and len(payload) >= 2:
                universe = payload[0].get("universe", [])
                ctxs = payload[1]
                hl_names = set()
                if not hasattr(self, "latest_day_vol"):
                    self.latest_day_vol = {}
                for idx, meta_item in enumerate(universe):
                    if idx >= len(ctxs):
                        break
                    cname = meta_item.get("name")
                    if cname:
                        hl_names.add(cname)
                        if cname in self.latest_oi or cname in self.bars:
                            self.latest_oi[cname] = float(ctxs[idx].get("openInterest", 0.0))
                            self.latest_funding[cname] = float(ctxs[idx].get("funding", 0.0))
                            self.latest_day_vol[cname] = float(ctxs[idx].get("dayNtlVlm", 0.0))
                if hl_names:
                    valid_hl_coins.clear()
                    valid_hl_coins.update(hl_names)
                    
        def _fetch_rest_obi_sync(ws_l2_coins: set):
            import urllib.request
            rest_coins = [
                c for c in list(self.bars.keys())
                if c not in ws_l2_coins and (not valid_hl_coins or c in valid_hl_coins)
            ]
            for cname in rest_coins:
                try:
                    req = urllib.request.Request(
                        "https://api.hyperliquid.xyz/info",
                        data=json.dumps({"type": "l2Book", "coin": cname}).encode("utf-8"),
                        headers={"Content-Type": "application/json"},
                        method="POST",
                    )
                    with urllib.request.urlopen(req, timeout=4) as resp:
                        book = json.loads(resp.read().decode("utf-8"))
                    levels = book.get("levels", [[], []])
                    b_vol = sum(float(x["px"]) * float(x["sz"]) for x in levels[0][:10])
                    a_vol = sum(float(x["px"]) * float(x["sz"]) for x in levels[1][:10])
                    if (b_vol + a_vol) > 0:
                        self.latest_obi[cname] = (b_vol - a_vol) / (b_vol + a_vol)
                except Exception:
                    pass

        while not self._stop_event.is_set():
            ping_task = None
            oi_task = None
            conn_start = time.time()
            l2_subscribed = set()
            try:
                await asyncio.to_thread(_fetch_oi_sync)
            except Exception:
                pass

            try:
                async with websockets.connect(
                    WS_URL,
                    ping_interval=None,
                    max_queue=8192,
                ) as ws:
                    async def _keepalive_ping():
                        while not self._stop_event.is_set():
                            await asyncio.sleep(15)
                            await ws.send(json.dumps({"method": "ping"}))

                    async def _poll_oi_loop():
                        tick = 0
                        while not self._stop_event.is_set():
                            await asyncio.sleep(4)
                            tick += 1
                            try:
                                await asyncio.to_thread(_fetch_oi_sync)
                                if tick % 3 == 0:  # Quét REST OBI mỗi 12s để tránh chạm rate limit
                                    await asyncio.to_thread(_fetch_rest_obi_sync, set(l2_subscribed))
                            except Exception:
                                pass

                    ping_task = asyncio.create_task(_keepalive_ping())
                    oi_task = asyncio.create_task(_poll_oi_loop())

                    raw_coins = list(dict.fromkeys(list(self.coins) + list(self.bars.keys())))
                    if valid_hl_coins:
                        invalid_coins = [c for c in raw_coins if c not in valid_hl_coins]
                        if invalid_coins:
                            print(f"[WS Info] Bỏ qua mã không khớp tên sàn HL: {invalid_coins}")
                        init_coins = [c for c in raw_coins if c in valid_hl_coins]
                    else:
                        init_coins = raw_coins

                    hot_set = set(getattr(self, "hot_coin_expiry", {}).keys())
                    l2_priority = list(dict.fromkeys(
                        [c for c in init_coins if c in hot_set]
                        + [c for c in ("BTC", "ETH", "SOL", "HYPE") if c in init_coins]
                        + init_coins
                    ))[:max_l2_subs]
                    l2_set = set(l2_priority)

                    for coin in init_coins:
                        await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "trades", "coin": coin}}))
                        await asyncio.sleep(0.12)
                        if coin in l2_set:
                            await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "l2Book", "coin": coin}}))
                            l2_subscribed.add(coin)
                            await asyncio.sleep(0.12)

                    await asyncio.to_thread(_fetch_rest_obi_sync, set(l2_subscribed))
                    last_flush = time.time()

                    async for raw_msg in ws:
                        if self._stop_event.is_set():
                            break

                        while not self._sub_commands.empty():
                            action, target_coin = self._sub_commands.get_nowait()
                            if valid_hl_coins and target_coin not in valid_hl_coins:
                                continue
                            method = "subscribe" if action == "SUBSCRIBE" else "unsubscribe"
                            await ws.send(json.dumps({"method": method, "subscription": {"type": "trades", "coin": target_coin}}))
                            await asyncio.sleep(0.12)

                            if action == "SUBSCRIBE" and target_coin not in l2_subscribed:
                                if len(l2_subscribed) >= max_l2_subs:
                                    now_sub = time.time()
                                    hot_now = {
                                        c for c, exp in getattr(self, "hot_coin_expiry", {}).items()
                                        if exp > now_sub
                                    }
                                    evict = next(
                                        (c for c in list(l2_subscribed) if c not in hot_now and c not in ("BTC", "ETH", "SOL", "HYPE")),
                                        next(iter(l2_subscribed)),
                                    )
                                    await ws.send(json.dumps({"method": "unsubscribe", "subscription": {"type": "l2Book", "coin": evict}}))
                                    l2_subscribed.remove(evict)
                                    await asyncio.sleep(0.12)
                                await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "l2Book", "coin": target_coin}}))
                                l2_subscribed.add(target_coin)
                                await asyncio.sleep(0.12)
                            elif action == "UNSUBSCRIBE" and target_coin in l2_subscribed:
                                await ws.send(json.dumps({"method": "unsubscribe", "subscription": {"type": "l2Book", "coin": target_coin}}))
                                l2_subscribed.remove(target_coin)
                                self.latest_obi[target_coin] = 0.0
                                await asyncio.sleep(0.12)

                        now = time.time()
                        if now - last_flush >= DB_FLUSH_INTERVAL:
                            await asyncio.to_thread(self._flush_db_buffer)
                            last_flush = now

                        msg = json.loads(raw_msg)
                        ch = msg.get("channel")
                        data = msg.get("data")
                        if ch == "trades" and isinstance(data, list):
                            self._handle_trades(data)
                        elif ch == "l2Book" and isinstance(data, dict):
                            c = data.get("coin")
                            if c in l2_subscribed:
                                if now - last_obi_calc.get(c, 0.0) >= 0.5:
                                    last_obi_calc[c] = now
                                    levels = data.get("levels") or [[], []]
                                    if len(levels) >= 2:
                                        b_vol = sum(float(x["px"]) * float(x["sz"]) for x in levels[0][:10])
                                        a_vol = sum(float(x["px"]) * float(x["sz"]) for x in levels[1][:10])
                                        if (b_vol + a_vol) > 0:
                                            self.latest_obi[c] = (b_vol - a_vol) / (b_vol + a_vol)
            except Exception as e:
                now_err = time.time()
                alive_sec = now_err - conn_start
                if now_err - last_err_log >= 30.0:
                    print(f"[WS Error] Mất kết nối sau {alive_sec:.0f}s ({type(e).__name__}: {e}) -> đang kết nối lại...")
                    last_err_log = now_err
                await asyncio.to_thread(self._flush_db_buffer)
                await asyncio.sleep(2)
            finally:
                if ping_task is not None:
                    ping_task.cancel()
                if oi_task is not None:
                    oi_task.cancel()
