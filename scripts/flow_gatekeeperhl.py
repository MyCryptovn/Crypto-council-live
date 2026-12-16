import asyncio
import json
import queue
import sqlite3
import threading
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Dict, List, Optional
import numpy as np
import websockets

WS_URL = "wss://api.hyperliquid.xyz/ws"
WINDOW_24H_SEC = 86_400
MIN_HISTORY_SEC = 600  # Tối thiểu 10 phút nền dữ liệu trước khi phát tín hiệu


@dataclass
class FlowSignal:
    """Gói dữ liệu chuẩn hóa truyền từ Gatekeeper sang module phân tích."""
    coin: str
    direction: str                  # "LONG" hoặc "SHORT"
    trigger_mode: str               # "SMART_MONEY_FAST_5S" hoặc "WHALE_CLUSTER_30S"
    timestamp: int
    price: float
    px_change_pct: float
    z_score_10s: float
    cvd_10s_usd: float
    cvd_30s_usd: float
    oi_change_pct: float
    obi: float
    whale_count: int
    whale_net_usd: float
    smart_wallets_involved: List[str]
    confidence_score: float         # Thang điểm 0.0 -> 1.0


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


class SmartMoneyTracker:
    """Theo dõi hiệu suất ví cá voi sau 15 phút để lọc nhóm Smart Money."""
    def __init__(self, db_path: str):
        self.db_path = db_path
        self.pending_evals: deque = deque()  # (eval_ts, wallet, coin, side, entry_px)
        self.smart_wallets: Dict[str, float] = {}  # wallet -> win_rate
        self._init_table()
        self._reload_cache()

    def _init_table(self):
        conn = sqlite3.connect(self.db_path)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS wallet_stats (
                wallet TEXT PRIMARY KEY,
                wins INTEGER DEFAULT 0,
                losses INTEGER DEFAULT 0,
                total_vol_usd REAL DEFAULT 0.0,
                last_updated INTEGER
            )
        """)
        conn.commit()
        conn.close()

    def _reload_cache(self):
        conn = sqlite3.connect(self.db_path)
        rows = conn.execute(
            "SELECT wallet, wins, losses FROM wallet_stats WHERE (wins + losses) >= 5"
        ).fetchall()
        conn.close()
        updated = {}
        for wallet, wins, losses in rows:
            wr = wins / (wins + losses)
            if wr >= 0.65:
                updated[wallet] = wr
        self.smart_wallets = updated

    def record_whale_trade(self, ts_sec: int, wallet: str, coin: str, side: str, px: float, notional: float):
        if not wallet:
            return
        self.pending_evals.append((ts_sec + 900, wallet, coin, side, px, notional))

    def evaluate_matured(self, current_ts: int, current_prices: Dict[str, float]):
        changed = False
        conn = None
        while self.pending_evals and self.pending_evals[0][0] <= current_ts:
            _, wallet, coin, side, entry_px, notional = self.pending_evals.popleft()
            now_px = current_prices.get(coin, 0.0)
            if now_px <= 0 or entry_px <= 0:
                continue

            pct_move = (now_px - entry_px) / entry_px
            is_win = (side == "B" and pct_move >= 0.0025) or (side == "A" and pct_move <= -0.0025)
            is_loss = (side == "B" and pct_move <= -0.0025) or (side == "A" and pct_move >= 0.0025)

            if is_win or is_loss:
                if conn is None:
                    conn = sqlite3.connect(self.db_path)
                conn.execute("""
                    INSERT INTO wallet_stats (wallet, wins, losses, total_vol_usd, last_updated)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(wallet) DO UPDATE SET
                        wins = wins + excluded.wins,
                        losses = losses + excluded.losses,
                        total_vol_usd = total_vol_usd + excluded.total_vol_usd,
                        last_updated = excluded.last_updated
                """, (wallet, 1 if is_win else 0, 1 if is_loss else 0, notional, current_ts))
                changed = True

        if conn is not None:
            conn.commit()
            conn.close()
        if changed:
            self._reload_cache()


class HyperliquidFlowGatekeeper:
    """Nút lọc đầu vào chạy ngầm, cung cấp tín hiệu kích hoạt và chốt chặn phủ quyết trước khi vào lệnh."""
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

        self.bars: Dict[str, deque[SecondBar]] = {c: deque(maxlen=WINDOW_24H_SEC) for c in coins}
        self.current_bar: Dict[str, Optional[SecondBar]] = {c: None for c in coins}
        self.latest_px: Dict[str, float] = {c: 0.0 for c in coins}
        self.latest_oi: Dict[str, float] = {c: 0.0 for c in coins}
        self.latest_funding: Dict[str, float] = {c: 0.0 for c in coins}
        self.latest_obi: Dict[str, float] = {c: 0.0 for c in coins}

        self.seen_tids: deque = deque(maxlen=50_000)
        self.seen_tid_set: set = set()
        self.last_alert_ts: Dict[str, int] = defaultdict(int)

        # Giao tiếp Thread-Safe với pipeline chính
        self.signal_queue: queue.Queue[FlowSignal] = queue.Queue(maxsize=max_queue_size)
        self._lock = threading.RLock()
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

        self.tracker = SmartMoneyTracker(db_path)

    def start_background(self):
        """Khởi chạy WebSocket sensor trong background thread riêng biệt."""
        if self._thread and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._run_event_loop, daemon=True, name="HL-Gatekeeper")
        self._thread.start()

    def stop(self):
        self._stop_event.set()

    def poll_signal(self, timeout: float = 0.5) -> Optional[FlowSignal]:
        """Lấy tín hiệu đã qua bộ lọc để đánh thức module phân tích."""
        try:
            return self.signal_queue.get(timeout=timeout)
        except queue.Empty:
            return None

    def verify_before_execution(self, coin: str, intended_side: str) -> tuple[bool, str]:
        """
        TẦNG 2 (PRE-TRADE VETO): Gọi ngay trước khi gửi lệnh lên sàn.
        Kiểm tra 5 giây gần nhất xem dòng tiền có bị đảo chiều hoặc hấp thụ trong lúc bot đang phân tích không.
        """
        with self._lock:
            history = self.bars.get(coin)
            if not history or len(history) < 10:
                return False, "Thiếu dữ liệu 1s để xác minh cuối"

            recent_5s = list(history)[-5:]
            cvd_5s = sum(b.delta_usd for b in recent_5s)
            vol_5s = sum(b.total_vol_usd for b in recent_5s)
            px_start = recent_5s[0].open_px
            px_now = recent_5s[-1].close_px
            px_move_5s = ((px_now - px_start) / px_start) * 100.0 if px_start > 0 else 0.0
            obi_now = recent_5s[-1].obi

            if intended_side.upper() == "LONG":
                if cvd_5s < -25_000:
                    return False, f"VETO: Cá voi quay đầu xả mạnh trong 5s cuối (CVD 5s = ${cvd_5s:,.0f})"
                if vol_5s > 200_000 and px_move_5s < 0.02:
                    return False, "VETO: Tường Ask đang hấp thụ toàn bộ lực mua (Absorption Trap)"
                if obi_now < -0.75:
                    return False, f"VETO: Sổ lệnh lệch bán cực đoan (OBI = {obi_now:.2f})"
                return True, "PASS: Dòng tiền 5s cuối vẫn ủng hộ phe Long"

            elif intended_side.upper() == "SHORT":
                if cvd_5s > 25_000:
                    return False, f"VETO: Lực mua bắt đáy hấp thụ ngược trong 5s cuối (CVD 5s = +${cvd_5s:,.0f})"
                if vol_5s > 200_000 and px_move_5s > -0.02:
                    return False, "VETO: Tường Bid đang đỡ giá cứng (Absorption Trap)"
                if obi_now > 0.75:
                    return False, f"VETO: Sổ lệnh lệch mua cực đoan (OBI = {obi_now:.2f})"
                return True, "PASS: Dòng tiền 5s cuối vẫn ủng hộ phe Short"

            return False, "Hướng lệnh không hợp lệ"

    def _get_whale_threshold(self, coin: str) -> float:
        return self.whale_min_usd.get(coin, self.default_whale_usd)

    def _rotate_bar(self, coin: str, ts_sec: int, px: float) -> SecondBar:
        bar = self.current_bar[coin]
        if bar is None:
            bar = SecondBar(
                ts_sec=ts_sec, open_px=px, close_px=px, high_px=px, low_px=px,
                oi_coins=self.latest_oi[coin], funding=self.latest_funding[coin], obi=self.latest_obi[coin]
            )
            self.current_bar[coin] = bar
            return bar

        if ts_sec > bar.ts_sec:
            with self._lock:
                last_px = bar.close_px
                self.bars[coin].append(bar)
                for empty_ts in range(bar.ts_sec + 1, ts_sec):
                    self.bars[coin].append(
                        SecondBar(
                            ts_sec=empty_ts, open_px=last_px, close_px=last_px,
                            high_px=last_px, low_px=last_px, oi_coins=self.latest_oi[coin],
                            funding=self.latest_funding[coin], obi=self.latest_obi[coin]
                        )
                    )
            self.tracker.evaluate_matured(ts_sec, self.latest_px)
            self._evaluate_gate(coin)

            bar = SecondBar(
                ts_sec=ts_sec, open_px=px, close_px=px, high_px=px, low_px=px,
                oi_coins=self.latest_oi[coin], funding=self.latest_funding[coin], obi=self.latest_obi[coin]
            )
            self.current_bar[coin] = bar

        return bar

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
            if side == "B":
                bar.buy_vol_usd += notional
                if notional >= whale_limit:
                    bar.whale_buy_usd += notional
                    bar.whale_buyers.add(buyer)
                    self.tracker.record_whale_trade(ts_sec, buyer, coin, "B", px, notional)
            else:
                bar.sell_vol_usd += notional
                if notional >= whale_limit:
                    bar.whale_sell_usd += notional
                    bar.whale_sellers.add(seller)
                    self.tracker.record_whale_trade(ts_sec, seller, coin, "A", px, notional)

    def _evaluate_gate(self, coin: str):
        """TẦNG 1 (WAKE-UP GATE): Lọc nhịp dòng tiền 5s-10s (Smart Money) và 30s (Đa ví)."""
        with self._lock:
            history = self.bars[coin]
            if len(history) < MIN_HISTORY_SEC:
                return

            deltas_1s = np.array([b.delta_usd for b in history], dtype=np.float64)
            rolling_10s = np.convolve(deltas_1s, np.ones(10), mode="valid")
            mean_10s = np.mean(rolling_10s)
            std_10s = np.std(rolling_10s) + 1e-6

            recent_10s = list(history)[-10:]
            recent_30s = list(history)[-30:]

        now_ts = recent_10s[-1].ts_sec
        if now_ts - self.last_alert_ts[coin] < 25:
            return

        cvd_10s = sum(b.delta_usd for b in recent_10s)
        cvd_30s = sum(b.delta_usd for b in recent_30s)
        vol_15s = sum(b.total_vol_usd for b in recent_30s[-15:])
        z_10s = (cvd_10s - mean_10s) / std_10s

        # Kiểm tra ví Smart Money xuất hiện ngay trong nhịp 10s đầu tiên
        buyers_10s = set().union(*(b.whale_buyers for b in recent_10s))
        sellers_10s = set().union(*(b.whale_sellers for b in recent_10s))
        smart_buyers = [w for w in buyers_10s if w in self.tracker.smart_wallets]
        smart_sellers = [w for w in sellers_10s if w in self.tracker.smart_wallets]

        # Nếu có ví Smart Money dẫn dắt -> dùng cửa sổ nhanh 10s; ngược lại dùng cửa sổ xác nhận 30s
        use_fast_long = len(smart_buyers) >= 1 and z_10s >= 2.2
        use_fast_short = len(smart_sellers) >= 1 and z_10s <= -2.2

        window = recent_10s if (use_fast_long or use_fast_short) else recent_30s
        px_start, px_now = window[0].open_px, window[-1].close_px
        px_pct = ((px_now - px_start) / px_start) * 100.0 if px_start > 0 else 0.0

        oi_start, oi_now = window[0].oi_coins, window[-1].oi_coins
        oi_pct = ((oi_now - oi_start) / oi_start) * 100.0 if oi_start > 0 else 0.0

        unique_buyers = set().union(*(b.whale_buyers for b in window))
        unique_sellers = set().union(*(b.whale_sellers for b in window))
        whale_net = sum(b.whale_buy_usd - b.whale_sell_usd for b in window)
        obi_now = recent_10s[-1].obi

        is_absorbed = (vol_15s > 250_000) and (abs(px_pct) < 0.08)
        min_whale_net = self._get_whale_threshold(coin) * 1.5

        signal: Optional[FlowSignal] = None

        # Điều kiện kích hoạt LONG
        if (
            (use_fast_long or (z_10s >= 2.8 and len(unique_buyers) >= 2))
            and px_pct >= 0.12
            and oi_pct > 0.015
            and whale_net >= min_whale_net
            and not is_absorbed
            and not (obi_now > 0.70 and cvd_10s < 0)
        ):
            conf = min(0.98, 0.65 + (0.15 if smart_buyers else 0.0) + min(0.18, (z_10s - 2.0) * 0.05))
            signal = FlowSignal(
                coin=coin,
                direction="LONG",
                trigger_mode="SMART_MONEY_FAST_10S" if use_fast_long else "WHALE_CLUSTER_30S",
                timestamp=now_ts,
                price=px_now,
                px_change_pct=round(px_pct, 3),
                z_score_10s=round(z_10s, 2),
                cvd_10s_usd=round(cvd_10s, 1),
                cvd_30s_usd=round(cvd_30s, 1),
                oi_change_pct=round(oi_pct, 4),
                obi=round(obi_now, 3),
                whale_count=len(unique_buyers),
                whale_net_usd=round(whale_net, 1),
                smart_wallets_involved=smart_buyers,
                confidence_score=round(conf, 2),
            )

        # Điều kiện kích hoạt SHORT
        elif (
            (use_fast_short or (z_10s <= -2.8 and len(unique_sellers) >= 2))
            and px_pct <= -0.12
            and oi_pct > 0.015
            and whale_net <= -min_whale_net
            and not is_absorbed
            and not (obi_now < -0.70 and cvd_10s > 0)
        ):
            conf = min(0.98, 0.65 + (0.15 if smart_sellers else 0.0) + min(0.18, (abs(z_10s) - 2.0) * 0.05))
            signal = FlowSignal(
                coin=coin,
                direction="SHORT",
                trigger_mode="SMART_MONEY_FAST_10S" if use_fast_short else "WHALE_CLUSTER_30S",
                timestamp=now_ts,
                price=px_now,
                px_change_pct=round(px_pct, 3),
                z_score_10s=round(z_10s, 2),
                cvd_10s_usd=round(cvd_10s, 1),
                cvd_30s_usd=round(cvd_30s, 1),
                oi_change_pct=round(oi_pct, 4),
                obi=round(obi_now, 3),
                whale_count=len(unique_sellers),
                whale_net_usd=round(whale_net, 1),
                smart_wallets_involved=smart_sellers,
                confidence_score=round(conf, 2),
            )

        if signal is not None:
            self.last_alert_ts[coin] = now_ts
            if self.signal_queue.full():
                try:
                    self.signal_queue.get_nowait()  # Bỏ tín hiệu cũ nhất nếu queue đầy
                except queue.Empty:
                    pass
            self.signal_queue.put_nowait(signal)

    def _run_event_loop(self):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        loop.run_until_complete(self._ws_worker())

    async def _ws_worker(self):
        while not self._stop_event.is_set():
            try:
                async with websockets.connect(WS_URL, ping_interval=None) as ws:
                    for coin in self.coins:
                        await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "trades", "coin": coin}}))
                        await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "activeAssetCtx", "coin": coin}}))
                        await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "l2Book", "coin": coin}}))

                    last_ping = time.time()
                    async for raw_msg in ws:
                        if self._stop_event.is_set():
                            break
                        if time.time() - last_ping > 25:
                            await ws.send(json.dumps({"method": "ping"}))
                            last_ping = time.time()

                        msg = json.loads(raw_msg)
                        ch = msg.get("channel")
                        data = msg.get("data")
                        if ch == "trades" and isinstance(data, list):
                            self._handle_trades(data)
                        elif ch == "activeAssetCtx" and isinstance(data, dict):
                            c = data.get("coin")
                            if c in self.latest_oi:
                                ctx = data.get("ctx", {})
                                self.latest_oi[c] = float(ctx.get("openInterest", 0.0))
                                self.latest_funding[c] = float(ctx.get("funding", 0.0))
                        elif ch == "l2Book" and isinstance(data, dict):
                            c = data.get("coin")
                            if c in self.latest_obi:
                                levels = data.get("levels", [[], []])
                                b_vol = sum(float(x["px"]) * float(x["sz"]) for x in levels[0][:10])
                                a_vol = sum(float(x["px"]) * float(x["sz"]) for x in levels[1][:10])
                                if (b_vol + a_vol) > 0:
                                    self.latest_obi[c] = (b_vol - a_vol) / (b_vol + a_vol)
            except Exception:
                await asyncio.sleep(2)
