import asyncio
import json
import sqlite3
import time
from collections import deque, defaultdict
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple
import numpy as np
import websockets

WS_URL = "wss://api.hyperliquid.xyz/ws"
COINS = ["BTC", "ETH", "SOL", "HYPE"]  # Danh sách coin cần quét
WHALE_MIN_USD = 50_000.0               # Ngưỡng 1 lệnh cá voi ($50k)
WINDOW_24H_SEC = 86_400                # 24 giờ = 86,400 giây
MIN_HISTORY_SEC = 600                  # Tối thiểu 10 phút dữ liệu để tính baseline (tự mở rộng lên 12h-24h)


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
    maker_absorbers: Dict[str, float] = field(default_factory=dict)
    oi_coins: float = 0.0
    funding: float = 0.0
    obi: float = 0.0  # Orderbook Imbalance [-1, 1]

    @property
    def delta_usd(self) -> float:
        return self.buy_vol_usd - self.sell_vol_usd

    @property
    def total_vol_usd(self) -> float:
        return self.buy_vol_usd + self.sell_vol_usd


class HyperliquidPumpDumpBot:
    def __init__(self, coins: List[str], db_path: str = "hl_1s_flow.db"):
        self.coins = coins
        self.db_path = db_path
        self.bars: Dict[str, deque[SecondBar]] = {
            c: deque(maxlen=WINDOW_24H_SEC) for c in coins
        }
        self.current_bar: Dict[str, Optional[SecondBar]] = {c: None for c in coins}
        self.latest_oi: Dict[str, float] = {c: 0.0 for c in coins}
        self.latest_funding: Dict[str, float] = {c: 0.0 for c in coins}
        self.latest_obi: Dict[str, float] = {c: 0.0 for c in coins}
        self.seen_tids: deque = deque(maxlen=50_000)
        self.seen_tid_set: set = set()
        self.last_alert_ts: Dict[str, int] = defaultdict(int)
        self._init_db()

    def _init_db(self):
        conn = sqlite3.connect(self.db_path)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS flow_1s (
                coin TEXT,
                ts_sec INTEGER,
                close_px REAL,
                buy_vol_usd REAL,
                sell_vol_usd REAL,
                whale_buy_usd REAL,
                whale_sell_usd REAL,
                oi_coins REAL,
                obi REAL,
                PRIMARY KEY (coin, ts_sec)
            )
        """)
        conn.commit()
        conn.close()

    def _persist_bar(self, coin: str, bar: SecondBar):
        try:
            conn = sqlite3.connect(self.db_path)
            conn.execute(
                "INSERT OR REPLACE INTO flow_1s VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    coin,
                    bar.ts_sec,
                    bar.close_px,
                    bar.buy_vol_usd,
                    bar.sell_vol_usd,
                    bar.whale_buy_usd,
                    bar.whale_sell_usd,
                    bar.oi_coins,
                    bar.obi,
                ),
            )
            conn.commit()
            conn.close()
        except Exception as e:
            print(f"[DB Error] {e}")

    def _get_or_rotate_bar(self, coin: str, ts_sec: int, px: float) -> SecondBar:
        bar = self.current_bar[coin]
        if bar is None:
            bar = SecondBar(
                ts_sec=ts_sec,
                open_px=px,
                close_px=px,
                high_px=px,
                low_px=px,
                oi_coins=self.latest_oi[coin],
                funding=self.latest_funding[coin],
                obi=self.latest_obi[coin],
            )
            self.current_bar[coin] = bar
            return bar

        if ts_sec > bar.ts_sec:
            # Đóng bar cũ và điền các giây trống (nếu không có khớp lệnh) để giữ chuẩn trục thời gian 1s
            last_px = bar.close_px
            self.bars[coin].append(bar)
            self._persist_bar(coin, bar)

            for empty_ts in range(bar.ts_sec + 1, ts_sec):
                empty_bar = SecondBar(
                    ts_sec=empty_ts,
                    open_px=last_px,
                    close_px=last_px,
                    high_px=last_px,
                    low_px=last_px,
                    oi_coins=self.latest_oi[coin],
                    funding=self.latest_funding[coin],
                    obi=self.latest_obi[coin],
                )
                self.bars[coin].append(empty_bar)

            # Phân tích tín hiệu ngay khi đóng mỗi giây
            self.analyze_live_rhythm(coin)

            bar = SecondBar(
                ts_sec=ts_sec,
                open_px=px,
                close_px=px,
                high_px=px,
                low_px=px,
                oi_coins=self.latest_oi[coin],
                funding=self.latest_funding[coin],
                obi=self.latest_obi[coin],
            )
            self.current_bar[coin] = bar

        return bar

    def handle_trades(self, trades: List[dict]):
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
                old = self.seen_tids.popleft()
                self.seen_tid_set.discard(old)

            px = float(t["px"])
            sz = float(t["sz"])
            notional = px * sz
            side = t["side"]  # "B" = Taker Buy, "A" = Taker Sell
            ts_sec = int(t["time"] // 1000)
            users = t.get("users", ["", ""])
            buyer_addr = users[0] if len(users) > 0 else ""
            seller_addr = users[1] if len(users) > 1 else ""

            bar = self._get_or_rotate_bar(coin, ts_sec, px)
            bar.close_px = px
            bar.high_px = max(bar.high_px, px)
            bar.low_px = min(bar.low_px, px)

            if side == "B":
                bar.buy_vol_usd += notional
                if notional >= WHALE_MIN_USD:
                    bar.whale_buy_usd += notional
                    bar.whale_buyers.add(buyer_addr)
                # Maker Sell hấp thụ lực mua
                bar.maker_absorbers[seller_addr] = bar.maker_absorbers.get(seller_addr, 0.0) - notional
            else:
                bar.sell_vol_usd += notional
                if notional >= WHALE_MIN_USD:
                    bar.whale_sell_usd += notional
                    bar.whale_sellers.add(seller_addr)
                # Maker Buy hấp thụ lực bán
                bar.maker_absorbers[buyer_addr] = bar.maker_absorbers.get(buyer_addr, 0.0) + notional

    def handle_asset_ctx(self, data: dict):
        coin = data.get("coin")
        ctx = data.get("ctx", {})
        if coin in self.latest_oi:
            self.latest_oi[coin] = float(ctx.get("openInterest", 0.0))
            self.latest_funding[coin] = float(ctx.get("funding", 0.0))

    def handle_l2_book(self, data: dict):
        coin = data.get("coin")
        if coin not in self.latest_obi:
            return
        levels = data.get("levels", [[], []])
        bids, asks = levels[0][:10], levels[1][:10]  # Top 10 mức giá gần nhất
        bid_vol = sum(float(b["px"]) * float(b["sz"]) for b in bids)
        ask_vol = sum(float(a["px"]) * float(a["sz"]) for a in asks)
        total = bid_vol + ask_vol
        if total > 0:
            self.latest_obi[coin] = (bid_vol - ask_vol) / total

    def analyze_live_rhythm(self, coin: str):
        history = self.bars[coin]
        n = len(history)
        if n < MIN_HISTORY_SEC:
            return

        # 1. Lấy dữ liệu 12h-24h làm nền chuẩn hóa (Baseline)
        deltas_1s = np.array([b.delta_usd for b in history], dtype=np.float64)
        # Tính tổng trượt 10 giây trên toàn bộ lịch sử 12h-24h
        kernel_10s = np.ones(10)
        rolling_10s_deltas = np.convolve(deltas_1s, kernel_10s, mode="valid")
        mean_10s = np.mean(rolling_10s_deltas)
        std_10s = np.std(rolling_10s_deltas) + 1e-6

        # 2. Nhịp hiện tại (10s gần nhất và 30s gần nhất)
        recent_10s = list(history)[-10:]
        recent_30s = list(history)[-30:]

        cvd_10s = sum(b.delta_usd for b in recent_10s)
        cvd_30s = sum(b.delta_usd for b in recent_30s)
        vol_15s = sum(b.total_vol_usd for b in recent_30s[-15:])
        z_score_10s = (cvd_10s - mean_10s) / std_10s

        # 3. Biến động giá & Biến động Open Interest (OI) trong 30s
        px_start = recent_30s[0].open_px
        px_now = recent_30s[-1].close_px
        px_change_pct = ((px_now - px_start) / px_start) * 100.0 if px_start > 0 else 0.0

        oi_start = recent_30s[0].oi_coins
        oi_now = recent_30s[-1].oi_coins
        oi_change_pct = ((oi_now - oi_start) / oi_start) * 100.0 if oi_start > 0 else 0.0

        # 4. Gom nhóm ví cá voi trong 30s
        unique_whale_buyers = set().union(*(b.whale_buyers for b in recent_30s))
        unique_whale_sellers = set().union(*(b.whale_sellers for b in recent_30s))
        whale_net_30s = sum(b.whale_buy_usd - b.whale_sell_usd for b in recent_30s)

        # 5. Kiểm tra bẫy hấp thụ (Absorption Trap): Khối lượng lớn nhưng giá đứng im
        abs_px_move = abs(px_change_pct)
        is_absorbed = (vol_15s > 250_000) and (abs_px_move < 0.08)

        # 6. Kiểm tra bẫy Spoofing: Sổ lệnh lệch hẳn một phía nhưng dòng tiền khớp đi ngược lại
        obi_now = recent_10s[-1].obi
        is_spoof_bid = (obi_now > 0.65) and (cvd_10s < 0)
        is_spoof_ask = (obi_now < -0.65) and (cvd_10s > 0)

        now_ts = recent_10s[-1].ts_sec
        if now_ts - self.last_alert_ts[coin] < 30:  # Cooldown 30s tránh spam
            return

        # === ĐIỀU KIỆN BƠM THẬT (TRUE PUMP) ===
        if (
            z_score_10s >= 2.8
            and px_change_pct >= 0.15
            and oi_change_pct > 0.02              # Tiền mới mở vị thế (loại bỏ Short Squeeze thuần túy)
            and len(unique_whale_buyers) >= 2     # Ít nhất 2 ví cá voi độc lập chủ động mua
            and whale_net_30s > 100_000
            and not is_absorbed
            and not is_spoof_bid
        ):
            self.last_alert_ts[coin] = now_ts
            print(
                f"\n[🚀 TRUE PUMP - {coin}] Giá: {px_now:.4f} ({px_change_pct:+.2f}%) | "
                f"Z-Flow(10s): {z_score_10s:+.2f} | CVD(30s): ${cvd_30s:,.0f} | "
                f"OI(30s): {oi_change_pct:+.3f}% | Ví cá voi mua: {len(unique_whale_buyers)} ví (${whale_net_30s:,.0f})"
            )

        # === ĐIỀU KIỆN XẢ THẬT (TRUE DUMP) ===
        elif (
            z_score_10s <= -2.8
            and px_change_pct <= -0.15
            and oi_change_pct > 0.02              # Phe Short chủ động mở mới đè giá
            and len(unique_whale_sellers) >= 2    # Ít nhất 2 ví cá voi độc lập chủ động bán
            and whale_net_30s < -100_000
            and not is_absorbed
            and not is_spoof_ask
        ):
            self.last_alert_ts[coin] = now_ts
            print(
                f"\n[🩸 TRUE DUMP - {coin}] Giá: {px_now:.4f} ({px_change_pct:+.2f}%) | "
                f"Z-Flow(10s): {z_score_10s:+.2f} | CVD(30s): ${cvd_30s:,.0f} | "
                f"OI(30s): {oi_change_pct:+.3f}% | Ví cá voi bán: {len(unique_whale_sellers)} ví (${whale_net_30s:,.0f})"
            )

        # === CẢNH BÁO BẪY LỪA (TRAP DETECTOR) ===
        elif abs(z_score_10s) >= 3.0 and (oi_change_pct < -0.05 or is_absorbed):
            self.last_alert_ts[coin] = now_ts
            trap_type = "SHORT/LONG SQUEEZE (OI giảm - không phải tiền mới)" if oi_change_pct < -0.05 else "ABSORPTION (Cá voi kê tường hấp thụ ngầm)"
            print(
                f"\n[⚠️ BẪY LỪA - {coin}] {trap_type} | "
                f"Z-Flow: {z_score_10s:+.2f} | Giá: {px_change_pct:+.2f}% | OI: {oi_change_pct:+.3f}%"
            )

    async def _heartbeat(self, ws):
        while True:
            await asyncio.sleep(30)
            await ws.send(json.dumps({"method": "ping"}))

    async def run(self):
        while True:
            try:
                async with websockets.connect(WS_URL, ping_interval=None) as ws:
                    print(f"[Connected] Đang lắng nghe dữ liệu từng giây cho: {', '.join(self.coins)}")
                    for coin in self.coins:
                        await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "trades", "coin": coin}}))
                        await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "activeAssetCtx", "coin": coin}}))
                        await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "l2Book", "coin": coin}}))

                    ping_task = asyncio.create_task(self._heartbeat(ws))
                    try:
                        async for raw_msg in ws:
                            msg = json.loads(raw_msg)
                            channel = msg.get("channel")
                            data = msg.get("data")
                            if channel == "trades" and isinstance(data, list):
                                self.handle_trades(data)
                            elif channel == "activeAssetCtx" and isinstance(data, dict):
                                self.handle_asset_ctx(data)
                            elif channel == "l2Book" and isinstance(data, dict):
                                self.handle_l2_book(data)
                    finally:
                        ping_task.cancel()
            except Exception as e:
                print(f"[Reconnect] Mất kết nối ({e}), thử lại sau 3s...")
                await asyncio.sleep(3)


if __name__ == "__main__":
    bot = HyperliquidPumpDumpBot(COINS)
    asyncio.run(bot.run())
