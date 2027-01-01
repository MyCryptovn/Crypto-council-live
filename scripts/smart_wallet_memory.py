import json
import os
import threading
import time
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

HL_INFO_URL = "https://api.hyperliquid.xyz/info"
MEMORY_DB_PATH = Path("/root/bot/brain_memory/smart_wallets_db.json")

# Nhóm 5 đồng tiền dẫn sóng toàn thị trường
CORE_LEADERS = ("BTC", "ETH", "SOL", "HYPE", "BNB")

# Bản đồ các altcoin / memecoin ăn theo từng hệ sinh thái
ECOSYSTEM_MAP: Dict[str, set] = {
    "SOL": {
        "WIF", "BONK", "POPCAT", "BOME", "MEW", "JUP", "PYTH", "RAY", "JTO",
        "FARTCOIN", "PENGU", "PUMP", "TRUMP", "MELANIA", "AI16Z", "VIRTUAL",
        "PNUT", "GOAT", "MOODENG",
    },
    "ETH": {
        "ENA", "ONDO", "ARB", "OP", "STRK", "ZK", "LDO", "AAVE", "UNI",
        "PEPE", "SHIB", "EIGEN", "PENDLE", "MKR", "CRV", "ENS", "IMX",
    },
    "HYPE": {"PURR", "JEFF", "HFUN", "PIP"},
    "BNB": {"CAKE", "BAKE", "FLOKI", "XVS"},
}

COIN_TO_LEADER: Dict[str, str] = {
    token: leader
    for leader, tokens in ECOSYSTEM_MAP.items()
    for token in tokens
}


def _fetch_user_fills(address: str, timeout: float = 4.0) -> List[Dict[str, Any]]:
    payload = json.dumps({
        "type": "userFills",
        "user": address,
        "aggregateByTime": True,
    }).encode("utf-8")
    req = urllib.request.Request(
        HL_INFO_URL,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        data = json.loads(resp.read().decode("utf-8"))
        return data if isinstance(data, list) else []


def evaluate_wallet_fills(fills: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """Chấm điểm ví dựa trên lịch sử đóng lệnh thực tế, loại bỏ bot rải lưới gồng lỗ."""
    wins = 0
    losses = 0
    gross_profit = 0.0
    gross_loss = 0.0
    max_single_loss = 0.0
    coin_counts: Dict[str, int] = {}

    for f in fills[:600]:
        try:
            closed_pnl = float(f.get("closedPnl", 0.0))
            fee = float(f.get("fee", 0.0))
        except (TypeError, ValueError):
            continue
        if abs(closed_pnl) < 1e-6:
            continue

        net = closed_pnl - fee
        coin = str(f.get("coin", "")).upper()
        if coin:
            coin_counts[coin] = coin_counts.get(coin, 0) + 1

        if net > 0:
            wins += 1
            gross_profit += net
        elif net < 0:
            losses += 1
            loss_abs = abs(net)
            gross_loss += loss_abs
            if loss_abs > max_single_loss:
                max_single_loss = loss_abs

    total_closed = wins + losses
    if total_closed < 12:
        return None

    win_rate = wins / total_closed
    net_pnl = gross_profit - gross_loss
    profit_factor = gross_profit / max(gross_loss, 1.0)

    # Điều kiện ví thông minh thực chiến: WinRate >= 62%, ProfitFactor >= 1.5, không gồng lỗ cháy
    if win_rate < 0.62 or profit_factor < 1.50 or net_pnl < 2500.0:
        return None
    if max_single_loss > gross_profit * 0.45:
        return None

    wr_score = min(1.0, max(0.0, (win_rate - 0.55) / 0.35))
    pf_score = min(1.0, max(0.0, (profit_factor - 1.20) / 2.30))
    pnl_score = min(1.0, max(0.0, net_pnl / 50_000.0))
    score = round(0.45 * wr_score + 0.35 * pf_score + 0.20 * pnl_score, 3)

    top_coins = sorted(coin_counts.items(), key=lambda x: x[1], reverse=True)[:4]
    return {
        "score": score,
        "win_rate": round(win_rate * 100.0, 1),
        "profit_factor": round(profit_factor, 2),
        "net_pnl_usd": round(net_pnl, 1),
        "closed_trades": total_closed,
        "top_coins": [c for c, _ in top_coins],
        "updated_at": int(time.time()),
    }


def evaluate_trap_wallet(fills: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """Nhận diện ví bot FOMO / ví thua lỗ triền miên (WR <= 36%, PF <= 0.72) để làm chỉ báo ngược."""
    wins = 0
    losses = 0
    gross_profit = 0.0
    gross_loss = 0.0

    for f in fills[:600]:
        try:
            closed_pnl = float(f.get("closedPnl", 0.0))
            fee = float(f.get("fee", 0.0))
        except (TypeError, ValueError):
            continue
        if abs(closed_pnl) < 1e-6:
            continue

        net = closed_pnl - fee
        if net > 0:
            wins += 1
            gross_profit += net
        elif net < 0:
            losses += 1
            gross_loss += abs(net)

    total_closed = wins + losses
    if total_closed < 12:
        return None

    win_rate = wins / total_closed
    net_pnl = gross_profit - gross_loss
    profit_factor = gross_profit / max(gross_loss, 1.0)

    if win_rate > 0.36 or profit_factor > 0.72 or net_pnl > -1500.0:
        return None

    trap_score = round(min(1.0, (0.42 - win_rate) * 2.5 + (0.85 - profit_factor) * 0.6), 3)
    return {
        "trap_score": trap_score,
        "win_rate": round(win_rate * 100.0, 1),
        "profit_factor": round(profit_factor, 2),
        "net_pnl_usd": round(net_pnl, 1),
        "closed_trades": total_closed,
        "updated_at": int(time.time()),
    }


class SmartWalletMemory:
    """Bộ nhớ dùng chung giữa hl-live và hl-watch để quét & lưu ví thắng cao + ví bẫy FOMO."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.elite_wallets: Dict[str, Dict[str, Any]] = {}
        self.trap_wallets: Dict[str, Dict[str, Any]] = {}
        self.checked_ts: Dict[str, float] = {}
        self._queue: List[str] = []
        self._last_disk_mtime: float = 0.0
        self._reload_if_newer()
        t = threading.Thread(target=self._worker_loop, daemon=True)
        t.start()

    def _reload_if_newer(self) -> None:
        try:
            if MEMORY_DB_PATH.exists():
                mtime = MEMORY_DB_PATH.stat().st_mtime
                if mtime > self._last_disk_mtime:
                    raw = json.loads(MEMORY_DB_PATH.read_text(encoding="utf-8"))
                    if isinstance(raw, dict):
                        self.elite_wallets = raw.get("elite_wallets", raw)
                        self.trap_wallets = raw.get("trap_wallets", {})
                        self._last_disk_mtime = mtime
        except Exception:
            pass

    def _save_to_disk(self) -> None:
        try:
            MEMORY_DB_PATH.parent.mkdir(parents=True, exist_ok=True)
            ranked = dict(
                sorted(
                    self.elite_wallets.items(),
                    key=lambda kv: float(kv[1].get("score", 0.0)),
                    reverse=True,
                )[:80]
            )
            ranked_traps = dict(
                sorted(
                    self.trap_wallets.items(),
                    key=lambda kv: float(kv[1].get("trap_score", 0.0)),
                    reverse=True,
                )[:80]
            )
            self.elite_wallets = ranked
            self.trap_wallets = ranked_traps
            payload = {
                "updated_at": int(time.time()),
                "count": len(ranked),
                "trap_count": len(ranked_traps),
                "elite_wallets": ranked,
                "trap_wallets": ranked_traps,
            }
            tmp_path = MEMORY_DB_PATH.with_suffix(f".tmp.{os.getpid()}")
            tmp_path.write_text(
                json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8"
            )
            os.replace(tmp_path, MEMORY_DB_PATH)
            self._last_disk_mtime = MEMORY_DB_PATH.stat().st_mtime
        except Exception:
            pass

    def enqueue_addresses(self, addresses: List[str]) -> None:
        now = time.time()
        with self._lock:
            for addr in addresses:
                if not addr or not addr.startswith("0x"):
                    continue
                last = self.checked_ts.get(addr, 0.0)
                if (now - last) > 21600 and addr not in self._queue and len(self._queue) < 250:
                    self._queue.append(addr)

    def _worker_loop(self) -> None:
        while True:
            addr = None
            with self._lock:
                if self._queue:
                    addr = self._queue.pop(0)
                    self.checked_ts[addr] = time.time()
            if not addr:
                time.sleep(2.0)
                continue
            try:
                fills = _fetch_user_fills(addr)
                profile = evaluate_wallet_fills(fills)
                trap_profile = None if profile else evaluate_trap_wallet(fills)
                with self._lock:
                    self._reload_if_newer()
                    changed = False
                    if profile and profile["score"] >= 0.65:
                        self.elite_wallets[addr] = profile
                        self.trap_wallets.pop(addr, None)
                        changed = True
                    elif trap_profile:
                        self.trap_wallets[addr] = trap_profile
                        self.elite_wallets.pop(addr, None)
                        changed = True
                    else:
                        if addr in self.elite_wallets:
                            del self.elite_wallets[addr]
                            changed = True
                        if addr in self.trap_wallets:
                            del self.trap_wallets[addr]
                            changed = True
                    if changed:
                        self._save_to_disk()
            except Exception:
                pass
            time.sleep(4.0)

    def inspect_with_traps(
        self,
        same_side_wallets: List[str],
        opp_side_wallets: List[str],
        tracker_wallets: Optional[Dict[str, float]] = None,
    ) -> Tuple[
        List[Tuple[str, Dict[str, Any]]],
        List[Tuple[str, Dict[str, Any]]],
        List[Tuple[str, Dict[str, Any]]],
        List[Tuple[str, Dict[str, Any]]],
    ]:
        candidates = list(set(same_side_wallets + opp_side_wallets))
        if tracker_wallets:
            candidates.extend(list(tracker_wallets.keys())[:25])
        self.enqueue_addresses(candidates)

        elite_same: List[Tuple[str, Dict[str, Any]]] = []
        elite_opp: List[Tuple[str, Dict[str, Any]]] = []
        trap_same: List[Tuple[str, Dict[str, Any]]] = []
        trap_opp: List[Tuple[str, Dict[str, Any]]] = []
        with self._lock:
            self._reload_if_newer()
            if isinstance(tracker_wallets, dict):
                for addr, info in self.elite_wallets.items():
                    tracker_wallets[addr] = max(
                        float(tracker_wallets.get(addr, 0.0)),
                        float(info.get("score", 0.7)),
                    )
            for addr in set(same_side_wallets):
                if addr in self.elite_wallets:
                    elite_same.append((addr, self.elite_wallets[addr]))
                elif addr in self.trap_wallets:
                    trap_same.append((addr, self.trap_wallets[addr]))
            for addr in set(opp_side_wallets):
                if addr in self.elite_wallets:
                    elite_opp.append((addr, self.elite_wallets[addr]))
                elif addr in self.trap_wallets:
                    trap_opp.append((addr, self.trap_wallets[addr]))

        elite_same.sort(key=lambda x: x[1].get("score", 0.0), reverse=True)
        elite_opp.sort(key=lambda x: x[1].get("score", 0.0), reverse=True)
        trap_same.sort(key=lambda x: x[1].get("trap_score", 0.0), reverse=True)
        trap_opp.sort(key=lambda x: x[1].get("trap_score", 0.0), reverse=True)
        return elite_same, elite_opp, trap_same, trap_opp

    def inspect_wallets(
        self,
        same_side_wallets: List[str],
        opp_side_wallets: List[str],
        tracker_wallets: Optional[Dict[str, float]] = None,
    ) -> Tuple[List[Tuple[str, Dict[str, Any]]], List[Tuple[str, Dict[str, Any]]]]:
        e_same, e_opp, _, _ = self.inspect_with_traps(
            same_side_wallets, opp_side_wallets, tracker_wallets
        )
        return e_same, e_opp


SMART_WALLET_MEM = SmartWalletMemory()


def extract_wallets_from_trades(trades: Any, side: str) -> Tuple[List[str], List[str]]:
    """Trích xuất địa chỉ ví mua/bán từ luồng recentTrades của watch_reversals."""
    buyers: List[str] = []
    sellers: List[str] = []
    if not trades or not isinstance(trades, (list, tuple)):
        return buyers, sellers

    for t in trades[-120:]:
        try:
            if isinstance(t, dict):
                users = t.get("users")
                if isinstance(users, (list, tuple)) and len(users) >= 2:
                    if users[0]:
                        buyers.append(str(users[0]))
                    if users[1]:
                        sellers.append(str(users[1]))
                    continue
                b_addr = t.get("buyer") or t.get("buyer_wallet")
                s_addr = t.get("seller") or t.get("seller_wallet")
                if b_addr:
                    buyers.append(str(b_addr))
                if s_addr:
                    sellers.append(str(s_addr))
                u_addr = t.get("user") or t.get("wallet")
                t_side = str(t.get("side", "")).upper()
                if u_addr:
                    if t_side in ("B", "BUY", "LONG"):
                        buyers.append(str(u_addr))
                    elif t_side in ("A", "S", "SELL", "SHORT"):
                        sellers.append(str(u_addr))
        except Exception:
            continue

    is_long = str(side).upper() == "LONG"
    return (buyers, sellers) if is_long else (sellers, buyers)


def evaluate_watch_smart_wallets(trades: Any, side: str) -> Dict[str, Any]:
    """Quét ví mới từ watch và đối chiếu xem ví top đang ủng hộ hay đảo chiều lệnh đang mở."""
    try:
        same_wallets, opp_wallets = extract_wallets_from_trades(trades, side)
        elite_same, elite_opp = SMART_WALLET_MEM.inspect_wallets(same_wallets, opp_wallets)
        has_same = bool(elite_same)
        has_opp = bool(elite_opp and elite_opp[0][1].get("win_rate", 0.0) >= 65.0)
        tag = ""
        if has_opp:
            a, info = elite_opp[0]
            tag = f"SW_WARN={a[:8]}..(WR={info['win_rate']}%)"
        elif has_same:
            a, info = elite_same[0]
            tag = f"SW_HOLD={a[:8]}..(WR={info['win_rate']}%)"
        return {
            "has_elite_same": has_same,
            "has_elite_opp": has_opp,
            "tag": tag,
        }
    except Exception:
        return {"has_elite_same": False, "has_elite_opp": False, "tag": ""}


def check_multi_leader_wave(
    bars: Dict[str, Any], coin: str, side: str, now_sec: int
) -> Tuple[bool, bool, str]:
    """
    Bộ lọc dẫn sóng đa đầu tàu (BTC, ETH, SOL, HYPE, BNB) + hệ sinh thái:
    Trả về: (cho_phep_vao, co_song_he_sinh_thai_ho_tro, ghi_chu)
    """
    leader_stats: Dict[str, Tuple[float, float]] = {}
    for ld in CORE_LEADERS:
        b_list = bars.get(ld)
        if not b_list:
            continue
        rec = [b for b in b_list if b.ts_sec >= (now_sec - 120)]
        if len(rec) >= 10 and rec[0].open_px > 0:
            mv = ((rec[-1].close_px - rec[0].open_px) / rec[0].open_px) * 100.0
            cvd = sum(b.delta_usd for b in rec)
            leader_stats[ld] = (mv, cvd)

    if not leader_stats:
        return True, False, ""

    sector_leader = COIN_TO_LEADER.get(coin)
    eco_boost = False

    # 1. Kiểm tra đầu tàu hệ sinh thái trực tiếp (ví dụ PUMP -> SOL, ONDO -> ETH)
    if sector_leader and sector_leader in leader_stats:
        s_mv, s_cvd = leader_stats[sector_leader]
        if s_mv >= 0.20 and s_cvd > 35_000.0:
            if side == "SHORT":
                return (
                    False,
                    False,
                    f"VETO: Đầu tàu hệ {sector_leader} đang kéo sóng ({s_mv:+.2f}%, CVD2m=+${s_cvd:,.0f}), chặn Short ngược hệ",
                )
            eco_boost = True
        elif s_mv <= -0.20 and s_cvd < -35_000.0:
            if side == "LONG":
                return (
                    False,
                    False,
                    f"VETO: Đầu tàu hệ {sector_leader} đang xả ({s_mv:+.2f}%, CVD2m=${s_cvd:,.0f}), chặn Long ngược hệ",
                )

    # 2. Kiểm tra đồng thuận nhóm 5 đầu tàu lớn (BTC, ETH, SOL, HYPE, BNB)
    green_leaders = [
        f"{k}({v[0]:+.2f}%)"
        for k, v in leader_stats.items()
        if v[0] >= 0.22 and v[1] > 50_000.0
    ]
    red_leaders = [
        f"{k}({v[0]:+.2f}%)"
        for k, v in leader_stats.items()
        if v[0] <= -0.22 and v[1] < -50_000.0
    ]

    btc_mv, btc_cvd = leader_stats.get("BTC", (0.0, 0.0))

    if side == "SHORT":
        if len(green_leaders) >= 2 or (btc_mv >= 0.28 and btc_cvd > 120_000.0):
            return (
                False,
                False,
                f"VETO: Đa đầu tàu đang hồi xanh ({', '.join(green_leaders) or f'BTC {btc_mv:+.2f}%'}), chặn Short ngược sóng",
            )

    if side == "LONG" and not eco_boost:
        if len(red_leaders) >= 2 or (btc_mv <= -0.28 and btc_cvd < -120_000.0):
            return (
                False,
                False,
                f"VETO: Đa đầu tàu đang xả ({', '.join(red_leaders) or f'BTC {btc_mv:+.2f}%'}), chặn Long bắt dao rơi",
            )

    note = f"ECO_LEAD={sector_leader}" if eco_boost else ""
    return True, eco_boost, note
