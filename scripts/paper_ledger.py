#!/usr/bin/env python3
"""Sổ lệnh paper + chấm điểm PnL. Chỉ dùng thư viện chuẩn, giá lấy từ Hyperliquid.

  python scripts/paper_ledger.py record   # ghi quyết định của lần chạy này vào sổ
  python scripts/paper_ledger.py score    # chốt lệnh đến hạn / chạm SL-TP + báo cáo
"""
import json
import os
import sys
import time
import urllib.parse
import urllib.request
import urllib.error
from datetime import datetime, timezone

RESULT_FILE = os.getenv("RESULT_FILE", "tradingagents-council-paper-results/decisions.json")
LEDGER = os.getenv("LEDGER_FILE", "paper-ledger-hl/ledger.json")
MEMORY_FILE = os.path.join(os.path.dirname(LEDGER) or ".", "trade_memory.json")
REPORT = os.path.join(os.path.dirname(LEDGER) or ".", "report.md")
HORIZON_H = float(os.getenv("HORIZON_HOURS", "48"))       # giữ lệnh tối đa
SL = float(os.getenv("STOP_LOSS_PCT", "5.0")) / 100        # cắt lỗ
TP = float(os.getenv("TAKE_PROFIT_PCT", "0")) / 100        # 0 = tắt TP cứng, để reversal chốt
FEE = float(os.getenv("FEE_PCT", "0.26"))                  # phí taker mỗi chiều (%)
SLIP = float(os.getenv("SLIPPAGE_PCT", "0.05"))            # trượt giá mỗi chiều (%)
COST = 2 * (FEE + SLIP) / 100                              # chi phí khứ hồi
HL_API = "https://api.hyperliquid.xyz/info"
HL_INTERVAL = "15m"


def now():
    return int(time.time())


def hl_post(body, retries=4):
    payload = json.dumps(body).encode("utf-8")
    last_err = None
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(
                HL_API,
                data=payload,
                headers={
                    "Content-Type": "application/json",
                    "User-Agent": "TradingAgents-council-analysis/paper-ledger",
                },
            )
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            last_err = e
            if e.code in (429, 500, 502, 503, 504) and attempt < retries:
                # Gặp 429 Too Many Requests -> nghỉ tăng dần (2s, 4s, 6s, 8s) rồi gọi lại
                time.sleep(2.0 * (attempt + 1))
                continue
            raise
        except Exception as e:
            last_err = e
            if attempt < retries:
                time.sleep(1.5 * (attempt + 1))
                continue
            raise
    raise last_err


def coin_of(sym):
    """Tên coin Hyperliquid từ BTC/USD, BTC-USD, kPEPE-USD, kPEPE/USD, xyz:CL/USD."""
    base = sym.strip().split("/", 1)[0].split("-", 1)[0].strip()
    upper = base.upper()
    if upper in {"XBT", "BTC"}:
        return "BTC"
    if upper in {"XDG", "DOGE"}:
        return "DOGE"
    # Giữ đúng chuẩn Hyperliquid cho các token có tiền tố 'k' (kPEPE, kSHIB, kBONK, kDOGS, kNEIRO...)
    if len(base) > 1 and upper.startswith("K") and upper[1:] in {"PEPE", "SHIB", "BONK", "FLOKI", "LUNC", "NEIRO", "DOGS"}:
        return "k" + upper[1:]
    return upper


# Coins bị chặn khỏi danh sách mở lệnh paper (tính theo coin_of)
BLOCKED_TRADE_ASSETS = {
    "KPEPE",
}


def is_trade_allowed(sym):
    coin = coin_of(sym)
    if not coin:
        return False
    return coin.upper() not in BLOCKED_TRADE_ASSETS


def trade_coin(t):
    """Luôn suy ra từ symbol, nên lệnh chấm đúng mã ở sàn."""
    return coin_of(t["symbol"])


def book(coin):
    """Mid và spread (phân số) từ sổ lệnh L2 Hyperliquid."""
    d = hl_post({"type": "l2Book", "coin": coin})
    bid = float(d["levels"][0][0]["px"])
    ask = float(d["levels"][1][0]["px"])
    mid = (bid + ask) / 2
    return mid, (ask - bid) / mid


def price(coin):
    return book(coin)[0]


def spread(coin):
    return book(coin)[1]



def candles(coin, since, interval=HL_INTERVAL):
    """Nến ĐÃ ĐÓNG từ mốc since (giây), dạng [ts, o, h, l, c, v]. interval: 1m, 5m, 15m..."""
    now_ms = int(time.time() * 1000)
    rows = hl_post({"type": "candleSnapshot", "req": {
        "coin": coin, "interval": interval,
        "startTime": int(since) * 1000, "endTime": now_ms}})
    out = []
    for r in rows:
        if int(r["T"]) > now_ms:      # bỏ nến đang chạy
            continue
        out.append([int(r["t"]) / 1000, float(r["o"]), float(r["h"]),
                    float(r["l"]), float(r["c"]), float(r["v"])])
    return sorted(out, key=lambda x: x[0])

def price_at(coin, ts):
    rows = candles(coin, ts - 900)
    return rows[0][4] if rows else price(coin)


def extract(data):
    """Đọc decisions.json theo nhiều dạng phổ biến -> [(symbol, BUY|SELL|HOLD, raw)]."""
    items = data
    if isinstance(data, dict):
        for k in ("decisions", "results", "candidates", "items"):
            if isinstance(data.get(k), list):
                items = data[k]
                break
        else:
            items = [
                dict(v, symbol=k) if isinstance(v, dict) else {"symbol": k, "decision": v}
                for k, v in data.items()
            ]
    out = []
    for it in items if isinstance(items, list) else []:
        if not isinstance(it, dict):
            continue
        sym = next((it[k] for k in ("symbol", "ticker", "pair", "coin", "asset") if it.get(k)), None)
        raw = str(next((it[k] for k in ("decision", "action", "rating", "signal", "final_decision")
                        if it.get(k)), "HOLD")).upper()
        act = "BUY" if ("BUY" in raw or "OVERWEIGHT" in raw) else \
                        "SELL" if ("SELL" in raw or "UNDERWEIGHT" in raw) else "HOLD"
        if sym:
            out.append((str(sym), act, raw))
    return out


def load():
    try:
        with open(LEDGER) as f:
            return json.load(f)
    except Exception:
        return {"trades": []}


def sync_trade_memory(led):
    """Đồng bộ 30 lệnh BUY/SELL đã đóng gần nhất ra trade_memory.json cho Hội đồng ghi nhớ dài hạn."""
    closed = sorted(
        [
            t for t in led.get("trades", [])
            if t.get("status") == "closed"
            and t.get("action") in ("BUY", "SELL")
            and not t.get("base")
        ],
        key=lambda x: int(x.get("t1") or 0),
    )

    recent_records = []
    for t in closed[-30:]:
        t1 = int(t.get("t1") or now())
        recent_records.append({
            "id": t.get("id"),
            "symbol": t.get("symbol"),
            "pair": t.get("pair") or trade_coin(t),
            "action": t.get("action"),
            "entry": t.get("entry"),
            "exit": t.get("exit"),
            "pnl_pct": round(float(t.get("pnl_pct") or 0.0), 3),
            "reason": t.get("reason") or "UNKNOWN",
            "closed_ts": t1,
            "closed_at": datetime.fromtimestamp(t1, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        })

    payload = {
        "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "total_closed": len(closed),
        "closed_trades": recent_records,
    }
    os.makedirs(os.path.dirname(MEMORY_FILE) or ".", exist_ok=True)
    with open(MEMORY_FILE, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)


def save(led):
    os.makedirs(os.path.dirname(LEDGER) or ".", exist_ok=True)
    with open(LEDGER, "w") as f:
        json.dump(led, f, indent=1)
    try:
        sync_trade_memory(led)
    except Exception as e:
        print("Lỗi đồng bộ trade_memory:", e)

def council_exit(led, sym, act):
    op = [t for t in led["trades"] if t["symbol"] == sym and t["status"] == "open" and t["action"] != "HOLD"]
    if not op:
        return False
    t = op[0]     
    t["council_checked_at"] = now()
    try:
        settle(t)
    except Exception:
        pass
    if t["status"] != "open":
        return True
    if (t["action"], act) not in (("BUY", "SELL"), ("SELL", "BUY")):
        return True
    px = price(trade_coin(t))
    d = 1 if t["action"] == "BUY" else -1
    t.update(status="closed", exit=px, t1=now(), reason="COUNCIL",
             pnl_pct=round((d * (px / t["entry"] - 1) - COST - t.get("spread", 0)) * 100, 3))
    print("Hội đồng đóng lệnh:", sym, t["action"], px)
    return True

def record():
    if not os.path.exists(RESULT_FILE):
        print("Không thấy", RESULT_FILE)
        return
    with open(RESULT_FILE) as f:
        data = json.load(f)
    decisions = extract(data)
    scans = {d.get("symbol"): d.get("scan", "") for d in data if isinstance(d, dict)}
    spreads = {d.get("symbol"): float(d.get("spread") or 0.0) for d in data if isinstance(d, dict)}
    entry_map = {d.get("symbol"): float(d.get("entry_price") or 0.0) for d in data if isinstance(d, dict)}
    led = load()
    known = {t["id"] for t in led["trades"]}
    run = os.getenv("GITHUB_RUN_ID", str(now()))
    btc0 = price("BTC")

    for sym, act, raw in decisions:
        if raw == "REVIEW" or council_exit(led, sym, act):
            continue
        if not is_trade_allowed(sym):
            print(f"[PAPER SKIP] Blocked asset: {sym}")
            continue
        tid = f"{run}-{sym}"
        if tid in known:
            continue
        coin = sym.split("/")[0].split("-")[0]
        entry = entry_map.get(sym) or price(coin)
        if not entry or entry <= 0:
            raise RuntimeError(f"CRITICAL: Không lấy được giá hợp lệ cho {sym}")
        sp = spreads.get(sym, 0.0)
        led["trades"].append({"id": tid, "symbol": sym, "pair": sym, "action": act, "raw": raw,
                              "t0": now(), "entry": entry, "btc0": btc0, "status": "open",
                              "spread": sp, "scan": scans.get(sym, ""),
                              "cfg": os.getenv("CONFIG_TAG", "v1"), "src": "hyperliquid"})
        print("Ghi:", sym, act, entry)
    save(led)

def trail_pnl(t):
    coin = trade_coin(t)
    end = t["t0"] + HORIZON_H * 3600
    d = 1 if t["action"] == "BUY" else -1
    e = t["entry"]
    peak = e
    exit_px = None
    for c in candles(coin, t["t0"]):
        ts, hi, lo = int(c[0]), float(c[2]), float(c[3])
        if ts >= end:
            break
        stop = peak * (1 - d * 0.03)
        if (d == 1 and lo <= stop) or (d == -1 and hi >= stop):
            exit_px = stop
            break
        peak = max(peak, hi) if d == 1 else min(peak, lo)
    if exit_px is None:
        exit_px = price_at(coin, end)
    return round((d * (exit_px / e - 1) - COST - t.get("spread", 0)) * 100, 3)

def settle(t):
    coin = trade_coin(t)
    end = t["t0"] + HORIZON_H * 3600
    if t["action"] == "HOLD":
        if now() < end:
            return
        px = price_at(coin, end)
        t.update(status="closed", exit=px, t1=end,
                 move_pct=round((px / t["entry"] - 1) * 100, 3))
        return
    d = 1 if t["action"] == "BUY" else -1
    e = t["entry"]
    sl, tp = e * (1 - d * SL), e * (1 + d * TP)
    exit_px = reason = t1 = None
    best = 0.0
    for c in candles(coin, t["t0"]):
        ts, hi, lo = int(c[0]), float(c[2]), float(c[3])
        if ts >= end:
            break
        fav = (hi / e - 1) if d == 1 else (1 - lo / e)
        best = max(best, fav)
        sl_hit = lo <= sl if d == 1 else hi >= sl
        tp_hit = (TP > 0) and (hi >= tp if d == 1 else lo <= tp)
        if sl_hit:
            exit_px, reason, t1 = sl, "SL", ts
            break
        if tp_hit:
            exit_px, reason, t1 = tp, "TP", ts
            break
    if exit_px is None:
        if now() < end:
            return
        exit_px, reason, t1 = price_at(coin, end), "TIME", end
    t.update(status="closed", exit=exit_px, t1=t1, reason=reason,
             pnl_pct=round((d * (exit_px / e - 1) - COST - t.get("spread", 0)) * 100, 3),
             mfe_pct=round(best * 100, 3))
  

def _close_epoch(t):
    from datetime import timedelta
    for k in ("exit_time", "closed_at", "close_time", "t1", "exit_ts", "closed_ts", "t0"):
        v = t.get(k)
        if v is None or isinstance(v, bool):
            continue
        if isinstance(v, (int, float)) and v > 1e8:
            return float(v) / 1000.0 if v > 1e11 else float(v)
        if isinstance(v, str) and len(v.strip()) >= 8:
            s = v.strip()
            try:
                num = float(s)
                if num > 1e8:
                    return num / 1000.0 if num > 1e11 else num
            except ValueError:
                pass
            try:
                dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                return dt.timestamp()
            except ValueError:
                pass
    return 0.0


def report(led):
    from datetime import timedelta
    vn_tz = timezone(timedelta(hours=7))
    T = led["trades"]
    B = [t for t in T if t.get("base")]
    T = [t for t in T if not t.get("base")]
    cl = sorted(
        [t for t in T if str(t.get("status", "")).lower() in ("closed", "scored") and t.get("action") != "HOLD"],
        key=_close_epoch,
    )
    op = [t for t in T if str(t.get("status", "")).lower() == "open" and t.get("action") != "HOLD"]
    hd = [t for t in T if t.get("action") == "HOLD" and str(t.get("status", "")).lower() in ("closed", "scored")]
    L = [
        "# Báo cáo paper trading",
        f"Cập nhật: {datetime.now(vn_tz):%Y-%m-%d %H:%M} (Giờ VN)",
        "",
        f"- Lệnh đã chốt: **{len(cl)}** | đang mở: {len(op)} | HOLD đã chấm: {len(hd)}",
        f"- Thiết lập: giữ tối đa {HORIZON_H:g}h, SL {SL*100:g}%, TP {'tắt' if TP <= 0 else f'{TP*100:g}%'} (reversal ưu tiên), "
        f"chi phí khứ hồi {COST*100:.2f}%",
    ]
    if cl:
        p = [float(t.get("pnl_pct", 0.0)) for t in cl]
        w = [x for x in p if x > 0]
        l = [x for x in p if x <= 0]
        eq = peak = dd = 0.0
        for x in p:
            eq += x
            peak = max(peak, eq)
            dd = max(dd, peak - eq)
        pf = f"{sum(w) / abs(sum(l)):.2f}" if l and sum(l) else "n/a"
        bench = sum(t.get("bench_pct", 0) for t in cl)
        L += [
            "",
            "## Kết quả lệnh BUY/SELL",
            f"- Win rate: **{len(w) / len(p) * 100:.1f}%** ({len(w)}/{len(p)})",
            f"- PnL trung bình/lệnh: {sum(p) / len(p):+.3f}%",
            f"- Tổng PnL (cộng dồn): **{sum(p):+.2f}%**",
            f"- Profit factor: {pf}",
            f"- Max drawdown: {dd:.2f}%",
            f"- Benchmark (cùng hướng, cùng kỳ, theo BTC): {bench:+.2f}%  "
            f"-> bot {'THẮNG' if sum(p) > bench else 'THUA'} benchmark",
        ]
        if len(cl) < 20:
            L.append("- ⚠️ Dưới 20 lệnh: chưa đủ ý nghĩa thống kê.")
        L += ["", "## 15 lệnh gần nhất", "| Coin | Hướng | Vào | Ra | Lý do | PnL % |", "|---|---|---|---|---|---|"]
        for t in cl[-10:][::-1]:
            ent = float(t.get("entry") or t.get("entry_price") or 0)
            ext = float(t.get("exit") or t.get("exit_price") or 0)
            rsn = t.get("reason") or t.get("exit_reason") or "-"
            pnl = float(t.get("pnl_pct" or 0.0))
            L.append(f"| {t['symbol']} | {t['action']} | {ent:.6g} | {ext:.6g} | {rsn} | {pnl:+.2f} |")
    mf = [float(t["mfe_pct"]) for t in cl if t.get("mfe_pct") is not None]
    if mf:
        L.append(f"- Lãi tối đa từng đạt (trung bình): {sum(mf) / len(mf):.2f}% ({len(mf)} lệnh)")
    all_hd = sorted(
        [t for t in T if t.get("action") == "HOLD"],
        key=lambda t: float(t.get("t0") or 0.0),
    )
    hd_valid = [h for h in hd if h.get("move_pct") is not None]
    if hd_valid or all_hd:
        from datetime import timedelta
        vn_tz = timezone(timedelta(hours=7))
        L += ["", "## Quyết định HOLD"]
        if hd_valid:
            big = [h for h in hd_valid if abs(h["move_pct"]) >= SL * 100]
            L += [
                f"- Sau {HORIZON_H:g}h, giá biến động ≥ {SL*100:g}% ở {len(big)}/{len(hd_valid)} lần "
                f"(có thể đã bỏ lỡ cơ hội hoặc tránh được lỗ)",
                f"- Biến động tuyệt đối trung bình: {sum(abs(h['move_pct']) for h in hd_valid) / len(hd_valid):.2f}%",
            ]
            up = [h for h in big if h["move_pct"] > 0]
            down = [h for h in big if h["move_pct"] < 0]
            L += [
                f"- Trong số đó: tăng ≥ {SL*100:g}% = {len(up)} lần (HOLD bỏ lỡ BUY), "
                f"giảm ≥ {SL*100:g}% = {len(down)} lần (HOLD tránh được lỗ)",
                f"- Biến động trung bình có dấu: {sum(h['move_pct'] for h in hd_valid) / len(hd_valid):+.2f}%",
            ]
        L += ["", "### 5 lệnh HOLD gần nhất", "| Coin | Giờ xét (VN) | Giá xét | Giá 48h | Biến động | Lý do |", "|---|---|---|---|---|---|"]
        for h in all_hd[-5:][::-1]:
            t0_s = datetime.fromtimestamp(float(h.get("t0") or 0), tz=vn_tz).strftime("%d/%m %H:%M") if h.get("t0") else "-"
            ent = float(h.get("entry") or 0)
            ext = float(h.get("exit") or 0)
            mv_s = f"{float(h['move_pct']):+.2f}%" if h.get("move_pct") is not None else "Đang đo 48h"
            ext_s = f"{ext:.6g}" if ext > 0 else "-"
            rsn = (h.get("scan") or h.get("reason") or h.get("raw") or "-")[:60]
            L.append(f"| {h['symbol']} | {t0_s} | {ent:.6g} | {ext_s} | {mv_s} | {rsn} |")
    text = "\n".join(L) + "\n"
    os.makedirs("paper-ledger", exist_ok=True)
    with open(REPORT, "w") as f:
        f.write(text)
    summ = os.getenv("GITHUB_STEP_SUMMARY")
    if summ:
        with open(summ, "a") as f:
            f.write(text)
    print(text)

def fill_trail(led):
    for t in led["trades"]:
        if t["status"] != "closed" or t["action"] == "HOLD" or t.get("base"):
            continue
        if "trail_pnl_pct" in t:
            continue
        if now() < t["t0"] + HORIZON_H * 3600 or now() - t["t0"] > 6 * 86400:
            continue
        try:
            t["trail_pnl_pct"] = trail_pnl(t)
        except Exception as e:
            print("Lỗi trail", t["id"], e)


def extra(led):
    cl = [t for t in led["trades"] if t["status"] == "closed" and t["action"] != "HOLD" and not t.get("base")]
    L = ["", "## Số đo phụ"]
    sh = [t for t in cl if "rev_pnl_pct" in t]
    if sh:
        L.append(f"- Canh gác (chế độ bóng): {len(sh)} lệnh có tín hiệu đảo chiều. "
                 f"Nếu đóng ngay: {sum(t['rev_pnl_pct'] for t in sh):+.2f}%, "
                 f"thực tế: {sum(t['pnl_pct'] for t in sh):+.2f}%")
    tr = [t for t in cl if "trail_pnl_pct" in t]
    if tr:
        L.append(f"- Trailing stop: {len(tr)} lệnh, tổng {sum(t['trail_pnl_pct'] for t in tr):+.2f}% "
                 f"so với thực tế {sum(t['pnl_pct'] for t in tr):+.2f}%")
    if len(L) == 2:
        L.append("- Chưa có lệnh nào có số đo phụ.")
    text = "\n".join(L) + "\n"
    summ = os.getenv("GITHUB_STEP_SUMMARY")
    if summ:
        with open(summ, "a") as f:
            f.write(text)
    print(text)

def by_cfg(led):
    cl = [t for t in led["trades"] if t["status"] == "closed" and t["action"] != "HOLD" and not t.get("base")]
    groups = {}
    for t in cl:
        groups.setdefault(t.get("cfg", "cũ"), []).append(t["pnl_pct"])
    L = ["", "## Kết quả theo phiên bản cấu hình"]
    for tag, p in groups.items():
        w = [x for x in p if x > 0]
        l = [x for x in p if x <= 0]
        pf = f"{sum(w) / abs(sum(l)):.2f}" if l and sum(l) else "n/a"
        L.append(f"- {tag}: {len(p)} lệnh, thắng {len(w) / len(p) * 100:.0f}%, tổng {sum(p):+.2f}%, profit factor {pf}")
    text = "\n".join(L) + "\n"
    summ = os.getenv("GITHUB_STEP_SUMMARY")
    if summ:
        with open(summ, "a") as f:
            f.write(text)
    print(text)

def overdue_report(led):
    limit = HORIZON_H * 3600
    n = now()
    late = [
        t for t in led["trades"]
        if t.get("status") == "open"
        and t.get("action") in ("BUY", "SELL")
        and n - int(t.get("t0", n)) > limit
    ]
    print(f"OVERDUE OPEN TRADES: {len(late)}")
    for t in late:
        hours = (n - int(t["t0"])) / 3600
        print(f"OVERDUE {t['id']} {t['symbol']} {t['action']} open {hours:.1f}h (quá {HORIZON_H:g}h)")

def score():
    led = load()
    for t in led["trades"]:
        if t["status"] == "open":
            try:
                settle(t)
            except Exception as e:
                print("Lỗi chấm", t["id"], e)
    fill_trail(led)
    overdue_report(led)
    save(led)
    report(led)
    extra(led)
    by_cfg(led)


if __name__ == "__main__":
    {"record": record}.get(sys.argv[1] if len(sys.argv) > 1 else "score", score)()
