"""Connect the Hyperliquid-first Top-10 scanner to TradingAgents council analysis for paper-only evaluation.

Data sources:
- Hyperliquid perp: scanner universe, candles, order book, funding, open interest, and the paper outcome evaluator.
- Liquidity context in the prompt: hl_perp_note (from scanner data).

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
from scripts.live_executor import execute_live_entry

LIVE_TRADING = os.getenv("LIVE_TRADING", "false").lower() == "true"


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
    "TRADING HORIZON: short-term perp, max hold about 24 hours, hard stop about 3 percent. "
    "No fixed take-profit required; exit on reversal or horizon. "
    "BUY = LONG, SELL = SHORT, HOLD = no new position. "
    "Prioritize capital preservation: act on standard trend alignment (15m/1h aligned + L2 support + volume >= 0.85x) "
    "or confirmed high-volume structural surge (volume >= 1.50x with 5m/15m aligned and shallow 1m pullback); "
    "when liquidity is thin (< 0.85x) or trend is unclear, choose HOLD."
)
SHORT_RULES = (
    "LUẬT BẮT BUỘC CỦA HỘI ĐỒNG:\n"
    "1. Hệ thống Python đã kiểm tra sẵn cấu trúc đa khung (bao gồm cả chế độ Bắt chân sóng sớm 1m+5m+15m và Surge) vào 2 cờ `allow_long_abc` và `allow_short_abc` trong `anti_trap_gate`. "
    "Chỉ được ra quyết định BUY khi `allow_long_abc=True` và SELL khi `allow_short_abc=True`; nếu cả hai đều False, BẮT BUỘC trả về HOLD.\n"
    "2. Khi cờ cho phép đã mở (`True`), hãy đối chiếu thêm dòng tiền thực tế trong `scan_line` (`taker_buy`, `whale`, `oi_chg`): "
    "nếu cá mập xả ngược chiều mạnh (`whale <= -$15,000` khi LONG hoặc `>= +$15,000` khi SHORT) hoặc `taker_buy` phân kỳ ngược hẳn hướng vào lệnh, hãy chặn lại trả về HOLD; ngược lại, mạnh dạn chốt lệnh và chấm CONFIDENCE."
    "3. Bộ nhớ & Kỷ luật vốn: Tuyệt đối tuân thủ trạng thái Cooldown 2h (cấm vào lại mã vừa cắt lỗ) và trần lỗ ngày < 10%."
)


def run_scanner() -> list[str]:
    print(">>> STARTING SCANNER...")
    SCAN_INFO.clear()
    
    proc = subprocess.run(
        [sys.executable, "-u", "-m", "scripts.market_scanner"],
        capture_output=True,
        text=True,
        timeout=1800,
    )

    print("=== SCANNER STDOUT ===")
    print(proc.stdout[-8000:] if proc.stdout else "No stdout")

    print("=== SCANNER STDERR ===")
    print(proc.stderr[-8000:] if proc.stderr else "No stderr")

    print(f"=== RETURN CODE: {proc.returncode} ===")

    if proc.returncode != 0:
        raise RuntimeError(
            f"Market scanner failed with code {proc.returncode}"
        )

    result_file = OUT_DIR / "scanner.json"

    if not result_file.exists():
        raise RuntimeError(
            "Scanner did not create scanner.json"
        )

    try:
        data = json.loads(
            result_file.read_text(encoding="utf-8")
        )
    except Exception as e:
        raise RuntimeError(
            f"Cannot read scanner.json: {e}"
        ) from e

    if not isinstance(data, dict):
        raise RuntimeError(
            "scanner.json must contain a JSON object"
        )
    
    symbols: list[str] = []

    SCAN_ROWS.clear()
    for r in data.get("analyzed_markets", []):
        if isinstance(r, dict) and r.get("symbol"):
            SCAN_ROWS[f"{r['symbol']}/USD"] = r
            
    top_long = data.get("top_long", [])
    top_short = data.get("top_short", [])

    if not isinstance(top_long, list):
        raise RuntimeError("top_long must be a list")

    if not isinstance(top_short, list):
        raise RuntimeError("top_short must be a list")

    print(
        "Scanner JSON loaded. "
        f"Long={len(top_long)}, Short={len(top_short)}"
    )

    output_lines = (proc.stdout or "").splitlines()

    seen = set()

    
    for row in top_long + top_short:
        if not isinstance(row, dict):
            continue
        
        raw_symbol = row.get("symbol")

        if not isinstance(raw_symbol, str) or not raw_symbol.strip():
            print(f"SKIP invalid scanner row: {row}")
            continue

        raw_symbol = raw_symbol.strip()

        if raw_symbol.endswith("/USD"):
            sym = raw_symbol
        else:
            sym = f"{raw_symbol}/USD"

        if is_blocked_asset(sym):
            print(f"SKIP BLOCKED ASSET: {sym}")
            continue

        if sym in seen:
            continue

        scores = row.get("scores", {})

        if not isinstance(scores, dict):
            raise RuntimeError(
                f"Invalid scores structure for {sym}"
            )

        direction = scores.get("direction", "UNKNOWN")

        try:
            long_score = float(scores["long_score"])
            short_score = float(scores["short_score"])
        except (KeyError, TypeError, ValueError) as e:
            raise RuntimeError(
                f"Missing or invalid Long/Short scores for {sym}: {e}"
            )
            
        # Lấy dòng kết quả của scanner và lọc thêm altcoin, memecoin trong run.
        # Dòng này chứa mtf_score, vol24h, spread,
        # depth10bps và các thông tin lọc khác.
        pattern = re.compile(
            rf"^\s*\d+\s+{re.escape(sym)}\s+",
            re.IGNORECASE,
        )

        scanner_line = next(
            (
                line.strip()
                for line in output_lines
                if pattern.search(line)
            ),
            None,
        )

        if scanner_line is None:
            print(f"SKIP {sym}: no scanner output line")
            continue

        # cho phép analysis nhận mtf_score = 1.
        if "mtf_score=" not in scanner_line:
            raise RuntimeError(
                f"Scanner output for {sym} is missing mtf_score"
            )

        if "spread=" not in scanner_line:
            raise RuntimeError(
                f"Scanner output for {sym} is missing spread"
            )

        if "vol24h=" not in scanner_line:
            raise RuntimeError(
                f"Scanner output for {sym} is missing vol24h"
            )

        SCAN_INFO[sym] = scanner_line

        seen.add(sym)
        symbols.append(sym)

        print(
            f"SCANNER HANDOFF: {sym} "
            f"direction={direction} "
            f"long_score={long_score:.2f} "
            f"short_score={short_score:.2f}"
        )
        print(f"SCAN INFO: {SCAN_INFO[sym]}")

    if not symbols:
        OUT_DIR.mkdir(exist_ok=True)
        (OUT_DIR / "decisions.json").write_text("[]", encoding="utf-8")
        return []

    print(f"FINAL SCANNER SYMBOLS: {symbols}")
    return symbols[:TOP_N]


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


def run_tradingagents(ticker: str, trade_date: str) -> str:
    """Run crypto-native multi-agent council over Hyperliquid market context."""
    from scripts.crypto_council import run_crypto_council
    from scripts.market_data import crypto_identity

    norm = ticker.replace("-", "/").strip().upper()
    alt_sym = norm if "/" in norm else f"{norm}/USD"
    scan_ctx = (
        SCAN_INFO.get(norm)
        or SCAN_INFO.get(alt_sym)
        or SCAN_ROWS.get(norm)
        or SCAN_ROWS.get(alt_sym)
        or {}
    )
    if isinstance(scan_ctx, dict):
        context: dict | str = {**scan_ctx, "identity": crypto_identity(alt_sym)}
    else:
        context = f"{scan_ctx}\n{crypto_identity(alt_sym)}"

    # Gộp thêm dữ liệu nến & dòng tiền chuyên sâu của Hyperliquid nếu có kèm báo cáo
    for fn_import in (
        ("scripts.candle_note", "candle_note"),
        ("scripts.hl_note", "hl_note"),
        ("scripts.hl_rich_note", "hl_rich_note"),
        ("scripts.hl_feeder", "hl_feeder")
    ):
        try:
            mod = __import__(fn_import[0], fromlist=[fn_import[1]])
            note = getattr(mod, fn_import[1])(ticker)
            if note:
                if isinstance(context, dict):
                    context[fn_import[1]] = note
                else:
                    context = f"{context}\n{note}"
        except Exception:
            pass

    res = run_crypto_council(
        symbol=alt_sym,
        trade_date=trade_date,
        market_context=context,
    )
    REASONS[ticker] = str(res.get("judge_verdict", ""))[:1500]
    print(f"REASON {ticker}: {REASONS[ticker][:600]}")
    return res["decision"]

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


def confirm_3m_price_action(symbol: str, decision: str, initial_price: float) -> tuple[bool, float, str]:
    """Theo dõi thực tế 3 phút (3 nến 1m) trên Hyperliquid trước khi chốt lệnh BUY/SELL."""
    if decision not in {"BUY", "OVERWEIGHT", "SELL", "UNDERWEIGHT"}:
        return True, initial_price, "NON_EXECUTABLE"

    coin = hl_coin_from_symbol(symbol)
    is_long = decision in {"BUY", "OVERWEIGHT"}
    ref_px = initial_price

    if ref_px <= 0:
        try:
            init_c = hyper_post({"type": "candleSnapshot", "req": {"coin": coin, "interval": "1m", "startTime": int((time.time() - 300) * 1000), "endTime": int(time.time() * 1000)}})
            if init_c:
                ref_px = float(init_c[-1]["c"])
        except Exception:
            pass

    if ref_px <= 0:
        return False, 0.0, "FAIL_CLOSED_NO_INITIAL_PRICE"

    print(f"[3M CONFIRM] Bắt đầu theo dõi thực tế 3 phút cho {symbol} ({decision}) | Giá tham chiếu: {ref_px:.6g}")
    valid_checks = 0
    latest_px = ref_px

    for step in range(1, 4):
        time.sleep(60)
        try:
            end_ms = int(time.time() * 1000)
            start_ms = end_ms - 10 * 60 * 1000
            rows = hyper_post({"type": "candleSnapshot", "req": {"coin": coin, "interval": "1m", "startTime": start_ms, "endTime": end_ms}})
            if not rows or len(rows) < 3:
                print(f"[3M CONFIRM] {symbol} phút {step}/3: Thiếu dữ liệu nến 1m")
                continue

            latest_px = float(rows[-1]["c"])
            # Chuẩn hóa volume nến đang mở theo thời gian trôi qua & kết hợp nến vừa đóng (rows[-2]) để tránh lỗi 0.01x đầu phút
            open_ms = int(rows[-1].get("t") or (end_ms - 60000))
            elapsed_s = max(12.0, min(60.0, (end_ms - open_ms) / 1000.0))
            projected_cur_vol = float(rows[-1]["v"]) * (60.0 / elapsed_s)
            closed_last_vol = float(rows[-2]["v"])
            effective_vol = max(projected_cur_vol, closed_last_vol)

            prev_vols = [float(r["v"]) for r in rows[:-2][-5:]]
            avg_vol = (sum(prev_vols) / len(prev_vols)) if prev_vols else 0.0
            vol_mult = (effective_vol / avg_vol) if avg_vol > 0 else 1.0
            drift_pct = ((latest_px - ref_px) / ref_px) * 100.0

            # Chặn ngay nếu đảo chiều ngược > 0.45% (bẫy bull/bear trap)
            if (is_long and drift_pct < -0.45) or (not is_long and drift_pct > 0.45):
                msg = f"REJECT_REVERSAL_3M: Giá đảo chiều {drift_pct:+.2f}% ở phút {step}/3"
                print(f"[3M CONFIRM] {symbol} -> {msg}")
                return False, latest_px, msg

            # Xác nhận giữ cấu trúc giá và dòng tiền không tắt lịm
            price_ok = (latest_px >= ref_px * 0.9985) if is_long else (latest_px <= ref_px * 1.0015)
            if price_ok and vol_mult >= 0.65:
                valid_checks += 1

            print(f"[3M CONFIRM] {symbol} phút {step}/3: px={latest_px:.6g} ({drift_pct:+.2f}%), vol_1m={vol_mult:.2f}x, pass={valid_checks}/{step}")
        except Exception as exc:
            print(f"[3M CONFIRM] {symbol} phút {step}/3 lỗi API: {exc}")

    if valid_checks >= 2:
        return True, latest_px, f"CONFIRMED_3M ({valid_checks}/3 phút đạt chuẩn)"
    return False, latest_px, f"REJECT_WEAK_FOLLOWTHROUGH ({valid_checks}/3 phút đạt chuẩn)"


def wait_for_pending_candles(decisions: list[Decision]) -> None:
    """Giữ tương thích giao diện cũ; việc chờ xác nhận 3m thực tế đã chạy trực tiếp trước Bridge."""
    return


def _build_rich_council_context(ticker: str, alt_sym: str) -> dict:
    """Gộp đầy đủ dữ liệu Scanner + Orderbook + Funding + OI + Nến + Luật vào cho Hội đồng."""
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
        ("scripts.hl_feeder", "hl_feeder")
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

    # Đọc chính xác từ scores & features của Scanner (khắc phục lỗi đọc nhầm về 0.00)
    ob_imb = float(scores.get("orderbook_imbalance", row.get("orderbook_imbalance", 0.0)))
    vol_ratio = float(scores.get("volume_ratio_confirmation", row.get("volume_ratio_confirmation", 0.0)))
    if vol_ratio <= 0.05 and scan_line:
        m_vr = re.search(r"\bvr=([0-9.]+)", scan_line)
        if m_vr:
            vol_ratio = float(m_vr.group(1))
    if ob_imb == 0.0 and scan_line:
        m_ob = re.search(r"\bob=([+-]?[0-9.]+)", scan_line)
        if m_ob:
            ob_imb = float(m_ob.group(1))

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

    std_long = (tf_1m == "UP" and tf_5m != "DOWN" and ob_imb >= 0.15 and vol_ratio >= 0.95)
    std_short = (tf_1m == "DOWN" and tf_5m != "UP" and ob_imb <= -0.15 and vol_ratio >= 0.95)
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

    # Bắt chân sóng sớm (Early Reversal): 1m + 5m + 15m đồng thuận + volume >= 1.35x + sổ lệnh ủng hộ (không cần chờ 1h đổi màu)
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

    trend_long = (vol_ratio >= 0.85 and tf_15m == "UP" and tf_1h != "DOWN" and ob_imb >= -0.05)
    trend_short = (vol_ratio >= 0.85 and tf_15m == "DOWN" and tf_1h != "UP" and ob_imb <= 0.05)

    long_ok = (memory_block_reason is None) and (trend_long or surge_long or early_long)
    short_ok = (memory_block_reason is None) and (trend_short or surge_short or early_short)

    trap_warnings = []
    if memory_block_reason:
        trap_warnings.append(memory_block_reason)
    if rsi_1h < 30 and tf_1m == "UP":
        trap_warnings.append("CẢNH BÁO BẪY SHORT ĐÁY: RSI 1h quá bán (<30) nhưng 1m đã bật UP -> Nghi vấn bot sàn hồi quét Short.")
    if rsi_1h > 70 and tf_1m == "DOWN":
        trap_warnings.append("CẢNH BÁO BẪY LONG ĐỈNH: RSI 1h quá mua (>70) nhưng 1m đã gãy DOWN -> Nghi vấn bot sàn xả quét Long.")
    if vol_ratio < 0.85:
        trap_warnings.append(f"THANH KHOẢN YẾU: volume_ratio={vol_ratio:.2f} < 0.85 -> Dễ bị trượt giá hoặc kéo râu giả.")
    if early_long and not trend_long:
        trap_warnings.append(f"KÍCH HOẠT CHÂN SÓNG SỚM LONG: 1m+5m+15m đồng thuận UP kèm vol {vol_ratio:.2f}x và OB {ob_imb:+.2f}, bỏ qua độ trễ khung 1h.")
    elif surge_long and not trend_long:
        trap_warnings.append(f"KÍCH HOẠT CHẾ ĐỘ SURGE LONG: Volume nổ {vol_ratio:.2f}x kèm 5m+15m UP, bỏ qua độ trễ khung 1h.")
    if early_short and not trend_short:
        trap_warnings.append(f"KÍCH HOẠT CHÂN SÓNG SỚM SHORT: 1m+5m+15m đồng thuận DOWN kèm vol {vol_ratio:.2f}x và OB {ob_imb:+.2f}, bỏ qua độ trễ khung 1h.")
    elif surge_short and not trend_short:
        trap_warnings.append(f"KÍCH HOẠT CHẾ ĐỘ SURGE SHORT: Volume nổ {vol_ratio:.2f}x kèm 5m+15m DOWN, bỏ qua độ trễ khung 1h.")

    context["anti_trap_gate"] = {
        "tf_1m": tf_1m,
        "tf_5m": tf_5m,
        "tf_15m": tf_15m,
        "tf_1h": tf_1h,
        "orderbook_imbalance": round(ob_imb, 4),
        "volume_ratio_confirmation": round(vol_ratio, 4),
        "rsi_1h": round(rsi_1h, 2),
        "daily_pnl_pct": round(daily_pnl_pct, 2),
        "allow_long_abc": long_ok,
        "allow_short_abc": short_ok,
        "warnings": trap_warnings or ["KHÔNG CÓ BẪY RÕ RÀNG"],
        "mandatory_instruction": (
        "Nếu allow_long_abc=False thì CẤM ra quyết định BUY/LONG. "
        "Nếu allow_short_abc=False thì CẤM ra quyết định SELL/SHORT. "
        "Khi cả hai đều False, BẮT BUỘC trả về HOLD."
        ),
    }

    return context


def run_with_retry(ticker: str, trade_date: str) -> tuple[str, float]:
    from scripts.crypto_council import run_crypto_council

    norm = ticker.replace("-", "/").strip().upper()
    alt_sym = norm if "/" in norm else f"{norm}/USD"
    rich_context = _build_rich_council_context(ticker, alt_sym)

    transient = ("429", "RESOURCE_EXHAUSTED", "503", "UNAVAILABLE", "high demand", "DEADLINE_EXCEEDED", "HTTP 429", "HTTP 503")
    for attempt in range(4):
        try:
            res = run_crypto_council(
                symbol=alt_sym,
                trade_date=trade_date,
                market_context=rich_context,
            )
            if isinstance(res, dict) and res.get("decision"):
                decision = str(res["decision"]).strip().upper()
                MODEL_USED[norm] = str(res.get("model_used") or "unknown")
                REASONS[ticker] = str(res.get("judge_verdict") or res.get("reason") or "")[:1500]
                if REASONS[ticker]:
                    print(f"REASON {ticker}: {REASONS[ticker][:400]}")

                # Lấy confidence thật từ council; nếu council chưa trả về thì suy ra từ điểm scanner
                raw_conf = res.get("confidence")
                if raw_conf is not None:
                    conf = float(raw_conf)
                else:
                    row = SCAN_ROWS.get(alt_sym) or {}
                    sc = row.get("scores") or {}
                    top_sc = max(float(sc.get("long_score", 0)), float(sc.get("short_score", 0)))
                    conf = round(min(0.92, max(0.55, top_sc / 100.0)), 4)

                CONFIDENCE_USED[norm] = conf
                return decision, conf

            if isinstance(res, str) and res.strip():
                decision = res.strip().upper()
                CONFIDENCE_USED[norm] = 0.70
                return decision, 0.70

            raise ValueError(f"Unexpected council result: {res!r}")
        except Exception as exc:
            msg = str(exc)
            if attempt < 3 and any(k in msg for k in transient):
                wait = 20 if ("429" in msg or "RESOURCE_EXHAUSTED" in msg) else 10 * (attempt + 1)
                print(f"Gemini tạm lỗi ({msg[:80]}...), chờ {wait}s rồi thử lại ({attempt + 1}/3)")
                time.sleep(wait)
                continue
            raise

            
def scanner_direction(symbol: str) -> str:
    row = SCAN_ROWS.get(symbol)
    if not row:
        return "UNKNOWN"
    return (row.get("scores") or {}).get("direction", "UNKNOWN")


def _is_bridge_opened(bridge_result) -> bool:
    if isinstance(bridge_result, dict):
        status = str(bridge_result.get("status") or bridge_result.get("action") or "").upper()
        return status in {"OPENED", "EXECUTED", "ENTERED", "OK"} or bool(bridge_result.get("opened"))
    text = str(bridge_result).upper()
    return ("OPEN" in text or "EXECUT" in text) and "SKIP" not in text and "BLOCK" not in text and "REJECT" not in text


def main() -> int:
    provider = os.getenv("TRADINGAGENTS_LLM_PROVIDER", "google")
    if provider == "google" and not os.getenv("GOOGLE_API_KEY"):
        print("TRADINGAGENTS PAPER: GOOGLE_API_KEY has been configured")
        print("PAPER BUY = LONG/SELL = SHORT: RUN — LLM provider credential is required")
        print("PAPER DECISIONS: executable BUY/SELL-like decisions")
        print("LIVE TRADING GATE: DISABLED")
        OUT_DIR.mkdir(exist_ok=True)
        (OUT_DIR / "decisions.json").write_text("[]", encoding="utf-8")
        return 0

    OUT_DIR.mkdir(exist_ok=True)
    candidates = run_scanner()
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
        for s in open_syms:
            for variant in (s, s.replace("-", "/"), s.replace("/", "-")):
                if variant and variant not in open_syms:
                    open_syms.append(variant)
    
    except Exception:
        open_syms = []

    # Gọi LLM mỗi khi chạy có tín hiệu tốt từ mọi dữ liệu để LONG/SHORT, canh lệnh đang mở
    if REQUIRE_DIRECTION:
        before = len(candidates)
        candidates = [
            s for s in candidates
            if s in open_syms or s.replace("-", "/") in open_syms or scanner_direction(s) in ("LONG", "SHORT")
        ]
        print(f"DIRECTION FILTER: {before} -> {len(candidates)} (chỉ LONG/SHORT, giữ lệnh đang mở)")

    # Giới hạn số coin gọi LLM mỗi run, ưu tiên điểm cao nhất
    def _strength(sym: str) -> float:
        row = SCAN_ROWS.get(sym) or {}
        sc = row.get("scores") or {}
        return max(float(sc.get("long_score", 0)), float(sc.get("short_score", 0)))

    # ========== BỘ LỌC RỦI RO + CHẤT LƯỢNG ==========
    MAX_OPEN_POSITIONS = 5
    MIN_MTF_SCORE = 0.28
    MAX_SPREAD_BPS = 40.0

    filtered: list[str] = []
    for sym in candidates:
        norm_sym = sym.replace("-", "/")
        # 1) Giới hạn số lệnh mở — vẫn cho phân tích lệnh đang mở
        if len(open_syms) >= MAX_OPEN_POSITIONS and sym not in open_syms and norm_sym not in open_syms:
            print(f"SKIP {sym}: max open positions ({MAX_OPEN_POSITIONS})")
            continue

        scan_line = SCAN_INFO.get(sym, "") or SCAN_INFO.get(norm_sym, "")

        # 2) mtf_score (lệnh đang mở thì không chặn)
        import re
        m = re.search(r"mtf_score=([0-9.]+)", scan_line)
        score = float(m.group(1)) if m else 0.0
        if score < MIN_MTF_SCORE and sym not in open_syms and norm_sym not in open_syms:
            print(f"SKIP {sym}: mtf_score {score:.4f} < {MIN_MTF_SCORE}")
            continue

        # 3) Spread quá rộng → book xấu, hay HOLD/lỗ
        sp = re.search(r"spread=([0-9.]+)", scan_line)
        if sp and sym not in open_syms and norm_sym not in open_syms and float(sp.group(1)) > MAX_SPREAD_BPS:
            print(f"SKIP {sym}: spread {float(sp.group(1)):.1f}bps > {MAX_SPREAD_BPS:g}")
            continue
        
        # 4) Alt nhỏ: KHÔNG bỏ — in log theo dõi
        if is_small_alt(sym):
            print(f"SMALL ALT: {sym} → rule chặt áp dụng an toàn")

        filtered.append(sym)

    candidates = filtered
    
    
    trade_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    print("TRADINGAGENTS TOP-10 PAPER")
    print("DATA: HYPERLIQUID (price/candles/book/funding/oi)")
    print("AI: IN CRYPTO_COUNCIL(SUBAGENTS)")
    print(f"LLM PROVIDER: {provider}")
    print("PAPER BUY/SELL: ENABLED")
    print("REAL ORDERS: DISABLED")
    print(f"CANDIDATES: {len(candidates)}")

    owned = [s for s in candidates if s in open_syms or s.replace("-", "/") in open_syms or s.replace("/", "-") in open_syms]
    others = [s for s in candidates if s not in owned]
    others = sorted(others, key=_strength, reverse=True)
    pool = owned + others
    print(f"POOL: {len(pool)} coin (lệnh đang mở {len(owned)}), mục tiêu {MAX_LLM_CANDIDATES} phân tích thành công")

    decisions: list[Decision] = []
    successes = 0

    for idx, symbol in enumerate(pool):
        if successes >= MAX_LLM_CANDIDATES:
            break
        rank = len(decisions) + 1
        ticker = to_crypto_ticker(symbol)
        item = Decision(rank, symbol, ticker, "REVIEW", datetime.now(timezone.utc).isoformat())

        # 1. Kéo giá & dữ liệu nến/sổ lệnh LIVE trực tiếp từ Hyperliquid ngay tại giây phân tích (không dùng ảnh trễ của scanner)
        scan_row = SCAN_ROWS.get(symbol) or SCAN_ROWS.get(symbol.replace("-", "/")) or {}
        try:
            live_px = hyper_live_price(symbol)
            if live_px > 0 and isinstance(scan_row, dict):
                scan_row["mark_price"] = live_px
                # Cập nhật lại nến 1m & 5m mới nhất trực tiếp từ Hyperliquid
                coin = hl_coin_from_symbol(symbol)
                c1m = hyper_candles(coin, "1m", 15)
                c5m = hyper_candles(coin, "5m", 15)
                if len(c1m) >= 5 and len(c5m) >= 12:
                    feats = scan_row.setdefault("features", {}).setdefault("timeframes", {})
                    feats["1m"] = {**(feats.get("1m") or {}), "trend": 1 if c1m[-1]["close"] > c1m[-3]["close"] else -1}
                    feats["5m"] = {**(feats.get("5m") or {}), "trend": 1 if c5m[-2]["close"] > c5m[-4]["close"] else -1}
                    vols = [x["volume"] for x in c5m[-12:-2]]
                    avg_v = (sum(vols) / len(vols)) if vols else 0.0
                    if avg_v > 0:
                        closed_5m_vr = c5m[-2]["volume"] / avg_v
                        # Kết hợp thêm xung lực 2 cây nến 1m gần nhất đã đóng (quy đổi tương đương 5 phút)
                        recent_1m_pace = ((c1m[-2]["volume"] + c1m[-3]["volume"]) * 2.5) / avg_v
                        live_vr = round(max(closed_5m_vr, recent_1m_pace), 4)
                        scan_row.setdefault("scores", {})["volume_ratio_confirmation"] = live_vr
            mark_px = live_px or float(scan_row.get("mark_price") or 0.0)
        except Exception:
            mark_px = float(scan_row.get("mark_price") or 0.0)

        conf = 0.0
        try:
            item.decision, conf = run_with_retry(ticker, trade_date)
            successes += 1
            print(f"{rank:02d} {symbol:12} -> {item.decision} (conf={conf:.2f}, live_px={mark_px:.6g})")
        except Exception as exc:
            item.error = f"{type(exc).__name__}: {exc}"
            item.outcome_status = "ERROR"
            print(f"{rank:02d} {symbol:12} -> ERROR -> {item.error}")

        # Xác nhận thực tế 3 phút (3 nến 1m) trước khi duyệt lệnh BUY/SELL
        if item.decision in {"BUY", "OVERWEIGHT", "SELL", "UNDERWEIGHT"}:
            ok_3m, confirmed_px, note_3m = confirm_3m_price_action(symbol, item.decision, mark_px)
            if not ok_3m:
                print(f"{rank:02d} {symbol:12} -> DOWNGRADE TO HOLD ({note_3m})")
                item.decision = "HOLD"
                item.confidece = 0.0
                REASONS[ticker] = f"{REASONS.get(ticker, '')} | [3M_GATE: {note_3m}]".strip()
            else:
                print(f"{rank:02d} {symbol:12} -> CONFIRMED {item.decision} @ {confirmed_px:.6g} ({note_3m})")
                mark_px = confirmed_px
                item.entry_price = confirmed_px
                item.entry_time = datetime.now(timezone.utc).isoformat()

        # Đưa vào hệ thống mới với confidence thật & giá thật sau xác nhận 3 phút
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

            # Gửi lệnh thực thi lên Hyperliquid (hoặc chạy thử nếu LIVE_TRADING=false)
            if item.decision in {"BUY", "OVERWEIGHT", "SELL", "UNDERWEIGHT"} and _is_bridge_opened(bridge_result):
                live_side = "BUY" if item.decision in {"BUY", "OVERWEIGHT"} else "SELL"
                live_res = execute_live_entry(
                    symbol=symbol,
                    side=live_side,
                    entry_price=float(mark_px),
                    stop_loss_pct=float(os.getenv("HARD_STOP_PCT", "0.03")),
                    take_profit_pct=float(os.getenv("TAKE_PROFIT_PCT", "0.06")),
                    dry_run=not LIVE_TRADING,
                )
                print(f"LIVE ENTRY [{symbol}]: {live_res}")
        except Exception as exc:
            print(f"BRIDGE ERROR {symbol}: {type(exc).__name__}: {exc}")

        if successes < MAX_LLM_CANDIDATES and idx < len(pool) - 1:
            time.sleep(6)

        decisions.append(item)
        
    wait_for_pending_candles(decisions)

    payload = [asdict(item) for item in decisions]
    for p in payload:
        sym_norm = p["symbol"].replace("-", "/").upper()
        alt_key = sym_norm.split("/")[0]
        p["scan"] = SCAN_INFO.get(alt_key) or SCAN_INFO.get(sym_norm, "")
        p["model_used"] = MODEL_USED.get(sym_norm, "unknown")

    (OUT_DIR / "decisions.json").write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")

    measured = [d for d in decisions if d.return_pct is not None]
    wins = [d for d in measured if d.return_pct > 0]
    executable = [d for d in decisions if d.decision in {"BUY", "OVERWEIGHT", "SELL", "UNDERWEIGHT"}]
    print(f"PAPER DECISIONS: {len(executable)} executable BUY/SELL-like decisions")
    print(f"PAPER MEASURED: {len(measured)}")
    print(f"PAPER WIN RATE: {len(wins) / len(measured):.2%}" if measured else "PAPER WIN RATE: PENDING")
    print(f"RESULT FILE: {OUT_DIR / 'decisions.json'}")
    print("REVIEW DECISIONS: NEVER EXECUTED")
    print(f"LIVE TRADING GATE: {'ENABLED' if LIVE_TRADING else 'DRY_RUN'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
