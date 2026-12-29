from datetime import datetime, timezone, timedelta
import html, json, os, re, socketserver, subprocess, time
from http.server import SimpleHTTPRequestHandler
from pathlib import Path
from urllib.parse import parse_qs, urlparse

os.chdir("/root/bot")
ALLOWED = {"/", "/paper-ledger-hl/ledger.json", "/tradingagents-council-paper-results/decisions.json"}
VN_TZ = timezone(timedelta(hours=7))
VPS_START_TS = datetime(2026, 12, 22, 0, 0, tzinfo=VN_TZ).timestamp()

NAV = (
    "<div style='background:#161b22;padding:10px;text-align:center;position:sticky;top:0;z-index:99;"
    "border-bottom:1px solid #30363d;font-family:sans-serif'>"
    "<a href='/' style='color:#58a6ff;margin:0 10px;font-weight:bold;text-decoration:none'>[1] Thong Ke</a>"
    "<a href='/logs' style='color:#3fb950;margin:0 10px;font-weight:bold;text-decoration:none'>[2] Chi Tiet Run</a>"
    "<a href='/logs?m=dec' style='color:#d2a8ff;margin:0 10px;font-weight:bold;text-decoration:none'>[3] Ly Do Lenh</a>"
    "<button id='ar-btn' onclick='toggleAR()' style='margin-left:8px;background:#132e21;color:#3fb950;border:1px solid #3fb950;border-radius:6px;padding:2px 7px;font-size:11px;font-weight:bold'>Auto: 2s</button>"
    "</div>"
)


def load_json(p):
    if not os.path.exists(p):
        return None
    try:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def is_alive(pat):
    try:
        return subprocess.run(["pgrep", "-f", pat], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0
    except Exception:
        return False


def _parse_ts_val(v):
    if v is None or isinstance(v, bool):
        return None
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
        for fmt in ("%Y-%m-%d %H:%M:%S", "%d/%m/%Y %H:%M:%S", "%Y/%m/%d %H:%M:%S"):
            try:
                return datetime.strptime(s[:19], fmt).replace(tzinfo=timezone.utc).timestamp()
            except ValueError:
                pass
    return None


def get_ts(d, prefer_close=True):
    if not isinstance(d, dict):
        return None
    close_keys = ("t1", "exit_time", "closed_at", "close_time", "closed_ts", "close_ts", "exit_ts", "closed_at_iso", "exit_at", "scored_at", "updated_at")
    open_keys = ("t0", "entry_time", "opened_at", "open_time", "opened_ts", "open_ts", "entry_ts", "opened_at_iso", "created_at", "timestamp", "time", "ts")
    keys = (close_keys + open_keys) if prefer_close else (open_keys + close_keys)
    for k in keys:
        ts = _parse_ts_val(d.get(k))
        if ts is not None:
            return ts
    skip_words = ("hold", "duration", "age", "minute", "sec", "timeout", "interval")
    for k, v in d.items():
        kl = str(k).lower()
        if any(sw in kl for sw in skip_words):
            continue
        if any(w in kl for w in ("close", "exit", "time", "ts", "_at", "date")):
            ts = _parse_ts_val(v)
            if ts is not None:
                return ts
    return None


def fmt_vn_ts(d, prefer_close=True):
    ts = get_ts(d, prefer_close=prefer_close)
    if ts and ts > 0:
        return datetime.fromtimestamp(ts, tz=VN_TZ).strftime("%d/%m %H:%M")
    return ""


def is_vps(d):
    ts = get_ts(d, prefer_close=True)
    return True if ts is None else (ts >= VPS_START_TS)


def get_reason(d):
    if not isinstance(d, dict):
        return ""
    for k in ("reason", "rationale", "reasoning", "summary", "scan", "note", "why", "detail", "details", "message", "gate_reason"):
        v = d.get(k)
        if isinstance(v, str) and v.strip():
            return v.strip()
    skip = {"id", "symbol", "pair", "action", "decision", "raw", "cfg", "src", "status", "side", "direction", "exit_reason", "close_reason"}
    for k, v in d.items():
        if k not in skip and isinstance(v, str) and len(v.strip()) > 12:
            return v.strip()
    return ""


def all_ledger_items(raw):
    items = []
    if isinstance(raw, list):
        items.extend([x for x in raw if isinstance(x, dict)])
    elif isinstance(raw, dict):
        for k in ("closed_trades", "history", "closed", "open_positions", "positions", "open", "active_positions", "trades", "records", "entries"):
            v = raw.get(k)
            if isinstance(v, list):
                items.extend([x for x in v if isinstance(x, dict)])
            elif isinstance(v, dict):
                for sym, val in v.items():
                    if isinstance(val, dict):
                        items.append(dict(val, symbol=val.get("symbol", sym)))
    return items


def parse_ledger():
    raw = load_json("paper-ledger-hl/ledger.json")
    all_closed, opened, holds = [], [], []
    seen_open, seen_closed, seen_hold = set(), set(), set()
    valid = {"B", "A", "S", "BUY", "SELL", "LONG", "SHORT", "OVERWEIGHT", "UNDERWEIGHT"}
    for x in all_ledger_items(raw):
        if x.get("base"):
            continue
        act = str(x.get("action") or x.get("decision") or x.get("side") or "").upper()
        if act == "HOLD":
            if is_vps(x):
                hkey = (str(x.get("id") or ""), str(x.get("symbol") or ""), str(x.get("t0") or ""))
                if hkey not in seen_hold:
                    seen_hold.add(hkey)
                    holds.append(x)
            continue
        if act not in valid:
            continue
        st = str(x.get("status", "")).upper()
        is_c = bool(x.get("t1") or x.get("exit_time") or x.get("closed_at") or x.get("exit_price") or x.get("outcome_price") or st in ("CLOSED", "SCORED", "MEASURED", "DONE"))
        if is_c:
            ckey = (str(x.get("id") or ""), str(x.get("symbol") or ""), str(x.get("t0") or ""), str(x.get("t1") or x.get("exit_time") or ""))
            if ckey not in seen_closed:
                seen_closed.add(ckey)
                all_closed.append(x)
        elif is_vps(x):
            okey = (str(x.get("symbol") or x.get("pair") or ""), act, str(x.get("entry_price") or x.get("entry") or ""))
            if okey not in seen_open:
                seen_open.add(okey)
                opened.append(x)
    vps_closed = [x for x in all_closed if is_vps(x)]
    return all_closed, vps_closed, opened, holds


_DEC_CACHE = {"ts": 0.0, "data": []}

def parse_decisions():
    if time.time() - _DEC_CACHE["ts"] < 2.0 and _DEC_CACHE["data"]:
        return _DEC_CACHE["data"]

    def _log_ts(ts_str):
        if not ts_str:
            return 0.0
        try:
            now_dt = datetime.now()
            dt = datetime.strptime(f"{now_dt.year} {ts_str}", "%Y %b %d %H:%M:%S")
            if dt.timestamp() > now_dt.timestamp() + 86400:
                dt = dt.replace(year=now_dt.year - 1)
            return dt.timestamp()
        except Exception:
            return 0.0

    out = []
    reasons_by_sym, side_rsn, prev_rsn = {}, {}, {}
    last_idx_by_key = {}
    last_idx_by_sym = {}
    pending_sym = None
    pending_num = None
    pending_ts = ""
    gap = 0

    try:
        raw = subprocess.check_output(
            ["journalctl", "-u", "hl-live", "-n", "20000", "--no-pager"],
            text=True,
            stderr=subprocess.STDOUT,
        )
        for line in raw.splitlines():
            ts_m = re.match(r"^([A-Z][a-z]{2}\s+\d+\s+\d{2}:\d{2}:\d{2})", line)
            ts = ts_m.group(1) if ts_m else pending_ts
            msg = re.sub(r"^[A-Z][a-z]{2}\s+\d+\s+\d{2}:\d{2}:\d{2}\s+\S+\s+[^:]+:\s*", "", line).strip()
            if not msg:
                continue

            r_m = re.match(r"^REASON\s+([A-Za-z0-9._-]+[-/][A-Za-z0-9._-]+):\s*(.+)$", msg)
            if r_m:
                sym = r_m.group(1).replace("-", "/").upper()
                cur_t = _log_ts(ts)
                rsn_txt = f"[{ts}] {r_m.group(2).strip()}" if ts else r_m.group(2).strip()
                reasons_by_sym[sym] = (cur_t, rsn_txt)
                if sym in last_idx_by_sym:
                    idx = last_idx_by_sym[sym]
                    if out[idx].get("_need_rsn") and abs(cur_t - out[idx].get("_ts", 0.0)) <= 180:
                        out[idx]["reason"] = rsn_txt
                        out[idx]["_need_rsn"] = False
                continue

            hdr_m = re.match(r"^(\d{1,2})\s+([A-Za-z0-9._-]+/[A-Za-z0-9._-]+)(?:\s*->\s*(.+))?$", msg)
            if hdr_m:
                pending_num = hdr_m.group(1).zfill(2)
                pending_sym = hdr_m.group(2).upper()
                pending_ts = ts
                gap = 0
                if not hdr_m.group(3):
                    continue
                msg = "-> " + hdr_m.group(3)

            if msg.startswith("->") and pending_sym:
                cur_t = _log_ts(pending_ts or ts)
                veto_m = re.match(r"^->\s*(?:DOWNGRADE TO HOLD|VETO|REJECT\w*|BLOCK\w*|SKIP\w*)\s*(?:\((.+)\)|:\s*(.+))?$", msg, re.I)
                if veto_m:
                    veto = (veto_m.group(1) or veto_m.group(2) or msg[2:]).strip()
                    idx = last_idx_by_key.get((pending_num, pending_sym), last_idx_by_sym.get(pending_sym))
                    if idx is not None and abs(cur_t - out[idx].get("_ts", 0.0)) <= 180:
                        pd = str(out[idx]["decision"])
                        out[idx]["decision"] = f"HOLD <- {pd}"
                        sr = "BUY (LONG)" if pd.startswith(("BUY", "LONG")) else ("SELL (SHORT)" if pd.startswith(("SELL", "SHORT")) else "")
                        if sr and (pending_sym, sr) in prev_rsn:
                            side_rsn[(pending_sym, sr)] = prev_rsn[(pending_sym, sr)]
                        out[idx]["reason"] = f"{out[idx]['reason']}\n[Chốt chặn]: {veto}"
                    else:
                        tag = f"#{pending_num} {pending_sym} ({pending_ts})" if pending_ts else f"#{pending_num} {pending_sym}"
                        out.append({
                            "symbol": tag,
                            "decision": "HOLD (VETO)",
                            "price": "-",
                            "reason": veto,
                            "kind": "hold",
                            "_ts": cur_t,
                            "_need_rsn": False,
                        })
                    pending_sym = None
                    continue

                act_m = re.match(r"^->\s*(BUY|SELL|LONG|SHORT|HOLD|SKIP)\b(?:\s*\(([^)]*)\)|\s*[:\-]\s*(.+))?", msg, re.I)
                if act_m:
                    act = act_m.group(1).upper()
                    meta = (act_m.group(2) or act_m.group(3) or "").strip()
                    px_m = re.search(r"(?:live_px|px|price)=([0-9.]+)", meta, re.I)
                    px = px_m.group(1) if px_m else "-"

                    cached_rsn = reasons_by_sym.pop(pending_sym, None)
                    if cached_rsn and abs(cur_t - cached_rsn[0]) <= 180:
                        rsn = cached_rsn[1]
                        need_rsn = False
                    else:
                        rsn = "Chưa có phân tích chi tiết từ Hội đồng"
                        need_rsn = True

                    sn = "BUY (LONG)" if act in ("BUY", "LONG") else ("SELL (SHORT)" if act in ("SELL", "SHORT") else "")
                    if sn:
                        prev_rsn[(pending_sym, sn)] = side_rsn.get((pending_sym, sn))
                        side_rsn[(pending_sym, sn)] = rsn
                    tag = f"#{pending_num} {pending_sym} ({pending_ts})" if pending_ts else f"#{pending_num} {pending_sym}"
                    kind = "hold" if act in ("HOLD", "SKIP") else "council"
                    out.append({
                        "symbol": tag,
                        "decision": f"{act} ({meta})" if meta else act,
                        "price": px,
                        "reason": rsn,
                        "kind": kind,
                        "_ts": cur_t,
                        "_need_rsn": need_rsn,
                    })
                    idx = len(out) - 1
                    last_idx_by_key[(pending_num, pending_sym)] = idx
                    last_idx_by_sym[pending_sym] = idx
                    pending_sym = None
                    continue

            if pending_sym:
                gap += 1
                if gap > 30:
                    pending_sym = None
    except Exception as e:
        out.append({"symbol": "SYSTEM", "decision": "ERR", "price": "-", "reason": str(e), "kind": "hold", "_ts": time.time()})

    from datetime import timezone, timedelta
    _vn_tz = timezone(timedelta(hours=7))

    def fmt_px(v):
        try:
            f = float(v)
            if f <= 0:
                return "-"
            if f >= 100:
                return f"{f:.3f}".rstrip("0").rstrip(".")
            if f >= 1:
                return f"{f:.4f}".rstrip("0").rstrip(".")
            return f"{f:.6f}".rstrip("0").rstrip(".")
        except Exception:
            return "-"

    def get_side(item):
        act = str(item.get("action") or item.get("decision") or item.get("side") or item.get("direction") or "").upper()
        return "SELL (SHORT)" if act in ("S", "A", "SELL", "SHORT", "UNDERWEIGHT") else "BUY (LONG)"

    def get_ts(item, prefer_close=False):
        keys = ("t1", "exit_time", "closed_at", "close_ts", "t0", "entry_time", "open_ts", "ts", "timestamp") if prefer_close else ("t0", "entry_time", "open_ts", "ts", "timestamp", "t1")
        for k in keys:
            v = item.get(k)
            if isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0:
                return float(v) / 1000.0 if v > 1e12 else float(v)
            if isinstance(v, str) and v.strip():
                try:
                    return datetime.fromisoformat(v.strip().replace("Z", "+00:00")).timestamp()
                except Exception:
                    pass
        return 0.0

    def fmt_vn_ts(item, prefer_close=False):
        ts_v = get_ts(item, prefer_close=prefer_close)
        return datetime.fromtimestamp(ts_v, tz=_vn_tz).strftime("%d/%m %H:%M:%S") if ts_v > 0 else ""

    lp = Path("/root/bot/paper-ledger-hl/ledger.json")
    if lp.exists():
        try:
            from datetime import timezone, timedelta
            doc = json.loads(lp.read_text(encoding="utf-8"))
            vn_tz = timezone(timedelta(hours=7))

            def _fmt_px(v):
                try:
                    f = float(v)
                    if f <= 0:
                        return "-"
                    if f >= 100:
                        return f"{f:.3f}".rstrip("0").rstrip(".")
                    if f >= 1:
                        return f"{f:.4f}".rstrip("0").rstrip(".")
                    return f"{f:.6f}".rstrip("0").rstrip(".")
                except Exception:
                    return "-"

            def _get_side(item):
                act = str(item.get("action") or item.get("decision") or item.get("side") or item.get("direction") or "").upper()
                return "SELL (SHORT)" if act in ("S", "A", "SELL", "SHORT", "UNDERWEIGHT") else "BUY (LONG)"

            def _num_ts(item, prefer_close=False):
                keys = (
                    ("t1", "exit_time", "closed_at", "close_ts", "t0", "entry_time", "open_ts", "ts", "timestamp")
                    if prefer_close
                    else ("t0", "entry_time", "open_ts", "ts", "timestamp", "t1")
                )
                for k in keys:
                    v = item.get(k)
                    if isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0:
                        return float(v) / 1000.0 if v > 1e12 else float(v)
                    if isinstance(v, str) and v.strip():
                        try:
                            dt = datetime.fromisoformat(v.strip().replace("Z", "+00:00"))
                            return dt.timestamp()
                        except Exception:
                            pass
                return 0.0

            def _fmt_vn_ts(item, prefer_close=False):
                ts_v = _num_ts(item, prefer_close=prefer_close)
                if ts_v <= 0:
                    return ""
                return datetime.fromtimestamp(ts_v, tz=vn_tz).strftime("%d/%m %H:%M:%S")

            open_pos_list, closed_only, hold_only = [], [], []
            try:
                all_c_ldg, _, open_ldg, hold_ldg = parse_ledger()
                open_pos_list = [x for x in (open_ldg or []) if isinstance(x, dict)]
                closed_only = [x for x in (all_c_ldg or []) if isinstance(x, dict)]
                hold_only = [x for x in (hold_ldg or []) if isinstance(x, dict)]
            except Exception:
                pass

            all_items = all_ledger_items(doc)
            if not open_pos_list and isinstance(doc, dict):
                for pk in ("open_positions", "positions"):
                    val = doc.get(pk)
                    if isinstance(val, list):
                        open_pos_list.extend([x for x in val if isinstance(x, dict)])
                    elif isinstance(val, dict):
                        for k_sym, v_pos in val.items():
                            if isinstance(v_pos, dict):
                                item = dict(v_pos)
                                item.setdefault("symbol", k_sym)
                                open_pos_list.append(item)

            # Lấy giá live từ Hyperliquid (cache 1.5s khớp nhịp Auto: 2s) để nhảy PnL từng nhịp
            live_mids = {}
            try:
                import urllib.request
                now_m = time.time()
                cache_m = getattr(parse_decisions, "_mids_cache", {"ts": 0.0, "data": {}})
                if (now_m - cache_m["ts"]) >= 1.5:
                    req_m = urllib.request.Request(
                        "https://api.hyperliquid.xyz/info",
                        data=json.dumps({"type": "allMids"}).encode("utf-8"),
                        headers={"Content-Type": "application/json"},
                        method="POST",
                    )
                    with urllib.request.urlopen(req_m, timeout=2.5) as resp_m:
                        cache_m = {"ts": now_m, "data": json.loads(resp_m.read().decode("utf-8"))}
                        parse_decisions._mids_cache = cache_m
                live_mids = cache_m.get("data") or {}
            except Exception:
                live_mids = getattr(parse_decisions, "_mids_cache", {}).get("data") or {}

            # Lấy 3 nhịp canh gần nhất của hl-watch cho từng coin đang mở
            watch_lines = []
            try:
                w_raw = subprocess.check_output(
                    ["journalctl", "-u", "hl-watch", "-n", "150", "--no-pager"],
                    text=True,
                    stderr=subprocess.STDOUT,
                )
                for wline in w_raw.splitlines():
                    if any(b in wline for b in ("Started hl-watch", "Starting hl-watch", "Deactivated successfully", "Stopped hl-watch")):
                        continue
                    ts_w = re.match(r"^([A-Z][a-z]{2}\s+\d+\s+\d{2}:\d{2}:\d{2})", wline)
                    t_str = ts_w.group(1)[-8:] if ts_w else ""
                    clean_w = re.sub(r"^[A-Z][a-z]{2}\s+\d+\s+\d{2}:\d{2}:\d{2}\s+\S+\s+[^:]+:\s*", "", wline).strip()
                    if clean_w:
                        watch_lines.append((clean_w.upper(), f"[{t_str}] {clean_w}" if t_str else clean_w))
            except Exception:
                pass

            # 1. Vị thế đang mở + PnL khớp đòn bẩy/phí Watch + 1 dòng tóm tắt nhịp Watch mới nhất
            seen_open = set()
            for t in open_pos_list:
                try:
                    raw_sym = str(t.get("symbol") or t.get("pair") or t.get("coin") or "?").replace("-", "/").upper()
                    base_coin = raw_sym.split("/")[0]
                    sym = raw_sym if "/" in raw_sym else f"{base_coin}/USD"
                    ep_raw = t.get("entry_price") or t.get("entry_px") or t.get("entry") or t.get("avg_price") or t.get("price") or t.get("px")
                    ep = fmt_px(ep_raw)
                    ot = fmt_vn_ts(t, prefer_close=False)
                    okey = (sym, ep, ot)
                    if okey in seen_open:
                        continue
                    seen_open.add(okey)

                    side_lbl = get_side(t)
                    lev = float(t.get("leverage") or t.get("lev") or 2.0)
                    lev_s = f"{int(lev) if lev.is_integer() else lev}x "
                    fee_pct = float(t.get("fee_pct") or 0.07)

                    now_px = float(live_mids.get(base_coin) or t.get("mid") or t.get("mark_px") or t.get("current_px") or 0.0)
                    px_now_s = ""
                    pnl_s = ""
                    try:
                        ep_f = float(ep_raw)
                        if ep_f > 0 and now_px > 0:
                            is_short = ("SELL" in side_lbl) or ("SHORT" in side_lbl)
                            raw_pct = ((ep_f - now_px) / ep_f * 100.0) if is_short else ((now_px - ep_f) / ep_f * 100.0)
                            pnl_pct = (raw_pct * lev) - fee_pct
                            margin_usd = float(t.get("margin_usd") or t.get("size_usd") or 0.0)
                            notional = float(t.get("notional_usd") or 0.0)
                            sz = abs(float(t.get("size") or t.get("qty") or 0.0))
                            if margin_usd > 0:
                                usd_val = margin_usd * pnl_pct / 100.0
                            elif notional > 0:
                                usd_val = (notional / lev) * pnl_pct / 100.0
                            else:
                                usd_val = (((ep_f - now_px) * sz) if is_short else ((now_px - ep_f) * sz))
                            usd_part = f" / {usd_val:+.2f}$" if abs(usd_val) > 0 else ""
                            px_now_s = f" -> NOW={fmt_px(now_px)}"
                            pnl_s = f" | PnL={pnl_pct:+.2f}%{usd_part}"
                    except Exception:
                        pass

                    rsn_fb = reasons_by_sym.get(sym)
                    if isinstance(rsn_fb, tuple):
                        rsn_fb = rsn_fb[1]
                    orig = (
                        t.get("entry_reason")
                        or t.get("reason")
                        or side_rsn.get((sym, side_lbl))
                        or rsn_fb
                        or f"Đã khớp {side_lbl} @ {ep}"
                    )

                    coin_pat = re.compile(rf"\b{re.escape(base_coin)}(?:/USD|-USD)?\b")
                    recent_w = [txt_w for up_w, txt_w in watch_lines if coin_pat.search(up_w)]
                    watch_line_out = ""
                    if recent_w:
                        lw = recent_w[-1]
                        t_m = re.match(r"^\[(\d{2}:\d{2}:\d{2})\]", lw)
                        p_m = re.search(r"\bpnl=([+-]?\d+(?:\.\d+)?%)", lw)
                        pk_m = re.search(r"\bpeak=([+-]?\d+(?:\.\d+)?%)", lw)
                        gv_m = re.search(r"\bgive=([+-]?\d+(?:\.\d+)?%)", lw)
                        al_m = re.search(r"\balign=([+-]?\d+(?:\.\d+)?)", lw)
                        hk_m = re.search(r"\bhk=([+-]?\d+(?:\.\d+)?)", lw)
                        ac_m = re.search(r"->\s*([A-Z_]+)", lw)
                        if p_m:
                            parts = [f"PnL={p_m.group(1)}"]
                            if pk_m:
                                parts.append(f"Peak={pk_m.group(1)}")
                            if gv_m:
                                parts.append(f"Give={gv_m.group(1)}")
                            if al_m:
                                parts.append(f"Align={al_m.group(1)}")
                            if hk_m:
                                parts.append(f"Hk={hk_m.group(1)}")
                            if ac_m:
                                parts.append(ac_m.group(1))
                            t_tag = f" [{t_m.group(1)}]" if t_m else ""
                            watch_line_out = f"\nWatch{t_tag}: " + " | ".join(parts)
                        else:
                            watch_line_out = f"\nWatch: {lw[:110]}"

                    out.append({
                        "symbol": f"{sym} ({ot})" if ot else sym,
                        "decision": f"{side_lbl} {lev_s}| ENTRY={ep}{px_now_s}{pnl_s}",
                        "price": ep,
                        "reason": f"Lý do mở: {orig}{watch_line_out}",
                        "kind": "open",
                        "_ts": _num_ts(t, prefer_close=False) or time.time(),
                    })
                except Exception:
                    pass

            # 2. 5 lệnh đã chốt gần nhất
            closed_sorted = [
                t for _, t in sorted(
                    enumerate(closed_only),
                    key=lambda item: (_num_ts(item[1], prefer_close=True), item[0]),
                )
            ]
            for t in closed_sorted[-5:]:
                try:
                    sym = str(t.get("symbol") or t.get("pair") or t.get("coin") or "?").replace("-", "/").upper()
                    ep = _fmt_px(t.get("entry_price") or t.get("entry_px") or t.get("entry"))
                    xp = _fmt_px(t.get("exit_price") or t.get("exit_px") or t.get("close_price"))
                    pnl_pct = t.get("pnl_pct")
                    pnl_usd = t.get("pnl_usd") if t.get("pnl_usd") is not None else (t.get("realized_pnl") if t.get("realized_pnl") is not None else t.get("pnl"))
                    pnl_parts = []
                    if isinstance(pnl_pct, (int, float)) and not isinstance(pnl_pct, bool):
                        pnl_parts.append(f"{float(pnl_pct):+.2f}%")
                    if isinstance(pnl_usd, (int, float)) and not isinstance(pnl_usd, bool):
                        pnl_parts.append(f"{float(pnl_usd):+.2f}$")
                    pnl_s = f" | PnL={' / '.join(pnl_parts)}" if pnl_parts else ""
                    exit_s = f" -> EXIT={xp}" if xp != "-" else ""
                    ts_show = _fmt_vn_ts(t, prefer_close=True)
                    lbl = f"DA CHOT {ts_show}" if ts_show else "DA CHOT"
                    side_lbl = _get_side(t)
                    rsn_fb = reasons_by_sym.get(sym)
                    if isinstance(rsn_fb, tuple):
                        rsn_fb = rsn_fb[1]
                    orig = t.get("entry_reason") or t.get("reason") or side_rsn.get((sym, side_lbl)) or rsn_fb or ""
                    ex = t.get("exit_reason") or t.get("close_reason") or ""
                    rsn = f"Lý do chốt: {ex}\nLý do mở gốc: {orig}" if (ex and orig) else (f"Lý do chốt: {ex}" if ex else (orig or "Đã đóng vị thế"))
                    out.append({
                        "symbol": f"[{lbl}] {sym}",
                        "decision": f"{side_lbl} | ENTRY={ep}{exit_s}{pnl_s}",
                        "price": ep,
                        "reason": str(rsn),
                        "kind": "closed",
                        "_ts": _num_ts(t, prefer_close=True),
                    })
                except Exception:
                    pass

            # 3. 5 lệnh HOLD gần nhất để đối chiếu
            hold_sorted = [
                t for _, t in sorted(
                    enumerate(hold_only),
                    key=lambda item: (_num_ts(item[1], prefer_close=False), item[0]),
                )
            ]
            for t in hold_sorted[-5:]:
                try:
                    sym = str(t.get("symbol") or t.get("pair") or t.get("coin") or "?").replace("-", "/").upper()
                    ep = _fmt_px(t.get("entry") or t.get("entry_price"))
                    xp = _fmt_px(t.get("exit") or t.get("exit_price"))
                    ts_open = _fmt_vn_ts(t, prefer_close=False)
                    mv = t.get("move_pct")
                    st_u = str(t.get("status") or "").upper()
                    if st_u in ("CLOSED", "SCORED") and isinstance(mv, (int, float)) and not isinstance(mv, bool):
                        mv_f = float(mv)
                        verdict = ("Bo lo tang" if mv_f > 0 else "Tranh duoc giam") if abs(mv_f) >= 3.0 else "Sideway chuan"
                        res_s = f"48H: {mv_f:+.2f}% ({verdict}) | {ep} -> {xp}"
                    else:
                        res_s = f"DANG DO 48H | GIA LUC XET={ep}"
                    rsn_fb = reasons_by_sym.get(sym)
                    if isinstance(rsn_fb, tuple):
                        rsn_fb = rsn_fb[1]
                    rsn_txt = t.get("reason") or rsn_fb or t.get("raw") or "HOLD tai Gate / Hoi dong"
                    out.append({
                        "symbol": f"[HOLD {ts_open}] {sym}" if ts_open else f"[HOLD] {sym}",
                        "decision": res_s,
                        "price": ep,
                        "reason": str(rsn_txt),
                        "kind": "hold_ledger",
                        "_ts": _num_ts(t, prefer_close=False),
                    })
                except Exception:
                    pass
        except Exception:
            pass

    out.sort(key=lambda x: float(x.get("_ts") or 0.0), reverse=True)
    _DEC_CACHE["ts"] = time.time()
    _DEC_CACHE["data"] = out
    return out


def fmt_pnl(t):
    for k in ("pnl_pct", "net_pnl_pct", "return_pct", "roe_pct"):
        if t.get(k) is not None:
            try:
                return float(t[k])
            except Exception:
                pass
    for k in ("signed_return", "net_return", "raw_return"):
        if t.get(k) is not None:
            try:
                return float(t[k]) * 100.0
            except Exception:
                pass
    try:
        ent = float(t.get("entry_price") or t.get("entry") or 0)
        ext = float(t.get("exit_price") or t.get("outcome_price") or t.get("exit") or 0)
        if ent > 0 and ext > 0:
            side = str(t.get("side") or t.get("direction") or t.get("action") or "").upper()
            raw_r = (ext - ent) / ent * 100.0
            return raw_r if side in ("B", "BUY", "LONG", "OVERWEIGHT") else -raw_r
    except Exception:
        pass
    return 0.0


def is_alive(pat):
    try:
        return subprocess.run(["pgrep", "-f", pat], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0
    except Exception:
        return False


def render_home(scope="vps"):
    all_closed, vps_closed, opened, holds = parse_ledger()
    target_closed = vps_closed if scope == "vps" else all_closed
    decs = parse_decisions()
    council_decs = [d for d in decs if d.get("kind") in ("council", "hold")]
    live_ok = is_alive("tradingagents_paper")
    watch_ok = is_alive("watch_reversals")
    vn_now = datetime.now(VN_TZ).strftime("%H:%M:%S")
    hold_rsn_by_sym = {}
    for d in decs:
        if d.get("kind") == "hold":
            m_sym = re.search(r"([A-Z0-9._-]+/[A-Z0-9._-]+)", str(d.get("symbol") or ""))
            if m_sym:
                hold_rsn_by_sym[m_sym.group(1)] = str(d.get("reason") or "")

    pnls = [fmt_pnl(t) for t in target_closed]
    total_pnl = sum(pnls)
    wins = sum(1 for p in pnls if p > 0)
    win_rate = (wins / len(target_closed) * 100.0) if target_closed else 0.0
    avg_pnl = (total_pnl / len(target_closed)) if target_closed else 0.0

    open_html = ""
    if not opened:
        open_html = f"<div style='color:#8b949e;text-align:center;padding:12px'>Hiện không có vị thế nào đang mở ({len(opened)}/5 slot).</div>"
    else:
        for p in opened:
            sym = html.escape(str(p.get("symbol") or p.get("pair") or "?"))
            side = html.escape(str(p.get("side") or p.get("direction") or p.get("action") or "").upper())
            ent = html.escape(str(p.get("entry_price") or p.get("entry") or "-"))
            ot = fmt_vn_ts(p, prefer_close=False)
            ot_s = f" <span style='color:#8b949e;font-size:11px'>({ot})</span>" if ot else ""
            open_html += f"<div style='display:flex;justify-content:space-between;padding:8px 0;border-bottom:1px solid #21262d'><b>{sym} <span style='color:#58a6ff'>{side}</span>{ot_s}</b><span>Entry: {ent}</span></div>"

    sig_html = ""
    for d in council_decs[-10:][::-1]:
        sym = html.escape(str(d.get("symbol") or d.get("pair") or "?"))
        act = html.escape(str(d.get("decision") or d.get("action") or "HOLD").upper())
        px = html.escape(str(d.get("price") or d.get("entry") or d.get("mid") or "-"))
        conf = d.get("confidence")
        conf_s = f"{float(conf)*100:.0f}%" if isinstance(conf, (int, float)) and conf <= 1 else (f"{conf}%" if conf is not None else "--")
        rsn_raw = get_reason(d) or "HOLD tại vòng lọc / Hội đồng"
        rsn = html.escape(rsn_raw[:200])
        bg = "#1f6feb" if act.startswith(("BUY", "LONG")) else ("#da3633" if act.startswith(("SELL", "SHORT")) else "#30363d")
        sig_html += (
            f"<div style='padding:8px 0;border-bottom:1px solid #21262d'>"
            f"<div style='display:flex;justify-content:space-between;align-items:center'>"
            f"<div><b>{sym}</b> <span style='background:{bg};color:#fff;padding:2px 7px;border-radius:6px;font-size:12px'>{act}</span> <span style='color:#8b949e;font-size:12px'>@{px}</span></div>"
            f"<span style='color:#8b949e;font-size:13px'>Conf: {html.escape(conf_s)}</span></div>"
            f"<div style='color:#8b949e;font-size:12px;margin-top:4px'>{rsn}</div></div>"
        )
    if not sig_html:
        sig_html = "<div style='color:#8b949e;text-align:center;padding:12px'>Chưa có quyết định Hội đồng nào ngoài nhịp quét nền.</div>"

    sorted_closed = [
        t for _, t in sorted(
            enumerate(target_closed),
            key=lambda item: (get_ts(item[1], prefer_close=True) or 0.0, item[0]),
            reverse=True,
        )
    ]
    hist_html = ""
    for t in sorted_closed[:15]:
        sym = html.escape(str(t.get("symbol") or t.get("pair") or "?"))
        side = html.escape(str(t.get("side") or t.get("direction") or t.get("action") or "").upper())
        rsn = html.escape(str(t.get("exit_reason") or t.get("close_reason") or get_reason(t) or "-"))
        ts_str = fmt_vn_ts(t, prefer_close=True)
        ts_div = f"<div style='color:#8b949e;font-size:11px;margin-top:2px'>{ts_str}</div>" if ts_str else ""
        tag = "<span style='background:#12263a;color:#58a6ff;padding:1px 5px;border-radius:4px;font-size:10px'>VPS</span>" if is_vps(t) else "<span style='background:#21262d;color:#8b949e;padding:1px 5px;border-radius:4px;font-size:10px'>Cũ</span>"
        p = fmt_pnl(t)
        col = "#3fb950" if p > 0 else ("#f85149" if p < 0 else "#8b949e")
        hist_html += f"<tr style='border-bottom:1px solid #21262d'><td style='padding:8px 4px'><b>{sym}</b> {side}<div>{tag}</div>{ts_div}</td><td style='padding:8px 4px;color:#8b949e'>{rsn}</td><td style='padding:8px 4px;text-align:right;color:{col};font-weight:bold'>{p:+.2f}%</td></tr>"

    if not hist_html:
        hist_html = "<tr><td colspan='3' style='color:#8b949e;text-align:center;padding:12px'>Sổ cái chưa có lệnh đóng nào.</td></tr>"

    sorted_holds = [
        h for _, h in sorted(
            enumerate(holds),
            key=lambda item: (get_ts(item[1], prefer_close=False) or 0.0, item[0]),
            reverse=True,
        )
    ]
    hold_html = ""
    for h in sorted_holds[:5]:
        sym_raw = str(h.get("symbol") or h.get("pair") or "?").replace("-", "/").upper()
        sym = html.escape(sym_raw)
        ts_str = fmt_vn_ts(h, prefer_close=False)
        ts_div = f"<div style='color:#8b949e;font-size:11px;margin-top:2px'>{ts_str}</div>" if ts_str else ""
        rsn_raw = get_reason(h) or hold_rsn_by_sym.get(sym_raw) or h.get("raw") or "HOLD tại Gate / Hội đồng"
        rsn = html.escape(str(rsn_raw)[:140])
        ent = h.get("entry") or h.get("entry_price")
        ext = h.get("exit") or h.get("exit_price")
        st_u = str(h.get("status") or "").upper()
        mv = h.get("move_pct")
        if st_u in ("CLOSED", "SCORED") and isinstance(mv, (int, float)) and not isinstance(mv, bool):
            mv_f = float(mv)
            if abs(mv_f) >= 3.0:
                lbl = "Bỏ lỡ tăng" if mv_f > 0 else "Tránh được giảm"
                col = "#d29922" if mv_f > 0 else "#3fb950"
            else:
                lbl = "Sideway chuẩn"
                col = "#3fb950"
            px_sub = f"<div style='color:#8b949e;font-size:11px;margin-top:2px'>Giá xét: {fmt_px(ent)}</div>" if fmt_px(ent) != "-" else ""
            right_td = f"<div style='color:{col};font-weight:bold'>{mv_f:+.2f}%</div><div style='color:{col};font-size:10px'>{lbl}</div>"
        else:
            px_sub = f"<div style='color:#8b949e;font-size:11px;margin-top:2px'>Giá xét: {float(ent):.6g}</div>" if ent else ""
            right_td = "<div style='color:#58a6ff;font-weight:bold;font-size:12px'>Đang đo 48h</div>"
        hold_html += (
            f"<tr style='border-bottom:1px solid #21262d'>"
            f"<td style='padding:8px 4px'><b>{sym}</b><span style='background:#30363d;color:#e6edf3;padding:1px 5px;border-radius:4px;font-size:10px;margin-left:4px'>HOLD</span>{ts_div}</td>"
            f"<td style='padding:8px 4px;color:#8b949e'>{rsn}{px_sub}</td>"
            f"<td style='padding:8px 4px;text-align:right'>{right_td}</td>"
            f"</tr>"
        )
    if not hold_html:
        hold_html = "<tr><td colspan='3' style='color:#8b949e;text-align:center;padding:12px'>Chưa có quyết định HOLD nào được ghi vào sổ theo dõi 48h.</td></tr>"

    s_scan = ("Đang quét", "#132e21", "#3fb950") if live_ok else ("Nghỉ giữa nhịp", "#21262d", "#8b949e")
    if watch_ok:
        s_watch = ("Đang canh", "#132e21", "#3fb950")
    else:
        try:
            w_state = subprocess.check_output(
                ["systemctl", "show", "-p", "ActiveState", "--value", "hl-watch"],
                text=True,
                stderr=subprocess.DEVNULL,
            ).strip()
        except Exception:
            w_state = ""
        s_watch = ("Nghỉ giữa nhịp", "#21262d", "#8b949e") if w_state in ("active", "activating") else ("ĐÃ TẮT", "#341a1a", "#f85149")
    b_vps = "background:#1f6feb;color:#fff" if scope == "vps" else "background:#21262d;color:#8b949e"
    b_all = "background:#1f6feb;color:#fff" if scope == "all" else "background:#21262d;color:#8b949e"

    return f"""<!doctype html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>
<title>HL AI Trading Bot</title></head>
<body style='margin:0;background:#0d1117;color:#e6edf3;font-family:-apple-system,BlinkMacSystemFont,sans-serif;font-size:14px'>
{NAV}
<div id='app'><div style='max-width:640px;margin:0 auto;padding:14px'>
  <div style='display:flex;justify-content:space-between;align-items:center;margin-bottom:14px'>
    <div><div style='font-size:18px;font-weight:bold'><span style='color:#3fb950'>●</span> HL AI Trading Bot</div>
    <div style='color:#8b949e;font-size:12px'>Cập nhật lúc {vn_now} (Giờ VN)</div></div>
    <a href='/?scope={scope}' style='background:#21262d;color:#e6edf3;padding:7px 14px;border-radius:8px;text-decoration:none;border:1px solid #30363d'>Làm mới</a>
  </div>

  <div style='background:#161b22;border:1px solid #30363d;border-radius:12px;padding:12px;margin-bottom:14px'>
    <div style='display:flex;justify-content:space-between;margin-bottom:10px'><b style='color:#8b949e;font-size:12px'>LUỒNG KẾT NỐI HỆ THỐNG</b><span style='background:#12263a;color:#58a6ff;padding:2px 8px;border-radius:10px;font-size:11px'>PAPER MODE</span></div>
    <div style='background:#0d1117;border:1px solid #21262d;border-radius:8px;padding:10px;margin-bottom:8px;display:flex;justify-content:space-between;align-items:center'>
      <div><b>1. Hyperliquid Flowgate</b><div style='color:#8b949e;font-size:12px'>Quét L2 Book, OI, Funding & MTF</div></div>
      <span style='background:{s_scan[1]};color:{s_scan[2]};padding:4px 10px;border-radius:12px;font-size:12px'>{s_scan[0]}</span>
    </div>
    <div style='background:#0d1117;border:1px solid #21262d;border-radius:8px;padding:10px;margin-bottom:8px;display:flex;justify-content:space-between;align-items:center'>
      <div><b>2. Hội đồng AI (Council)</b><div style='color:#8b949e;font-size:12px'>3.5-Flash-Lite + 4-Hydrogen</div></div>
      <span style='background:#132e21;color:#3fb950;padding:4px 10px;border-radius:12px;font-size:12px'>{len(council_decs)} quyết định</span>
    </div>
    <div style='background:#0d1117;border:1px solid #21262d;border-radius:8px;padding:10px;margin-bottom:8px;display:flex;justify-content:space-between;align-items:center'>
      <div><b>3. Bridge & Risk Gate</b><div style='color:#8b949e;font-size:12px'>Khóa 5% vị thế / 3% lỗ ngày</div></div>
      <span style='background:#132e21;color:#3fb950;padding:4px 10px;border-radius:12px;font-size:12px'>Đã kiểm duyệt</span>
    </div>
    <div style='background:#0d1117;border:1px solid #21262d;border-radius:8px;padding:10px;display:flex;justify-content:space-between;align-items:center'>
      <div><b>4. Watch Reversals (24/7)</b><div style='color:#8b949e;font-size:12px'>Canh đảo chiều L2 & Trailing Stop</div></div>
      <span style='background:{s_watch[1]};color:{s_watch[2]};padding:4px 10px;border-radius:12px;font-size:12px'>{s_watch[0]}</span>
    </div>
  </div>

  <div style='background:#161b22;border:1px solid #30363d;border-radius:12px;padding:12px;margin-bottom:14px'>
    <div style='display:flex;justify-content:space-between;align-items:center;margin-bottom:10px;gap:6px;flex-wrap:wrap'>
      <b style='color:#8b949e;font-size:12px'>HIỆU SUẤT ({len(target_closed)} LỆNH CHỐT)</b>
      <div>
        <a href='/?scope=vps' style='{b_vps};padding:3px 8px;border-radius:6px;font-size:11px;text-decoration:none;margin-right:4px'>Từ lên VPS ({len(vps_closed)})</a>
        <a href='/?scope=all' style='{b_all};padding:3px 8px;border-radius:6px;font-size:11px;text-decoration:none'>Tất cả ({len(all_closed)})</a>
      </div>
    </div>
    <div style='display:grid;grid-template-columns:1fr 1fr;gap:8px'>
      <div style='background:#0d1117;border:1px solid #21262d;border-radius:8px;padding:10px'><div style='color:#8b949e;font-size:12px'>Tổng PnL cộng dồn</div><div style='font-size:20px;font-weight:bold'>{total_pnl:+.2f}%</div></div>
      <div style='background:#0d1117;border:1px solid #21262d;border-radius:8px;padding:10px'><div style='color:#8b949e;font-size:12px'>Tỷ lệ thắng (Win Rate)</div><div style='font-size:20px;font-weight:bold'>{win_rate:.1f}% ({wins}/{len(target_closed)})</div></div>
      <div style='background:#0d1117;border:1px solid #21262d;border-radius:8px;padding:10px'><div style='color:#8b949e;font-size:12px'>Đang mở (Open)</div><div style='font-size:20px;font-weight:bold'>{len(opened)} / 5</div></div>
      <div style='background:#0d1117;border:1px solid #21262d;border-radius:8px;padding:10px'><div style='color:#8b949e;font-size:12px'>PnL trung bình / lệnh</div><div style='font-size:20px;font-weight:bold'>{avg_pnl:+.2f}%</div></div>
    </div>
  </div>

  <div style='background:#161b22;border:1px solid #30363d;border-radius:12px;padding:12px;margin-bottom:14px'>
    <b style='color:#8b949e;font-size:12px'>VỊ THẾ ĐANG MỞ (WATCH ĐANG CANH)</b>
    <div style='margin-top:8px'>{open_html}</div>
  </div>

  <div style='background:#161b22;border:1px solid #30363d;border-radius:12px;padding:12px;margin-bottom:14px'>
    <b style='color:#8b949e;font-size:12px'>LỊCH SỬ 15 LỆNH CHỐT GẦN NHẤT</b>
    <table style='width:100%;border-collapse:collapse;margin-top:8px;font-size:13px'>
      <tr style='color:#8b949e;border-bottom:1px solid #30363d'><th style='text-align:left;padding:6px 4px'>Coin / Hướng</th><th style='text-align:left;padding:6px 4px'>Lý do thoát</th><th style='text-align:right;padding:6px 4px'>PnL %</th></tr>
      {hist_html}
    </table>
  </div>

  <div style='background:#161b22;border:1px solid #30363d;border-radius:12px;padding:12px;margin-bottom:14px'>
    <b style='color:#8b949e;font-size:12px'>5 LỆNH HOLD GẦN NHẤT (ĐỐI CHIẾU GATE & HỘI ĐỒNG)</b>
    <table style='width:100%;border-collapse:collapse;margin-top:8px;font-size:13px'>
      <tr style='color:#8b949e;border-bottom:1px solid #30363d'><th style='text-align:left;padding:6px 4px'>Coin / Giờ xét</th><th style='text-align:left;padding:6px 4px'>Lý do giữ HOLD</th><th style='text-align:right;padding:6px 4px'>Sau 48h</th></tr>
      {hold_html}
    </table>
  </div>

  <div style='background:#161b22;border:1px solid #30363d;border-radius:12px;padding:12px'>
    <b style='color:#8b949e;font-size:12px'>QUYẾT ĐỊNH HỘI ĐỒNG & BRIDGE GẦN NHẤT</b>
    <div style='margin-top:8px'>{sig_html}</div>
  </div>
</div></div><script>let ar=localStorage.getItem('ar')!=='0',_b=false;function updBtn(){{let b=document.getElementById('ar-btn');if(b){{b.textContent=ar?'Auto: 2s':'Tam dung';b.style.color=ar?'#3fb950':'#8b949e';b.style.borderColor=ar?'#3fb950':'#30363d';}}}}function toggleAR(){{ar=!ar;localStorage.setItem('ar',ar?'1':'0');updBtn();}}updBtn();setInterval(async()=>{{if(!ar||document.hidden||_b)return;_b=true;try{{let u=new URL(location.href);u.searchParams.set('_t',Date.now());let r=await fetch(u.toString(),{{cache:'no-store'}});if(!r.ok)return;let d=new DOMParser().parseFromString(await r.text(),'text/html');let a=document.getElementById('app'),n=d.getElementById('app');if(a&&n){{a.innerHTML=n.innerHTML;updBtn();}}}}catch(e){{}}finally{{_b=false;}}}},2000);</script></body></html>"""


class H(SimpleHTTPRequestHandler):
    def send_html(self, body):
        d = body.encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/html;charset=utf-8")
        self.send_header("Content-Length", str(len(d)))
        self.end_headers()
        self.wfile.write(d)

    def do_GET(self):
        u = urlparse(self.path)
        q = parse_qs(u.query)
        if u.path == "/":
            scope = q.get("scope", ["vps"])[0]
            return self.send_html(render_home(scope if scope in ("vps", "all") else "vps"))
        if u.path == "/logs":
            m = q.get("m", ["live"])[0]
            if m == "dec":
                raw_decs = parse_decisions()
                ledger_decs = sorted(
                    [x for x in raw_decs if x.get("kind") in ("open", "closed", "hold_ledger")],
                    key=lambda x: x.get("_ts", 0.0),
                    reverse=True,
                )
                log_decs = [x for x in raw_decs if x.get("kind") not in ("open", "closed", "hold_ledger")][:60]
                decs = ledger_decs + log_decs

                open_out, closed_out, hold_ledger_out, trades_out, holds_out = [], [], [], [], []
                for x in decs:
                    kind = x.get("kind") or ""
                    act = str(x.get("decision") or x.get("action") or "HOLD").upper()
                    sym = str(x.get("symbol") or x.get("pair") or "?")
                    px = x.get("price") or x.get("entry") or x.get("mid") or "-"
                    rsn = (get_reason(x) or "HOLD tai vong loc / Hoi dong").replace("$", "").replace("\\text{", "").replace("_{", "").replace("}", "").replace("\\", "")
                    if act.startswith("BUY/SELL"):
                        continue
                    if kind == "open" or "DANG MO - OPEN" in sym:
                        open_out.append(f"[{act}] {sym}\n{rsn}\n" + "-" * 40)
                    elif kind == "closed" or sym.startswith("[DA CHOT"):
                        closed_out.append(f"[{act}] {sym}\n{rsn}\n" + "-" * 40)
                    elif kind == "hold_ledger":
                        hold_ledger_out.append(f"[{act}] {sym}\nLy do HOLD: {rsn}\n" + "-" * 40)
                    elif kind == "hold" or "HOLD" in act or "SKIP" in act:
                        holds_out.append(f"[{act}] {sym} | Gia xet: {px}\nLy do: {rsn}\n" + "-" * 40)
                    else:
                        trades_out.append(f"[{act}] {sym} | Gia xet: {px}\nLy do: {rsn}\n" + "-" * 40)
                sections = []
                if open_out:
                    sections.append(f"=== VI THE DANG MO ({len(open_out)} LENH) ===\n" + "\n".join(open_out))
                if closed_out:
                    sections.append(f"=== 5 LENH DA CHOT GAN NHAT ===\n" + "\n".join(closed_out))
                if hold_ledger_out:
                    sections.append(f"=== 5 LENH HOLD GAN NHAT (DOI CHIEU HIEU QUA) ===\n" + "\n".join(hold_ledger_out))
                if trades_out:
                    sections.append("=== DE XUAT BUY / SELL TU HOI DONG ===\n" + "\n".join(trades_out))
                if holds_out:
                    sections.append("=== TIN HIEU HOLD / SKIP / VETO ===\n" + "\n".join(holds_out))
                txt = "\n\n".join(sections) if sections else "Chua co quyet dinh Hoi dong nao."
            else:
                try:
                    raw = subprocess.check_output(["journalctl", "-u", "hl-live", "-n", "120", "--no-pager"], text=True, stderr=subprocess.STDOUT)
                    lines = raw.splitlines()
                    if q.get("rev", ["1"])[0] == "1":
                        lines = lines[::-1]
                    txt = "\n".join(lines)
                except Exception as e:
                    txt = str(e)
            return self.send_html(f"<!doctype html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'></head><body style='margin:0;background:#0d1117;color:#c9d1d9;font-family:monospace'>{NAV}<div id='app'><pre style='padding:12px;white-space:pre-wrap;font-size:12px'>{html.escape(txt)}</pre></div><script>let ar=localStorage.getItem('ar')!=='0';function updBtn(){{let b=document.getElementById('ar-btn');if(b){{b.textContent=ar?'Auto: 2s':'Tam dung';b.style.color=ar?'#3fb950':'#8b949e';b.style.borderColor=ar?'#3fb950':'#30363d';}}}}function toggleAR(){{ar=!ar;localStorage.setItem('ar',ar?'1':'0');updBtn();}}updBtn();setInterval(async()=>{{if(!ar||document.hidden)return;try{{let r=await fetch(location.href,{{cache:'no-store'}});if(!r.ok)return;let d=new DOMParser().parseFromString(await r.text(),'text/html');let a=document.getElementById('app'),n=d.getElementById('app');if(a&&n){{a.innerHTML=n.innerHTML;updBtn();}}}}catch(e){{}}}},2000);</script></body></html>")
        if u.path not in ALLOWED:
            return self.send_error(403)
        return super().do_GET()


class ThreadedHTTPServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def get_request(self):
        sock, addr = super().get_request()
        sock.settimeout(10.0)
        return sock, addr


if __name__ == "__main__":
    with ThreadedHTTPServer(("100.100.154.100",8080),H) as s:
        s.serve_forever()
