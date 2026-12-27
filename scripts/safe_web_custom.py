from datetime import datetime, timezone, timedelta
import html, json, os, socketserver, subprocess
from http.server import SimpleHTTPRequestHandler
from urllib.parse import parse_qs, urlparse

os.chdir("/root/bot")
ALLOWED = {"/", "/paper-ledger-hl/ledger.json", "/tradingagents-council-paper-results/decisions.json"}
VPS_START_TS = datetime(2026, 12, 22, 0, 0, tzinfo=timezone(timedelta(hours=7))).timestamp()
NAV = (
    "<div style='background:#161b22;padding:10px;text-align:center;position:sticky;top:0;z-index:99;"
    "border-bottom:1px solid #30363d;font-family:sans-serif'>"
    "<a href='/' style='color:#58a6ff;margin:0 10px;font-weight:bold;text-decoration:none'>[1] Thong Ke</a>"
    "<a href='/logs' style='color:#3fb950;margin:0 10px;font-weight:bold;text-decoration:none'>[2] Chi Tiet Run</a>"
    "<a href='/logs?m=dec' style='color:#d2a8ff;margin:0 10px;font-weight:bold;text-decoration:none'>[3] Ly Do Lenh</a>"
    "<button id='ar-btn' onclick='toggleAR()' style='margin-left:8px;background:#132e21;color:#3fb950;border:1px solid #3fb950;border-radius:6px;padding:2px 7px;font-size:11px;font-weight:bold'>Auto: 5s</button>"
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


def get_ts(d):
    if not isinstance(d, dict):
        return None
    for k in ("exit_time", "closed_at", "entry_time", "opened_at", "timestamp", "time", "t0", "created_at", "updated_at"):
        v = d.get(k)
        if v is None:
            continue
        if isinstance(v, (int, float)) and v > 0:
            return float(v) / 1000.0 if v > 1e11 else float(v)
        if isinstance(v, str) and v.strip():
            s = v.strip()
            try:
                num = float(s)
                if num > 0:
                    return num / 1000.0 if num > 1e11 else num
            except Exception:
                pass
            try:
                return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
            except Exception:
                pass
    return None


def is_vps(d):
    ts = get_ts(d)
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
    all_closed, opened = [], []
    valid = {"BUY", "SELL", "LONG", "SHORT", "OVERWEIGHT", "UNDERWEIGHT"}
    for x in all_ledger_items(raw):
        act = str(x.get("action") or x.get("decision") or x.get("side") or "").upper()
        if act not in valid:
            continue
        st = str(x.get("status", "")).upper()
        is_c = bool(x.get("exit_time") or x.get("closed_at") or x.get("exit_price") or x.get("outcome_price") or st in ("CLOSED", "SCORED", "MEASURED", "DONE"))
        if is_c:
            all_closed.append(x)
        elif is_vps(x):
            opened.append(x)
    vps_closed = [x for x in all_closed if is_vps(x)]
    return all_closed, vps_closed, opened


_DEC_CACHE = {"ts": 0.0, "data": []}

def parse_decisions():
    import datetime, json, re, subprocess, time
    from pathlib import Path

    if time.time() - _DEC_CACHE["ts"] < 3.0 and _DEC_CACHE["data"]:
        return _DEC_CACHE["data"]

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
            ["journalctl", "-u", "hl-live", "-n", "3000", "--no-pager"],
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
                rsn_txt = f"[{ts}] {r_m.group(2).strip()}" if ts else r_m.group(2).strip()
                reasons_by_sym[sym] = rsn_txt
                if sym in last_idx_by_sym:
                    idx = last_idx_by_sym[sym]
                    if "Chưa có phân tích" in out[idx]["reason"]:
                        out[idx]["reason"] = rsn_txt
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
                veto_m = re.match(r"^->\s*(?:DOWNGRADE TO HOLD|VETO|REJECT\w*|BLOCK\w*|SKIP\w*)\s*(?:\((.+)\)|:\s*(.+))?$", msg, re.I)
                if veto_m:
                    veto = (veto_m.group(1) or veto_m.group(2) or msg[2:]).strip()
                    idx = last_idx_by_key.get((pending_num, pending_sym), last_idx_by_sym.get(pending_sym))
                    if idx is not None:
                        pd = str(out[idx]["decision"])
                        out[idx]["decision"] = f"HOLD <- {pd}"
                        sr = "BUY (LONG)" if pd.startswith(("BUY", "LONG")) else ("SELL (SHORT)" if pd.startswith(("SELL", "SHORT")) else "")
                        if sr and (pending_sym, sr) in prev_rsn:
                            side_rsn[(pending_sym, sr)] = prev_rsn[(pending_sym, sr)]
                        out[idx]["reason"] = f"{out[idx]['reason']}\n[Chốt chặn]: {veto}"
                    else:
                        tag = f"#{pending_num} {pending_sym} ({pending_ts})" if pending_ts else f"#{pending_num} {pending_sym}"
                        out.append({"symbol": tag, "decision": "HOLD (VETO)", "price": "-", "reason": veto})
                    pending_sym = None
                    continue

                act_m = re.match(r"^->\s*(BUY|SELL|LONG|SHORT|HOLD|SKIP)\b(?:\s*\(([^)]*)\)|\s*[:\-]\s*(.+))?", msg, re.I)
                if act_m:
                    act = act_m.group(1).upper()
                    meta = (act_m.group(2) or act_m.group(3) or "").strip()
                    px_m = re.search(r"(?:live_px|px|price)=([0-9.]+)", meta, re.I)
                    px = px_m.group(1) if px_m else "-"
                    rsn = reasons_by_sym.get(pending_sym, "Chưa có phân tích chi tiết từ Hội đồng")
                    sn = "BUY (LONG)" if act in ("BUY", "LONG") else ("SELL (SHORT)" if act in ("SELL", "SHORT") else "")
                    if sn:
                        prev_rsn[(pending_sym, sn)] = side_rsn.get((pending_sym, sn))
                        side_rsn[(pending_sym, sn)] = rsn
                    tag = f"#{pending_num} {pending_sym} ({pending_ts})" if pending_ts else f"#{pending_num} {pending_sym}"
                    out.append({
                        "symbol": tag,
                        "decision": f"{act} ({meta})" if meta else act,
                        "price": px,
                        "reason": rsn,
                    })
                    idx = len(out) - 1
                    last_idx_by_key[(pending_num, pending_sym)] = idx
                    last_idx_by_sym[pending_sym] = idx
                    pending_sym = None
                    continue

            if pending_sym:
                gap += 1
                if gap > 5:
                    pending_sym = None
    except Exception as e:
        out.append({"symbol": "SYSTEM", "decision": "ERR", "price": "-", "reason": str(e)})

    lp = Path("/root/bot/paper-ledger-hl/ledger.json")
    if lp.exists():
        try:
            now_dt = datetime.datetime.now()
            today_iso = now_dt.date().isoformat()
            today_start_ts = datetime.datetime.combine(now_dt.date(), datetime.time.min).timestamp()
            doc = json.loads(lp.read_text(encoding="utf-8"))

            open_pos_list = []
            has_open_bucket = False
            if isinstance(doc, dict):
                for pk in ("open_positions", "positions"):
                    if pk in doc:
                        has_open_bucket = True
                        val = doc.get(pk)
                        if isinstance(val, list):
                            open_pos_list.extend([x for x in val if isinstance(x, dict)])
                        elif isinstance(val, dict):
                            for k_sym, v_pos in val.items():
                                if isinstance(v_pos, dict):
                                    item = dict(v_pos)
                                    item.setdefault("symbol", k_sym)
                                    open_pos_list.append(item)

            trades_list = doc.get("trades", []) if isinstance(doc, dict) else (doc if isinstance(doc, list) else [])

            def fmt_px(v):
                try:
                    return f"{float(v):.8g}"
                except Exception:
                    return str(v) if v not in (None, "") else "-"

            def get_side(t):
                for k in ("side", "direction", "dir", "action", "pos_side", "order_side", "type", "signal", "pos"):
                    v = str(t.get(k) or "").strip().upper()
                    if v in ("B", "BUY", "LONG", "1", "+1") or "LONG" in v or "BUY" in v:
                        return "BUY (LONG)"
                    if v in ("A", "S", "SELL", "SHORT", "-1") or "SHORT" in v or "SELL" in v:
                        return "SELL (SHORT)"
                for k in ("size", "qty", "amount", "contracts"):
                    v = t.get(k)
                    if isinstance(v, (int, float)) and v != 0:
                        return "BUY (LONG)" if v > 0 else "SELL (SHORT)"
                return "BUY/SELL"

            def is_from_today(t):
                for v in t.values():
                    if isinstance(v, str) and today_iso in v:
                        return True
                for k in ("closed_ts", "close_ts", "exit_ts", "opened_ts", "open_ts", "entry_ts", "ts", "timestamp", "time", "close_time", "exit_time"):
                    v = t.get(k)
                    if isinstance(v, (int, float)) and v > 1e8:
                        sec = v / 1000.0 if v > 1e11 else float(v)
                        if sec >= today_start_ts:
                            return True
                return False

    def _parse_any_ts(t, prefer_close=True):
        from datetime import datetime as _dt, timezone as _tz, timedelta as _td
        close_keys = ("closed_ts", "close_ts", "exit_ts", "closed_at", "close_time", "exit_time", "closed_at_iso", "exit_at", "updated_at")
        open_keys = ("opened_ts", "open_ts", "entry_ts", "opened_at", "open_time", "entry_time", "opened_at_iso", "created_at", "timestamp", "time", "ts")
        keys = (close_keys + open_keys) if prefer_close else (open_keys + close_keys)
        candidates = [t.get(k) for k in keys if t.get(k) not in (None, "")]
        for k, v in t.items():
            kl = str(k).lower()
            if any(w in kl for w in ("close", "exit", "time", "ts", "_at", "date")):
                candidates.append(v)
        for v in candidates:
            if isinstance(v, (int, float)) and not isinstance(v, bool) and v > 1e8:
                return v / 1000.0 if v > 1e11 else float(v)
            if isinstance(v, str) and len(v.strip()) >= 8:
                s = v.strip()
                try:
                    num = float(s)
                    if num > 1e8:
                        return num / 1000.0 if num > 1e11 else num
                except ValueError:
                    pass
                try:
                    dt = _dt.fromisoformat(s.replace("Z", "+00:00"))
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=_tz.utc)
                    return dt.timestamp()
                except ValueError:
                    pass
        return 0.0

    def fmt_ts(t, prefer_close=True):
        from datetime import datetime as _dt, timezone as _tz, timedelta as _td
        sec = _parse_any_ts(t, prefer_close=prefer_close)
        if sec > 0:
            return _dt.fromtimestamp(sec, tz=_tz(_td(hours=7))).strftime("%d/%m %H:%M")
        return ""

    for t in open_pos_list:
        sym = str(t.get("symbol") or t.get("pair") or t.get("coin") or "?").replace("-", "/").upper()
        ep = fmt_px(t.get("entry_price") or t.get("entry_px") or t.get("entry") or t.get("avg_price"))
        ot = fmt_ts(t, prefer_close=False)
        pnl = t.get("unrealized_pnl") if t.get("unrealized_pnl") is not None else t.get("pnl")
        pnl_s = f" | PnL={float(pnl):+.2f}$" if isinstance(pnl, (int, float)) else ""
        orig = t.get("entry_reason") or t.get("reason") or side_rsn.get((sym, get_side(t))) or f"Đã khớp {get_side(t)} @ {ep}"
        out.append({
            "symbol": f"[DANG MO - OPEN] {sym}" + (f" ({ot})" if ot else ""),
            "decision": f"{get_side(t)} | ENTRY={ep}{pnl_s}",
            "price": ep,
            "reason": f"Lý do mở lệnh: {orig}",
        })

    closed_only = [
        t for t in trades_list
        if isinstance(t, dict) and str(t.get("status") or t.get("state") or "").upper() != "OPEN"
    ]
    closed_sorted = [
        t for _, t in sorted(
            enumerate(closed_only),
            key=lambda item: (_parse_any_ts(item[1], prefer_close=True), item[0]),
        )
    ]
    for t in closed_sorted[-3:]:
        try:
            sym = str(t.get("symbol") or t.get("pair") or t.get("coin") or "?").replace("-", "/").upper()
            ep = fmt_px(t.get("entry_price") or t.get("entry_px") or t.get("entry") or t.get("price"))
            xp = fmt_px(t.get("exit_price") or t.get("exit_px") or t.get("close_price"))
            pnl_pct = t.get("pnl_pct")
            pnl_usd = t.get("pnl_usd") if t.get("pnl_usd") is not None else t.get("realized_pnl") if t.get("realized_pnl") is not None else t.get("pnl")
            pnl_parts = []
            if isinstance(pnl_pct, (int, float)) and not isinstance(pnl_pct, bool):
                pnl_parts.append(f"{float(pnl_pct):+.2f}%")
            if isinstance(pnl_usd, (int, float)) and not isinstance(pnl_usd, bool):
                pnl_parts.append(f"{float(pnl_usd):+.2f}$")
            pnl_s = f" | PnL={' / '.join(pnl_parts)}" if pnl_parts else ""
            exit_s = f" -> EXIT={xp}" if xp != "-" else ""
            ts_show = fmt_ts(t, prefer_close=True)
            lbl = f"DA CHOT {ts_show}" if ts_show else "DA CHOT"
            orig = t.get("entry_reason") or t.get("reason") or side_rsn.get((sym, get_side(t))) or ""
            ex = t.get("exit_reason") or ""
            rsn = f"Lý do chốt: {ex}\nLý do mở gốc: {orig}" if (ex and orig and ex != orig) else (ex or orig or "Lệnh đã chốt")
            out.append({
                "symbol": f"[{lbl}] {sym}",
                "decision": f"{get_side(t)} | ENTRY={ep}{exit_s}{pnl_s}",
                "price": ep,
                "reason": str(rsn),
            })
        except Exception:
            pass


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
            return raw_r if side in ("BUY", "LONG", "OVERWEIGHT") else -raw_r
    except Exception:
        pass
    return 0.0


def render_home(scope="vps"):
    all_closed, vps_closed, opened = parse_ledger()
    target_closed = vps_closed if scope == "vps" else all_closed
    decs = parse_decisions()
    live_ok = is_alive("tradingagents_paper")
    watch_ok = is_alive("watch_reversals")
    vn_now = datetime.now(timezone(timedelta(hours=7))).strftime("%H:%M:%S")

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
            open_html += f"<div style='display:flex;justify-content:space-between;padding:8px 0;border-bottom:1px solid #21262d'><b>{sym} <span style='color:#58a6ff'>{side}</span></b><span>Entry: {ent}</span></div>"

    sig_html = ""
    for d in decs[-10:][::-1]:
        sym = html.escape(str(d.get("symbol") or d.get("pair") or "?"))
        act = html.escape(str(d.get("decision") or d.get("action") or "HOLD").upper())
        px = html.escape(str(d.get("price") or d.get("entry") or d.get("mid") or "-"))
        conf = d.get("confidence")
        conf_s = f"{float(conf)*100:.0f}%" if isinstance(conf, (int, float)) and conf <= 1 else (f"{conf}%" if conf is not None else "--")
        rsn_raw = get_reason(d) or "HOLD tại vòng lọc / Hội đồng"
        rsn = html.escape(rsn_raw[:180])
        bg = "#1f6feb" if act in ("BUY", "LONG") else ("#da3633" if act in ("SELL", "SHORT") else "#30363d")
        sig_html += (
            f"<div style='padding:8px 0;border-bottom:1px solid #21262d'>"
            f"<div style='display:flex;justify-content:space-between;align-items:center'>"
            f"<div><b>{sym}</b> <span style='background:{bg};color:#fff;padding:2px 7px;border-radius:6px;font-size:12px'>{act}</span> <span style='color:#8b949e;font-size:12px'>@{px}</span></div>"
            f"<span style='color:#8b949e;font-size:13px'>Conf: {html.escape(conf_s)}</span></div>"
            f"<div style='color:#8b949e;font-size:12px;margin-top:4px'>{rsn}</div></div>"
        )
    if not sig_html:
        sig_html = "<div style='color:#8b949e;text-align:center;padding:12px'>Chưa có quyết định Hội đồng nào ngoài nhịp quét nền.</div>"

    def _close_ts(t):
        close_keys = ("closed_ts", "close_ts", "exit_ts", "closed_at", "close_time", "exit_time", "closed_at_iso", "exit_at", "updated_at")
        open_keys = ("opened_ts", "open_ts", "entry_ts", "opened_at", "open_time", "entry_time", "opened_at_iso", "created_at", "timestamp", "time", "ts")
        candidates = [t.get(k) for k in (close_keys + open_keys) if t.get(k) not in (None, "")]
        for k, v in t.items():
            kl = str(k).lower()
            if any(w in kl for w in ("close", "exit", "time", "ts", "_at", "date")):
                candidates.append(v)
        for v in candidates:
            if isinstance(v, (int, float)) and not isinstance(v, bool) and v > 1e8:
                return v / 1000.0 if v > 1e11 else float(v)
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

    vn_tz = timezone(timedelta(hours=7))
    sorted_closed = [
        t for _, t in sorted(
            enumerate(target_closed),
            key=lambda item: (_close_ts(item[1]), item[0]),
            reverse=True,
        )
    ]
    hist_html = ""
    for t in sorted_closed[:10]:
        sym = html.escape(str(t.get("symbol") or t.get("pair") or "?"))
        side = html.escape(str(t.get("side") or t.get("direction") or t.get("action") or "").upper())
        rsn = html.escape(str(t.get("exit_reason") or t.get("close_reason") or get_reason(t) or "-"))
        ts_num = _close_ts(t)
        ts_str = datetime.fromtimestamp(ts_num, tz=vn_tz).strftime("%d/%m %H:%M") if ts_num > 0 else ""
        ts_div = f"<div style='color:#8b949e;font-size:11px;margin-top:2px'>{ts_str}</div>" if ts_str else ""
        tag = "<span style='background:#12263a;color:#58a6ff;padding:1px 5px;border-radius:4px;font-size:10px'>VPS</span>" if is_vps(t) else "<span style='background:#21262d;color:#8b949e;padding:1px 5px;border-radius:4px;font-size:10px'>Cũ</span>"
        p = fmt_pnl(t)
        col = "#3fb950" if p > 0 else ("#f85149" if p < 0 else "#8b949e")
        hist_html += f"<tr style='border-bottom:1px solid #21262d'><td style='padding:8px 4px'><b>{sym}</b> {side}<div>{tag}</div>{ts_div}</td><td style='padding:8px 4px;color:#8b949e'>{rsn}</td><td style='padding:8px 4px;text-align:right;color:{col};font-weight:bold'>{p:+.2f}%</td></tr>"

    if not hist_html:
        hist_html = "<tr><td colspan='3' style='color:#8b949e;text-align:center;padding:12px'>Sổ cái chưa có lệnh đóng nào.</td></tr>"

    s_scan = ("Đang quét", "#132e21", "#3fb950") if live_ok else ("Nghỉ giữa nhịp", "#21262d", "#8b949e")
    s_watch = ("Đang trực 24/7", "#12263a", "#58a6ff") if watch_ok else ("ĐÃ TẮT", "#341a1a", "#f85149")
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
      <span style='background:#132e21;color:#3fb950;padding:4px 10px;border-radius:12px;font-size:12px'>{len(decs)} quyết định</span>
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

  <div style='background:#161b22;border:1px solid #30363d;border-radius:12px;padding:12px'>
    <b style='color:#8b949e;font-size:12px'>QUYẾT ĐỊNH HỘI ĐỒNG & BRIDGE GẦN NHẤT</b>
    <div style='margin-top:8px'>{sig_html}</div>
  </div>
</div></div><script>let ar=localStorage.getItem('ar')!=='0';function updBtn(){{let b=document.getElementById('ar-btn');if(b){{b.textContent=ar?'Auto: 5s':'Tam dung';b.style.color=ar?'#3fb950':'#8b949e';b.style.borderColor=ar?'#3fb950':'#30363d';}}}}function toggleAR(){{ar=!ar;localStorage.setItem('ar',ar?'1':'0');updBtn();}}updBtn();setInterval(async()=>{{if(!ar||document.hidden)return;try{{let r=await fetch(location.href,{{cache:'no-store'}});if(!r.ok)return;let d=new DOMParser().parseFromString(await r.text(),'text/html');let a=document.getElementById('app'),n=d.getElementById('app');if(a&&n)a.innerHTML=n.innerHTML;}}catch(e){{}}}},5000);</script></body></html>"""


class H(SimpleHTTPRequestHandler):
    def send_html(self, body):
        if False:
            body = body.replace("</body>", "<script>\n(function(){\n  if (window.__hlAutoInit) return;\n  window.__hlAutoInit = true;\n  let ar = localStorage.getItem('ar') !== '0';\n  function updBtn(){\n    let b = document.getElementById('ar-btn');\n    if (b){\n      b.textContent = ar ? 'Auto: 5s' : 'Tam dung';\n      b.style.color = ar ? '#3fb950' : '#8b949e';\n      b.style.borderColor = ar ? '#3fb950' : '#30363d';\n    }\n  }\n  window.toggleAR = function(){\n    ar = !ar;\n    localStorage.setItem('ar', ar ? '1' : '0');\n    updBtn();\n  };\n  updBtn();\n  setInterval(async () => {\n    if (!ar || document.hidden) return;\n    try {\n      let r = await fetch(location.href, {cache: 'no-store'});\n      if (!r.ok) return;\n      let d = new DOMParser().parseFromString(await r.text(), 'text/html');\n      let a = document.getElementById('app'), n = d.getElementById('app');\n      if (a && n) {\n        a.innerHTML = n.innerHTML;\n      } else if (d.body && document.body) {\n        let sy = window.scrollY;\n        document.body.innerHTML = d.body.innerHTML;\n        updBtn();\n        window.scrollTo(0, sy);\n      }\n    } catch (e) {}\n  }, 5000);\n})();\n</script></body>", 1)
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
                decs = parse_decisions()[-50:][::-1]
                open_out, trades_out, holds_out = [], [], []
                for x in decs:
                    act = str(x.get("decision") or x.get("action") or "HOLD").upper()
                    raw_act = str(x.get("action") or x.get("raw") or "").upper()
                    sym = x.get("symbol") or x.get("pair") or "?"
                    px = x.get("price") or x.get("entry") or x.get("mid") or "-"
                    rsn = (get_reason(x) or "HOLD tai vong loc / Hoi dong").replace("$", "").replace("\\text{", "").replace("_{", "").replace("}", "").replace("\\", "")
                    if act.startswith("BUY/SELL"):
                        continue
                    if ("DA CHOT HOM NAY" in sym) or ("HOLD" in act) or ("SKIP" in act) or (raw_act in ("HOLD", "SKIP")):
                        holds_out.append(f"[{act}] {sym} | Gia xet: {px}\nLy do: {rsn}\n" + "-" * 40)
                    elif ("DANG MO - OPEN" in act) or ("DANG MO - OPEN" in sym):
                        open_out.append(f"[{act}] {sym} | Gia xet: {px}\nLy do: {rsn}\n" + "-" * 40)
                    else:
                        trades_out.append(f"[{act}] {sym} | Gia xet: {px}\nLy do: {rsn}\n" + "-" * 40)
                sections = []
                if open_out:
                    sections.append(f"=== VI THE DANG MO ({len(open_out)} LENH) ===\n" + "\n".join(open_out))
                if trades_out:
                    sections.append("=== DE XUAT BUY / SELL TU HOI DONG ===\n" + "\n".join(trades_out))
                if holds_out:
                    sections.append("=== LENH CHOT & TIN HIEU HOLD / SKIP ===\n" + "\n".join(holds_out))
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
            return self.send_html(f"<!doctype html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'></head><body style='margin:0;background:#0d1117;color:#c9d1d9;font-family:monospace'>{NAV}<div id='app'><pre style='padding:12px;white-space:pre-wrap;font-size:12px'>{html.escape(txt)}</pre></div><script>let ar=localStorage.getItem('ar')!=='0';function updBtn(){{let b=document.getElementById('ar-btn');if(b){{b.textContent=ar?'Auto: 5s':'Tam dung';b.style.color=ar?'#3fb950':'#8b949e';b.style.borderColor=ar?'#3fb950':'#30363d';}}}}function toggleAR(){{ar=!ar;localStorage.setItem('ar',ar?'1':'0');updBtn();}}updBtn();setInterval(async()=>{{if(!ar||document.hidden)return;try{{let r=await fetch(location.href,{{cache:'no-store'}});if(!r.ok)return;let d=new DOMParser().parseFromString(await r.text(),'text/html');let a=document.getElementById('app'),n=d.getElementById('app');if(a&&n)a.innerHTML=n.innerHTML;}}catch(e){{}}}},5000);</script></body></html>")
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


with ThreadedHTTPServer(("100.100.154.100",8080),H) as s:
    s.serve_forever()
