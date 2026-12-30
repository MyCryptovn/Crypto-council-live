#!/usr/bin/env python3
"""
Daily Auditor cho hệ thống Hyperliquid Paper Trading (Gate -> Council -> Watch).
- Chế độ mặc định: Tính toán toàn bộ KPI bằng Python (0 token) + gọi Gemini 1 lần duy nhất để chẩn đoán điểm nghẽn.
- Chế độ --no-ai: Chỉ chạy phân tích Python (0 token), dùng kiểm tra nhanh bất kỳ lúc nào trong ngày.
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import re
import subprocess
import time
import urllib.request
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any

BOT_ROOT = Path("/root/bot")
DATA_DIR = BOT_ROOT / "data"
VN_TZ = timezone(timedelta(hours=7))


def load_env(env_path: Path = BOT_ROOT / ".env") -> None:
    if not env_path.exists():
        return
    for raw in env_path.read_text(encoding="utf-8", errors="ignore").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k = k.strip()
        v = v.strip().strip('"').strip("'")
        if k and k not in os.environ:
            os.environ[k] = v


def fetch_hl_mids() -> dict[str, float]:
    try:
        payload = json.dumps({"type": "allMids"}).encode("utf-8")
        req = urllib.request.Request(
            "https://api.hyperliquid.xyz/info",
            data=payload,
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=4.0) as resp:
            raw = json.loads(resp.read().decode("utf-8"))
        return {k: float(v) for k, v in raw.items() if v is not None}
    except Exception:
        return {}


def load_closed_trades(hours: int = 24) -> list[dict[str, Any]]:
    cutoff = time.time() - hours * 3600
    candidates = [
        BOT_ROOT / "ledger.json",
        DATA_DIR / "ledger.json",
    ]
    for pattern in ["paper-ledger-hl/*.json", "paper_ledger/*.json", "data/*.json"]:
        candidates.extend(Path(p) for p in glob.glob(str(BOT_ROOT / pattern)))

    trades: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    for path in candidates:
        if not path.exists() or not path.is_file():
            continue
        try:
            obj = json.loads(path.read_text(encoding="utf-8", errors="ignore"))
        except Exception:
            continue

        items: list[dict[str, Any]] = []
        if isinstance(obj, list):
            items = [x for x in obj if isinstance(x, dict)]
        elif isinstance(obj, dict):
            for key in ("closed_trades", "trades", "history", "closed", "positions"):
                if isinstance(obj.get(key), list):
                    items.extend(x for x in obj[key] if isinstance(x, dict))

        for t in items:
            status = str(t.get("status", "")).upper()
            if status and status not in ("CLOSED", "CLOSE", "DONE", "SETTLED"):
                continue
            pnl = t.get("pnl_pct")
            if pnl is None:
                pnl = t.get("realized_pnl_pct")
            if pnl is None:
                continue

            ts = 0.0
            for tk in ("closed_at", "close_ts", "exit_ts", "ts", "updated_at", "t0"):
                val = t.get(tk)
                if isinstance(val, (int, float)) and val > 1e9:
                    ts = val / 1000.0 if val > 1e12 else float(val)
                    break
                if isinstance(val, str) and "T" in val:
                    try:
                        ts = datetime.fromisoformat(val.replace("Z", "+00:00")).timestamp()
                        break
                    except Exception:
                        pass
            if ts > 0 and ts < cutoff:
                continue

            uid = f"{t.get('symbol') or t.get('coin')}_{ts}_{pnl}"
            if uid in seen_ids:
                continue
            seen_ids.add(uid)
            trades.append(t)

    return trades


def read_journal_logs(hours: int = 24) -> str:
    try:
        cmd = [
            "journalctl",
            "-u", "hl-live",
            "-u", "hl-watch",
            "--since", f"{hours} hours ago",
            "--no-pager",
            "-o", "cat",
        ]
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=8)
        return res.stdout or ""
    except Exception:
        return ""


def parse_hold_and_veto_events(logs: str, mids: dict[str, float]) -> dict[str, Any]:
    veto_counts: dict[str, int] = {}
    hold_samples: list[dict[str, Any]] = []

    veto_re = re.compile(r"(VETO:[^\n]+|REJECT_[A-Z0-9_]+|STOP_HUNT_TRAP|SPOOF_WALL_[A-Z]+|MM_WASH_CHURN)")
    for m in veto_re.finditer(logs):
        tag = m.group(1).split("(")[0].split(":")[0].strip()
        veto_counts[tag] = veto_counts.get(tag, 0) + 1

    # Bắt các kèo bị chặn từ quyết định BUY/SELL -> HOLD để kiểm tra xem chặn đúng hay chặn oan
    blocked_re = re.compile(
        r"\[HOLD\s*<-\s*(BUY|SELL)[^\]]*\]\s*#?\d*\s*([A-Z0-9]+)/USD[^\n]*Gia xet:\s*([0-9.]+)",
        re.IGNORECASE,
    )
    for m in blocked_re.finditer(logs):
        side = m.group(1).upper()
        coin = m.group(2).upper()
        px_ref = float(m.group(3))
        px_now = mids.get(coin)
        if not px_now or px_ref <= 0:
            continue
        move_pct = (px_now - px_ref) / px_ref * 100.0
        fav_move = move_pct if side == "BUY" else -move_pct
        verdict = "NEUTRAL"
        if fav_move >= 1.0:
            verdict = "MISSED_WINNER"   # Chặn oan kèo ngon (>= +1.0% giá gốc = +3% ở 3x)
        elif fav_move <= -0.8:
            verdict = "SAVED_LOSS"      # Cứu thua chuẩn (giá đi ngược >= 0.8%)
        hold_samples.append({
            "coin": coin,
            "blocked_side": side,
            "px_ref": px_ref,
            "px_now": px_now,
            "fav_move_pct": round(fav_move, 2),
            "verdict": verdict,
        })

    missed = sum(1 for x in hold_samples if x["verdict"] == "MISSED_WINNER")
    saved = sum(1 for x in hold_samples if x["verdict"] == "SAVED_LOSS")
    return {
        "veto_reason_counts": dict(sorted(veto_counts.items(), key=lambda kv: -kv[1])[:12]),
        "evaluated_blocked_signals": len(hold_samples),
        "saved_losses_count": saved,
        "missed_winners_count": missed,
        "samples": hold_samples[-10:],
    }


def analyze_three_layers(trades: list[dict[str, Any]], logs: str, mids: dict[str, float]) -> dict[str, Any]:
    total = len(trades)
    wins = 0
    losses = 0
    total_pnl = 0.0
    exit_breakdown: dict[str, dict[str, Any]] = {}

    # Phân tách trách nhiệm 3 tầng
    wrong_direction_trades = []   # Lỗi Gate / Hội đồng: vào lệnh không xanh nổi (peak < +1.0%)
    watch_leaked_trades = []      # Gate/Hội đồng chọn đúng sóng (peak >= +2.5%) nhưng Watch chốt non hoặc để tụt lãi

    for t in trades:
        coin = str(t.get("symbol") or t.get("coin") or "?").replace("/USD", "")
        side = str(t.get("side") or t.get("direction") or "?").upper()
        pnl = float(t.get("pnl_pct") or t.get("realized_pnl_pct") or 0.0)
        reason_raw = str(t.get("close_reason") or t.get("exit_reason") or t.get("reason") or "UNKNOWN")
        reason_tag = reason_raw.split()[0]

        peak = t.get("peak_pnl_pct")
        if peak is None:
            m_pk = re.search(r"peak=([+-]?[0-9.]+)%", reason_raw)
            peak = float(m_pk.group(1)) if m_pk else max(pnl, 0.0)
        else:
            peak = float(peak)

        total_pnl += pnl
        if pnl > 0:
            wins += 1
        else:
            losses += 1

        eb = exit_breakdown.setdefault(reason_tag, {"count": 0, "pnl_sum": 0.0, "avg_peak": 0.0})
        eb["count"] += 1
        eb["pnl_sum"] = round(eb["pnl_sum"] + pnl, 2)
        eb["avg_peak"] = round(eb["avg_peak"] + peak, 2)

        if pnl < 0 and peak < 1.0:
            wrong_direction_trades.append({"coin": coin, "side": side, "pnl": round(pnl, 2), "peak": round(peak, 2), "exit": reason_tag})
        if peak >= 2.5 and (pnl < 0 or (peak - pnl) >= 3.0):
            watch_leaked_trades.append({"coin": coin, "side": side, "pnl": round(pnl, 2), "peak": round(peak, 2), "exit": reason_tag})

    for eb in exit_breakdown.values():
        if eb["count"] > 0:
            eb["avg_peak"] = round(eb["avg_peak"] / eb["count"], 2)

    hold_veto_stats = parse_hold_and_veto_events(logs, mids)
    win_rate = round((wins / total * 100.0), 1) if total > 0 else 0.0

    # Chấm điểm sơ bộ điểm yếu nằm ở đâu
    primary_bottleneck = "CHƯA ĐỦ MẪU (< 5 LỆNH)"
    if total >= 3:
        if len(wrong_direction_trades) > len(watch_leaked_trades) and win_rate < 45.0:
            primary_bottleneck = "GATE & HỘI ĐỒNG (Vào sai chiều / dính nhiễu vi mô)"
        elif len(watch_leaked_trades) >= len(wrong_direction_trades) and len(watch_leaked_trades) > 0:
            primary_bottleneck = "WATCH (Vào đúng sóng nhưng chốt non hoặc nhả ngược lãi)"
        elif hold_veto_stats["missed_winners_count"] > hold_veto_stats["saved_losses_count"] + 2:
            primary_bottleneck = "GATE / CHỐT CHẶN QUÁ CHẶT (Bỏ lỡ nhiều sóng đẹp)"
        else:
            primary_bottleneck = "CÂN BẰNG ỔN ĐỊNH"

    return {
        "generated_at_vn": datetime.now(VN_TZ).strftime("%Y-%m-%d %H:%M:%S"),
        "summary_24h": {
            "total_closed": total,
            "wins": wins,
            "losses": losses,
            "win_rate_pct": win_rate,
            "net_pnl_pct": round(total_pnl, 2),
            "primary_bottleneck": primary_bottleneck,
        },
        "layer_1_gate_filter": hold_veto_stats,
        "layer_2_council_entry": {
            "wrong_direction_count": len(wrong_direction_trades),
            "wrong_direction_examples": wrong_direction_trades[-5:],
        },
        "layer_3_watch_exit": {
            "exit_reasons": exit_breakdown,
            "leaked_profit_count": len(watch_leaked_trades),
            "leaked_profit_examples": watch_leaked_trades[-5:],
        },
    }


def call_gemini_single_audit(scorecard: dict[str, Any]) -> str:
    api_key = os.environ.get("GEMINI_API_KEY") or os.environ.get("GOOGLE_API_KEY")
    if not api_key:
        return "⚠️ Không tìm thấy GEMINI_API_KEY trong /root/bot/.env — chỉ xuất báo cáo thống kê Python."

    prompt = (
        "Bạn là kiến trúc sư kiểm toán hệ thống giao dịch tự động Hyperliquid (đòn bẩy 3x, Hard SL -6%, "
        "chốt hòa vốn khi peak >= +2.5% về +0.35%). Dưới đây là dữ liệu thực tế 24h qua của 3 tầng "
        "(Gate -> Hội đồng -> Watch):\n\n"
        f"{json.dumps(scorecard, ensure_ascii=False, indent=2)}\n\n"
        "Hãy viết báo cáo kiểm toán ngắn gọn bằng tiếng Việt (tối đa 250 từ) theo đúng 3 mục:\n"
        "1. KẾT LUẬN ĐIỂM NGHẼN: Chỉ rõ % nguyên nhân thua/lỡ kèo đang nằm ở Gate, Hội đồng hay Watch.\n"
        "2. ĐÁNH GIÁ CHỐT CHẶN: Nhận xét xem bộ lọc VETO/HOLD đang cứu thua tốt hay chặn oan kèo ngon.\n"
        "3. ĐỀ XUẤT TINH CHỈNH CỤ THỂ (TỐI ĐA 2 THAM SỐ): Ghi rõ tham số nào cần chỉnh từ bao nhiêu sang bao nhiêu để tôi duyệt trước khi sửa trên GitHub."
    )

    for model in ("gemini-3.5-flash", "gemini-3.8-flash", "gemini-2.5-flash", "gemini-2.5-flash-lite"):
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent?key={api_key}"
        body = {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"temperature": 0.2, "maxOutputTokens": 900},
        }
        try:
            req = urllib.request.Request(
                url,
                data=json.dumps(body).encode("utf-8"),
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=20.0) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            text = data["candidates"][0]["content"]["parts"][0]["text"].strip()
            if text:
                return f"[Model: {model}]\n{text}"
        except Exception as exc:
            last_err = str(exc)
    return f"⚠️ Không gọi được Gemini ({last_err}) — xem số liệu Python bên trên."


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--hours", type=int, default=24, help="Số giờ dữ liệu cần tổng kết")
    parser.add_argument("--no-ai", action="store_true", help="Chạy thuần Python (0 token)")
    args = parser.parse_args()

    load_env()
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    mids = fetch_hl_mids()
    trades = load_closed_trades(hours=args.hours)
    logs = read_journal_logs(hours=args.hours)
    scorecard = analyze_three_layers(trades, logs, mids)

    ai_commentary = (
        "(Chế độ --no-ai: 0 token)"
        if args.no_ai
        else call_gemini_single_audit(scorecard)
    )

    report_md = (
        f"=== BAO CAO KIEM TOAN HE THONG ({scorecard['generated_at_vn']} VN) ===\n"
        f"- Tong lenh dong ({args.hours}h): {scorecard['summary_24h']['total_closed']} "
        f"(Thang: {scorecard['summary_24h']['wins']} | Thua: {scorecard['summary_24h']['losses']} | "
        f"Winrate: {scorecard['summary_24h']['win_rate_pct']}% | Net PnL: {scorecard['summary_24h']['net_pnl_pct']:+.2f}%)\n"
        f"- Diem nghen chinh: {scorecard['summary_24h']['primary_bottleneck']}\n"
        f"- Tang 1 (Gate/VETO): Cuu thua={scorecard['layer_1_gate_filter']['saved_losses_count']} | "
        f"Chan oan={scorecard['layer_1_gate_filter']['missed_winners_count']} | "
        f"Top ly do chan: {scorecard['layer_1_gate_filter']['veto_reason_counts']}\n"
        f"- Tang 2 (Hoi dong - Vao sai chieu): {scorecard['layer_2_council_entry']['wrong_direction_count']} lenh\n"
        f"- Tang 3 (Watch - Thoat lenh): {scorecard['layer_3_watch_exit']['exit_reasons']}\n\n"
        f"--- NHAN XET & DE XUAT TU AI AUDITOR ---\n{ai_commentary}\n"
    )

    (DATA_DIR / "daily_audit_latest.json").write_text(
        json.dumps({"scorecard": scorecard, "ai_commentary": ai_commentary}, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    (DATA_DIR / "daily_audit_latest.md").write_text(report_md, encoding="utf-8")
    print(report_md)


if __name__ == "__main__":
    main()
