from __future__ import annotations

import json
import os
import random
import re
import threading
import time
import urllib.error
import urllib.request
from typing import Any, Mapping

GOOGLE_INTERACTIONS_BASE_URL = "https://generativelanguage.googleapis.com/v1beta/interactions"
GEMINI_OPENAI_URL = "https://generativelanguage.googleapis.com/v1beta/openai/chat/completions"

DEFAULT_MODEL_CHAIN = (
    "gemini-3.5-flash-lite",
    "gemini-3.7-flash",
    "gemini-3.8-flash",
    "gemini-4-hydrogen",
)

# Bộ điều tiết khoảng cách tối thiểu giữa các request để tránh burst gây 503/429
_RATE_LOCK = threading.Lock()
_LAST_CALL_TS = 0.0


def _throttle_requests() -> None:
    """Giữ khoảng cách tối thiểu giữa 2 lần gọi API (mặc định 2.5s)."""
    global _LAST_CALL_TS
    min_interval = float(os.getenv("GEMINI_MIN_INTERVAL_SEC", "2.5"))
    if min_interval <= 0:
        return
    with _RATE_LOCK:
        now = time.monotonic()
        wait = (_LAST_CALL_TS + min_interval) - now
        if wait > 0:
            time.sleep(wait)
        _LAST_CALL_TS = time.monotonic()


def _get_model_chain() -> list[str]:
    custom = [
        os.getenv("CUSTOM_API_MODEL", "").strip(),
        os.getenv("TRADINGAGENTS_QUICK_THINK_LLM", "").strip(),
        os.getenv("TRADINGAGENTS_DEEP_THINK_LLM", "").strip(),
        os.getenv("GEMINI_MODEL", "").strip(),
        os.getenv("LLM_MODEL", "").strip()
    ]
    chain: list[str] = []
    for m in [*custom, *DEFAULT_MODEL_CHAIN]:
        if m and m not in chain:
            chain.append(m)
    return chain


GEMINI_NATIVE_BASE_URL = "https://generativelanguage.googleapis.com/v1beta/models"
LAST_MODEL_USED: str = ""


def _extract_native_text(data: Mapping[str, Any]) -> str:
    """Trích xuất nội dung văn bản từ phản hồi Native Gemini generateContent."""
    candidates = data.get("candidates") or []
    if not candidates or not isinstance(candidates[0], Mapping):
        return ""
    content = candidates[0].get("content") or {}
    parts = content.get("parts") or []
    texts: list[str] = []
    for part in parts:
        if isinstance(part, Mapping) and isinstance(part.get("text"), str):
            # Bỏ qua phần thought nếu model trả về block suy nghĩ riêng
            if not part.get("thought"):
                texts.append(part["text"])
    return "\n".join(texts).strip()


def _post_json(
    url: str,
    api_key: str,
    payload: Mapping[str, Any],
    timeout: float,
) -> dict[str, Any]:
    _throttle_requests()
    clean_key = (api_key or "").strip()
    body = json.dumps(dict(payload)).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "Connection": "close",
    }
    if "/openai/" in url:
        headers["Authorization"] = f"Bearer {clean_key}"
    else:
        headers["x-goog-api-key"] = clean_key

    req = urllib.request.Request(
        url,
        data=body,
        headers=headers,
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _call_single_model(
    model: str,
    system_prompt: str,
    user_prompt: str,
    api_key: str,
    timeout: float,
    temperature: float,
    thinking_level: str = "low",
) -> str:
    """Gọi trực tiếp Google Gemini Native REST API (generateContent), sẵn sàng cho Live."""
    global LAST_MODEL_USED

    native_url = f"{GEMINI_NATIVE_BASE_URL}/{model}:generateContent"
    payload: dict[str, Any] = {
        "systemInstruction": {
            "parts": [{"text": system_prompt}],
        },
        "contents": [
            {
                "role": "user",
                "parts": [{"text": user_prompt}],
            }
        ],
        "generationConfig": {
            "temperature": temperature,
            "maxOutputTokens": 2048,
        },
    }

    # Hỗ trợ thinkingConfig nếu model hỗ trợ (không gây lỗi với model thường)
    if os.getenv("GEMINI_ENABLE_THINKING", "0").strip() == "1":
        budget = 2048 if thinking_level == "high" else 512
        payload["generationConfig"]["thinkingConfig"] = {"thinkingBudget": budget}

    data = _post_json(native_url, api_key, payload, timeout=timeout)
    text = _extract_native_text(data)
    if text:
        LAST_MODEL_USED = f"{model}|google-native"
        print(f"MODEL OK: {model} via {LAST_MODEL_USED}")
        return text

    raise RuntimeError(f"Model {model} (Google Native) trả về nội dung rỗng: {str(data)[:200]}")

    
def _parse_retry_after(exc: urllib.error.HTTPError, attempt: int) -> float:
    """Đọc Retry-After từ server nếu có; nếu không thì dùng exponential backoff + jitter."""
    retry_after = exc.headers.get("Retry-After") if exc.headers else None
    if retry_after:
        try:
            val = float(retry_after.strip())
            if 0 < val <= 30:
                return val + random.uniform(0.2, 0.7)
        except ValueError:
            pass
    # 503 thường hết nghẽn sau 2-8s; không ngủ quá lâu làm treo bot
    base = 2.0 * (2**attempt)
    return min(base, 10.0) + random.uniform(0.3, 1.0)


def call_gemini_with_fallback(
    system_prompt: str,
    user_prompt: str,
    timeout: float = 20.0,
    temperature: float = 0.1,
    retries_per_model: int = 3,
    thinking_level: str = "low",
) -> str:
    """
    Gọi Gemini chống lỗi 503/429/timeout triệt để:
    - Điều tiết giãn cách request tránh burst.
    - Retry theo Retry-After hoặc exponential backoff + jitter.
    - Đóng socket mỗi request (Connection: close) tránh lỗi ngắt kết nối ngầm trên Android/Termux.
    - Tự động chuyển model dự phòng nếu model hiện tại nghẽn kéo dài.
    """
    api_key = (os.getenv("GOOGLE_API_KEY") or os.getenv("GEMINI_API_KEY") or "").strip()
    if not api_key:
        raise RuntimeError("Thiếu GOOGLE_API_KEY hoặc GEMINI_API_KEY trong biến môi trường.")

    models = _get_model_chain()
    last_err: Exception | None = None

    for model in models:
        for attempt in range(retries_per_model):
            try:
                return _call_single_model(
                    model=model,
                    system_prompt=system_prompt,
                    user_prompt=user_prompt,
                    api_key=api_key,
                    timeout=timeout,
                    temperature=temperature,
                    thinking_level=thinking_level,
                )
            except urllib.error.HTTPError as exc:
                err_body = ""
                try:
                    err_body = exc.read().decode("utf-8", errors="ignore")[:240]
                except Exception:
                    pass
                last_err = RuntimeError(f"HTTP {exc.code} ({model}): {err_body}")

                # Lỗi tên model / endpoint không hỗ trợ -> chuyển ngay sang model kế tiếp
                if exc.code in {404}:
                    break

                # Lỗi nghẽn tạm thời (503, 502, 504, 500) hoặc rate limit (429) -> retry có backoff
                if exc.code in {429, 500, 502, 503, 504}:
                    if attempt < retries_per_model - 1:
                        time.sleep(_parse_retry_after(exc, attempt))
                        continue
                    break

                raise last_err from exc
            except (urllib.error.URLError, TimeoutError, ValueError, RuntimeError) as exc:
                last_err = exc
                if attempt < retries_per_model - 1:
                    sleep_s = min(2.0 * (2**attempt), 10.0) + random.uniform(0.3, 0.9)
                    time.sleep(sleep_s)
                    continue
                break

    raise RuntimeError(f"Tất cả model Gemini đều thất bại. Lỗi cuối: {last_err}")


def _extract_action(raw_text: str) -> str:
    text = (raw_text or "").upper()
    m = re.search(r"FINAL[_\s-]*DECISION\s*[:=]\s*\**\s*(BUY|SELL|HOLD)\b", text)
    if m:
        return m.group(1)

    for line in reversed(text.splitlines()):
        clean = re.sub(r"[^A-Z\s:]", "", line).strip()
        if clean in {"BUY", "SELL", "HOLD"}:
            return clean
        m2 = re.search(r"\b(BUY|SELL|HOLD)\b\s*$", clean)
        if m2:
            return m2.group(1)

    return "HOLD"


def _extract_confidence(raw_text: str, decision: str) -> float:
    """Đọc CONFIDENCE: 0.xx từ phản hồi của Thẩm phán."""
    text = (raw_text or "").upper()
    m = re.search(r"CONFIDENCE\s*[:=]\s*\**\s*(0?\.\d+|1(?:\.0+)?|\d{2,3}\s*%)", text)
    if m:
        raw_val = m.group(1).replace("%", "").strip()
        try:
            val = float(raw_val)
            if val > 1.0:
                val = val / 100.0
            return round(max(0.0, min(0.98, val)), 4)
        except ValueError:
            pass
    return 0.72 if decision in {"BUY", "SELL"} else 0.50


def _call_judge_model(
    system_prompt: str,
    user_prompt: str,
    timeout: float = 15.0,
    temperature: float = 0.1,
) -> str:
    """Ưu tiên model suy luận sâu (gemini-3.5-flash-lite / gemini-3.7-flash) cho Thẩm phán chốt lệnh."""
    api_key = (os.getenv("GOOGLE_API_KEY") or os.getenv("GEMINI_API_KEY") or "").strip()
    if not api_key:
        raise RuntimeError("Thiếu GOOGLE_API_KEY hoặc GEMINI_API_KEY trong biến môi trường.")

    deep_env = os.getenv("TRADINGAGENTS_DEEP_THINK_LLM", "").strip()
    judge_chain: list[str] = []
    for m in [deep_env, "gemini-3.5-flash-lite", "gemini-3.7-flash", "gemini-3.8-flash", "gemini-4-hydrogen"]:
        if m and m not in judge_chain:
            judge_chain.append(m)

    last_err: Exception | None = None
    for model in judge_chain:
        for attempt in range(2):
            try:
                return _call_single_model(
                    model=model,
                    system_prompt=system_prompt,
                    user_prompt=user_prompt,
                    api_key=api_key,
                    timeout=timeout,
                    temperature=temperature,
                    thinking_level="low",
                )
            except urllib.error.HTTPError as exc:
                last_err = exc
                if exc.code == 404:
                    break
                if exc.code in {429, 500, 502, 503, 504} and attempt == 0:
                    time.sleep(_parse_retry_after(exc, attempt))
                    continue
                break
            except Exception as exc:
                last_err = exc
                if attempt == 0:
                    time.sleep(2.0)
                    continue
                break

    raise RuntimeError(f"Thẩm phán gọi model thất bại: {last_err}")


def run_crypto_council(
    symbol: str,
    trade_date: str,
    market_context: Mapping[str, Any] | str = "",
) -> dict[str, Any]:
    """
    Hội đồng thuần Gemini cho Hyperliquid Perps (tối ưu 1 lượt gọi ở chế độ FAST_COUNCIL):
    - Phân tích trực tiếp dữ liệu đa khung + Taker Flow + Whale + OI và chốt BUY / SELL / HOLD trong -5s~10s.
    """
    if isinstance(market_context, Mapping):
        ctx_text = json.dumps(dict(market_context), ensure_ascii=False, separators=(",", ":"))
    else:
        ctx_text = str(market_context or "Không có dữ liệu bổ sung.")

    fast_council = os.getenv("FAST_COUNCIL", "1").strip() != "0"

    judge_system_prompt = (
        "Bạn là Trưởng Hội đồng Giao dịch Phái sinh Hyperliquid (đòn bẩy 3x, Hard SL -5.0% PnL, "
        "chốt hòa vốn tự động khi lãi chạm +2.5% về +0.55%, phí khứ hồi ~0.07%). "
        "Nhiệm vụ của bạn là phân tích tổng hợp cấu trúc đa khung (1m-15m-1h-4h), độ giãn của sóng (RSI 15m,1h) và dòng tiền cá voi để ra quyết định xác suất thắng cao, "
        "không bị trói buộc cứng nhắc bởi một khung thời gian đơn lẻ nhưng phải tránh đu theo xu hướng đã cạn lực.\n\n"
        "NGUYÊN TẮC ĐÁNH GIÁ 4 LỚP CỦA THẨM PHÁN:\n"
        "Chỉ trả về HOLD ngay lập tức nếu `allow_long_abc=False` và `allow_short_abc=False` (đang bị khóa Cooldown hoặc trần lỗ ngày). Với các trường hợp còn lại, hãy cân nhắc tổng hợp 4 yếu tố:\n"
        "1. Cấu trúc đa khung & Lật kèo bắt bẫy thanh khoản (Yếu tố A):\n"
        "- Chế độ Thuận xu hướng: Ưu tiên khi 15m/1h đồng thuận, OI tăng kèm dòng tiền chủ động.\n"
        "- Chế độ Đánh huyệt / Lật kèo (Trap Reversal): Được phép đánh ngược khung 1h hoặc vào lệnh tại vùng RSI 1h cực đoan (>= 76 hoặc <= 26) KHI VÀ CHỈ KHI có bằng chứng bẫy thanh khoản / ví thông minh đảo chiều: `smart_wallets >= 1`, HOẶC dòng tiền cá voi `whale` bùng nổ ngược chiều kèm `CVD 15s/30s` đảo dấu, sổ lệnh `OBI` hấp thụ hoặc `oi_chg < 0` (quét thanh lý). Nếu thiếu dòng tiền cá voi xác nhận, cấm chặn đầu tàu ngược sóng 15m/1h.\n"
        "- Chế độ Đảo chiều đỉnh/đáy kiệt sức (Counter-Trend Reversal): CHỈ ĐƯỢC PHÉP vào lệnh ngược khung 1h khi hội tụ ĐỦ cả 3 điều kiện: (a) xu hướng cũ đã kéo dài vào vùng kiệt sức thực sự (RSI 1h >= 75 để SHORT đỉnh, hoặc RSI 1h <= 26 để LONG đáy); (b) khung 15m đã xác nhận gãy cấu trúc/hết đà (TUYỆT ĐỐI CẤM bắt đỉnh/đáy sớm chỉ vì 1 nhịp xả/bơm đơn lẻ trên khung 1m/3s trong khi cả 15m và 1h vẫn đang đồng thuận xu hướng cũ); VÀ (c) dòng tiền cá voi (`z_30s`, `CVD`, `taker_buy`) đảo chiều mạnh xác nhận kết thúc sóng.\n"
        "2. Sổ lệnh L2 & Kháng cự/Hỗ trợ (Yếu tố B):\n"
        "- Dùng `orderbook_imbalance` làm tín hiệu tham khảo bổ trợ (ưu tiên LONG khi >= -0.05, SHORT khi <= +0.05), nhưng không tự ý bỏ kèo đẹp nếu tường kê lệnh mỏng hoặc đang bị dòng tiền chủ động ăn xuyên qua.\n"
        "3. Khối lượng & Thanh khoản (Yếu tố C):\n"
        "- Ưu tiên `volume_ratio_confirmation >= 0.85` (đặc biệt >= 1.20x); nếu thanh khoản mỏng (< 0.70x) thì yêu cầu xung lực cá voi phải rất rõ nét mới vào lệnh:\n"
        "- Khi Gate 1 đã xác nhận dòng tiền cá voi bùng nổ, không từ chối kèo chỉ vì thanh khoản 15s/5s hạ nhiệt sau cú quét; chỉ loại nếu dòng tiền 5s đầu nến đảo chiều xả/bơm ngược.\n"
        "4. Dòng tiền khớp lệnh thật & Chống bẫy cá mập (Yếu tố D - Bắt buộc tôn trọng):\n"
        "- So sánh `whale` (dòng tiền ròng 30s) với chính `whale_threshold` của mã đó (nếu thiếu thì lấy mốc $15,000): Với LONG, tránh vào nếu `taker_buy < 45%` hoặc cá voi xả ròng mạnh (`whale <= -1.2 * whale_threshold`, bẫy bull-trap). Với SHORT, tránh vào nếu `taker_buy > 55%` hoặc cá voi gom ròng mạnh (`whale >= +1.2 * whale_threshold`, bẫy bear-trap).\n"
        "5. Trí nhớ Lịch sử & Cấu trúc nến N-1 vs N (Yếu tố E):\n"
        "- Kiểm tra `trade_memory_insights`: nếu mã này vừa cắt lỗ một chiều trong 4h (`avoid_repeat_side`) hoặc chuỗi thua >= 3 lệnh (`loss_streak`), yêu cầu bằng chứng dòng tiền vượt trội mới được vào lệnh.\n"
        "- Kiểm tra `candle_n1_vs_n`: tránh BUY nếu nến N-1 rút râu trên >= 55% (`upper_wick_trap`) hoặc nến N thủng 50% thân nến N-1 (`bull_breakout_failed`); tránh SELL nếu nến N-1 rút râu dưới >= 55% (`lower_wick_trap`) hoặc nến N bật vượt 50% thân nến N-1 (`bear_breakdown_failed`).\n"
        "CONFIDENCE: 0.xx\n"
        "FINAL_DECISION: BUY (hoặc SELL hoặc HOLD)"
    )

    if fast_council:
        analyst_report = "FAST_SINGLE_PASS"
        debate_report = "FAST_SINGLE_PASS"
        judge_user_prompt = (
            f"Cặp: {symbol} | Ngày: {trade_date}\n"
            f"Dữ liệu thị trường live:\n{ctx_text}\n\n"
            "Hãy đối chiếu nhanh cấu trúc đa khung (5m/15m/1h/RSI), sổ lệnh L2 và dòng tiền Taker/Whale/OI/Hawkes, "
            "viết tối đa 4 câu lập luận sắc bén rồi kết thúc bằng đúng 2 dòng:\n"
            "CONFIDENCE: 0.xx\n"
            "FINAL_DECISION: BUY (hoặc SELL hoặc HOLD)"
        )
    else:
        analyst_report = call_gemini_with_fallback(
            system_prompt=(
                "Bạn là Chuyên gia Phân tích Định lượng Phái sinh Crypto trên Hyperliquid. "
                "Chỉ dùng số liệu có trong dữ liệu đầu vào live; thiếu thì ghi 'Không có dữ liệu'."
            ),
            user_prompt=(
                f"Ngày: {trade_date} | Cặp: {symbol}\n"
                f"Dữ liệu thị trường:\n{ctx_text}\n\n"
                "Nêu ngắn gọn: (1) Xu hướng đa khung, (2) Taker Buy/Whale Flow/OB/OI/Funding, (3) Rủi ro bẫy thanh khoản & quét SL."
            ),
            temperature=0.1,
            thinking_level="low",
        )
        debate_report = analyst_report
        judge_user_prompt = (
            f"Cặp: {symbol} | Ngày: {trade_date}\n"
            f"Dữ liệu gốc:\n{ctx_text}\n\n"
            f"Báo cáo Phân tích:\n{debate_report}\n\n"
            "Viết tối đa 4 câu lập luận sắc bén (nêu rõ cả cấu trúc khung, sổ lệnh L2 và dòng tiền Taker/Whale nếu có), "
            "sau đó kết thúc bằng 2 dòng CONFIDENCE và FINAL_DECISION."
        )

    judge_verdict = _call_judge_model(
        system_prompt=judge_system_prompt,
        user_prompt=judge_user_prompt,
        temperature=0.1,
    )

    decision = _extract_action(judge_verdict)
    confidence = _extract_confidence(judge_verdict, decision)

    return {
        "symbol": symbol,
        "decision": decision,
        "confidence": confidence,
        "model_used": LAST_MODEL_USED or "unknown",
        "analyst_report": analyst_report,
        "debate_report": debate_report,
        "judge_verdict": judge_verdict,
    }
