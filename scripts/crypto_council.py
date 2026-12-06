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
    thinking_level: str = "high",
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
    thinking_level: str = "high",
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
    timeout: float = 25.0,
    temperature: float = 0.1,
) -> str:
    """Ưu tiên model suy luận sâu (gemini-3.8-flash / gemini-4-hydrogen) cho Thẩm phán chốt lệnh."""
    api_key = (os.getenv("GOOGLE_API_KEY") or os.getenv("GEMINI_API_KEY") or "").strip()
    if not api_key:
        raise RuntimeError("Thiếu GOOGLE_API_KEY hoặc GEMINI_API_KEY trong biến môi trường.")

    deep_env = os.getenv("TRADINGAGENTS_DEEP_THINK_LLM", "").strip()
    judge_chain: list[str] = []
    for m in [deep_env, "gemini-3.8-flash", "gemini-4-hydrogen", "gemini-3.5-flash-lite"]:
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
                    thinking_level="high",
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
    Hội đồng thuần Gemini cho Hyperliquid Perps:
    - Bước 1: Tổ Phân tích định lượng tổng hợp số liệu đa khung & dòng tiền.
    - Bước 2: Thẩm phán (model mạnh) chấm điểm xác suất thực tế và ra quyết định BUY / SELL / HOLD.
    """
    if isinstance(market_context, Mapping):
        ctx_text = json.dumps(dict(market_context), ensure_ascii=False, indent=2)
    else:
        ctx_text = str(market_context or "Không có dữ liệu bổ sung.")

    fast_council = os.getenv("FAST_COUNCIL", "1").strip() != "0"

    if fast_council:
        combined_brief = call_gemini_with_fallback(
            system_prompt=(
                "Bạn là Tổ Phân tích Định lượng Phái sinh Crypto trên Hyperliquid. "
                "Chỉ dùng số liệu thực tế có trong đầu vào; thiếu số liệu thì ghi 'Không có dữ liệu'. "
                "Không tự suy diễn bi quan khi đã có số liệu scanner."
            ),
            user_prompt=(
                f"Ngày: {trade_date} | Cặp: {symbol}\n"
                f"Dữ liệu thị trường:\n{ctx_text}\n\n"
                "Trình bày đúng 3 phần ngắn gọn:\n"
                "[ĐỊNH LƯỢNG]: Điểm long_score/short_score, xu hướng 15m/1h, RSI, OI & funding.\n"
                "[LỢI THẾ VÀO LỆNH]: Các yếu tố ủng hộ hướng mạnh hơn (Long hoặc Short).\n"
                "[RỦI RO CẦN LƯU Ý]: Nguy cơ quét SL / spread / quá mua quá bán."
            ),
            temperature=0.1,
            thinking_level="medium",
        )
        analyst_report = combined_brief
        debate_report = combined_brief
    else:
        analyst_report = call_gemini_with_fallback(
            system_prompt=(
                "Bạn là Chuyên gia Phân tích Định lượng Phái sinh Crypto trên Hyperliquid. "
                "Chỉ dùng số liệu có trong dữ liệu đầu vào live; thiếu thì ghi 'Không có dữ liệu'."
            ),
            user_prompt=(
                f"Ngày: {trade_date} | Cặp: {symbol}\n"
                f"Dữ liệu thị trường:\n{ctx_text}\n\n"
                "Nêu ngắn gọn: (1) Xu hướng đa khung, (2) Thanh khoản/spread/OI/funding, (3) Rủi ro quét SL."
            ),
            temperature=0.1,
            thinking_level="medium",
        )

        debate_report = call_gemini_with_fallback(
            system_prompt=(
                "Bạn điều phối tranh biện ngắn gọn giữa Phe Bò và Phe Gấu cho giao dịch phái sinh ngắn hạn. "
                "Bám sát số liệu scanner và dòng tiền trên Hyperliquid."
            ),
            user_prompt=(
                f"Cặp: {symbol} ({trade_date})\n"
                f"Dữ liệu gốc:\n{ctx_text}\n\n"
                f"Phân tích:\n{analyst_report}\n\n"
                "Trình bày ngắn gọn:\n[PHE BÒ]: ...\n[PHE GẤU]: ..."
            ),
            temperature=0.15,
            thinking_level="medium",
        )

    # Bước chốt: Thẩm phán ra quyết định dựa trên bằng chứng định lượng (không mặc định HOLD)
    judge_verdict = _call_judge_model(
        system_prompt=(
            "Bạn là Trưởng Hội đồng Giao dịch Phái sinh Hyperliquid (tầm nhìn 1h-24h, SL 3%, phí khứ hồi 0.62%). "
            "Nhiệm vụ của bạn là chủ động chớp các kèo có xác suất thắng cao khi cấu trúc đa khung và dòng tiền đồng thuận, "
            "không chọn HOLD rụt rè nếu đã đạt chuẩn `allow_long_abc=True` hoặc `allow_short_abc=True`, nhưng BẮT BUỘC trả về HOLD nếu vi phạm giới hạn an toàn dưới đây.\n"
            "LUẬT XÁC NHẬN CẤU TRÚC & DÒNG TIỀN (BẮT BUỘC TUÂN THỦ):\n"
            "Chỉ được phép ra quyết định BUY/LONG hoặc SELL/SHORT khi `allow_long_abc=True` (cho LONG) hoặc `allow_short_abc=True` (cho SHORT); "
            "nếu vi phạm BẤT KỲ điều kiện nào dưới đây, bắt buộc trả về HOLD:\n"
            "1. Cấu trúc đa khung thời gian (Điều kiện A):\n"
            "- Với LONG: xu hướng khung 15m phải tăng (15m = UP) và khung 1h không giảm (1h != DOWN). Cho phép khung 1m/5m chỉnh/hồi kỹ thuật nhẹ nếu cấu trúc 15m vẫn giữ vững.\n"
            "- Với SHORT: xu hướng khung 15m phải giảm (15m = DOWN) và khung 1h không tăng (1h != UP). Cho phép khung 1m/5m hồi kỹ thuật nhẹ nếu cấu trúc 15m vẫn giữ vững.\n"
            "2. Sổ lệnh L2 ủng hộ thực tế (Điều kiện B):\n"
            "- Với LONG: orderbook_imbalance >= -0.05 (phe bán không đè ngược đầu; ưu tiên cao khi >= +0.05).\n"
            "- Với SHORT: orderbook_imbalance <= +0.05 (phe mua không đỡ ngược đầu; ưu tiên cao khi <= -0.05).\n"
            "3. Khối lượng xác nhận thanh khoản (Điều kiện C):\n"
            "- volume_ratio_confirmation >= 0.85 (loại bỏ thị trường ngủ đông; ưu tiên cao khi >= 1.20x bùng nổ).\n"
            "* Ngoại lệ vùng cực trị: Khi RSI 1h < 30 (với SHORT) hoặc RSI 1h > 70 (với LONG), chỉ vào tiếp sóng nếu lực xu hướng 5m/15m và dòng tiền vẫn đang tiếp diễn mạnh, tránh bắt đáy/đỉnh khi giá đã gãy cấu trúc 15m.\n"
            "4. Tự chấm mức độ tự tin CONFIDENCE từ 0.50 đến 0.92 phản ánh đúng độ mạnh của tín hiệu.\n"
            "Hai dòng cuối cùng BẮT BUỘC ghi đúng định dạng:\n"
            "CONFIDENCE: 0.xx\n"
            "FINAL_DECISION: BUY (hoặc SELL hoặc HOLD)"
        ),
        user_prompt=(
            f"Cặp: {symbol} | Ngày: {trade_date}\n"
            f"Dữ liệu gốc:\n{ctx_text}\n\n"
            f"Báo cáo Phân tích:\n{debate_report}\n\n"
            "Viết tối đa 4 câu lập luận ngắn gọn, sau đó kết thúc bằng 2 dòng CONFIDENCE và FINAL_DECISION."
        ),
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
