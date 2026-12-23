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
    - Bước 1: Tổ Phân tích định lượng tổng hợp đa khung + Taker Flow + Whale + OI.
    - Bước 2: Thẩm phán đối chiếu 4 điều kiện A/B/C/D chống bẫy thao túng và chốt BUY / SELL / HOLD.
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
                "Không tự suy diễn bi quan khi đã có số liệu scanner và dòng tiền live."
            ),
            user_prompt=(
                f"Ngày: {trade_date} | Cặp: {symbol}\n"
                f"Dữ liệu thị trường:\n{ctx_text}\n\n"
                "Trình bày đúng 3 phần ngắn gọn:\n"
                "[ĐỊNH LƯỢNG]: Điểm long_score/short_score, xu hướng 15m/1h, RSI, volume_ratio, OI & funding.\n"
                "[DÒNG TIỀN VI CẤU TRÚC]: Tỷ lệ mua chủ động (taker_buy), dòng tiền cá mập (whale), mất cân đối sổ lệnh (ob) và trạng thái 1m.\n"
                "[RỦI RO & BẪY THAO TÚNG]: Kiểm tra xem có phân kỳ giá vs. Taker/Whale/OI hoặc spread giãn rộng không."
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
                "Nêu ngắn gọn: (1) Xu hướng đa khung, (2) Taker Buy/Whale Flow/OB/OI/Funding, (3) Rủi ro bẫy thanh khoản & quét SL."
            ),
            temperature=0.1,
            thinking_level="medium",
        )

        debate_report = call_gemini_with_fallback(
            system_prompt=(
                "Bạn điều phối tranh biện ngắn gọn giữa Phe Bò và Phe Gấu cho giao dịch phái sinh ngắn hạn. "
                "Bám sát số liệu scanner, dòng tiền khớp lệnh thật (taker_buy, whale) và sổ lệnh L2 trên Hyperliquid."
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

    # Bước chốt: Thẩm phán đối chiếu 4 lớp xác nhận cấu trúc & vi cấu trúc dòng tiền
    judge_verdict = _call_judge_model(
        system_prompt=(
            "Bạn là Trưởng Hội đồng Giao dịch Phái sinh Hyperliquid (tầm nhìn 1h-24h, SL 3%, phí khứ hồi 0.62%). "
            "Nhiệm vụ của bạn là chủ động chớp các kèo có xác suất thắng cao khi cấu trúc đa khung và dòng tiền thật đồng thuận, "
            "không chọn HOLD rụt rè nếu đã đạt chuẩn `allow_long_abc=True` hoặc `allow_short_abc=True` và dòng tiền Taker ủng hộ, "
            "nhưng BẮT BUỘC trả về HOLD nếu vi phạm BẤT KỲ giới hạn an toàn nào dưới đây.\n\n"
            "LUẬT XÁC NHẬN 4 LỚP (BẮT BUỘC TUÂN THỦ):\n"
            "Chỉ được phép ra quyết định BUY/LONG hoặc SELL/SHORT khi `allow_long_abc=True` (cho LONG) hoặc `allow_short_abc=True` (cho SHORT) VÀ thỏa mãn cả 4 điều kiện:\n"
            "1. Cấu trúc đa khung thời gian (Điều kiện A):\n"
            "- Chế độ Thuận xu hướng (Trend-Following): Khung 15m cùng hướng và khung 1h không ngược chiều (15m = UP & 1h != DOWN cho LONG; 15m = DOWN & 1h != UP cho SHORT).\n"
            "- Chế độ Bắt chân sóng sớm (Early Reversal Override — khi 1h vẫn ngược chiều): VẪN ĐƯỢC PHÉP vào lệnh nếu đồng thời thỏa mãn 3 yếu tố: "
            "(i) Cả 3 khung ngắn 1m, 5m và 15m đã đồng thuận cùng chiều (cùng UP cho LONG hoặc cùng DOWN cho SHORT), "
            "(ii) Dòng tiền thật bùng nổ mạnh: volume_ratio_confirmation >= 1.35 và taker_buy >= 60% (cho LONG) hoặc <= 40% (cho SHORT), "
            "(iii) Cá mập & sổ lệnh đồng thuận: whale cùng chiều (hoặc không ngược chiều) và orderbook_imbalance >= +0.10 (LONG) / <= -0.10 (SHORT).\n"
            "- Với LONG: khung 15m phải tăng (15m = UP) và khung 1h không giảm (1h != DOWN). Cho phép 1m/5m chỉnh nhẹ nếu 15m giữ vững.\n"
            "- Với SHORT: khung 15m phải giảm (15m = DOWN) và khung 1h không tăng (1h != UP). Cho phép 1m/5m hồi nhẹ nếu 15m giữ vững.\n"
            "2. Sổ lệnh L2 ủng hộ thực tế (Điều kiện B):\n"
            "- Với LONG: orderbook_imbalance >= -0.05 (nới tới -0.28 nếu cả 4 khung 1m/5m/15m/1h cùng UP và volume >= 1.15x).\n"
            "- Với SHORT: orderbook_imbalance <= +0.05 (nới tới +0.28 nếu cả 4 khung 1m/5m/15m/1h cùng DOWN và volume >= 1.15x).\n"
            "3. Khối lượng xác nhận thanh khoản (Điều kiện C):\n"
            "- volume_ratio_confirmation >= 0.85 (ưu tiên cao khi >= 1.20x).\n"
            "4. Dòng tiền khớp lệnh thật & Chống bẫy cá mập (Điều kiện D — Taker & Whale Flow):\n"
            "- Nếu có dữ liệu `taker_buy` / `whale`: Với LONG, không được vào lệnh nếu `taker_buy < 48%` hoặc `whale <= -$15,000` (bẫy bull-trap / tường giả). Với SHORT, không được vào lệnh nếu `taker_buy > 52%` hoặc `whale >= +$15,000` (bẫy bear-trap / cá mập đỡ hàng).\n"
            "- Nếu `oi_chg` giảm sâu dưới -2.0% trong khi giá giật mạnh, giảm mức tự tin vì dễ là nhịp thanh lý ngắn hạn (squeeze).\n"
            "* Ngoại lệ vùng cực trị: Khi RSI 1h < 30 (SHORT) hoặc RSI 1h > 70 (LONG), chỉ vào tiếp sóng nếu Taker Flow và cấu trúc 5m/15m đang tiếp diễn cực mạnh.\n"
            "5. Chấm điểm CONFIDENCE từ 0.50 đến 0.92 phản ánh trung thực mức độ đồng thuận của cả 4 lớp.\n\n"
            "Hai dòng cuối cùng BẮT BUỘC ghi đúng định dạng:\n"
            "CONFIDENCE: 0.xx\n"
            "FINAL_DECISION: BUY (hoặc SELL hoặc HOLD)"
        ),
        user_prompt=(
            f"Cặp: {symbol} | Ngày: {trade_date}\n"
            f"Dữ liệu gốc:\n{ctx_text}\n\n"
            f"Báo cáo Phân tích:\n{debate_report}\n\n"
            "Viết tối đa 4 câu lập luận sắc bén (nêu rõ cả cấu trúc khung, sổ lệnh L2 và dòng tiền Taker/Whale nếu có), "
            "sau đó kết thúc bằng 2 dòng CONFIDENCE và FINAL_DECISION."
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

