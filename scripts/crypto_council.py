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

GOOGLE_INTERACTIONS_URL = "https://generativelanguage.googleapis.com/v1beta/model"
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
    """Giữ khoảng cách tối thiểu giữa 2 lần gọi API (mặc định 1.5s)."""
    global _LAST_CALL_TS
    min_interval = float(os.getenv("GEMINI_MIN_INTERVAL_SEC", "1.5"))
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
        os.getenv("CUSTOM_API_MODEL", "gemini-4-hydrogen").strip(),
        os.getenv("TRADINGAGENTS_QUICK_THINK_LLM", "").strip(),
        os.getenv("TRADINGAGENTS_DEEP_THINK_LLM", "").strip(),
        os.getenv("GEMINI_MODEL", "").strip(),
        os.getenv("LLM_MODEL").strip()
    ]
    chain: list[str] = []
    for m in [*custom, *DEFAULT_MODEL_CHAIN]:
        if m and m not in chain:
            chain.append(m)
    return chain


def _extract_interaction_text(data: Mapping[str, Any]) -> str:
    if isinstance(data.get("output_text"), str) and data["output_text"].strip():
        return data["output_text"].strip()

    outputs = data.get("outputs") or []
    parts: list[str] = []
    if isinstance(outputs, list):
        for item in outputs:
            if not isinstance(item, Mapping):
                continue
            if isinstance(item.get("text"), str) and item["text"].strip():
                parts.append(item["text"].strip())
            content = item.get("content")
            if isinstance(content, list):
                for c in content:
                    if isinstance(c, Mapping) and isinstance(c.get("text"), str) and c["text"].strip():
                        parts.append(c.get("text").strip())
    return "\n".join(parts).strip()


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


LAST_MODEL_USED: str = ""
def _call_single_model(
    model: str,
    system_prompt: str,
    user_prompt: str,
    api_key: str,
    timeout: float,
    temperature: float,
    thinking_level: str = "high",
) -> str:
    use_interactions = (
        model.startswith("gemini-4")
        and os.getenv("USE_INTERACTIONS_API", "1").strip() != "0"
    )

    global LAST_MODEL_USED
    if use_interactions:
        combined_input = f"[HƯỚNG DẪN HỆ THỐNG]\n{system_prompt}\n\n[YÊU CẦU]\n{user_prompt}"
        payload: dict[str, Any] = {
            "model": model,
            "input": combined_input,
            "store": False,
            "generation_config": {
                "temperature": temperature,
                "thinking_level": thinking_level,
            },
        }
        try:
            data = _post_json(GOOGLE_INTERACTIONS_URL, api_key, payload, timeout=timeout)
            text = _extract_interaction_text(data)
            if text:
                LAST_MODEL_USED = f"{model}|interactions"
                print(f"MODEL OK: {model} via {LAST_MODEL_USED}")  
                return text
            raise RuntimeError(f"Model {model} (Interactions) trả về đúng nội dung.")
        except urllib.error.HTTPError as exc:
            # Nếu key/model chưa bật endpoint interactions thì tự chuyển sang OpenAI endpoint
            # Lỗi tên model / endpoint không hỗ trợ -> in log rồi chuyển model kế tiếp
            if exc.code in {404, 400}:
                print(f"MODEL SKIP ({model}) HTTP {exc.code}: {err_body[:120]}")
                break

    oai_payload = {
        "model": model,
        "temperature": temperature,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ],
    }
    data = _post_json(GEMINI_OPENAI_URL, api_key, oai_payload, timeout=timeout)
    choices = data.get("choices") or []
    if choices and isinstance(choices[0], dict):
        content = (choices[0].get("message") or {}).get("content") or ""
        if content.strip():
            LAST_MODEL_USED = f"{model}|openai"
            print(f"MODEL OK: {model} via {LAST_MODEL_USED}")
            return content.strip()
    raise RuntimeError(f"Model {model} trả về đúng nội dung.")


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
            "Bạn là Trưởng Hội đồng Giao dịch Phái sinh Hyperliquid (tầm nhìn 1h-24h, SL 2.5%, phí khứ hồi 0.62%). "
            "Nhiệm vụ của bạn là chọn kèo có xác suất thắng cao dựa trên dữ liệu định lượng đã kiểm chứng, "
            "KHÔNG được chọn HOLD chỉ vì thị trường có hai chiều phản biện.\n"
            "Quy tắc ra quyết định bắt buộc:\n"
            "1. Chọn BUY (LONG) nếu hướng chính là LONG (long_score >= 52 hoặc có >= 3/4 điều kiện tăng giá: "
            "xu hướng 15m/1h dương, RSI chưa quá mua > 76, dòng tiền/imbalance ủng hộ, spread hợp lý).\n"
            "2. Chọn SELL (SHORT) nếu hướng chính là SHORT (short_score >= 52 hoặc có >= 3/4 điều kiện giảm giá: "
            "xu hướng 15m/1h âm, RSI chưa quá bán < 24, áp lực bán/imbalance ủng hộ, spread hợp lý).\n"
            "3. Chỉ chọn HOLD khi hai phe cân bằng (chênh lệch long_score và short_score < 8), "
            "hoặc RSI cực đoan ngược hướng (mua khi RSI > 80 / bán khi RSI < 20), hoặc dữ liệu lỗi.\n"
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
