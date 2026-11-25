from __future__ import annotations

import json
import os
import re
import time
import urllib.error
import urllib.request
from typing import Any, Mapping

GOOGLE_API_BASE_URL = "https://generativelanguage.googleapis.com"
GEMINI_OPENAI_URL = "https://generativelanguage.googleapis.com/v1beta/openai/chat/completions"

DEFAULT_MODEL_CHAIN = (
    "gemini-3.5-flash-lite",
    "gemini-3.8-flash",
    "gemini-3.1-flash-lite",
)


def _get_model_chain() -> list[str]:
    custom = [
        os.getenv("GOOGLE_API_MODEL", "").strip(),
        os.getenv("TRADINGAGENTS_QUICK_THINK_LLM", "").strip(),
        os.getenv("TRADINGAGENTS_DEEP_THINK_LLM", "").strip(),
    ]
    chain: list[str] = []
    for m in [*custom, *DEFAULT_MODEL_CHAIN]:
        if m and m not in chain:
            chain.append(m)
    return chain


def call_gemini_with_fallback(
    system_prompt: str,
    user_prompt: str,
    timeout: float = 45.0,
) -> str:
    """
    Gọi thẳng Google Gemini OpenAI-compatible REST API (không cần langchain/vendor),
    tự động nhảy sang model dự phòng ngay lập tức khi gặp 429 hoặc 503.
    """
    api_key = (os.getenv("GOOGLE_API_KEY") or os.getenv("GEMINI_API_KEY") or "").strip()
    if not api_key:
        raise RuntimeError("Thiếu GOOGLE_API_KEY hoặc GEMINI_API_KEY trong biến môi trường.")

    models = _get_model_chain()
    last_err: Exception | None = None

    for idx, model in enumerate(models):
        payload = {
            "model": model,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        }
        body = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            GEMINI_OPENAI_URL,
            data=body,
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {api_key}",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            choices = data.get("choices") or []
            if choices and isinstance(choices[0], dict):
                content = (choices[0].get("message") or {}).get("content") or ""
                if content.strip():
                    return content.strip()
            raise RuntimeError(f"Model {model} trả về nội dung rỗng.")
        except urllib.error.HTTPError as exc:
            err_body = ""
            try:
                err_body = exc.read().decode("utf-8", errors="ignore")[:240]
            except Exception:
                pass
            last_err = RuntimeError(f"HTTP {exc.code} ({model}): {err_body}")
            # 429 (rate limit), 503/500/502 (quá tải), 404 (model chưa bật trên key) -> đổi model ngay
            if exc.code in {400, 404, 429, 500, 502, 503, 504} and idx < len(models) - 1:
                time.sleep(10)
                continue
            raise last_err from exc
        except (urllib.error.URLError, TimeoutError, ValueError) as exc:
            last_err = exc
            if idx < len(models) - 1:
                time.sleep(10)
                continue
            raise RuntimeError(f"Lỗi kết nối Gemini ({model}): {exc}") from exc

    raise RuntimeError(f"Tất cả model Gemini đều thất bại. Lỗi cuối: {last_err}")


def _extract_action(raw_text: str) -> str:
    """Trích xuất quyết định chuẩn BUY / SELL / HOLD từ câu trả lời của Thẩm phán."""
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


def run_crypto_council(
    symbol: str,
    trade_date: str,
    market_context: Mapping[str, Any] | str = "",
) -> dict[str, Any]:
    """
    Hội đồng 3 bước thuần Crypto cho Hyperliquid Perps:
      1. Chuyên gia Kỹ thuật & Dòng tiền phái sinh đánh giá dữ liệu thực tế.
      2. Phe Bò vs Phe Gấu tranh biện tìm điểm mù / bẫy thanh khoản.
      3. Thẩm phán Quản trị Rủi ro chốt BUY / SELL / HOLD.
    """
    if isinstance(market_context, Mapping):
        ctx_text = json.dumps(dict(market_context), ensure_ascii=False, indent=2)
    else:
        ctx_text = str(market_context or "Không có dữ liệu bổ sung.")

    # Bước 1: Phân tích định lượng (Kỹ thuật + Dòng tiền Phái sinh Hyperliquid)
    analyst_report = call_gemini_with_fallback(
        system_prompt=(
            "Bạn là Chuyên gia Phân tích Định lượng Phái sinh Crypto trên sàn Hyperliquid. "
            "Nhiệm vụ: đánh giá khách quan xu hướng đa khung (1m/5m/15m/1h/4h), độ lệch sổ lệnh (spread/depth), "
            "Open Interest, Funding Rate và áp lực mua/bán chủ động. Trả lời ngắn gọn bằng gạch đầu dòng."
        ),
        user_prompt=(
            f"Ngày: {trade_date} | Cặp giao dịch: {symbol}\n"
            f"Dữ liệu thị trường Hyperliquid:\n{ctx_text}\n\n"
            "Hãy tóm tắt: (1) Xu hướng chính, (2) Dòng tiền & độ sạch thanh khoản, (3) Rủi ro đảo chiều."
        ),
    )

    # Bước 2: Tranh biện 2 chiều Bull vs Bear
    debate_report = call_gemini_with_fallback(
        system_prompt=(
            "Bạn điều phối phiên tranh biện ngắn gọn giữa Phe Bò (Bull) và Phe Gấu (Bear) cho lệnh phái sinh ngắn hạn. "
            "Mỗi phe chỉ nêu 2 luận điểm sắc bén nhất dựa trên số liệu thực tế, chỉ rõ nguy cơ bull trap / bear trap."
        ),
        user_prompt=(
            f"Cặp: {symbol} ({trade_date})\n"
            f"Báo cáo chuyên gia:\n{analyst_report}\n\n"
            "Viết ngắn gọn: [PHE BÒ] ... và [PHE GẤU] ..."
        ),
    )

    # Bước 3: Thẩm phán Quản trị Rủi ro chốt lệnh
    judge_verdict = call_gemini_with_fallback(
        system_prompt=(
            "Bạn là Thẩm phán Quản trị Rủi ro quỹ giao dịch Hyperliquid (chi phí khứ hồi 0.62%, cắt lỗ 3%). "
            "Chỉ vào lệnh BUY (Long) hoặc SELL (Short) khi xu hướng đa khung và dòng tiền thực sự đồng thuận, "
            "đủ biên độ vượt phí 0.62%. Nếu nhiễu, spread giãn rộng hoặc hai phe giằng co ngang sức, bắt buộc chọn HOLD.\n"
            "Dòng cuối cùng BẮT BUỘC ghi đúng định dạng: FINAL_DECISION: BUY hoặc FINAL_DECISION: SELL hoặc FINAL_DECISION: HOLD"
        ),
        user_prompt=(
            f"Cặp: {symbol} | Ngày: {trade_date}\n"
            f"Dữ liệu gốc:\n{ctx_text}\n\n"
            f"Phân tích định lượng:\n{analyst_report}\n\n"
            f"Tranh biện Bull/Bear:\n{debate_report}\n\n"
            "Đưa ra nhận định ngắn gọn 3 câu và chốt dòng cuối cùng."
        ),
    )

    decision = _extract_action(judge_verdict)
    return {
        "symbol": symbol,
        "decision": decision,
        "analyst_report": analyst_report,
        "debate_report": debate_report,
        "judge_verdict": judge_verdict,
    }
