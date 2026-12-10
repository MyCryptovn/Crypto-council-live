#!/usr/bin/env bash
set -euo pipefail

echo "=== 1. CẬP NHẬT HỆ THỐNG & CÀI ĐẶT PYTHON ==="
sudo apt-get update -y
sudo apt-get install -y python3 python3-venv python3-pip git

echo "=== 2. TẠO MÔI TRƯỜNG ẢO & CÀI THƯ VIỆN ==="
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
if [ -f requirements.txt ]; then
  pip install -r requirements.txt
fi
pip install hyperliquid-python-sdk eth-account python-dotenv

echo "=== 3. TẠO FILE .env NẾU CHƯA CÓ ==="
if [ ! -f .env ]; then
  cp .env.example .env
  echo "Đã tạo file .env từ .env.example. Hãy mở file .env để điền API Key của bạn!"
fi

echo "=== 4. KIỂM TRA CÚ PHÁP & KẾT NỐI DRY-RUN ==="
python3 -m py_compile scripts/live_executor.py scripts/tradingagents_paper.py scripts/watch_reversal_hl.py
set -a && source .env && set +a
python3 scripts/live_executor.py

echo "=== HOÀN TẤT CÀI ĐẶT CƠ BẢN! ==="
