#!/usr/bin/env bash
set -euo pipefail

APP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CURRENT_USER="$(whoami)"

echo "=== 1. CẬP NHẬT HỆ THỐNG & CÀI ĐẶT PYTHON ==="
sudo apt-get update -y
sudo apt-get install -y python3 python3-venv python3-pip git

echo "=== 2. TẠO MÔI TRƯỜNG ẢO & CÀI THƯ VIỆN ==="
cd "$APP_DIR"
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
if [ -f requirements.txt ]; then
  pip install -r requirements.txt
fi
pip install hyperliquid-python-sdk eth-account python-dotenv numpy requests google-genai


echo "=== 3. TẠO FILE .env NẾU CHƯA CÓ ==="
if [ ! -f .env ]; then
  cp .env.example .env
  echo "Đã tạo file .env từ .env.example. Hãy mở file .env để điền API Key của bạn!"
fi

echo "=== 4. KIỂM TRA CÚ PHÁP & KẾT NỐI DRY-RUN ==="
python3 -m py_compile scripts/live_executor.py scripts/tradingagents_paper.py scripts/watch_reversal_hl.py
set -a && source .env && set +a
python3 scripts/live_executor.py

echo "=== 5. CÀI ĐẶT DỊCH VỤ CHẠY NGẦM 24/7 (SCANNER 5 PHÚT & WATCHER 15 GIÂY) ==="

# Dịch vụ 1: Quét thị trường & Vào lệnh mỗi 5 phút (300 giây)
sudo tee /etc/systemd/system/crypto-scanner.service > /dev/null <<EOF
[Unit]
Description=Hyperliquid TradingAgents Scanner (Every 5 Minutes)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=${CURRENT_USER}
WorkingDirectory=${APP_DIR}
EnvironmentFile=${APP_DIR}/.env
ExecStart=/bin/bash -c 'while true; do ${APP_DIR}/.venv/bin/python -m scripts.tradingagents_paper; sleep 300; done'
Restart=always
RestartSec=15

[Install]
WantedBy=multi-user.target
EOF

# Dịch vụ 2: Canh chốt lời & cắt lỗ liên tục mỗi 15 giây
sudo tee /etc/systemd/system/crypto-watcher.service > /dev/null <<EOF
[Unit]
Description=Hyperliquid Position Watcher (Every 15 Seconds)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=${CURRENT_USER}
WorkingDirectory=${APP_DIR}
EnvironmentFile=${APP_DIR}/.env
ExecStart=/bin/bash -c 'while true; do ${APP_DIR}/.venv/bin/python -m scripts.watch_reversal_hl; sleep 15; done'
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl daemon-reload
sudo systemctl enable crypto-scanner.service crypto-watcher.service
sudo systemctl restart crypto-scanner.service crypto-watcher.service

echo "=== HOÀN TẤT! BOT ĐANG CHẠY NGẦM 24/7 ==="
echo "Xem log Scanner trực tiếp: sudo journalctl -u crypto-scanner -f"
echo "Xem log Watcher trực tiếp: sudo journalctl -u crypto-watcher -f"

