"""
Central configuration. All hard limits live here.
Nothing in BRAIN or REFLEX is allowed to override these values.
"""

import os
from pathlib import Path

# ─── Paths ───────────────────────────────────────────────
BASE_DIR = Path(__file__).parent
KILL_SWITCH_FILE = Path(os.getenv("KILL_SWITCH_FILE", str(BASE_DIR / "data" / "KILL")))

# ─── Execution Mode (Khóa kép an toàn) ───────────────────
PAPER_MODE = os.getenv("PAPER_MODE", "true").lower() not in ("0", "false", "no")
LIVE_TRADING_ENABLED = os.getenv("LIVE_TRADING_ENABLED", "false").lower() == "true"

# Chỉ thực sự gửi lệnh tiền thật khi CẢ HAI điều kiện cùng thỏa mãn
IS_LIVE = (not PAPER_MODE) and LIVE_TRADING_ENABLED

# ─── Live Exchange Credentials (Hyperliquid) ──────────────
HL_WALLET_ADDRESS = os.getenv("HL_WALLET_ADDRESS", "").strip()
HL_PRIVATE_KEY = os.getenv("HL_PRIVATE_KEY", "").strip()
HL_TESTNET = os.getenv("HL_TESTNET", "false").lower() == "true"

STATE_FILE = BASE_DIR / "data" / "state.json"
LEDGER_FILE = BASE_DIR / "data" / "ledger.json"
PROPOSALS_DIR = BASE_DIR / "data" / "proposals"
FILLS_DIR = BASE_DIR / "data" / "fills"

# ─── Hard Risk Limits (code-owned, model cannot change) ───
MAX_DRAWDOWN = 0.15              # 15%
MAX_POSITION_SIZE_PCT = 0.05     # 5% equity per position
MAX_OPEN_POSITIONS = 3
MAX_DAILY_LOSS_PCT = 0.03        # 3%
MIN_CONFIDENCE = 0.60
KILL_SWITCH_FILE = BASE_DIR / "data" / "KILL"

# Trailing stop
TRAIL_ACTIVATE_PCT = 0.015       # start trailing after +1.5%
TRAIL_GIVEBACK = 0.40            # allow giving back 40% of peak profit

# Regime thresholds (used by detector)
ATR_VOLATILE_MULT = 1.8
ATR_CRASH_MULT = 3.0
RANGE_LOOKBACK = 48              # candles

# Reflex timing target
REFLEX_TARGET_MS = 80

# Paper trading
PAPER_MODE = True
INITIAL_EQUITY = 10_000.0
