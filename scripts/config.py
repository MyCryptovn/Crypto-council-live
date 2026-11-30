"""
Central configuration. All hard limits live here.
Nothing in BRAIN or REFLEX is allowed to override these values.
"""

from pathlib import Path

# ─── Paths ───────────────────────────────────────────────
BASE_DIR = Path(__file__).parent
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
