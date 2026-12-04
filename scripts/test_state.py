# test_state.py
import json
import os
from scripts.trading_system.schemas import SystemState
p = "/tmp/state_test.json"
s = SystemState(equity=9000.0, peak_equity=10000.0)
s.save(p)
assert not os.path.exists(p + ".tmp")
s2 = SystemState.load(p)
assert s2.equity == 9000.0
open(p, "w").write("{hong")   # file hỏng
try:
    SystemState.load(p); raise SystemExit("FAIL: không báo lỗi file hỏng")
except json.JSONDecodeError:
    print("OK: file hỏng được báo")
