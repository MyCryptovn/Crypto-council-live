# test_state.py
import os
import json
import pytest

from scripts.trading_system.schemas import SystemState


def test_atomic_save_and_load(tmp_path):
    p = str(tmp_path / "state_test.json")
    s = SystemState(equity=9000.0, peak_equity=10000.0)
    s.save(p)

    assert os.path.exists(p)
    assert not os.path.exists(p + ".tmp")

    s2 = SystemState.load(p)
    assert s2.equity == 9000.0
    assert s2.peak_equity == 10000.0


def test_corrupt_state_raises(tmp_path):
    p = tmp_path / "state_corrupt.json"
    p.write_text("{hong", encoding="utf-8")

    with pytest.raises(json.JSONDecodeError):
        SystemState.load(str(p))
