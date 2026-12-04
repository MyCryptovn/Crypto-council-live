# tests/test_kill_switch.py
import os
import json
import pytest

from scripts.trading_system.schemas import Decision, Side, SystemState
from scripts.trading_system.risk_layer import risk_gate


def _buy(confidence: float = 0.9, size: float = 0.01) -> Decision:
    return Decision(symbol="BTC/USD", side=Side.BUY, size_pct=size, confidence=confidence)


@pytest.fixture
def kill_file(tmp_path, monkeypatch):
    path = tmp_path / "KILL_SWITCH"
    monkeypatch.setenv("KILL_SWITCH_FILE", str(path))
    # Nếu config đọc biến lúc import, cần reload module cấu hình
    import importlib
    import scripts.trading_system.config as cfg
    importlib.reload(cfg)
    import scripts.trading_system.risk_layer as rl
    importlib.reload(rl)
    return path


def test_kill_file_blocks_order(kill_file):
    kill_file.write_text("")
    from scripts.trading_system.risk_layer import risk_gate as gate
    d = _buy()
    result = gate(d, SystemState())
    assert result is None
    assert d.reason == "KILL_SWITCH"
    assert d.approved is False


def test_no_kill_file_passes_checks(kill_file):
    from scripts.trading_system.risk_layer import risk_gate as gate
    d = _buy()
    gate(d, SystemState())
    assert d.reason != "KILL_SWITCH"


def test_state_kill_flag_blocks_order(kill_file):
    from scripts.trading_system.risk_layer import risk_gate as gate
    d = _buy()
    result = gate(d, SystemState(kill_switch=True))
    assert result is None
    assert d.reason == "KILL_SWITCH"


def test_load_corrupt_state_raises(tmp_path):
    bad = tmp_path / "state.json"
    bad.write_text("{hong")
    with pytest.raises(json.JSONDecodeError):
        SystemState.load(str(bad))
