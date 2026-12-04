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


def test_kill_file_blocks_order(kill_file, monkeypatch):
    kill_file.write_text("")
    monkeypatch.setattr("scripts.trading_system.config.KILL_SWITCH_FILE", kill_file)
    from scripts.trading_system.risk_layer import risk_gate as gate
    d = _buy()
    result = gate(d, SystemState())
    assert result is None
    assert d.reason == "KILL_SWITCH"
    assert d.approved is False


def test_clean_signal_is_approved(kill_file):
    from scripts.trading_system.risk_layer import risk_gate as gate
    from scripts.trading_system import config as cfg
    d = _buy(confidence=max(0.9, cfg.MIN_CONFIDENCE), size=cfg.MAX_POSITION_SIZE_PCT)
    result = gate(d, SystemState())
    assert result is not None
    assert d.approved is True
    assert d.reason == "RISK_OK"

def test_low_confidence_rejected(kill_file):
    from scripts.trading_system.risk_layer import risk_gate as gate
    d = _buy(confidence=0.0)
    assert gate(d, SystemState()) is None
    assert d.reason == "LOW_CONFIDENCE"

def test_drawdown_rejected(kill_file):
    from scripts.trading_system.risk_layer import risk_gate as gate
    from scripts.trading_system import config as cfg
    d = _buy()
    assert gate(d, SystemState(drawdown=cfg.MAX_DRAWDOWN)) is None
    assert d.reason == "MAX_DRAWDOWN"

def test_crash_regime_rejected(kill_file):
    from scripts.trading_system.risk_layer import risk_gate as gate
    from scripts.trading_system.schemas import Regime
    d = _buy()
    assert gate(d, SystemState(regime=Regime.CRASH)) is None
    assert d.reason == "REGIME_CRASH"

def test_size_is_clamped(kill_file):
    from scripts.trading_system.risk_layer import risk_gate as gate
    from scripts.trading_system import config as cfg
    d = _buy(size=cfg.MAX_POSITION_SIZE_PCT * 10)
    gate(d, SystemState())
    assert d.size_pct <= cfg.MAX_POSITION_SIZE_PCT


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
