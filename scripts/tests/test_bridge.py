from scripts.trading_system import config as cfg
from scripts.trading_system import state_engine as se_mod
from scripts.trading_system.bridge_council import process_council_result


def _run_case(decision, conf, price):
    r = process_council_result(
        symbol="BTC/USD",
        council_decision=decision,
        confidence=conf,
        current_price=price,
    )
    print(decision, conf, price, "->", r["approved"], r["reason"])
    return r


def test_bridge_flow(monkeypatch, tmp_path):
    monkeypatch.setattr(cfg, "STATE_FILE", tmp_path / "state.json")
    monkeypatch.setattr(cfg, "KILL_SWITCH_FILE", tmp_path / "KILL")
    monkeypatch.setattr(se_mod, "STATE_FILE", tmp_path / "state.json")
    monkeypatch.setattr(se_mod, "LEDGER_CANDIDATES", (tmp_path / "ledger.json",))

    r1 = _run_case("HOLD", 0.9, 100.0)
    assert r1["approved"] is False

    r2 = _run_case("BUY", 0.3, 100.0)
    assert r2["approved"] is False

    r3 = _run_case("BUY", 0.9, 100.0)
    assert r3["approved"] is True
