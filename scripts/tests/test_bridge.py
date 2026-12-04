from scripts.trading_system.bridge_council import process_council_result
from scripts.trading_system.schemas import SystemState


def _run_case(decision, conf, price):
    r = process_council_result(
        symbol="BTC/USD",
        council_decision=decision,
        confidence=conf,
        current_price=price,
        state=SystemState(),
    )
    print(decision, conf, price, "->", r.approved, r.reason)
    return r


def test_bridge_flow():
    r1 = _run_case("HOLD", 0.9, 100.0)
    assert r1.approved is False

    r2 = _run_case("BUY", 0.3, 100.0)
    assert r2.approved is False

    r3 = _run_case("BUY", 0.9, 100.0)
    assert r3.approved is True
