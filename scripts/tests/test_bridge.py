from scripts.trading_system.bridge_council import process_council_result
import json
import os

def test(decision, conf, price):
    r = process_council_result(symbol="BTC/USD", council_decision=decision,
                               confidence=conf, current_price=price)
    print(decision, conf, price, "->", r["approved"], r["reason"])

test("HOLD", 0.9, 100.0)     # kỳ vọng: không duyệt
test("BUY", 0.3, 100.0)      # confidence thấp: kỳ vọng không duyệt
test("BUY", 0.9, 0.0)        # giá bằng 0: kỳ vọng NO_PRICE
test("BUY", 0.9, 100.0)      # kỳ vọng: xem Reflex có duyệt không
