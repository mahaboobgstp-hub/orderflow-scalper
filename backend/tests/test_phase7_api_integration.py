import asyncio
import time
import pytest
from fastapi import HTTPException
from app import main

def make_book():
    now=int(time.time()*1000)
    return {
        "exchange":"binance","symbol":"ETHUSDT","bids":[[100.00,10],[99.99,5]],
        "asks":[[100.02,11],[100.03,6]],"synchronized":True,"stale":False,
        "age_seconds":0.1,"integrity_error":None,
    }

def make_trades():
    now=int(time.time()*1000)
    return [
        {"price":100.00,"quantity":2,"received_timestamp_ms":now-200},
        {"price":100.01,"quantity":2,"received_timestamp_ms":now-100},
    ]

class StubMarketData:
    def __init__(self, book):
        self.book=book
    def get_book(self, exchange, symbol):
        return self.book
    def get_recent_trades(self, exchange, symbol, limit):
        return make_trades()

def setup_api(book):
    main.app.state.unified_market_data=StubMarketData(book)
    main.app.state.liquidity_zone_detector=main.LiquidityZoneDetector()
    main.app.state.liquidity_zone_live_probe=main.LiquidityZoneDetector()
    main.app.state.nine_layer_decision_engine=main.NineLayerDecisionEngine()

def test_liquidity_zone_api_returns_detector_result():
    setup_api(make_book())
    result=asyncio.run(main.analyze_liquidity_zones("binance","ETHUSDT",30,500))
    assert result["exchange"]=="binance"
    assert result["symbol"]=="ETHUSDT"
    assert result["zones"]
    assert result["detector"]=="phase7_liquidity_zone_breakout"
    assert result["layer3_evaluation"]["available"] is True
    assert result["layer3_evaluation"]["score"]==0
    assert result["layer3_evaluation"]["direction"]=="NEUTRAL"

def test_liquidity_zone_api_rejects_unsupported_exchange():
    with pytest.raises(HTTPException) as exc:
        asyncio.run(main.analyze_liquidity_zones("unknown","ETHUSDT",30,500))
    assert exc.value.status_code==400

def test_liquidity_zone_api_returns_404_when_book_missing():
    setup_api(None)
    with pytest.raises(HTTPException) as exc:
        asyncio.run(main.analyze_liquidity_zones("binance","ETHUSDT",30,500))
    assert exc.value.status_code==404

def test_liquidity_zone_api_maps_invalid_book_to_422():
    bad=make_book()
    bad["age_seconds"]=float("nan")
    setup_api(bad)
    with pytest.raises(HTTPException) as exc:
        asyncio.run(main.analyze_liquidity_zones("binance","ETHUSDT",30,500))
    assert exc.value.status_code==422


def test_paper_runtime_safely_handles_detector_overflow():
    from app.services.autonomous_paper_runtime import AutonomousPaperRuntime
    runtime=object.__new__(AutonomousPaperRuntime)
    class OverflowingDetector:
        def analyze(self, *args, **kwargs):
            raise OverflowError("test overflow")
    assert runtime._detect(OverflowingDetector(), make_book(), make_trades(), 300) is None


def test_liquidity_zone_api_returns_directional_layer3_score_for_live_breakout():
    book=make_book()
    book["bids"]=[[100.20,10],[100.19,5]]
    book["asks"]=[[100.22,11],[100.23,6]]
    setup_api(book)
    result=asyncio.run(main.analyze_liquidity_zones("binance","ETHUSDT",30,500))
    assert result["zones"]
    assert result["layer3_evaluation"]["available"] is True
    assert result["layer3_evaluation"]["direction"]=="BUY"
    assert 15 <= result["layer3_evaluation"]["score"] <= 100
    assert result["layer3_evaluation"]["data"]["breakout_candidate_count"]>=1


def test_liquidity_zone_api_probe_does_not_share_runtime_detector_history():
    setup_api(make_book())
    asyncio.run(main.analyze_liquidity_zones("binance","ETHUSDT",30,500))
    assert main.app.state.liquidity_zone_detector.status()["tracked_symbols"]==0
    assert main.app.state.liquidity_zone_live_probe.status()["tracked_symbols"]==1
