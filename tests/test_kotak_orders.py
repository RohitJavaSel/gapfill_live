"""KotakClient (official Neo v2 SDK wrapper) — order mapping & orderbook
normalisation, with the SDK client injected (no network)."""
from backend.kotak_client import KotakClient
from backend.fyers_client import (ORDER_TYPE_MARKET, ORDER_TYPE_SL_M,
                                   SIDE_BUY, SIDE_SELL)


class FakeNeo:
    """Captures the kwargs passed to the SDK and returns canned responses."""
    def __init__(self):
        self.calls = []
        self.cancelled = []
        self._orders = []

    def place_order(self, **kw):
        self.calls.append(kw)
        return {'stat': 'Ok', 'nOrdNo': 'KO-1', 'stCode': 200}

    def cancel_order(self, order_id=None):
        self.cancelled.append(order_id)
        return {'stat': 'Ok', 'stCode': 200}

    def order_report(self):
        return {'stat': 'Ok', 'stCode': 200, 'data': self._orders}


def _client():
    kc = KotakClient(account_id='u1')
    kc._client = FakeNeo()
    kc._authenticated = True
    return kc


def test_market_order_maps_to_mkt():
    kc = _client()
    oid = kc.place_order('NSE:SBIN-EQ', 10, SIDE_BUY, ORDER_TYPE_MARKET)
    assert oid == 'KO-1'
    call = kc._client.calls[0]
    assert call['order_type'] == 'MKT'
    assert call['price'] == '0'
    assert call['trigger_price'] == '0'
    assert call['transaction_type'] == 'B'
    assert call['trading_symbol'] == 'SBIN-EQ'
    assert call['product'] == 'MIS'
    assert call['exchange_segment'] == 'nse_cm'
    assert call['quantity'] == '10'


def test_sl_market_order_sets_trigger_and_side():
    kc = _client()
    kc.place_order('NSE:SBIN-EQ', 10, SIDE_SELL, ORDER_TYPE_SL_M, stop_price=123.45)
    call = kc._client.calls[0]
    assert call['order_type'] == 'SL-M'       # protective stop
    assert call['trigger_price'] == '123.45'  # trigger carried through
    assert call['price'] == '0'
    assert call['transaction_type'] == 'S'    # sell stop for a long position


def test_cancel_order_calls_sdk():
    kc = _client()
    assert kc.cancel_order('KO-1') is True
    assert kc._client.cancelled == ['KO-1']


def test_orderbook_normalisation():
    kc = _client()
    kc._client._orders = [
        {'nOrdNo': 'A1', 'ordSt': 'complete', 'avgPrc': '101.5',
         'fldQty': 10, 'trdSym': 'SBIN-EQ'},
        {'nOrdNo': 'A2', 'ordSt': 'rejected', 'avgPrc': '0', 'trdSym': 'X-EQ'},
        {'nOrdNo': 'A3', 'ordSt': 'open', 'avgPrc': '0', 'trdSym': 'Y-EQ'},
    ]
    ob = {o['id']: o for o in kc.get_orderbook()}
    assert ob['A1']['status'] == 2 and ob['A1']['tradedPrice'] == 101.5
    assert ob['A2']['status'] == 5
    assert ob['A3']['status'] == 6


def test_unauthenticated_returns_none():
    kc = _client()
    kc._authenticated = False
    assert kc.place_order('NSE:SBIN-EQ', 10, SIDE_BUY, ORDER_TYPE_MARKET) is None
