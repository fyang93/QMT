"""Protocol-level offline checks against the strategy source, using the existing Tornado stub."""
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from test_universe_protocol import qmt


class Context:
    get_number = 7

    @property
    def get_property(self):
        raise AssertionError("discovery evaluated a property")

    def get_echo(self, value=None, option=None):
        return [value, option]

    def get_nullable(self):
        return None

    def get_broken(self):
        raise ValueError("native read failed")

    def get_market_data_ex(self, *args, **kwargs):
        return {"args": args, "kwargs": kwargs}

    def get_market_data(self, fields, stock_code, start_time, end_time, skip_paused, period,
                        dividend_type="none", count=-1, subscribe=True):
        return {"period": period, "subscribe": subscribe}

    def get_future_reader(self, symbols, period, startTime, endTime, count=-1):
        return symbols

    def get_debt_contract(self):
        raise AssertionError("trade reader invoked")


def handler(cls=qmt.DataCallHandler, body=None, token=qmt.TOKEN):
    h = cls.__new__(cls)
    h.request = SimpleNamespace(body=body if isinstance(body, bytes) else json.dumps(body or {}).encode(),
                                headers={"X-Token": token})
    h.application = SimpleNamespace(ContextInfo=Context())
    h.write, h.set_status, h.finish = Mock(), Mock(), Mock()
    h.prepare()
    return h


def call(fn, *args, **kwargs):
    h = handler(body={"fn": fn, "args": args, "kwargs": kwargs})
    h.post()
    return json.loads(h.write.call_args[0][0])


def test_capabilities_and_dispatch_use_the_same_rule():
    h = handler(qmt.CapabilitiesHandler)
    h.get()
    caps = json.loads(h.write.call_args[0][0])
    assert caps["api_version"] == "generic-call-1"
    assert caps["allowed_functions"] == sorted(["get_nullable", "get_echo", "get_broken", "get_market_data_ex",
                                                "get_market_data", "get_future_reader"])
    assert caps["caps"]["call_response_bytes"] == 16 * 1024**2
    assert caps["caps"]["call_body_bytes"] == 64 * 1024
    denied = "order trade account deal position pass cancel money credit smart_algo".split()
    assert set(denied) <= set(caps["allow_rule"]["denied_substrings"])
    for name in ["passorder", "get_X", "get_echo.x", "get_echo\n", "get_debt_contract", "get_new_purchase_limit",
                 *("get_a_" + part + "_b" for part in denied)]:
        with pytest.raises(qmt.HTTPError) as error:
            call(name)
        assert error.value.status_code == 403
    for name in ["get_missing", "get_number", "get_property"]:
        with pytest.raises(qmt.HTTPError) as error:
            call(name)
        assert error.value.status_code == 404
    for cls in (qmt.CapabilitiesHandler, qmt.DataCallHandler):
        with pytest.raises(qmt.HTTPError) as error:
            handler(cls, token="invalid")
        assert error.value.status_code == 401


@pytest.mark.parametrize("raw", [b"not JSON", b"[]", b'{"fn":1}', b'{"fn":"get_echo","args":{}}',
                                 b'{"fn":"get_echo","kwargs":[]}', b'{"fn":"get_echo","value":3}',
                                 b'{"fn":"get_echo","args":[{"nested":[NaN]}]}', b'\xff'])
def test_bad_json_or_argument_envelope(raw):
    with pytest.raises(qmt.HTTPError) as error:
        handler(body=raw).post()
    assert error.value.status_code == 400


def test_json_dispatch_and_limits_distinguish_native_null_from_failure(monkeypatch):
    obj = ["汉字", 1, 1.5, False, None, {"list": []}]
    assert call("get_echo", obj, option={"mode": True}) == {"fn": "get_echo", "result": [obj, {"mode": True}]}
    assert call("get_nullable") == {"fn": "get_nullable", "result": None}
    h = handler(body={"fn": "get_broken"})
    h.post()
    h.set_status.assert_called_once_with(500)
    assert "native read failed" in json.loads(h.finish.call_args[0][0])["error"]
    h.write.assert_not_called()
    with pytest.raises(qmt.HTTPError) as error:
        handler(body=b" " * (64 * 1024 + 1))
    assert error.value.status_code == 413
    size = len(qmt.encode_call_result("get_echo", [obj, None]))
    monkeypatch.setattr(qmt, "_CALL_RESPONSE_BYTES", size)
    assert call("get_echo", obj)["result"] == [obj, None]
    monkeypatch.setattr(qmt, "_CALL_RESPONSE_BYTES", size - 1)
    with pytest.raises(qmt.HTTPError) as error:
        call("get_echo", obj)
    assert error.value.status_code == 413 and "page by time range" in error.value.log_message


START, END = "20240102000000", "20240102235959"
STOCKS = ["600000.SH"]


def test_native_layouts_dont_subscribe_and_runtime_signatures_bind_positional_bounds():
    assert call("get_market_data_ex", [], STOCKS, "tick", START, END)["result"] == {
        "args": [[], STOCKS, "tick", START, END, -1, "follow", True, False], "kwargs": {}}
    assert call("get_market_data_ex", stock_code=STOCKS, period="tick", start_time=START, end_time=END)["result"]["args"][-1] is False
    assert call("get_market_data_ex", [], STOCKS, "tick", START, END, -1, "none", False, False)["result"]["kwargs"] == {}
    assert call("get_market_data", [], STOCKS, START, END, True, "tick")["result"] == {"period": "tick", "subscribe": False}
    assert call("get_future_reader", STOCKS, "l2quote", START, END)["result"] == STOCKS
    for period, count, symbols in (("1m", 2000, 5), ("5m", 2000, 5), ("1d", 366, 20)):
        assert call("get_market_data_ex", [], STOCKS * symbols, period, count=count)["result"]


def test_inspected_market_reader_disables_native_default_and_respects_signature(monkeypatch):
    def get_market_data_ex(self, fields, stock_list, period, start_time, end_time, /, count=-1, *, subscribe=True):
        return subscribe
    monkeypatch.setattr(Context, "get_market_data_ex", get_market_data_ex)
    assert call("get_market_data_ex", [], STOCKS, "tick", START, END)["result"] is False
    with pytest.raises(qmt.HTTPError):
        call("get_market_data_ex", [], STOCKS, "tick", START, END, subscribe=True)


def test_legacy_auto_subscribing_reader_is_not_exposed(monkeypatch):
    def legacy(self, fields, stock_code, start_time, end_time, skip_paused, period, **kwargs):
        pytest.fail("legacy get_market_data would acquire an untracked subscription")
    monkeypatch.setattr(Context, "get_market_data", legacy)
    h = handler(qmt.CapabilitiesHandler)
    h.get()
    assert "get_market_data" not in json.loads(h.write.call_args[0][0])["allowed_functions"]
    with pytest.raises(qmt.HTTPError) as error:
        call("get_market_data", [], STOCKS, START, END, True, "tick", subscribe=False)
    assert error.value.status_code == 403 and "get_market_data_ex" in error.value.log_message


def test_local_data_and_trading_dates_require_bounds_the_native_reader_honors(monkeypatch):
    monkeypatch.setattr(Context, "get_local_data", Context.get_market_data_ex, raising=False)
    monkeypatch.setattr(Context, "get_trading_dates", Context.get_market_data_ex, raising=False)
    assert call("get_local_data", STOCKS[0], START, END, "tick", count=-1)["result"]
    with pytest.raises(qmt.HTTPError):
        call("get_local_data", STOCKS[0], START, END, "tick", count=100)
    with pytest.raises(qmt.HTTPError):
        call("get_trading_dates", STOCKS[0], START, "", 1, "1d")


def test_opaque_readers_require_named_history_bounds(monkeypatch):
    def opaque(method):
        raise ValueError("no signature")
    monkeypatch.setattr(qmt.inspect, "signature", opaque)
    assert call("get_echo", STOCKS[0])["result"] == [STOCKS[0], None]
    with pytest.raises(qmt.HTTPError):
        call("get_future_reader", STOCKS, "newperiod", START, END)
    assert call("get_future_reader", symbols=STOCKS, period="newperiod", startTime=START, endTime=END)["result"] == STOCKS


@pytest.mark.parametrize("fn,args,kwargs", [
    ("get_market_data_ex", [[], STOCKS, "tick", START, END, -1, "none", False, True], {}),
    ("get_market_data_ex", [[], STOCKS, "tick", START, END], {"subscribe": "false"}),
    ("get_market_data_ex", [[], STOCKS, "tick", START, END], {"period": "1d"}),
    ("get_market_data_ex", [[], STOCKS, "tick"], {"count": 1}),
    ("get_market_data_ex", [[], STOCKS, "1m"], {"count": 2001}),
    ("get_market_data_ex", [[], STOCKS * 21, "1d"], {"count": 1}),
    ("get_market_data", [[], STOCKS, START, "20240103000000", True, "tick"], {}),
    ("get_market_data", [[], STOCKS, START, "20240110000000", True, "5m"], {}),
    ("get_market_data_ex", [], {"stock_code": STOCKS * 6, "period": "l2order", "start_time": START, "end_time": END}),
    ("get_market_data_ex", [[], [], "1d"], {"count": 2}),
    ("get_future_reader", [STOCKS, "l2quote", START, "20240103000000"], {}),
    ("get_future_reader", [STOCKS * 6, "tick", START, END], {}),
])
def test_period_bounds_fail_before_native_call(fn, args, kwargs):
    with pytest.raises(qmt.HTTPError) as error:
        call(fn, *args, **kwargs)
    assert error.value.status_code == 400


@pytest.mark.parametrize("period,end,rejected_end", [
    ("1d", "20250102000000", "20250102000001"),
    *((p, "20240109000000", "20240109000001") for p in ("1m", "5m", "15m", "30m", "1h")),
    *((p, END, "20240103000000") for p in ("tick", "l2order", "futureperiod")),
])
def test_download_period_policy(period, end, rejected_end):
    body = dict(client_id="client", symbols=STOCKS, period=period, start_time=START, end_time=end)
    assert qmt.validate_download(body) == ("client", STOCKS, period, START, end)
    for invalid in (dict(body, end_time=rejected_end), dict(body, period=""), dict(body, period="1M"),
                    dict(body, period="tick/1m")):
        with pytest.raises(qmt.HTTPError) as error:
            qmt.validate_download(invalid)
        assert error.value.status_code == 400


def test_runner_without_module_level_inspect(monkeypatch):
    # QMT executes the strategy source without keeping the module-level `inspect` name.
    monkeypatch.delattr(qmt, "inspect")
    h = handler(qmt.CapabilitiesHandler)
    h.get()
    caps = json.loads(h.write.call_args[0][0])
    assert "get_market_data_ex" in caps["allowed_functions"] and caps["reader_errors"] == {}
    assert call("get_echo", 1)["result"] == [1, None]
