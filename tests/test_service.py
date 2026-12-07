import asyncio
import json
import os
from pathlib import Path

import httpx
import pytest

from wb_stocks.config import Settings
from wb_stocks.csv_input import read_snapshot
from wb_stocks.service import Service


ROOT = Path(__file__).resolve().parents[1]
A, B = "0000000000001", "0000000000002"


def test_supplied_csv():
    result = read_snapshot(ROOT / "stocks.csv")
    assert result.rows == 3038
    assert len(result.entries) == 3029
    assert len(result.issues) == 6
    assert any(issue["lines"] == [1565, 2901] for issue in result.issues)
    assert any(entry.amount == 0 for entry in result.entries.values())


def make_service(tmp_path, handler, **overrides):
    path = tmp_path / "stocks.csv"
    path.write_text(f"баркод;остаток\n{A};0\n{B};4\n", encoding="utf-8")
    config = Settings(csv_path=path, data_dir=tmp_path / "data", token="test-token",
                      interval=0, batch_size=1, **overrides)
    return Service(config, httpx.MockTransport(handler))


def api_handler(request):
    if request.url.path.endswith("warehouses"):
        return httpx.Response(200, json=[{"id": 8, "name": "FBS"}])
    if request.url.path.endswith("list"):
        return httpx.Response(200, json={"cards": [
            {"sizes": [{"chrtID": 10, "skus": [A]}, {"chrtID": 20, "skus": [B]}]}
        ], "cursor": {"total": 1}})
    raise AssertionError(str(request.url))


def test_dry_run_and_verified_write(tmp_path):
    puts = []

    def handler(request):
        if request.method == "PUT":
            puts.extend(json.loads(request.content)["stocks"])
            return httpx.Response(204)
        if "/stocks/" in request.url.path:
            ids = json.loads(request.content)["chrtIds"]
            return httpx.Response(200, json={"stocks": [item for item in puts if item["chrtId"] in ids]})
        assert request.headers["Authorization"] == "test-token"
        return api_handler(request)

    service = make_service(tmp_path, handler)
    dry = asyncio.run(service.run(dry=True))
    assert dry["planned"] == 2 and dry["accepted"] == 0 and not puts
    result = asyncio.run(service.run(verify=True))
    assert result["status"] == "success"
    assert result["accepted"] == result["verified"] == 2
    assert puts == [{"chrtId": 10, "amount": 0}, {"chrtId": 20, "amount": 4}]
    assert service.store.latest()["id"] == result["id"]
    assert service.store.last_success()
    assert "test-token" not in (service.config.data_dir / "http.log").read_text()


@pytest.mark.parametrize("code,calls,status", [(500, 4, "success"), (429, 4, "success"),
                                             (403, 2, "partial"), (409, 2, "partial")])
def test_retry_or_terminal(tmp_path, monkeypatch, code, calls, status):
    put_ids = []

    def handler(request):
        if request.method == "PUT":
            item, = json.loads(request.content)["stocks"]
            put_ids.append(item["chrtId"])
            if item["chrtId"] == 20 and len(put_ids) == 2:
                return httpx.Response(code, headers={"Retry-After": "0"},
                                      json={"message": "echo test-token"})
            return httpx.Response(204)
        return api_handler(request)

    monkeypatch.setattr("wb_stocks.service.jitter", lambda _: 0)
    service = make_service(tmp_path, handler)
    result = asyncio.run(service.run())
    assert result["status"] == status
    assert len(put_ids) == calls
    assert result["accepted"] == (2 if status == "success" else 1)
    assert "test-token" not in (service.config.data_dir / "http.log").read_text()


def test_expired_input_and_real_zero_recovery(tmp_path):
    amounts = []

    def handler(request):
        if request.method == "PUT":
            amounts.extend(item["amount"] for item in json.loads(request.content)["stocks"])
            return httpx.Response(204)
        return api_handler(request)

    service = make_service(tmp_path, handler, stale_action="set_one")
    source = service.config.csv_path
    os.utime(source, (10, 10))
    assert asyncio.run(service.run())["status"] == "blocked"
    os.utime(source)
    assert asyncio.run(service.run())["status"] == "success"
    source.unlink()
    assert asyncio.run(service.run())["status"] == "emergency"
    source.write_text(f"баркод;остаток\n{A};0\n{B};4\n")
    assert asyncio.run(service.run())["status"] == "success"
    assert amounts == [0, 4, 1, 1, 0, 4]


def test_new_snapshot_cancels_waiting_retry(tmp_path, monkeypatch):
    attempted = []

    def handler(request):
        if request.method == "PUT":
            position, = json.loads(request.content)["stocks"]
            attempted.append(position)
            if position["chrtId"] == 20:
                return httpx.Response(429, headers={"X-Ratelimit-Retry": "0.12"})
            return httpx.Response(204)
        return api_handler(request)

    monkeypatch.setattr("wb_stocks.service.jitter", lambda _: 0)
    service = make_service(tmp_path, handler)

    async def scenario():
        active = asyncio.create_task(service.run())
        while service.store.latest() is None or service.store.latest()["status"] != "retrying":
            await asyncio.sleep(0.005)
        service.config.csv_path.write_text(f"баркод;остаток\n{A};3\n")
        return await active

    report = asyncio.run(asyncio.wait_for(scenario(), 2))
    assert report["error"] == "changed" and report["accepted"] == 1
    assert len(attempted) == 2


def test_pagination_and_unknown_barcode(tmp_path):
    cursors = []

    def handler(request):
        if request.url.path.endswith("list"):
            settings = json.loads(request.content)["settings"]
            assert settings["filter"] == {"withPhoto": -1}
            cursors.append(settings["cursor"])
            if len(cursors) == 1:
                return httpx.Response(200, json={"cards": [{"sizes": []}] * 100,
                    "cursor": {"total": 100, "updatedAt": "next", "nmID": 100}})
            return httpx.Response(200, json={"cards": [{"sizes": [{"chrtID": 10, "skus": [A]}]}],
                                             "cursor": {"total": 1}})
        return api_handler(request)

    service = make_service(tmp_path, handler)
    report = asyncio.run(service.run(dry=True))
    assert cursors == [{"limit": 100}, {"limit": 100, "updatedAt": "next", "nmID": 100}]
    assert report["planned"] == 1
    assert report["issues"][0]["code"] == "unknown"
    asyncio.run(service.run(dry=True))
    assert len(cursors) == 2


def test_confirmation_survives_restart(tmp_path):
    def handler(request):
        if request.method == "PUT":
            return httpx.Response(204)
        return api_handler(request)

    service = make_service(tmp_path, handler, stale_action="set_one")
    fresh = asyncio.run(service.run())
    service.config.csv_path.unlink()
    reopened = Service(service.config, httpx.MockTransport(handler))
    assert reopened.store.latest()["accepted"] == 2
    assert asyncio.run(reopened.run())["status"] == "emergency"
    assert reopened.store.last_success() == fresh["finished"]


def test_host_guard_blocks_redirect_and_non_stand_hosts(tmp_path):
    calls = []

    def handler(request):
        calls.append(request.url.host)
        return httpx.Response(307, headers={"Location": "https://example.com/stock"})

    service = make_service(tmp_path, handler)
    report = asyncio.run(service.run())
    assert report["status"] == "blocked" and report["http"] == 307
    assert calls == ["marketplace-api.essentq.ru"]
    unsafe = make_service(tmp_path, handler, marketplace_url="https://example.com")
    assert asyncio.run(unsafe.run())["error"] == "endpoint"
    assert calls == ["marketplace-api.essentq.ru"]


def test_posted_inventory_is_only_verified_if_values_match(tmp_path):
    def handler(request):
        if request.method == "PUT":
            return httpx.Response(204)
        if "/stocks/" in request.url.path:
            ids = json.loads(request.content)["chrtIds"]
            return httpx.Response(200, json={"stocks": [{"chrtId": ids[0], "amount": 0}]})
        return api_handler(request)

    service = make_service(tmp_path, handler)
    report = asyncio.run(service.run(verify=True))
    assert report["status"] == "partial"
    assert (report["accepted"], report["verified"], report["failed"]) == (2, 1, 1)
    assert report["batches"][1]["verification"]["affected"][0]["barcodes"] == [B]


def test_busy_process_does_not_replace_active_report(tmp_path):
    service = make_service(tmp_path, api_handler)
    with service.store.run_lock() as locked:
        assert locked
        report = asyncio.run(service.run())
        assert report["error"] == "locked"
        assert service.store.latest() is None


def test_missing_and_stale_are_reported_without_api_calls(tmp_path):
    def unexpected(request):
        raise AssertionError(str(request.url))

    service = make_service(tmp_path, unexpected)
    os.utime(service.config.csv_path, (10, 10))
    assert asyncio.run(service.run())["error"] == "stale"
    service.config.csv_path.unlink()
    assert asyncio.run(service.run())["error"] == "missing"


def test_long_rate_limit_defers_queued_writes(tmp_path):
    put = []

    def handler(request):
        if request.method == "PUT":
            put.extend(json.loads(request.content)["stocks"])
            return httpx.Response(429, headers={"Retry-After": "120"})
        return api_handler(request)

    service = make_service(tmp_path, handler, concurrency=1)
    report = asyncio.run(asyncio.wait_for(service.run(), 1))
    assert len(put) == 1
    assert report["error"] == "rate_deferred"


def test_amount_uses_official_stock_limit(tmp_path):
    path = tmp_path / "stocks.csv"
    path.write_text(f"баркод;остаток\n{A};100000\n{B};100001\n")
    result = read_snapshot(path)
    assert result.entries[A].amount == 100000
    assert B not in result.entries
    assert result.issues[0]["code"] == "amount"


def test_verifies_every_acknowledged_batch_after_retry_exhaustion(tmp_path, monkeypatch):
    attempted = {}
    verified_ids = []

    def handler(request):
        if request.method == "PUT":
            position, = json.loads(request.content)["stocks"]
            item_id = position["chrtId"]
            attempted[item_id] = attempted.get(item_id, 0) + 1
            acknowledge = (item_id == 10) == (attempted[item_id] == 1)
            return httpx.Response(204 if acknowledge else 503)
        if "/stocks/" in request.url.path:
            ids = json.loads(request.content)["chrtIds"]
            verified_ids.extend(ids)
            return httpx.Response(200, json={"stocks": [
                {"chrtId": item, "amount": 0 if item == 10 else 4} for item in ids
            ]})
        return api_handler(request)

    monkeypatch.setattr("wb_stocks.service.jitter", lambda _: 0)
    service = make_service(tmp_path, handler)
    report = asyncio.run(service.run(verify=True))
    assert report["status"] == "partial" and report["error"] == "retry_exhausted"
    assert (report["accepted"], report["failed"], report["verified"]) == (2, 0, 2)
    assert verified_ids == [10, 20]
    assert report["batches"][0]["http"] == 503


def test_structured_and_plaintext_credentials_are_masked(tmp_path):
    def handler(request):
        if request.method == "PUT":
            position, = json.loads(request.content)["stocks"]
            if position["chrtId"] == 10:
                return httpx.Response(409, json=[
                    {"code": "StockRestriction", "cookie": ["PRIVATE_ARRAY"],
                     "nested": {"Api-Key": 948175, "password": "PRIVATE_VALUE"}},
                ])
            return httpx.Response(409, text="Set-Cookie: PRIVATE_LINE\nnormal line")
        return api_handler(request)

    service = make_service(tmp_path, handler)
    report = asyncio.run(service.run())
    log = (service.config.data_dir / "http.log").read_text()
    assert all(value not in log for value in ("PRIVATE_ARRAY", "948175", "PRIVATE_VALUE", "PRIVATE_LINE"))
    assert "normal line" in log
    assert report["batches"][0]["detail"] == "StockRestriction"


def test_accepted_writable_subset_seeds_configured_fallback(tmp_path):
    def handler(request):
        return httpx.Response(204) if request.method == "PUT" else api_handler(request)

    service = make_service(tmp_path, handler, stale_action="set_one")
    source = service.config.csv_path
    source.write_text(f"баркод;остаток\n{A};0\n{B};-1\n")
    fresh = asyncio.run(service.run())
    assert fresh["status"] == "partial" and fresh["accepted"] == 1
    assert service.store.last_success() is None
    source.unlink()
    fallback = asyncio.run(service.run())
    assert fallback["status"] == "emergency" and fallback["accepted"] == 1


def test_interrupted_run_retains_acknowledged_and_pending_batches(tmp_path):
    blocked = asyncio.Event()

    async def handler(request):
        if request.method == "PUT":
            position, = json.loads(request.content)["stocks"]
            if position["chrtId"] == 10:
                return httpx.Response(204)
            blocked.set()
            await asyncio.Event().wait()
        return api_handler(request)

    service = make_service(tmp_path, handler)

    async def scenario():
        active = asyncio.create_task(service.run())
        await blocked.wait()
        active.cancel()
        with pytest.raises(asyncio.CancelledError):
            await active

    asyncio.run(asyncio.wait_for(scenario(), 2))
    report = service.store.latest()
    assert report["error"] == "interrupted" and report["accepted"] == 1
    assert [batch["status"] for batch in report["batches"]] == ["accepted", "interrupted"]
    assert report["batches"][1]["affected"][0]["id"] == 20
