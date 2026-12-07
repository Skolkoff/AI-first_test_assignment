import asyncio
import json

import httpx

from test_service import A, B, api_handler, make_service


class InventoryMock:
    def __init__(self):
        self.current = {}
        self.puts = []
        self.reads = []

    def __call__(self, request):
        if request.method == 'PUT':
            payload = json.loads(request.content)['stocks']
            self.puts.extend(payload)
            self.current.update({item['chrtId']: item['amount'] for item in payload})
            return httpx.Response(204)
        if '/stocks/' in request.url.path:
            ids = json.loads(request.content)['chrtIds']
            self.reads.extend(ids)
            return httpx.Response(200, json={'stocks': [
                {'chrtId': item, 'amount': self.current[item]} for item in ids if item in self.current
            ]})
        return api_handler(request)


def test_normal_pass_only_sends_changed_and_control_verifies_all(tmp_path):
    api = InventoryMock()
    service = make_service(tmp_path, api)
    first = asyncio.run(service.run(verify=True))
    assert first['accepted'] == first['verified'] == 2
    assert first['detected_to_put'] is not None and first['detected_to_verify'] is not None
    service.config.csv_path.write_text(f'баркод;остаток\n{A};0\n{B};8\n')
    api.puts.clear()
    api.reads.clear()
    second = asyncio.run(service.run(verify=True))
    assert (second['planned'], second['accepted'], second['skipped'], second['verified']) == (2, 1, 1, 2)
    assert api.puts == [{'chrtId': 20, 'amount': 8}]
    assert sorted(api.reads) == [10, 20]


def test_reconciliation_repairs_external_drift(tmp_path):
    api = InventoryMock()
    service = make_service(tmp_path, api)
    asyncio.run(service.run())
    api.puts.clear()
    api.current[20] = 37
    report = asyncio.run(service.run(reconcile=True))
    assert (report['reconciled'], report['drift'], report['skipped']) == (2, 1, 1)
    assert api.puts == [{'chrtId': 20, 'amount': 4}]


def test_mass_guard_blocks_and_only_approves_the_exact_plan(tmp_path):
    api = InventoryMock()
    service = make_service(tmp_path, api, mass_change_minimum=1)
    asyncio.run(service.run())
    api.puts.clear()
    source = service.config.csv_path
    source.write_text(f'баркод;остаток\n{A};0\n{B};0\n')
    blocked = asyncio.run(service.run())
    assert blocked['error'] == 'mass_change' and blocked['guard']['new_zeros'] == 1
    assert not api.puts
    source.write_text(f'баркод;остаток\n{B};0\n')
    wrong = asyncio.run(service.run(approve=blocked['id']))
    assert wrong['error'] == 'approval_invalid' and not api.puts
    source.write_text(f'баркод;остаток\n{A};0\n{B};0\n')
    approved = asyncio.run(service.run(approve=blocked['id']))
    assert approved['guard']['approved'] and approved['accepted'] == 1
    assert api.puts == [{'chrtId': 20, 'amount': 0}]
    stale = asyncio.run(service.run(approve=blocked['id']))
    assert stale['error'] == 'approval_invalid'


def test_dry_run_never_claims_an_approval(tmp_path):
    api = InventoryMock()
    service = make_service(tmp_path, api, mass_change_minimum=1)
    asyncio.run(service.run())
    api.puts.clear()
    service.config.csv_path.write_text(f'баркод;остаток\n{A};0\n{B};0\n')
    dry = asyncio.run(service.run(dry=True))
    assert dry['guard']['new_zeros'] == 1 and not dry['guard']['approved'] and not api.puts


def test_demo_scenario_shows_guard_retry_notifications_and_verified_recovery(tmp_path):
    from wb_stocks.demo import demo_service
    from wb_stocks.notifications import history

    service = demo_service(tmp_path)
    original = service.config.csv_path.read_bytes()
    reports = asyncio.run(service.demo_scenario())
    baseline, blocked, near_stale, failure, recovery = reports
    assert baseline["accepted"] == baseline["verified"] == 3029
    assert blocked["error"] == "mass_change" and blocked["accepted"] == 0
    assert near_stale["mode"] == "dry"
    assert failure["error"] == "retry_exhausted" and failure["accepted"] == 1000
    assert failure["attempts"][0][0]["http"] == 429
    assert (recovery["accepted"], recovery["verified"]) == (1999, 3029)
    assert recovery["skipped"] == 1030
    assert sum(amount == 0 for amount in service.api.amounts.values()) > 0
    assert [event["kind"] for event in history(service.store)] == ["recovered", "approaching"]
    assert service.config.csv_path.read_bytes() == original


def test_interrupted_delta_invalidates_cached_amounts(tmp_path):
    api = InventoryMock()
    service = make_service(tmp_path, api)
    asyncio.run(service.run())
    entered = asyncio.Event()
    stalled = True

    async def handler(request):
        if request.method == 'PUT' and stalled:
            item, = json.loads(request.content)['stocks']
            if item['chrtId'] == 20:
                entered.set()
                await asyncio.Event().wait()
        return api(request)

    service.transport = httpx.MockTransport(handler)
    source = service.config.csv_path
    source.write_text(f'баркод;остаток\n{A};1\n{B};8\n')

    async def interrupt():
        job = asyncio.create_task(service.run())
        await entered.wait()
        job.cancel()
        try:
            await job
        except asyncio.CancelledError:
            pass

    asyncio.run(asyncio.wait_for(interrupt(), 2))
    assert api.current[10] == 1
    stalled = False
    source.write_text(f'баркод;остаток\n{A};0\n{B};4\n')
    asyncio.run(service.run())
    assert api.current == {10: 0, 20: 4}
