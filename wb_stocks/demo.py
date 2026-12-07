import json
import os
import time
import shutil
from dataclasses import replace
from pathlib import Path

import httpx

from .config import Settings
from .csv_input import read_snapshot
from .service import Service


class SimulatedWB:
    def __init__(self, path):
        self.catalog = [
            {"nmID": number, "sizes": [{"chrtID": number, "skus": [barcode]}]}
            for number, barcode in enumerate(sorted(read_snapshot(path).entries), 1)
        ]
        self.amounts = {}
        self.throttle_next = False
        self.fail_id = None

    def __call__(self, request):
        path = request.url.path
        if path == "/api/v3/warehouses" and request.method == "GET":
            return httpx.Response(200, json=[{"id": 101, "name": "FBS Demo"}])
        body = json.loads(request.content)
        if path == "/content/v2/get/cards/list" and request.method == "POST":
            start = body["settings"]["cursor"].get("nmID", 0)
            cards = self.catalog[start:start + 100]
            last = start + len(cards)
            return httpx.Response(200, json={"cards": cards, "cursor": {
                "total": len(cards), "updatedAt": "2026-01-01T00:00:00Z", "nmID": last,
            }})
        if path == "/api/v3/stocks/101":
            if request.method == "PUT":
                if self.throttle_next:
                    self.throttle_next = False
                    return httpx.Response(429, headers={"X-Ratelimit-Retry": "0.3"})
                if any(item["chrtId"] == self.fail_id for item in body["stocks"]):
                    return httpx.Response(503, json={"code": "DemoTemporarilyUnavailable"})
                for item in body["stocks"]:
                    self.amounts[item["chrtId"]] = item["amount"]
                return httpx.Response(204)
            if request.method == "POST":
                return httpx.Response(200, json={"stocks": [
                    {"chrtId": item, "amount": self.amounts[item]}
                    for item in body["chrtIds"] if item in self.amounts
                ]})
        return httpx.Response(404)


class DemoService(Service):
    def __init__(self, config, api):
        super().__init__(config, httpx.MockTransport(api))
        self.api = api
        self.verify_writes = True
        self.retry_backoff = lambda attempt: attempt * 0.55

    async def demo_scenario(self):
        source = self.config.csv_path
        original = source.read_bytes()
        entries = read_snapshot(source).entries
        reports = []

        def exchange(data):
            replacement = source.with_suffix(".next")
            replacement.write_bytes(data)
            replacement.replace(source)

        def generated(amounts):
            return ("баркод;остаток\n" + "".join(
                f"{barcode};{amount}\n" for barcode, amount in amounts
            )).encode()

        async def step(name, **options):
            report = await self.run(mode="demo", trigger="scenario", scenario_step=name, **options)
            reports.append(report)

        try:
            exchange(original)
            await step("baseline")
            exchange(generated((barcode, 0) for barcode in sorted(entries)))
            await step("mass_zero")
            exchange(original)
            threshold = self.config.stale_seconds - self.config.alert_lead_seconds / 2
            stamp = time.time() - threshold
            os.utime(source, (stamp, stamp))
            await step("near_stale", dry=True)
            codes = sorted(entries)
            limit = min(len(codes), self.config.batch_size * 2 - 1)
            exchange(generated(
                (barcode, entries[barcode].amount + int(index < limit))
                for index, barcode in enumerate(codes)
            ))
            self.api.throttle_next = True
            self.api.fail_id = self.config.batch_size + 1
            await step("retry_failure")
        finally:
            self.api.throttle_next = False
            self.api.fail_id = None
            exchange(original)
        await step("recovery")
        return reports


def demo_service(directory: Path):
    source = directory / "stocks.csv"
    shutil.copyfile(Path(__file__).resolve().parents[1] / "stocks.csv", source)
    config = replace(Settings(), csv_path=source, data_dir=directory / "state",
                     token="local-demo-credential", warehouse_id=101, interval=0)
    return DemoService(config, SimulatedWB(source))
