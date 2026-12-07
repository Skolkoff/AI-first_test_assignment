import asyncio
import json
import logging
import re
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from logging.handlers import RotatingFileHandler

import httpx


MAX_TEMPORARY_WAIT = 60
SECRET_KEY = re.compile(r"authorization|cookie|secret|password|token|api[-_ ]?key", re.I)


def clean_text(text, token):
    if token:
        text = text.replace(token, "[redacted]")
    text = re.sub(
        r"(?im)^(\s*(?:proxy-authorization|authorization|set-cookie|cookie|[\w-]*(?:api[-_]?key|token|secret|password))\s*[:=]\s*)[^\r\n]+",
        r"\1[redacted]", text,
    )
    return re.sub(
        r'(?i)("(?:[^"\\]*(?:authorization|cookie|secret|password|token|api[-_ ]?key)[^"\\]*)"\s*:\s*)"(?:\\.|[^"\\])*"',
        r'\1"[redacted]"', text,
    )


def clean_body(text, token):
    def scrub(value):
        if isinstance(value, dict):
            return {
                clean_text(key, token): "[redacted]" if SECRET_KEY.search(key) else scrub(item)
                for key, item in value.items()
            }
        if isinstance(value, list):
            return [scrub(item) for item in value]
        if isinstance(value, str):
            return clean_text(value, token)
        return value

    try:
        return json.dumps(scrub(json.loads(text)), ensure_ascii=False)
    except (ValueError, RecursionError):
        return clean_text(text, token)


def error_codes(data, token):
    entries = data if isinstance(data, list) else [data]
    codes = set()
    for entry in entries:
        code = entry.get("code") if isinstance(entry, dict) else None
        if isinstance(code, str) and re.fullmatch(r"[a-zA-Z0-9_]{1,60}", code):
            codes.add(clean_text(code, token))
    return ", ".join(sorted(codes)[:5]) or None


def safe_headers(headers, token):
    return [
        (key, "[redacted]" if SECRET_KEY.search(key) else clean_text(value, token))
        for key, value in headers.multi_items()
    ]


def retry_delay(headers):
    delays = [0.0]
    for name in ("Retry-After", "X-Ratelimit-Retry"):
        value = headers.get(name)
        if not value:
            continue
        try:
            delay = float(value)
        except ValueError:
            try:
                delay = parsedate_to_datetime(value).timestamp() - time.time()
            except (ValueError, TypeError, OverflowError):
                continue
        if 0 <= delay < float("inf"):
            delays.append(delay)
    return max(delays)


class APIError(Exception):
    def __init__(self, code, http=None, delay=0, detail=None):
        super().__init__(code)
        self.code = code
        self.http = http
        self.delay = delay
        self.detail = detail

    @property
    def transient(self):
        return self.code == "network" or self.http == 429 or (self.http is not None and 500 <= self.http < 600)


class RateLimiter:
    def __init__(self, store, interval):
        self.store = store
        self.interval = interval
        self.next_at = {"content": 0.0, "marketplace": 0.0}
        self.locks = {category: asyncio.Lock() for category in self.next_at}

    async def wait(self, category, guard):
        key = "rate:" + category
        async with self.locks[category]:
            loop = asyncio.get_running_loop()
            while True:
                if guard:
                    guard()
                delay = max(self.next_at[category] - loop.time(), self.store.state(key, 0) - time.time())
                if delay <= 0:
                    break
                if delay > MAX_TEMPORARY_WAIT:
                    raise APIError("rate_deferred", 429, delay)
                await asyncio.sleep(min(delay, 0.25))
            self.next_at[category] = loop.time() + self.interval
            self.store.remember(key, time.time() + self.interval)

    def postpone(self, category, delay):
        key = "rate:" + category
        self.store.remember(key, max(self.store.state(key, 0), time.time() + delay))


class WBClient:
    def __init__(self, config, store, run_id, transport=None):
        self.config = config
        self.run_id = run_id
        self.rate = RateLimiter(store, config.interval)
        self.slots = asyncio.Semaphore(config.concurrency)
        self.stopped = False
        self.http = httpx.AsyncClient(
            timeout=httpx.Timeout(15, connect=5), follow_redirects=False, trust_env=False,
            transport=transport, headers={"Authorization": config.token},
        )

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        await self.http.aclose()

    def log(self, entry):
        # A handler per write avoids leaked file handles across short-lived CLI runs.
        handler = RotatingFileHandler(self.config.data_dir / "http.log", maxBytes=5_000_000,
                                      backupCount=4, encoding="utf-8")
        try:
            line = json.dumps(entry, ensure_ascii=False)
            handler.emit(logging.LogRecord("wb_http", logging.INFO, "", 0, line, (), None))
        finally:
            handler.close()

    async def request(self, category, method, path, expected, *, payload=None, batch=None, attempt=1,
                      guard=None, on_start=None):
        base = self.config.endpoint(category)
        request = self.http.build_request(method, base + path, json=payload)
        async with self.slots:
            if self.stopped:
                raise APIError("batch_skipped")
            await self.rate.wait(category, guard)
            if self.stopped:
                raise APIError("batch_skipped")
            if on_start:
                on_start()
            started = time.monotonic()
            record = {
                "time": datetime.now(timezone.utc).isoformat(), "run": self.run_id,
                "batch": batch, "attempt": attempt, "method": method, "url": str(request.url),
                "request_headers": safe_headers(request.headers, self.config.token),
                "status": None, "response_headers": [], "body": None,
            }
            try:
                response = await self.http.send(request)
                record.update(status=response.status_code,
                              response_headers=safe_headers(response.headers, self.config.token),
                              body=clean_body(response.text, self.config.token))
                if response.status_code != expected:
                    delay = retry_delay(response.headers) if response.status_code in {429, 503} else 0
                    if response.status_code == 429:
                        self.rate.postpone(category, max(delay, self.config.interval))
                    if response.status_code in {401, 403}:
                        self.stopped = True
                    detail = None
                    try:
                        detail = error_codes(response.json(), self.config.token)
                    except ValueError:
                        pass
                    raise APIError("http", response.status_code, delay, detail)
                if expected == 204:
                    return None
                try:
                    return response.json()
                except ValueError as exc:
                    raise APIError("api_schema", response.status_code) from exc
            except httpx.RequestError as exc:
                record["network_error"] = type(exc).__name__
                raise APIError("network") from exc
            finally:
                record["elapsed_ms"] = round((time.monotonic() - started) * 1000)
                self.log(record)

    async def warehouse(self, requested):
        data = await self.request("marketplace", "GET", "/api/v3/warehouses", 200)
        if not isinstance(data, list) or any(
            not isinstance(item, dict) or type(item.get("id")) is not int or item["id"] <= 0
            or not isinstance(item.get("name"), str) for item in data
        ) or len({item["id"] for item in data}) != len(data):
            raise APIError("api_schema")
        eligible = [
            {"id": item["id"], "name": clean_text(item["name"], self.config.token)}
            for item in data if not item.get("isDeleting") and not item.get("isProcessing")
            and item.get("deliveryType", 1) == 1
        ]
        if requested is not None:
            match = next((item for item in eligible if item["id"] == requested), None)
            if match:
                return match
        elif len(eligible) == 1:
            return eligible[0]
        raise APIError("warehouse", detail=[
            {"id": item["id"], "name": clean_text(item["name"], self.config.token)} for item in data
        ])

    async def catalog(self):
        cursor = {"limit": 100}
        seen = set()
        index = {}
        while True:
            data = await self.request("content", "POST", "/content/v2/get/cards/list", 200,
                                      payload={"settings": {"cursor": cursor, "filter": {"withPhoto": -1}}})
            try:
                cards = data["cards"]
                page = data["cursor"]
                if not isinstance(cards, list) or not isinstance(page, dict) or len(cards) > 100:
                    raise TypeError
                for card in cards:
                    if not isinstance(card["sizes"], list):
                        raise TypeError
                    for size in card["sizes"]:
                        chrt_id = size["chrtID"]
                        skus = size["skus"]
                        if (type(chrt_id) is not int or chrt_id <= 0 or not isinstance(skus, list)
                                or any(not isinstance(sku, str) or not sku for sku in skus)):
                            raise TypeError
                        for sku in skus:
                            index.setdefault(sku, set()).add(chrt_id)
                if len(cards) < 100:
                    return {sku: sorted(ids) for sku, ids in index.items()}
                stamp = (page["updatedAt"], page["nmID"])
                if not isinstance(stamp[0], str) or not stamp[0] or type(stamp[1]) is not int or stamp[1] <= 0:
                    raise TypeError
            except (TypeError, KeyError) as exc:
                raise APIError("api_schema") from exc
            if stamp in seen:
                raise APIError("cursor")
            seen.add(stamp)
            cursor = {"limit": 100, "updatedAt": stamp[0], "nmID": stamp[1]}

    async def update(self, warehouse, positions, batch, attempt, guard, on_start=None):
        payload = {"stocks": [{"chrtId": item["id"], "amount": item["amount"]} for item in positions]}
        await self.request("marketplace", "PUT", f"/api/v3/stocks/{warehouse}", 204,
                           payload=payload, batch=batch, attempt=attempt, guard=guard, on_start=on_start)

    async def quantities(self, warehouse, ids, batch, attempt=1):
        wanted = set(ids)
        for read_attempt in range(1, 4):
            try:
                data = await self.request("marketplace", "POST", f"/api/v3/stocks/{warehouse}", 200,
                                          payload={"chrtIds": ids}, batch=batch, attempt=attempt)
                break
            except APIError as exc:
                if not exc.transient or read_attempt == 3 or exc.delay > MAX_TEMPORARY_WAIT:
                    raise
                await asyncio.sleep(max(2 ** (read_attempt - 1), exc.delay))
        try:
            if not isinstance(data["stocks"], list):
                raise TypeError
            found = {}
            for item in data["stocks"]:
                item_id, amount = item["chrtId"], item["amount"]
                if type(item_id) is not int or type(amount) is not int or amount < 0:
                    raise TypeError
                if item_id not in wanted:
                    continue
                if item_id in found and found[item_id] != amount:
                    raise TypeError
                found[item_id] = amount
        except (TypeError, KeyError) as exc:
            raise APIError("api_schema") from exc
        return found

    async def verify(self, warehouse, positions, batch, attempt):
        expected = {item["id"]: item["amount"] for item in positions}
        found = await self.quantities(warehouse, list(expected), batch, attempt)
        return [item_id for item_id, amount in expected.items() if found.get(item_id) != amount]
