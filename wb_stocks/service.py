import asyncio
import hashlib
import random
import time
from collections import defaultdict
from uuid import uuid4

from .csv_input import InputError, identity, issue, read_snapshot
from .inventory import mass_change
from .notifications import observe
from .store import Store
from .wb_api import APIError, MAX_TEMPORARY_WAIT, WBClient


def jitter(attempt):
    return 2 ** (attempt - 1) + random.uniform(0, 0.5)


def map_positions(snapshot, index):
    grouped = defaultdict(list)
    issues = []
    matched = 0
    for barcode, entry in snapshot.entries.items():
        ids = index.get(barcode, [])
        if len(ids) != 1:
            issues.append(issue("ambiguous" if ids else "unknown", [barcode], entry.lines, ids=ids))
            continue
        matched += 1
        grouped[ids[0]].append((barcode, entry))
    positions = []
    for item_id, entries in sorted(grouped.items()):
        amounts = {entry.amount for _, entry in entries}
        barcodes = [barcode for barcode, _ in entries]
        if len(amounts) > 1:
            lines = sorted(line for _, entry in entries for line in entry.lines)
            issues.append(issue("id_conflict", barcodes, lines, ids=[item_id], values=sorted(amounts)))
        else:
            positions.append({"id": item_id, "amount": entries[0][1].amount, "barcodes": barcodes})
    return positions, issues, matched


def mark_interrupted(report):
    report.update(status="blocked", error="interrupted", retry_at=None)
    for batch in report["batches"]:
        if batch["status"] == "pending":
            batch["status"] = "interrupted"


class Service:
    def __init__(self, config, transport=None):
        self.config = config
        self.store = Store(config.data_dir)
        self.transport = transport
        self.scope = hashlib.sha256(
            (config.content_url + "|" + config.marketplace_url + "|" + config.token).encode()
        ).hexdigest()
        self.verify_writes = False
        self.retry_backoff = None

    async def run(self, *, dry=False, verify=False, mode="once", triggered_at=None, trigger="manual",
                  reconcile=False, approve=None, scenario_step=None):
        started = time.time()
        monotonic_start = time.monotonic()
        report = {
            "id": uuid4().hex[:12], "started": started, "finished": None, "duration": None,
            "status": "running", "mode": "dry" if dry else mode, "csv_age": None, "warehouse": None,
            "rows": 0, "candidates": 0, "duplicates": 0, "matched": 0, "planned": 0,
            "accepted": 0, "verified": None, "failed": 0, "issues": [], "batches": [],
            "trigger": trigger, "scenario_step": scenario_step, "detected": min(started, triggered_at) if triggered_at else started,
            "detected_to_put": None, "detected_to_verify": None, "write_count": 0,
            "skipped": 0, "reconciled": 0, "drift": 0, "guard": None,
            "attempt": 0, "attempts": [], "incident": None, "error": None, "retry_at": None,
        }
        with self.store.run_lock() as locked:
            if not locked:
                report.update(status="blocked", error="locked", finished=time.time(), duration=0)
                return report
            previous = self.store.latest()
            if previous and previous["status"] in {"running", "retrying"}:
                mark_interrupted(previous)
                previous.update(finished=started, duration=None)
                self.store.save(previous)
            self.store.save(report)
            confirmed = None
            try:
                confirmed = await self.process(
                    report, dry, verify or self.verify_writes, mode == "auto", reconcile, approve
                )
            except InputError as exc:
                report.update(status="blocked", error=str(exc))
            except APIError as exc:
                report.update(status="blocked", error=exc.code, http=exc.http, detail=exc.detail)
            except asyncio.CancelledError:
                mark_interrupted(report)
                raise
            finally:
                if report["status"] in {"running", "retrying"}:
                    report.update(status="blocked", error="internal")
                report.update(finished=time.time(), duration=time.monotonic() - monotonic_start,
                              retry_at=None)
                self.store.save(report, confirmed)
        return report

    async def process(self, report, dry, verify, automatic, reconcile, approve):
        config = self.config
        source = config.csv_path
        try:
            stamp = identity(source)
        except OSError as exc:
            raise InputError("read_error") from exc
        incident = None
        if stamp is None:
            incident = "missing"
        else:
            age = max(0, time.time() - stamp[3] / 1e9)
            report["csv_age"] = age
            if age > config.stale_seconds:
                incident = "stale"
        report["incident"] = incident
        observe(self.store, stamped_at=stamp[3] / 1e9 if stamp is not None else None,
                observed_at=time.time(), stale_seconds=config.stale_seconds,
                lead_seconds=min(config.alert_lead_seconds, config.stale_seconds // 2),
                run_id=report["id"], warehouse_id=config.warehouse_id)

        def guard():
            try:
                if identity(source) == stamp:
                    return
            except (OSError, InputError):
                pass
            raise APIError("changed")

        if incident and config.stale_action == "report" and not dry:
            report.update(status="emergency", error=incident)
            return
        if stamp is not None:
            snapshot = await asyncio.to_thread(read_snapshot, source)
            if snapshot.stamp != stamp:
                raise InputError("changed")
            report.update(rows=snapshot.rows, candidates=len(snapshot.entries), issues=list(snapshot.issues),
                          duplicates=snapshot.duplicates)
            if not snapshot.entries:
                raise InputError("no_candidates")
        if not config.token:
            report.update(status="blocked", error="token")
            return
        for category in ("content", "marketplace", "common"):
            try:
                config.endpoint(category)
            except ValueError as exc:
                raise APIError("endpoint", detail=str(exc)) from exc

        self.store.save(report)
        async with WBClient(config, self.store, report["id"], self.transport) as client:
            warehouse = await client.warehouse(config.warehouse_id)
            report["warehouse"] = warehouse
            confirmed_key = f"confirmed:{self.scope}:{warehouse['id']}"
            emergency_write = incident and config.stale_action == "set_one"
            if emergency_write:
                baseline = self.store.state(confirmed_key, [])
                if not baseline:
                    raise APIError("no_baseline")
                positions = [dict(item, amount=1) for item in baseline]
            elif stamp is None:
                raise InputError("missing")
            else:
                index = await self.catalog(client, snapshot, report)
                positions, issues, matched = map_positions(snapshot, index)
                report["issues"].extend(issues)
                report["matched"] = matched
            report["planned"] = len(positions)
            if not positions:
                raise APIError("no_matches")
            if emergency_write:
                if approve:
                    raise APIError("approval_invalid")
                if not dry:
                    # Fallback may have changed any previously remembered amount, including zeros.
                    self.store.remember(f"quantities:{confirmed_key}", {})
                    await self.apply(client, warehouse["id"], positions, [], report, guard, verify, automatic)
                    if not report["error"] and not report["failed"]:
                        report.update(status="emergency", error=incident)
                else:
                    report["status"] = "planned"
                return
            return await self.apply_fresh(client, warehouse["id"], positions, confirmed_key, report, guard,
                                          dry=dry, verify=verify, automatic=automatic, reconcile=reconcile,
                                          approve=approve)

    async def apply_fresh(self, client, warehouse, positions, state_key, report, guard, *,
                          dry, verify, automatic, reconcile, approve):
        config = self.config
        key = f"quantities:{state_key}"
        baseline_key = f"csv:{state_key}"
        reconciliation_key = f"reconciled:{state_key}"
        desired = {str(item["id"]): item["amount"] for item in positions}
        change = mass_change(positions, self.store.state(baseline_key, {}),
                             warehouse_scope=state_key, limit_percent=config.mass_change_percent,
                             minimum=config.mass_change_minimum)
        report["guard"] = change
        if dry:
            report["status"] = "partial" if report["issues"] or change else "planned"
            return
        if approve:
            previous = self.store.by_id(approve)
            used_key = f"approval:{approve}"
            if (not change or not previous or previous["error"] != "mass_change"
                    or previous["guard"]["signature"] != change["signature"]
                    or self.store.state(used_key)):
                raise APIError("approval_invalid")
            guard()
            self.store.remember(used_key, True)
            change["approved"] = True
        elif change:
            raise APIError("mass_change")

        remembered = self.store.state(key, {})
        known = [item["id"] for item in positions if str(item["id"]) in remembered]
        due = time.time() - self.store.state(reconciliation_key, 0) >= config.reconcile_seconds
        if known and (reconcile or (automatic and due)):
            observed = {}
            for offset in range(0, len(known), config.batch_size):
                ids = known[offset:offset + config.batch_size]
                observed.update(await client.quantities(warehouse, ids, f"reconcile-{offset // config.batch_size + 1}"))
            report["reconciled"] = len(known)
            for item_id in known:
                item_key = str(item_id)
                actual = observed.get(item_id)
                if actual != remembered[item_key]:
                    report["drift"] += 1
                    if actual is None:
                        remembered.pop(item_key)
                    else:
                        remembered[item_key] = actual
            self.store.remember(key, remembered)
            self.store.remember(reconciliation_key, time.time())

        send, skip = [], []
        for item in positions:
            group = skip if remembered.get(str(item["id"])) == item["amount"] else send
            group.append(item)
        report["skipped"] = len(skip)
        if send:
            # A request interrupted after dispatch may still have reached WB.
            for item in send:
                remembered.pop(str(item["id"]), None)
            self.store.remember(key, remembered)
        acknowledged = await self.apply(client, warehouse, send, skip, report, guard, verify, automatic)
        for item in acknowledged:
            remembered[str(item["id"])] = item["amount"]
        if report["failed"]:
            for batch in report["batches"]:
                for item in batch.get("verification", {}).get("affected", []):
                    remembered.pop(str(item["id"]), None)
        self.store.remember(key, remembered)
        if not report["error"] and not report["failed"]:
            self.store.remember(baseline_key, desired)
            if not known:
                self.store.remember(reconciliation_key, time.time())
            return state_key, [{"id": item["id"], "barcodes": item["barcodes"]} for item in positions]

    async def apply(self, client, warehouse, send, skip, report, guard, verify, automatic):
        guard()
        size = self.config.batch_size
        batches = [send[i:i + size] for i in range(0, len(send), size)]
        report["write_count"] = len(send)
        acknowledged = await self.send(client, warehouse, batches, report, guard)
        if verify or (automatic and acknowledged):
            report["verified"] = 0
            jobs = [(batch, batches[batch["number"] - 1]) for batch in report["batches"]
                    if batch["number"] in acknowledged]
            if verify:
                for offset in range(0, len(skip), size):
                    items = skip[offset:offset + size]
                    record = {"number": f"V{offset // size + 1}", "count": len(items),
                              "status": "readback", "attempt": 1}
                    report["batches"].append(record)
                    jobs.append((record, items))
            for batch, items in jobs:
                await self.verify_batch(client, warehouse, batch, items, report)
            expected = len(send) + (len(skip) if verify else 0)
            if expected and report["verified"] == expected:
                report["detected_to_verify"] = max(0, time.time() - report["detected"])
        if report["error"] or report["failed"]:
            report["status"] = "partial" if report["accepted"] or report["skipped"] else "blocked"
        else:
            report["status"] = "partial" if report["issues"] else "success"
        return [item for number in acknowledged for item in batches[number - 1]]

    async def verify_batch(self, client, warehouse, batch, positions, report):
        try:
            mismatches = set(await client.verify(warehouse, positions, batch["number"], batch["attempt"]))
            report["verified"] += len(positions) - len(mismatches)
            if mismatches:
                batch["verification"] = {
                    "status": "verify_mismatch",
                    "affected": [item for item in positions if item["id"] in mismatches],
                }
                report["failed"] += len(mismatches)
            elif batch["status"] == "readback":
                batch["verification"] = {"status": "verified"}
        except APIError as exc:
            batch["verification"] = {
                "status": "verify_error", "http": exc.http, "detail": exc.detail, "affected": positions,
            }
            report["failed"] += len(positions)
        self.store.save(report)

    async def catalog(self, client, snapshot, report):
        key = "catalog:" + self.scope
        refresh_key = "refresh:" + self.scope
        index = self.store.state(key)
        unknown = index and any(barcode not in index for barcode in snapshot.entries)
        if index and (not unknown or time.time() - self.store.state(refresh_key, 0) < 900):
            return index
        self.store.remember(refresh_key, time.time())
        try:
            updated = await client.catalog()
            if not updated:
                raise APIError("empty_catalog")
        except APIError as exc:
            if not index or not exc.transient:
                raise
            report["issues"].append(issue("catalog_refresh", http=exc.http))
            return index
        self.store.remember(key, updated)
        return updated

    async def send(self, client, warehouse, batches, report, guard):
        accepted = set()
        if not batches:
            return accepted

        def note_put():
            if report["detected_to_put"] is None:
                report["detected_to_put"] = max(0, time.time() - report["detected"])

        async def submit(batch, positions, attempt):
            number = batch["number"]
            try:
                await client.update(warehouse, positions, number, attempt, guard, note_put)
                accepted.add(number)
                batch.update(status="accepted", http=204)
                batch.pop("affected")
            except APIError as exc:
                batch.update(status=exc.code, http=exc.http, detail=exc.detail)
                return exc
            finally:
                report["accepted"] = sum(len(batches[number - 1]) for number in accepted)
                report["failed"] = report["write_count"] - report["accepted"]
                self.store.save(report)
            return None

        for attempt in range(1, 4):
            outcomes = [
                {"number": number, "count": len(positions), "status": "pending", "attempt": attempt,
                 "affected": positions}
                for number, positions in enumerate(batches, 1)
            ]
            report.update(status="running", attempt=attempt, retry_at=None, batches=outcomes)
            report["attempts"].append(outcomes)
            self.store.save(report)
            async with asyncio.TaskGroup() as task_group:
                tasks = [
                    task_group.create_task(submit(batch, positions, attempt))
                    for batch, positions in zip(outcomes, batches, strict=True)
                ]
            errors = [exc for task in tasks if (exc := task.result()) is not None]
            if not errors:
                break
            if any(exc.code == "changed" for exc in errors):
                report["error"] = "changed"
                break
            if any(exc.delay > MAX_TEMPORARY_WAIT for exc in errors):
                report["error"] = "rate_deferred"
                break
            if attempt == 3 or not all(exc.transient for exc in errors):
                report["error"] = "retry_exhausted" if all(exc.transient for exc in errors) else "batch_error"
                break
            delay = max((self.retry_backoff or jitter)(attempt), *(exc.delay for exc in errors))
            report.update(status="retrying", retry_at=time.time() + delay)
            self.store.save(report)
            deadline = asyncio.get_running_loop().time() + delay
            try:
                while (remaining := deadline - asyncio.get_running_loop().time()) > 0:
                    guard()
                    await asyncio.sleep(min(0.25, remaining))
                guard()
            except APIError:
                report["error"] = "changed"
                break

        return accepted
