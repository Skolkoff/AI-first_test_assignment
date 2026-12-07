"""Persist local previews of CSV freshness alerts."""

from .store import Store


STATE_KEY = "freshness_notifications"
HISTORY_LIMIT = 30


def history(store: Store) -> list[dict]:
    return store.state(STATE_KEY, {}).get("events", [])


def observe(
    store: Store, *, stamped_at: float | None, observed_at: float, stale_seconds: int, lead_seconds: int,
    run_id: str | None = None, warehouse_id: int | None = None,
) -> dict | None:
    """Record the first alert and eventual recovery for each incident under the run lock."""
    state = store.state(STATE_KEY, {})
    age = None if stamped_at is None else max(0, observed_at - stamped_at)
    if age is None:
        kind = "missing"
    elif age > stale_seconds:
        kind = "stale"
    elif lead_seconds > 0 and age >= max(0, stale_seconds - lead_seconds):
        kind = "approaching"
    else:
        kind = "recovered"

    active = kind != "recovered"
    if active == state.get("active", False):
        return None

    events = state.get("events", [])
    event = {
        "id": events[0]["id"] + 1 if events else 1,
        "kind": kind,
        "run_id": run_id,
        "warehouse_id": warehouse_id,
        "observed_at": observed_at,
        "age": age,
        "remaining": stale_seconds - age if kind == "approaching" else None,
    }
    store.remember(STATE_KEY, {"active": active, "events": [event, *events[:HISTORY_LIMIT - 1]]})
    return event
