import hashlib
import json


def mass_change(positions, baseline, *, warehouse_scope, limit_percent, minimum):
    if not baseline:
        return None
    plan = {str(item["id"]): item["amount"] for item in positions}
    missing = sum(item_id not in plan for item_id in baseline)
    new_zeros = sum(
        amount == 0 and baseline.get(item_id, 0) > 0 for item_id, amount in plan.items()
    )
    count = missing + new_zeros
    if count < minimum or count * 100 < len(baseline) * limit_percent:
        return None
    data = json.dumps([warehouse_scope, baseline, plan], sort_keys=True, separators=(",", ":"))
    return {
        "baseline": len(baseline), "new_zeros": new_zeros, "missing": missing,
        "percent": round(count * 100 / len(baseline), 1), "limit_percent": limit_percent,
        "approved": False, "signature": hashlib.sha256(data.encode()).hexdigest(),
    }
