from wb_stocks.store import Store


def test_freshness_alert_survives_restart_and_recovers_once(tmp_path):
    from wb_stocks.notifications import history, observe

    store = Store(tmp_path)

    def check(stamped_at, observed_at):
        return observe(store, stamped_at=stamped_at, observed_at=observed_at,
                       stale_seconds=60, lead_seconds=10)

    assert check(10, 59) is None
    assert check(10, 60)["kind"] == "approaching"
    store = Store(tmp_path)
    assert check(10, 70) is None
    assert check(None, 75) is None
    assert check(76, 80)["kind"] == "recovered"
    assert check(76, 81) is None
    assert check(None, 83)["kind"] == "missing"
    assert [event["kind"] for event in history(store)] == ["missing", "recovered", "approaching"]


def test_freshness_alert_when_first_observed_at_stale_boundary(tmp_path):
    from wb_stocks.notifications import observe

    store = Store(tmp_path)
    assert observe(store, stamped_at=10, observed_at=70, stale_seconds=60, lead_seconds=0) is None
    event = observe(store, stamped_at=10, observed_at=71, stale_seconds=60, lead_seconds=0)
    assert event["kind"] == "stale"
    assert event["age"] == 61
