import os
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

from dotenv import dotenv_values


HOSTS = {
    "content": "https://content-api.essentq.ru",
    "marketplace": "https://marketplace-api.essentq.ru",
    "common": "https://common-api.essentq.ru",
}


@dataclass(frozen=True)
class Settings:
    csv_path: Path = Path("stocks.csv")
    data_dir: Path = Path("data")
    token: str = field(default="", repr=False)
    content_url: str = HOSTS["content"]
    marketplace_url: str = HOSTS["marketplace"]
    common_url: str = HOSTS["common"]
    warehouse_id: int | None = None
    poll_seconds: int = 60
    stale_seconds: int = 3600
    concurrency: int = 20
    batch_size: int = 1000
    stale_action: str = "report"
    reconcile_seconds: int = 900
    mass_change_percent: int = 25
    mass_change_minimum: int = 10
    alert_lead_seconds: int = 600
    interval: float = 1.15

    @classmethod
    def load(cls):
        values = {**dotenv_values(".env", interpolate=False), **os.environ}

        def integer(key, default, minimum, maximum):
            try:
                value = int(values[key]) if values.get(key) else default
            except ValueError:
                raise ValueError(f"{key}: expected an integer") from None
            if value is not None and not minimum <= value <= maximum:
                raise ValueError(f"{key}: expected {minimum}–{maximum}")
            return value

        action = values.get("STALE_ACTION", "report")
        if action not in {"report", "set_one"}:
            raise ValueError("STALE_ACTION: expected report or set_one")
        return cls(
            csv_path=Path(values.get("STOCKS_CSV_PATH") or "stocks.csv").expanduser(),
            data_dir=Path(values.get("DATA_DIR") or "data").expanduser(),
            token=(values.get("WB_TOKEN") or "").strip(),
            content_url=values.get("WB_CONTENT_URL") or HOSTS["content"],
            marketplace_url=values.get("WB_MARKETPLACE_URL") or HOSTS["marketplace"],
            common_url=values.get("WB_COMMON_URL") or HOSTS["common"],
            warehouse_id=integer("WB_WAREHOUSE_ID", None, 1, 2**63 - 1),
            poll_seconds=integer("POLL_SECONDS", 60, 1, 86400),
            stale_seconds=integer("STALE_SECONDS", 3600, 1, 31536000),
            concurrency=integer("WB_MAX_CONCURRENCY", 20, 1, 20),
            batch_size=integer("WB_BATCH_SIZE", 1000, 1, 1000),
            stale_action=action,
            reconcile_seconds=integer("RECONCILE_SECONDS", 900, 1, 86400),
            mass_change_percent=integer("MASS_CHANGE_PERCENT", 25, 1, 100),
            mass_change_minimum=integer("MASS_CHANGE_MINIMUM", 10, 1, 100000),
            alert_lead_seconds=integer("ALERT_LEAD_SECONDS", 600, 0, 3600),
        )

    def endpoint(self, category):
        candidate = getattr(self, f"{category}_url").rstrip("/")
        try:
            url = urlsplit(candidate)
            valid = (
                url.scheme == "https"
                and url.hostname == urlsplit(HOSTS[category]).hostname
                and url.netloc in {url.hostname, f"{url.hostname}:443"}
                and not (url.path or url.query or url.fragment)
            )
        except ValueError:
            valid = False
        if not valid or candidate not in {HOSTS[category], HOSTS[category] + ":443"}:
            raise ValueError(f"WB_{category.upper()}_URL")
        return HOSTS[category]
