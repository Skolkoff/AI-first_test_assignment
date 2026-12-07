import asyncio
import logging
import math
from contextlib import asynccontextmanager, suppress
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.middleware.trustedhost import TrustedHostMiddleware

from .labels import LABELS
from .notifications import history as notification_history
from .scheduler import schedule


ROOT = Path(__file__).resolve().parent
MSK = ZoneInfo("Europe/Moscow")


async def run_background(action, **kwargs):
    try:
        await action(**kwargs)
    except Exception:
        logging.getLogger("uvicorn.error").error("WebStocks failed to complete a local run")


def create_app(service, *, demo=False, status_only=False):
    demo_task = None
    scenario_task = None

    @asynccontextmanager
    async def lifespan(app):
        nonlocal demo_task
        if status_only:
            yield
            return
        if demo:
            demo_task = asyncio.create_task(run_background(service.run, mode="demo"))
            task = demo_task
        else:
            task = asyncio.create_task(schedule(service))
        try:
            yield
        finally:
            active = {task, demo_task, scenario_task} - {None}
            for item in active:
                item.cancel()
            for item in active:
                with suppress(asyncio.CancelledError):
                    await item

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=["127.0.0.1", "localhost", "testserver"])
    app.mount("/static", StaticFiles(directory=ROOT / "static"), name="static")
    templates = Jinja2Templates(directory=ROOT / "templates")

    @app.get("/")
    def dashboard(request: Request, lang: str = "", view: str = "overview", run: str = "",
                  q: str = "", issue_type: str = "", page: int = 1):
        previous_lang = request.cookies.get("lang")
        lang = lang if lang in LABELS else previous_lang if previous_lang in LABELS else "ru"
        if view not in {"overview", "history", "notifications", "settings"}:
            view = "overview"
        labels = LABELS[lang]
        latest = service.store.latest()
        report = service.store.by_id(run) if run else latest
        missing_run = bool(run and report is None)
        issues = report["issues"] if report else []
        q = q.strip()[:100]
        query = q.casefold()
        for batch in report["batches"] if report else []:
            problems = [problem for problem in (batch, batch.get("verification"))
                        if problem and problem.get("affected") and problem["status"] != "pending"]
            for problem in problems:
                issues.append({"code": "batch_issue", "batch": {**batch, **problem}, "lines": [],
                               "barcodes": [], "http": problem.get("http")})
        issue_types = sorted({item["code"] for item in issues})
        if issue_type not in issue_types:
            issue_type = ""
        filtered = [
            item for item in issues
            if (not issue_type or issue_type == item["code"]) and (
                not query or query in (" ".join(item["barcodes"])
                                        + " " + " ".join(map(str, item["lines"]))
                                        + " " + str(item.get("ids", []))
                                        + " " + labels.get(item["code"], "")
                                        + " " + " ".join(
                    str(entry["id"]) + " " + " ".join(entry["barcodes"])
                    for entry in item.get("batch", {}).get("affected", [])
                )).casefold()
            )
        ]
        page_count = max(1, math.ceil(len(filtered) / 8))
        page = max(1, min(page, page_count))

        def link(**changes):
            from urllib.parse import urlencode

            params = {"lang": lang, "view": view}
            params.update({key: value for key, value in {
                "run": run, "q": q, "issue_type": issue_type, "page": page if page > 1 else None
            }.items() if value})
            params.update(changes)
            return "/?" + urlencode({key: value for key, value in params.items() if value is not None})

        def date(value, time_only=False):
            if value is None:
                return "—"
            return datetime.fromtimestamp(value, MSK).strftime("%H:%M:%S" if time_only else "%d.%m.%Y · %H:%M:%S")

        def number(value):
            if value is None:
                return "—"
            return f"{value:,}".replace(",", " ") if lang == "ru" else f"{value:,}"

        def duration(value):
            if value is None:
                return "—"
            if value >= 60:
                minutes, seconds = divmod(int(value), 60)
                return f"{minutes} {labels['min']} {seconds} {labels['sec']}"
            precision = 1 if value < 10 else 0
            rounded = f"{value:.{precision}f}"
            return f"{rounded.replace('.', ',') if lang == 'ru' else rounded} {labels['sec']}"

        def latency(value):
            if value is not None and value < 1:
                return f"{round(value * 1000)} {labels['ms']}"
            return duration(value)

        def percent(value):
            if value is None:
                return "—"
            formatted = f"{value:.1f}".removesuffix(".0")
            return (formatted.replace(".", ",") if lang == "ru" else formatted) + "%"

        def trigger(value):
            return labels.get("poll_trigger" if value == "poll" else value, value or "—")

        notifications = notification_history(service.store)
        response = templates.TemplateResponse(request, "index.html", {
            "lang": lang, "t": labels, "view": view, "r": report, "demo": demo and not status_only,
            "status_only": status_only, "latest": latest,
            "history": service.store.history() if view == "history" else [],
            "success": service.store.last_success(), "issues": filtered[(page - 1) * 8:page * 8],
            "issue_count": len(issues), "filtered_count": len(filtered), "types": issue_types,
            "q": q, "issue_type": issue_type, "page": page, "pages": page_count, "run": run,
            "missing_run": missing_run, "num": number, "date": date, "duration": duration,
            "link": link, "config": service.config, "latency": latency, "percent": percent, "trigger": trigger,
            "notifications": notifications, "notification_id": notifications[0]["id"] if notifications else 0,
        }, status_code=404 if missing_run else 200)
        response.set_cookie("lang", lang, max_age=31536000, samesite="lax", httponly=True)
        response.headers["Cache-Control"] = "no-store"
        return response

    def require_local_demo(request):
        if not demo or status_only:
            raise HTTPException(404)
        origin = request.headers.get("origin")
        if origin and origin != str(request.base_url).rstrip("/"):
            raise HTTPException(403)

    @app.post("/demo/run")
    async def rerun(request: Request, lang: str = "ru"):
        nonlocal demo_task
        require_local_demo(request)
        if (demo_task is None or demo_task.done()) and (scenario_task is None or scenario_task.done()):
            demo_task = asyncio.create_task(run_background(service.run, mode="demo"))
        lang = lang if lang in LABELS else "ru"
        return RedirectResponse(f"/?lang={lang}", status_code=303)

    @app.post("/demo/scenario")
    async def run_scenario(request: Request, lang: str = "ru"):
        nonlocal scenario_task
        require_local_demo(request)

        async def after_check(pending):
            if pending is not None:
                await pending
            await run_background(service.demo_scenario)

        if scenario_task is None or scenario_task.done():
            scenario_task = asyncio.create_task(after_check(demo_task))
        lang = lang if lang in LABELS else "ru"
        return RedirectResponse(f"/?lang={lang}&view=history", status_code=303)

    @app.get("/status")
    def status():
        report = service.store.latest()
        notifications = notification_history(service.store)
        result = {key: report[key] for key in ("id", "status", "attempt")} if report else {
            "id": None, "status": "idle", "attempt": 0,
        }
        return {**result, "notification": notifications[0]["id"] if notifications else 0}

    return app
