import asyncio

import httpx

from wb_stocks.demo import demo_service
from wb_stocks.web import create_app


def test_demo_dashboard_preserves_localization_and_diagnostics(tmp_path):
    async def scenario():
        app = create_app(demo_service(tmp_path), demo=True)
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://testserver") as client,
        ):
            while (await client.get("/status")).json()["status"] in {"idle", "running"}:
                await asyncio.sleep(0.01)
            response = await client.get("/")
            assert response.status_code == 200 and '<html lang="ru">' in response.text
            response = await client.get("/?lang=en&q=1565")
            assert response.status_code == 200 and '<html lang="en">' in response.text
            assert "Conflicting quantities" in response.text and "34 / 74" in response.text
            assert "Verified · 3,029" in response.text
            assert '<html lang="en">' in (await client.get("/?view=history")).text
            assert "Concurrent requests" in (await client.get("/?view=settings")).text
            assert (await client.get("/?run=absent")).status_code == 404
            response = await client.post("/demo/run", headers={"Origin": "https://example.com"})
            assert response.status_code == 403

    asyncio.run(asyncio.wait_for(scenario(), 5))


def test_notifications_view_renders_local_message_and_report_link(tmp_path):
    async def scenario():
        service = demo_service(tmp_path)
        from wb_stocks.notifications import observe

        observe(service.store, stamped_at=None, observed_at=100, stale_seconds=60, lead_seconds=10)
        app = create_app(service, demo=True)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://testserver") as client:
            response = await client.get("/?lang=en&view=notifications")
            assert response.status_code == 200
            assert "Telegram preview" in response.text
            assert "CSV file is missing" in response.text
            assert 'href="/?lang=en&amp;view=overview"' in response.text
            assert (await client.get("/status")).json()["notification"] == 1
            response = await client.get("/?lang=ru&view=notifications")
            assert "Файл отсутствует" in response.text

    asyncio.run(scenario())


def test_demo_scenario_post_has_the_same_local_boundary_as_regular_demo(tmp_path):
    async def scenario():
        service = demo_service(tmp_path)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(create_app(service, demo=True)), base_url="http://testserver"
        ) as client:
            response = await client.post("/demo/scenario?lang=en", headers={"Origin": "https://example.com"})
            assert response.status_code == 403
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(create_app(service)), base_url="http://testserver"
        ) as client:
            assert (await client.post("/demo/scenario")).status_code == 404

    asyncio.run(scenario())
