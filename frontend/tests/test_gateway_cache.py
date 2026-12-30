import asyncio
import json
import sys
import unittest
from pathlib import Path

import httpx
from fastapi import FastAPI

FRONTEND_ROOT = Path(__file__).resolve().parents[1]
if str(FRONTEND_ROOT) not in sys.path:
    sys.path.insert(0, str(FRONTEND_ROOT))

from backend.routes import OverviewCache, router  # noqa: E402


class _StubPipelineClient:
    def __init__(self, handler):
        self._handler = handler
        self.calls = []

    async def request(self, method, path, params=None, content=b"", headers=None):
        self.calls.append((method, path, list(params or []), dict(headers or {})))
        return await self._handler(method, path, params, content, headers)


class GatewayCacheTests(unittest.IsolatedAsyncioTestCase):
    def _make_app(self, handler, **cache_kwargs):
        app = FastAPI()
        app.include_router(router)
        client = _StubPipelineClient(handler)
        app.state.pipeline = client
        app.state.overview_cache = OverviewCache(**cache_kwargs)
        return app, client

    async def _request(self, app, method, url, **kwargs):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            return await client.request(method, url, **kwargs)

    async def test_ttl_cache_hit_and_etag_304(self):
        payload = {"simulation": {"status": "RUNNING"}, "live": {"replay_id": "r1"}}

        async def handler(method, path, params, content, headers):
            return httpx.Response(200, json=payload, headers={"ETag": '"v1"'})

        app, upstream = self._make_app(handler, ttl_running=10.0, ttl_idle=10.0)

        r1 = await self._request(app, "GET", "/api/dashboard/overview")
        self.assertEqual(r1.status_code, 200)
        self.assertEqual(r1.headers.get("X-Dashboard-Cache"), "miss")
        self.assertEqual(r1.headers.get("ETag"), '"v1"')
        self.assertEqual(r1.json(), payload)
        self.assertEqual(len(upstream.calls), 1)

        r2 = await self._request(app, "GET", "/api/dashboard/overview")
        self.assertEqual(r2.status_code, 200)
        self.assertEqual(r2.headers.get("X-Dashboard-Cache"), "hit")
        self.assertEqual(len(upstream.calls), 1)

        r3 = await self._request(app, "GET", "/api/dashboard/overview", headers={"If-None-Match": '"v1"'})
        self.assertEqual(r3.status_code, 304)
        self.assertEqual(r3.content, b"")
        self.assertEqual(r3.headers.get("ETag"), '"v1"')
        self.assertEqual(r3.headers.get("X-Dashboard-Cache"), "hit")
        self.assertEqual(len(upstream.calls), 1)

    async def test_singleflight_coalesces_concurrent_requests(self):
        gate = asyncio.Event()
        started = asyncio.Event()

        async def handler(method, path, params, content, headers):
            started.set()
            await gate.wait()
            return httpx.Response(200, json={"simulation": {"status": "READY"}})

        app, upstream = self._make_app(handler, ttl_running=5.0, ttl_idle=5.0)

        async def do_get():
            return await self._request(app, "GET", "/api/dashboard/overview?window_start=2025-01-20T13:00:00Z")

        t1 = asyncio.create_task(do_get())
        await started.wait()
        t2 = asyncio.create_task(do_get())
        t3 = asyncio.create_task(do_get())
        await asyncio.sleep(0.05)
        gate.set()

        responses = await asyncio.gather(t1, t2, t3)
        self.assertEqual(len(upstream.calls), 1)
        self.assertTrue(all(r.status_code == 200 for r in responses))
        states = sorted(r.headers.get("X-Dashboard-Cache") for r in responses)
        self.assertEqual(states, ["coalesced", "coalesced", "miss"])

    async def test_refresh_bypasses_ttl_and_strips_refresh_param(self):
        counter = {"n": 0}

        async def handler(method, path, params, content, headers):
            counter["n"] += 1
            return httpx.Response(200, json={"seq": counter["n"], "simulation": {"status": "READY"}})

        app, upstream = self._make_app(handler, ttl_running=60.0, ttl_idle=60.0)

        r1 = await self._request(app, "GET", "/api/dashboard/overview")
        self.assertEqual(r1.json()["seq"], 1)
        r2 = await self._request(app, "GET", "/api/dashboard/overview?refresh=1")
        self.assertEqual(r2.json()["seq"], 2)
        self.assertEqual(r2.headers.get("X-Dashboard-Cache"), "miss")
        self.assertEqual(len(upstream.calls), 2)
        self.assertEqual(upstream.calls[1][2], [])
        self.assertNotIn("If-None-Match", upstream.calls[1][3])

    async def test_simulation_command_invalidates_overview_cache(self):
        state = {"status": "RUNNING"}

        async def handler(method, path, params, content, headers):
            if path == "/api/dashboard/overview":
                return httpx.Response(200, json={"simulation": dict(state)})
            if path == "/simulation/pause":
                state["status"] = "PAUSED"
                return httpx.Response(200, json=dict(state))
            return httpx.Response(404, json={"error": {"message": "not found"}})

        app, upstream = self._make_app(handler, ttl_running=60.0, ttl_idle=60.0)

        r1 = await self._request(app, "GET", "/api/dashboard/overview")
        self.assertEqual(r1.json()["simulation"]["status"], "RUNNING")

        cmd = await self._request(
            app, "POST", "/api/simulation/pause", content=json.dumps({}),
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(cmd.status_code, 200)

        r2 = await self._request(app, "GET", "/api/dashboard/overview")
        self.assertEqual(r2.json()["simulation"]["status"], "PAUSED")
        self.assertEqual(r2.headers.get("X-Dashboard-Cache"), "miss")
        overview_calls = [c for c in upstream.calls if c[1] == "/api/dashboard/overview"]
        self.assertEqual(len(overview_calls), 2)

    async def test_upstream_errors_are_not_cached(self):
        calls = {"n": 0}

        async def handler(method, path, params, content, headers):
            calls["n"] += 1
            if calls["n"] == 1:
                raise httpx.ConnectError("down")
            return httpx.Response(200, json={"ok": True})

        app, upstream = self._make_app(handler, ttl_running=60.0, ttl_idle=60.0)

        r1 = await self._request(app, "GET", "/api/dashboard/overview")
        self.assertEqual(r1.status_code, 502)

        r2 = await self._request(app, "GET", "/api/dashboard/overview")
        self.assertEqual(r2.status_code, 200)
        self.assertEqual(r2.json(), {"ok": True})
        self.assertEqual(len(upstream.calls), 2)


if __name__ == "__main__":
    unittest.main()
