import asyncio
import hashlib
from concurrent.futures import ProcessPoolExecutor

import httpx
import pytest

import task_0
import task_1
import task_2
from task_3 import compute, heavy


@pytest.mark.parametrize("main", [task_0.fixed_main, task_1.fast_main])
def test_concurrent_downloads(monkeypatch, main):
    async def scenario():
        active = 0
        peak = 0
        ready = asyncio.Event()

        async def handler(request):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            if active == 3:
                ready.set()
            await asyncio.wait_for(ready.wait(), 2)
            active -= 1
            return httpx.Response(200, content=request.url.path.encode())

        original = httpx.AsyncClient
        monkeypatch.setattr(
            httpx,
            "AsyncClient",
            lambda **kwargs: original(transport=httpx.MockTransport(handler), **kwargs),
        )
        result = await main([f"https://test/{i}" for i in range(3)])
        assert result == [b"/0", b"/1", b"/2"]
        assert peak == 3

    asyncio.run(scenario())


@pytest.mark.parametrize("failure", ["timeout", "503", "connect"])
def test_retries_and_backoff(monkeypatch, failure):
    calls, delays = [], []

    async def sleep(delay):
        delays.append(delay)

    def handler(request):
        calls.append(request)
        if len(calls) < 3:
            if failure == "timeout":
                raise httpx.ReadTimeout("timeout", request=request)
            if failure == "connect":
                raise httpx.ConnectError("offline", request=request)
            return httpx.Response(503)
        return httpx.Response(200, content=b"ok")

    async def scenario():
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(handler), follow_redirects=True
        ) as client:
            assert await task_2.robust_fetch(client, "https://test") == b"ok"

    monkeypatch.setattr(task_2.asyncio, "sleep", sleep)
    asyncio.run(scenario())
    assert len(calls) == 3
    assert delays == [1, 2]


def test_errors_are_isolated(monkeypatch):
    counts = {}
    delays = []

    async def sleep(delay):
        delays.append(delay)

    def handler(request):
        path = request.url.path
        counts[path] = counts.get(path, 0) + 1
        return httpx.Response(
            {"/ok": 200, "/missing": 404, "/fail": 503}[path], content=b"ok"
        )

    original = httpx.AsyncClient
    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        lambda **kwargs: original(transport=httpx.MockTransport(handler), **kwargs),
    )
    monkeypatch.setattr(task_2.asyncio, "sleep", sleep)
    results, errors = asyncio.run(
        task_2.robust_main(
            ["https://test/ok", "https://test/missing", "https://test/fail"]
        )
    )
    assert results == [("https://test/ok", b"ok")]
    assert [url for url, _ in errors] == ["https://test/missing", "https://test/fail"]
    assert counts == {"/ok": 1, "/missing": 1, "/fail": 3}
    assert delays == [1, 2]


def test_total_timeout(monkeypatch):
    original_sleep = asyncio.sleep
    calls = []

    async def handler(request):
        calls.append(request)
        await original_sleep(0.1)
        return httpx.Response(200)

    async def no_backoff(delay):
        pass

    async def scenario():
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(handler), follow_redirects=True
        ) as client:
            with pytest.raises(TimeoutError):
                await task_2.robust_fetch(client, "https://test", timeout=0.01)

    monkeypatch.setattr(task_2.asyncio, "sleep", no_backoff)
    asyncio.run(scenario())
    assert len(calls) == 3


def test_process_hashes():
    bodies = [b"abc", b"xyz" * 1000]

    async def scenario():
        direct, _, _ = await compute(bodies)
        with ProcessPoolExecutor(max_workers=2) as pool:
            processes, _, _ = await compute(bodies, pool)
        assert direct == processes
        assert direct == [hashlib.sha256(body * 1000).hexdigest() for body in bodies]

    asyncio.run(scenario())
    assert heavy(b"") == hashlib.sha256(b"").hexdigest()
