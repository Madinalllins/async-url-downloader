"""Задание 2: устойчивый конкурентный загрузчик.

Timeout ограничивает ожидание запроса; asyncio.timeout ограничивает также
общую длительность с редиректами. Retry повторяет временный сбой, максимум
3 попытки. Exponential backoff даёт паузы 1 и 2 секунды через asyncio.sleep.
gather(return_exceptions=True) изолирует ошибки и сохраняет порядок URL.
Постоянные HTTP-ошибки (например 404) не повторяются.
Замер 05.12.2026, Windows 11, Python 3.12.10, Picsum + 2 битых адреса:
18.4296 с, 20 успехов, 2 ошибки (DNS и timeout), по 3 попытки на битый URL.
Локальный сервер: 3.8986 с, 20 успехов, 404 без повторов и timeout после 3 попыток.
Вывод: неисправный адрес не мешает получить остальные ответы.
"""

import asyncio
from collections.abc import Sequence

import httpx

from task_0 import URLS, timed

BROKEN_URLS = ["https://no-such-site.invalid", "https://httpbin.org/delay/10"]
RETRY_STATUSES = {408, 429, 500, 502, 503, 504}


async def robust_fetch(
    client: httpx.AsyncClient, url: str, *, timeout: float = 5
) -> bytes:
    for attempt in range(3):
        try:
            async with asyncio.timeout(timeout):
                response = await client.get(url, timeout=timeout)
                response.raise_for_status()
                return response.content
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code not in RETRY_STATUSES or attempt == 2:
                raise
        except (httpx.TransportError, TimeoutError):
            if attempt == 2:
                raise
        delay = 2**attempt
        print(f"Повтор {attempt + 2}/3: {url}; пауза {delay} s")
        await asyncio.sleep(delay)
    raise RuntimeError("Недостижимая ветка")


async def robust_main(
    urls: Sequence[str] = URLS + BROKEN_URLS, *, timeout: float = 5
) -> tuple[list[tuple[str, bytes]], list[tuple[str, Exception]]]:
    async with httpx.AsyncClient(follow_redirects=True, timeout=timeout) as client:
        outcomes = await asyncio.gather(
            *(robust_fetch(client, url, timeout=timeout) for url in urls),
            return_exceptions=True,
        )
    results, errors = [], []
    for url, outcome in zip(urls, outcomes, strict=True):
        if isinstance(outcome, Exception):
            errors.append((url, outcome))
        elif isinstance(outcome, BaseException):
            raise outcome
        else:
            results.append((url, outcome))
    print(f"Успешно: {len(results)}; ошибок: {len(errors)}")
    for url, error in errors:
        print(f"{url}: {type(error).__name__}: {error}")
    return results, errors


if __name__ == "__main__":
    timed("robust", lambda: asyncio.run(robust_main()))
