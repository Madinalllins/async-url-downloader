"""Задание 1: requests последовательно и httpx конкурентно.

Синхронный запрос блокирует вызывающий поток до получения ответа.
Асинхронный запрос отдаёт управление event loop на время ожидания I/O.
gather перекрывает ожидания 20 запросов, не ускоряя сам сервер или процессор.
Замеры 05.12.2026, Windows 11, Python 3.12.10, Picsum, 20/20 в обоих случаях:
sync 11.5594 с, async 2.7373 с, ускорение 4.22x. Один прогон, сначала sync,
после задания 0; кэш не контролировался. Локально: 1.7074 / 0.3748 с.
Вывод: для I/O-bound нагрузки конкурентность обычно сокращает ожидание.
"""

import asyncio
from collections.abc import Sequence

import httpx
import requests

from task_0 import URLS, fetch, timed


def sync_main(urls: Sequence[str] = URLS) -> list[bytes]:
    results = []
    with requests.Session() as session:
        for url in urls:
            response = session.get(url, timeout=15, allow_redirects=True)
            response.raise_for_status()
            results.append(response.content)
    return results


async def fast_main(urls: Sequence[str] = URLS) -> list[bytes]:
    async with httpx.AsyncClient(follow_redirects=True, timeout=15) as client:
        return list(await asyncio.gather(*(fetch(client, url) for url in urls)))


if __name__ == "__main__":
    sync, sync_time = timed("sync", sync_main)
    fast, fast_time = timed("async", lambda: asyncio.run(fast_main()))
    if len(sync) == len(fast) == len(URLS) and all(sync) and all(fast):
        print(f"Успешно: {len(fast)}; ускорение: {sync_time / fast_time:.2f}x")
