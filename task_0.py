"""Задание 0: последовательный await и конкурентный gather.

async def создаёт корутину, но не запускает другие запросы автоматически.
В slow_main следующий запрос начинается после завершения предыдущего.
gather планирует все корутины: пока одна ждёт сеть, другие могут работать.
Замеры 05.12.2026, Windows 11, Python 3.12.10, Picsum, 20/20 в обеих версиях:
slow 40.9444 с, fixed 2.3587 с, ускорение 17.36x. Один прогон, сначала slow;
состояние сетевого кэша не контролировалось. Локально: 2.0566 / 0.3760 с.
Вывод: перекрытие ожидания I/O позволяет сократить суммарное время.
"""

import asyncio
import time
from collections.abc import Callable, Sequence
from typing import TypeVar

import httpx

URLS = [f"https://picsum.photos/seed/{i}/800/600" for i in range(20)]
T = TypeVar("T")


def timed(label: str, fn: Callable[..., T], *args) -> tuple[T, float]:
    """Запустить fn внутри замера и вернуть результат и длительность."""
    start = time.perf_counter()
    result = fn(*args)
    elapsed = time.perf_counter() - start
    print(f"{label}: {elapsed:.4f} s")
    return result, elapsed


async def fetch(client: httpx.AsyncClient, url: str) -> bytes:
    response = await client.get(url)
    response.raise_for_status()
    return response.content


async def slow_main(urls: Sequence[str] = URLS) -> list[bytes]:
    async with httpx.AsyncClient(follow_redirects=True, timeout=15) as client:
        results = []
        for url in urls:
            results.append(await fetch(client, url))
        return results


async def fixed_main(urls: Sequence[str] = URLS) -> list[bytes]:
    async with httpx.AsyncClient(follow_redirects=True, timeout=15) as client:
        return list(await asyncio.gather(*(fetch(client, url) for url in urls)))


if __name__ == "__main__":
    slow, slow_time = timed("slow", lambda: asyncio.run(slow_main()))
    fast, fast_time = timed("fixed", lambda: asyncio.run(fixed_main()))
    if len(slow) == len(fast) == len(URLS) and all(slow) and all(fast):
        print(f"Успешно: {len(fast)}; ускорение: {slow_time / fast_time:.2f}x")
