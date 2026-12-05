"""Задание 3*: CPU-bound работа в event loop и в процессах.

I/O-bound задачи ждут ввод/вывод; CPU-bound задачи заняты вычислениями.
Event loop кооперативно переключает корутины в точках ожидания. Прямой
heavy не содержит await и блокирует ticker. ProcessPoolExecutor исполняет
heavy в отдельных процессах; run_in_executor возвращает ожидаемый Future.
SHA-256 обновляется 1000 раз: это эквивалент body * 1000 без большой копии.
Замеры 05.12.2026, Windows 11, Python 3.12.10, байты 20 изображений Picsum:
прямой heavy 0.6208 с / 0 тиков; 4 процесса 0.9785 с / 9 тиков.
Все 20 хэшей совпали. Загрузка исключена из времени, запуск процессов включён.
Локальные тела: 0.9400 с / 0 тиков и 2.8899 с / 27 тиков; хэши совпали.
Вывод: процессы сохраняют отзывчивость loop; ускорение не гарантировано.
"""

import asyncio
import hashlib
import time
from concurrent.futures import ProcessPoolExecutor
from contextlib import suppress

from task_1 import fast_main


def heavy(body: bytes) -> str:
    hasher = hashlib.sha256()
    for _ in range(1000):
        hasher.update(body)
    return hasher.hexdigest()


async def ticker(ticks: list[float]) -> None:
    while True:
        await asyncio.sleep(0.1)
        ticks.append(time.perf_counter())
        print(".", end="", flush=True)


async def compute(
    bodies: list[bytes], pool: ProcessPoolExecutor | None = None
) -> tuple[list[str], float, int]:
    ticks: list[float] = []
    pulse = asyncio.create_task(ticker(ticks))
    await asyncio.sleep(0)  # ticker запускается до начала вычислений
    start = time.perf_counter()
    try:
        if pool is None:
            hashes = [heavy(body) for body in bodies]
        else:
            loop = asyncio.get_running_loop()
            hashes = list(
                await asyncio.gather(
                    *(loop.run_in_executor(pool, heavy, body) for body in bodies)
                )
            )
        elapsed = time.perf_counter() - start
    finally:
        pulse.cancel()
        with suppress(asyncio.CancelledError):
            await pulse
    print(f"\nВремя: {elapsed:.4f} s; тиков во время работы: {len(ticks)}")
    return hashes, elapsed, len(ticks)


async def cpu_main() -> None:
    bodies = await fast_main()
    print(f"Скачано: {len(bodies)}; прямой вызов:")
    direct, _, _ = await compute(bodies)
    print("Процессы (включая запуск процессов):")
    with ProcessPoolExecutor(max_workers=4) as pool:
        parallel, _, _ = await compute(bodies, pool)
    if direct != parallel:
        raise AssertionError("Хэши не совпали")
    print("Все SHA-256 совпали:", direct)


if __name__ == "__main__":
    asyncio.run(cpu_main())
