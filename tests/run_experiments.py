"""Воспроизводимый локальный эксперимент, а не замер Picsum.

Запуск: python -m tests.run_experiments
"""

import asyncio
import json
import platform
import threading
import time
from concurrent.futures import ProcessPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from task_0 import fixed_main, slow_main, timed
from task_1 import fast_main, sync_main
from task_2 import robust_main
from task_3 import compute

BODY = bytes(range(256)) * 400


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        if self.path == "/slow":
            time.sleep(0.4)
        else:
            time.sleep(0.08)
        status = 404 if self.path == "/missing" else 200
        self.send_response(status)
        self.send_header("Content-Length", str(len(BODY)))
        self.send_header("Connection", "close")
        self.close_connection = True
        self.end_headers()
        try:
            self.wfile.write(BODY)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            pass

    def log_message(self, *args):
        pass


def main():
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_port}"
    urls = [f"{base}/{i}" for i in range(20)]
    report = {"python": platform.python_version(), "platform": platform.platform()}
    try:
        for name, fn in [
            ("slow", slow_main),
            ("fixed", fixed_main),
            ("async", fast_main),
        ]:
            bodies, duration = timed(name, lambda: asyncio.run(fn(urls)))
            assert bodies == [BODY] * 20
            report[name] = duration
        bodies, report["sync"] = timed("sync", sync_main, urls)
        assert bodies == [BODY] * 20
        (results, errors), report["robust"] = timed(
            "robust",
            lambda: asyncio.run(
                robust_main(urls + [base + "/missing", base + "/slow"], timeout=0.2)
            ),
        )
        assert len(results) == 20 and len(errors) == 2

        async def cpu():
            direct, report["direct"], report["direct_ticks"] = await compute(bodies)
            with ProcessPoolExecutor(max_workers=4) as pool:
                processes, report["processes"], report["process_ticks"] = await compute(
                    bodies, pool
                )
            assert direct == processes

        asyncio.run(cpu())
        report["successes"] = 20
        report["errors"] = 2
        Path("experiment-results.json").write_text(
            json.dumps(report, indent=2), encoding="utf-8"
        )
        print(json.dumps(report, indent=2))
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


if __name__ == "__main__":
    main()
