"""Entry point: ``python -m warcarchive.server``."""

from __future__ import annotations

import signal
import sys
import threading

from . import __version__
from .api import create_server
from .config import Config
from .storage import Store


def main() -> int:
    cfg = Config.from_env()
    store = Store(cfg.data_dir)
    recovery = store.recover()

    primary = create_server(cfg, store, port=cfg.port)
    servers = [primary]
    threads: list[threading.Thread] = []

    for extra in cfg.extra_ports:
        if extra == cfg.port:
            continue
        try:
            srv = create_server(cfg, store, port=extra)
        except OSError as exc:
            print(f"warning: could not bind extra port {extra}: {exc}", flush=True)
            continue
        t = threading.Thread(
            target=srv.serve_forever, kwargs={"poll_interval": 0.5},
            name=f"warc-http-{extra}", daemon=True,
        )
        t.start()
        servers.append(srv)
        threads.append(t)

    serve_thread = threading.Thread(
        target=primary.serve_forever, kwargs={"poll_interval": 0.5},
        name="warc-http-primary", daemon=True,
    )
    serve_thread.start()

    stop_event = threading.Event()

    def _shutdown(signum, frame):  # noqa: ARG001
        print(f"received signal {signum}, shutting down", flush=True)
        stop_event.set()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    listening = ", ".join(str(s.server_address[1]) for s in servers)
    print(
        f"warc-archive {__version__} listening on http://{cfg.host}:{listening} "
        f"(data_dir={cfg.data_dir}, recovery={recovery})",
        flush=True,
    )

    try:
        stop_event.wait()
    except KeyboardInterrupt:
        pass

    for srv in servers:
        try:
            srv.shutdown()
        except Exception:
            pass
    for srv in servers:
        try:
            srv.server_close()
        except Exception:
            pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
