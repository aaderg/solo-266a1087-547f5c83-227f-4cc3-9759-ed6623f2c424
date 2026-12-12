"""Runtime configuration from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _parse_ports(raw: str | None) -> tuple[int, ...]:
    if not raw:
        return ()
    ports: list[int] = []
    for part in raw.replace(";", ",").split(","):
        part = part.strip()
        if not part:
            continue
        try:
            p = int(part)
        except ValueError:
            continue
        if 1 <= p <= 65535 and p not in ports:
            ports.append(p)
    return tuple(ports)


@dataclass(frozen=True)
class Config:
    data_dir: str = "/data"
    host: str = "0.0.0.0"
    port: int = 8080
    extra_ports: tuple[int, ...] = ()
    quiet: bool = False

    @classmethod
    def from_env(cls) -> "Config":
        port_raw = os.environ.get("WARC_PORT") or os.environ.get("PORT") or "8080"
        try:
            port = int(str(port_raw).strip())
        except ValueError:
            port = 8080
        return cls(
            data_dir=os.environ.get("WARC_DATA_DIR", "/data"),
            host=os.environ.get("WARC_HOST", "0.0.0.0"),
            port=port,
            extra_ports=_parse_ports(os.environ.get("WARC_EXTRA_PORTS")),
            quiet=os.environ.get("WARC_QUIET", "").lower() in ("1", "true", "yes"),
        )
