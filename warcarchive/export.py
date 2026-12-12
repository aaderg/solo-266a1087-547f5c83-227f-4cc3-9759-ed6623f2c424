"""Streaming WARC export.

Each exported fetch is emitted as one gzip member that decompresses to the
exact original WARC record bytes (``prefix + body + tail``).  Everything is
pumped in fixed-size chunks through a streaming raw-deflate compressor, so
export memory stays bounded regardless of record length.
"""

from __future__ import annotations

import struct
import zlib
from typing import Callable

from .storage import SnapshotItem

CHUNK = 1 << 16  # 64 KiB


def _copy_file_to_writer(path: str, write: Callable[[bytes], None], hasher_crc: list[int] | None = None) -> int:
    total = 0
    crc = 0
    with open(path, "rb") as f:
        while True:
            chunk = f.read(CHUNK)
            if not chunk:
                break
            write(chunk)
            total += len(chunk)
            if hasher_crc is not None:
                crc = zlib.crc32(chunk, crc)
    if hasher_crc is not None:
        hasher_crc[0] = crc & 0xFFFFFFFF
    return total


def write_gzip_member(
    write: Callable[[bytes], None],
    item: SnapshotItem,
    *,
    level: int = 6,
    mtime: int = 0,
) -> None:
    """Write one gzip member whose decompressed content is the original record."""

    # gzip header: magic, CM=8, FLG=0, MTIME=0, XFL=0 (level 6), OS=0xff
    write(b"\x1f\x8b\x08\x00" + struct.pack("<I", mtime & 0xFFFFFFFF) + b"\x00\xff")

    co = zlib.compressobj(level, zlib.DEFLATED, -zlib.MAX_WBITS)
    crc_holder = [0]
    size_holder = [0]

    def feed(data: bytes) -> None:
        if not data:
            return
        out = co.compress(data)
        if out:
            write(out)
        crc_holder[0] = zlib.crc32(data, crc_holder[0]) & 0xFFFFFFFF
        size_holder[0] += len(data)

    with open(item.prefix_path, "rb") as f:
        while True:
            chunk = f.read(CHUNK)
            if not chunk:
                break
            feed(chunk)
    with open(item.body_path, "rb") as f:
        while True:
            chunk = f.read(CHUNK)
            if not chunk:
                break
            feed(chunk)
    feed(item.tail)

    tail_out = co.flush()
    if tail_out:
        write(tail_out)
    write(struct.pack("<II", crc_holder[0], size_holder[0] & 0xFFFFFFFF))


def write_raw_record(write: Callable[[bytes], None], item: SnapshotItem) -> None:
    """Write the reconstructed uncompressed WARC record."""

    _copy_file_to_writer(item.prefix_path, write)
    _copy_file_to_writer(item.body_path, write)
    write(item.tail)


def stream_export(
    write: Callable[[bytes], None],
    items: list[SnapshotItem],
    fmt: str = "gz",
) -> int:
    """Emit all snapshot records. Returns the number of records emitted."""

    if fmt in ("warc", "raw", "plain"):
        for item in items:
            write_raw_record(write, item)
    else:
        for item in items:
            write_gzip_member(write, item)
    return len(items)
