"""Minimal streaming ``multipart/form-data`` parser (stdlib only).

The request body is first spooled to a file (bounded memory), then parts are
extracted with a chunked boundary scanner.  File parts are copied to their
own spool files; small form fields are decoded in memory.
"""

from __future__ import annotations

import os
import re
from typing import BinaryIO

CHUNK = 1 << 16


def _copy_part_until_delimiter(
    f: BinaryIO,
    out: BinaryIO,
    delim: bytes,
) -> bool:
    """Copy part content up to ``delim``.

    The delimiter bytes are not written and the file position is moved to
    immediately after the delimiter.  Returns False if EOF was reached
    before the delimiter.
    """

    carry = b""
    while True:
        start_pos = f.tell()
        chunk = f.read(CHUNK)
        if not chunk:
            out.write(carry)
            return False
        data = carry + chunk
        idx = data.find(delim)
        if idx != -1:
            out.write(data[:idx])
            # Absolute offset of the end of ``delim`` inside ``data``.
            delim_end_abs = start_pos - len(carry) + idx + len(delim)
            f.seek(delim_end_abs)
            return True
        keep = len(delim) - 1
        if len(data) > keep:
            out.write(data[:-keep])
            carry = data[-keep:]
        else:
            carry = data


def _parse_part_headers(f: BinaryIO) -> dict[str, str]:
    headers: dict[str, str] = {}
    while True:
        line = f.readline()
        if line in (b"\r\n", b"\n", b""):
            break
        if b":" in line:
            name, _, value = line.partition(b":")
            headers[name.decode("ascii", "replace").strip().lower()] = (
                value.strip().decode("utf-8", "replace")
            )
    return headers


def _disposition(headers: dict[str, str]) -> tuple[str, Optional[str]]:
    cd = headers.get("content-disposition", "")
    name_m = re.search(r'name="([^"]*)"', cd)
    file_m = re.search(r'filename="([^"]*)"', cd)
    return (name_m.group(1) if name_m else ""), (file_m.group(1) if file_m else None)


def extract_multipart(
    raw_path: str, boundary: bytes, out_dir: str
) -> tuple[dict[str, str], dict[str, str]]:
    """Extract fields and file parts.

    Returns ``(fields, files)`` where ``files`` maps field name to the
    spooled file path.
    """

    delim = b"--" + boundary
    part_delim = b"\r\n" + delim
    fields: dict[str, str] = {}
    files: dict[str, str] = {}

    with open(raw_path, "rb") as f:
        # Skip preamble until the first boundary line.
        while True:
            line = f.readline()
            if not line:
                raise ValueError("multipart body has no boundary")
            if line.startswith(delim):
                break

        while True:
            headers = _parse_part_headers(f)
            name, filename = _disposition(headers)
            if filename is not None:
                dest = os.path.join(out_dir, f"multipart-{uuid_hex()}.warc")
                with open(dest, "wb") as out:
                    found = _copy_part_until_delimiter(f, out, part_delim)
                if not found:
                    raise ValueError("multipart file part is truncated")
                files[name or "file"] = dest
            else:
                buf = bytearray()

                class _Buf:
                    def write(self, data: bytes) -> int:
                        buf.extend(data)
                        return len(data)

                found = _copy_part_until_delimiter(f, _Buf(), part_delim)  # type: ignore[arg-type]
                if not found:
                    raise ValueError("multipart field part is truncated")
                fields[name] = bytes(buf).decode("utf-8", "replace")

            suffix = f.readline()  # remainder of boundary line: \r\n or --\r\n
            if suffix.startswith(b"--"):
                break
            # Otherwise the next readline yields the next part's headers.
            if suffix == b"":
                break

    return fields, files


def uuid_hex() -> str:
    import uuid

    return uuid.uuid4().hex
