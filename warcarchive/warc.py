"""WARC/1.1 per-record gzip-member parsing and building helpers.

The archive format used by the crawler is a concatenation of gzip members,
where each gzip member decompresses to exactly one WARC/1.1 record::

    WARC/1.1\\r\\n
    WARC-Record-ID: <urn:uuid:...>\\r\\n
    ...
    Content-Length: <n>\\r\\n
    \\r\\n
    <n bytes block>
    \\r\\n\\r\\n            (record terminator(s); the task convention is two CRLFs)

Every parser error carries the *compressed byte offset* of the offending
gzip member (its start offset inside the uploaded file) so the API can
report it back to the caller.  All parsing is streaming: fixed-size chunks
and bounded header scans, so memory usage does not grow with record length.
"""

from __future__ import annotations

import base64
import hashlib
import os
import struct
import zlib
from dataclasses import dataclass, field
from typing import BinaryIO, Iterator, Optional

WARC_VERSION = b"WARC/1.1"
CRLF = b"\r\n"
DOUBLE_CRLF = b"\r\n\r\n"
GZIP_MAGIC = b"\x1f\x8b"
CHUNK = 1 << 18  # 256 KiB streaming chunk
INFLATE_OUT_CHUNK = 1 << 20  # max decompressed bytes per zlib call (bounded RAM)


class WarcError(Exception):
    """A rejectable WARC validation error.

    ``offset`` is the compressed byte offset (start of the offending gzip
    member / record) inside the upload.
    """

    def __init__(
        self,
        code: str,
        reason: str,
        offset: Optional[int] = None,
        member_index: Optional[int] = None,
        *,
        detected_offset: Optional[int] = None,
        detail: Optional[str] = None,
    ) -> None:
        super().__init__(reason)
        self.code = code
        self.reason = reason
        self.offset = offset
        self.member_index = member_index
        self.detected_offset = detected_offset
        self.detail = detail

    def to_dict(self) -> dict:
        d = {
            "code": self.code,
            "reason": self.reason,
            "offset": self.offset,
            "compressed_offset": self.offset,
            "member_index": self.member_index,
        }
        if self.detected_offset is not None:
            d["detected_offset"] = self.detected_offset
        if self.detail:
            d["detail"] = self.detail
        return d


@dataclass
class GzipMember:
    index: int
    start_offset: int
    spool_path: str
    decompressed_size: int
    compressed_size: int


@dataclass
class RecordParts:
    """Everything needed to reconstruct one record byte-for-byte."""

    uid: str
    member_index: int
    offset: int  # compressed start offset of the gzip member
    warc_record_id: str
    rec_type: str
    url: Optional[str]
    digest_algo: Optional[str]
    digest_expected: Optional[str]  # normalized hex
    digest_actual: Optional[str]
    body_key: str  # sha256 hex of the dedup payload (HTTP body for response)
    body_size: int
    record_size: int  # exact decompressed member size
    prefix_path: str  # staged file: member bytes [0:body_start)
    body_path: str  # staged file: the dedup payload bytes
    tail: bytes  # exact terminator bytes after the Content-Length block
    headers: dict[str, str] = field(default_factory=dict)
    body_start_in_member: int = 0


class PushReader:
    """Binary reader with a one-shot pushback buffer and logical tell()."""

    def __init__(self, f: BinaryIO) -> None:
        self.f = f
        self.buf = b""

    def tell(self) -> int:
        return self.f.tell() - len(self.buf)

    def read(self, n: int = -1) -> bytes:
        if n is None or n < 0:
            data = self.buf + self.f.read()
            self.buf = b""
            return data
        out = self.buf[:n]
        self.buf = self.buf[len(out):]
        if len(out) < n:
            out += self.f.read(n - len(out))
        return out

    def pushback(self, data: bytes) -> None:
        if data:
            self.buf = data + self.buf


def _read_exact(r: PushReader, n: int, start: int, code: str = "GZIP_TRUNCATED") -> bytes:
    data = r.read(n)
    if len(data) < n:
        raise WarcError(
            code,
            f"gzip 成员在压缩字节偏移 {start} 处截断：期望读取 {n} 字节，实际 {len(data)} 字节",
            offset=start,
        )
    return data


def _read_cstr(r: PushReader, start: int) -> bytes:
    out = bytearray()
    while True:
        b = r.read(1)
        if not b:
            raise WarcError(
                "GZIP_TRUNCATED",
                f"gzip 成员在压缩字节偏移 {start} 处截断：文件名/注释字段缺少 NUL 结束符",
                offset=start,
            )
        if b == b"\x00":
            return bytes(out)
        out += b


def iter_gzip_members(
    path: str, spool_dir: str
) -> Iterator[GzipMember]:
    """Yield each gzip member of ``path`` as a spooled decompressed file.

    Members are parsed manually (gzip header + raw deflate + CRC/ISIZE
    trailer) so that exact compressed start offsets and precise corruption
    errors are available.  Decompressed payloads are streamed to
    ``spool_dir/member-<i>.warc`` with bounded memory.
    """

    with open(path, "rb") as raw:
        r = PushReader(raw)
        index = 0
        while True:
            start = r.tell()
            magic = r.read(2)
            if magic == b"":
                return  # clean end of file at a member boundary
            if len(magic) < 2 or magic != GZIP_MAGIC:
                raise WarcError(
                    "GZIP_BAD_MAGIC",
                    f"压缩字节偏移 {start} 处不是 gzip 成员（魔数应为 1f 8b，实际 {magic.hex()}）",
                    offset=start,
                    member_index=index,
                )

            head = bytearray(magic)
            cm, flg, _mtime, xfl, osbyte = struct.unpack(
                "<BBIBB", _read_exact(r, 8, start)
            )
            head += bytes([cm, flg]) + struct.pack("<I", _mtime) + bytes([xfl, osbyte])
            if cm != 8:
                raise WarcError(
                    "GZIP_BAD_HEADER",
                    f"压缩字节偏移 {start} 的 gzip 压缩方法 CM={cm}，仅支持 CM=8 (deflate)",
                    offset=start,
                    member_index=index,
                )

            if flg & 0x04:  # FEXTRA
                xlen = struct.unpack("<H", _read_exact(r, 2, start))[0]
                head += struct.pack("<H", xlen)
                head += _read_exact(r, xlen, start)
            if flg & 0x08:  # FNAME
                name = _read_cstr(r, start)
                head += name + b"\x00"
            if flg & 0x10:  # FCOMMENT
                comment = _read_cstr(r, start)
                head += comment + b"\x00"
            if flg & 0x02:  # FHCRC
                hcrc = struct.unpack("<H", _read_exact(r, 2, start))[0]
                actual_crc = zlib.crc32(bytes(head)) & 0xFFFF
                if actual_crc != hcrc:
                    raise WarcError(
                        "GZIP_CORRUPT",
                        f"压缩字节偏移 {start} 的 gzip 头 CRC16 校验失败（期望 {hcrc:04x}，实际 {actual_crc:04x}）",
                        offset=start,
                        member_index=index,
                        detected_offset=start + len(head),
                    )

            spool_path = os.path.join(spool_dir, f"member-{index:04d}.warc")
            d = zlib.decompressobj(-zlib.MAX_WBITS)
            crc = 0
            out_len = 0
            leftover = b""
            try:
                with open(spool_path, "wb") as out:
                    while True:
                        chunk = r.read(CHUNK)
                        if not chunk:
                            raise WarcError(
                                "GZIP_TRUNCATED",
                                f"压缩字节偏移 {start} 的 gzip 成员数据截断：deflate 流未正常结束",
                                offset=start,
                                member_index=index,
                            )
                        # Cap each decompress() output so a high compression
                        # ratio member cannot buffer an entire record in RAM.
                        feed = chunk
                        while feed:
                            try:
                                produced = d.decompress(feed, INFLATE_OUT_CHUNK)
                            except zlib.error as exc:
                                raise WarcError(
                                    "GZIP_CORRUPT",
                                    f"压缩字节偏移 {start} 的 gzip 成员损坏：deflate 解压失败（{exc}）",
                                    offset=start,
                                    member_index=index,
                                    detail=str(exc),
                                ) from exc
                            if produced:
                                out.write(produced)
                                crc = zlib.crc32(produced, crc)
                                out_len += len(produced)
                            if d.eof:
                                leftover = d.unused_data
                                # Drain any buffered output (normally empty).
                                tail_out = d.flush()
                                if tail_out:
                                    out.write(tail_out)
                                    crc = zlib.crc32(tail_out, crc)
                                    out_len += len(tail_out)
                                break
                            # Output cap hit: re-feed the unconsumed input.
                            feed = d.unconsumed_tail
                        if d.eof:
                            break
            except WarcError:
                try:
                    os.unlink(spool_path)
                except OSError:
                    pass
                raise

            # The 8-byte gzip trailer (CRC32 + ISIZE) follows the raw
            # deflate stream; it may already be inside ``leftover``.
            tail = leftover or b""
            while len(tail) < 8:
                more = r.read(8 - len(tail))
                if not more:
                    raise WarcError(
                        "GZIP_TRUNCATED",
                        f"压缩字节偏移 {start} 的 gzip 成员缺少 8 字节 CRC/ISIZE 尾（已读 {len(tail)} 字节）",
                        offset=start,
                        member_index=index,
                    )
                tail += more
            trailer = tail[:8]
            after = tail[8:]
            exp_crc, exp_isize = struct.unpack("<II", trailer)
            if (crc & 0xFFFFFFFF) != exp_crc or (out_len & 0xFFFFFFFF) != exp_isize:
                raise WarcError(
                    "GZIP_CORRUPT",
                    f"压缩字节偏移 {start} 的 gzip 成员校验失败：CRC32/ISIZE 不符 "
                    f"(crc {crc & 0xffffffff:08x}!={exp_crc:08x}, size {out_len}!={exp_isize})",
                    offset=start,
                    member_index=index,
                )

            # Anything after the trailer belongs to the next member.
            r.pushback(after)
            end_offset = r.tell()
            yield GzipMember(
                index=index,
                start_offset=start,
                spool_path=spool_path,
                decompressed_size=out_len,
                compressed_size=max(0, end_offset - start),
            )
            index += 1


def looks_like_gzip(path: str) -> bool:
    with open(path, "rb") as f:
        return f.read(2) == GZIP_MAGIC


def _find_separator_end(f: BinaryIO, block_start: int, block_len: int) -> Optional[tuple[int, int]]:
    """Return (absolute offset just after the HTTP header separator, sep len).

    Searches the block for the first ``\\r\\n\\r\\n`` (fallback ``\\n\\n``)
    with bounded memory and chunk-crossing overlap.
    """

    f.seek(block_start)
    overlap = b""
    read_total = 0
    while read_total < block_len:
        chunk = f.read(min(CHUNK, block_len - read_total))
        if not chunk:
            break
        chunk_abs_start = block_start + read_total
        read_total += len(chunk)
        data = overlap + chunk
        base = chunk_abs_start - len(overlap)
        idx = data.find(DOUBLE_CRLF)
        if idx != -1:
            return base + idx + 4, 4
        idx = data.find(b"\n\n")
        if idx != -1:
            return base + idx + 2, 2
        overlap = data[-3:]
    return None


def parse_digest_value(value: Optional[str]) -> tuple[Optional[str], Optional[bytes]]:
    """Parse a WARC-Payload-Digest value.

    WARC/1.1 mandates ``<algorithm>:<base32 digest>`` (RFC 4648 base32,
    usually unpadded for SHA-1).  Real-world fixtures may also use hex or
    base64, so all encodings are accepted.  Returns ``(algo, raw_digest)``.
    """

    if not value:
        return None, None
    text = value.strip()
    algo: Optional[str] = None
    encoded = text
    if ":" in text:
        prefix, _, rest = text.partition(":")
        prefix_l = prefix.strip().lower()
        if prefix_l in ("sha1", "sha-1", "sha256", "sha-256", "sha512", "md5"):
            algo = "sha1" if prefix_l in ("sha1", "sha-1") else prefix_l
            encoded = rest.strip()

    candidates: list[bytes] = []
    # Base32 (WARC standard), tolerant of missing/extra padding and case.
    b32 = encoded.replace(" ", "")
    try:
        pad = "=" * ((8 - len(b32) % 8) % 8)
        candidates.append(base64.b32decode(b32 + pad, casefold=True))
    except Exception:
        pass
    # Hex.
    try:
        candidates.append(bytes.fromhex(encoded))
    except Exception:
        pass
    # Base64.
    try:
        pad = "=" * ((4 - len(encoded) % 4) % 4)
        candidates.append(base64.b64decode(encoded + pad, validate=False))
    except Exception:
        pass

    expected_len = {
        "md5": 16,
        "sha1": 20,
        "sha256": 32,
        "sha512": 64,
    }.get(algo or "", None)

    for raw in candidates:
        if not raw:
            continue
        if expected_len is not None and len(raw) != expected_len:
            continue
        if algo is None:
            if len(raw) == 20:
                algo = "sha1"
            elif len(raw) == 32:
                algo = "sha256"
            elif len(raw) == 16:
                algo = "md5"
            elif len(raw) == 64:
                algo = "sha512"
            else:
                continue
        return algo, raw
    return algo, None


def parse_warc_member(
    spool_path: str,
    *,
    uid: str,
    offset: int,
    member_index: int,
    work_dir: str,
) -> RecordParts:
    """Validate one decompressed WARC record spool file and stage its parts.

    Raises :class:`WarcError` with the compressed member offset on any
    specification violation.
    """

    with open(spool_path, "rb") as f:
        first = f.readline()
        if not first:
            raise WarcError(
                "BAD_VERSION",
                f"压缩字节偏移 {offset} 的记录为空，缺少 WARC 版本行",
                offset=offset, member_index=member_index,
            )
        version_line = first[:-1] if first.endswith(b"\n") else first
        if version_line.endswith(b"\r"):
            version_line = version_line[:-1]
        if version_line != WARC_VERSION:
            raise WarcError(
                "BAD_VERSION",
                f"版本行错误：得到 {version_line!r}，必须是 {WARC_VERSION.decode()!r}",
                offset=offset, member_index=member_index,
                detail=f"first line bytes: {first[:64]!r}",
            )

        headers: dict[str, str] = {}
        while True:
            line = f.readline()
            if line == b"":
                raise WarcError(
                    "BAD_HEADER",
                    f"压缩字节偏移 {offset} 的 WARC 头不完整：缺少头/块分隔空行",
                    offset=offset, member_index=member_index,
                )
            if line in (CRLF, b"\n"):
                break
            if not line.endswith(b"\n"):
                raise WarcError(
                    "BAD_HEADER",
                    f"压缩字节偏移 {offset} 的 WARC 头行没有行结束符",
                    offset=offset, member_index=member_index,
                )
            raw_line = line[:-1]
            if raw_line.endswith(b"\r"):
                raw_line = raw_line[:-1]
            if b":" not in raw_line:
                continue
            name_b, _, value_b = raw_line.partition(b":")
            name = name_b.decode("ascii", "replace").strip().lower()
            headers[name] = value_b.strip().decode("utf-8", "replace")

        block_start = f.tell()
        size_on_disk = os.fstat(f.fileno()).st_size

        record_id = headers.get("warc-record-id")
        if not record_id or not record_id.strip():
            raise WarcError(
                "MISSING_RECORD_ID",
                f"压缩字节偏移 {offset} 的记录缺少必需头 WARC-Record-ID",
                offset=offset, member_index=member_index,
            )
        record_id = record_id.strip()

        cl_text = headers.get("content-length")
        if cl_text is None or not cl_text.strip():
            raise WarcError(
                "MISSING_CONTENT_LENGTH",
                f"压缩字节偏移 {offset} 的记录缺少必需头 Content-Length",
                offset=offset, member_index=member_index,
            )
        cl_text = cl_text.strip()
        if not cl_text.isdigit():
            raise WarcError(
                "BAD_CONTENT_LENGTH",
                f"压缩字节偏移 {offset} 的 Content-Length 不是非负整数：{cl_text!r}",
                offset=offset, member_index=member_index,
            )
        content_length = int(cl_text)
        block_end = block_start + content_length
        if block_end > size_on_disk:
            # The declared block runs past the decompressed member.
            raise WarcError(
                "LENGTH_OUT_OF_BOUNDS",
                f"长度越界/记录截断：Content-Length={content_length}，块起点={block_start}，"
                f"解压成员仅 {size_on_disk} 字节（块结束位置 {block_end} 超出 {block_end - size_on_disk} 字节）",
                offset=offset, member_index=member_index,
                detected_offset=min(block_end, size_on_disk),
            )

        # Record terminator(s) immediately after the declared block.
        f.seek(block_end)
        tail = f.read()
        if tail not in (DOUBLE_CRLF, CRLF):
            raise WarcError(
                "TAIL_CRLF_MISSING",
                f"记录尾缺少两个 CRLF：Content-Length 块之后应为 CRLFCRLF（任务约定）或标准 CRLF，"
                f"实际尾部字节 {tail[:16]!r}（共 {len(tail)} 字节）",
                offset=offset, member_index=member_index,
                detected_offset=block_end,
            )

        rec_type = headers.get("warc-type", "unknown").strip().lower()
        url = headers.get("warc-target-uri")
        url = url.strip() if url else None

        # Locate the HTTP header/body separator inside the response block.
        sep = _find_separator_end(f, block_start, content_length)
        if rec_type == "response" and sep is not None:
            body_start, _sep_len = sep
        elif sep is not None and headers.get("warc-payload-digest"):
            body_start, _sep_len = sep
        else:
            # No parseable HTTP envelope: the whole WARC block is the payload.
            body_start = block_start
        body_len = block_end - body_start

        digest_algo, digest_expected = parse_digest_value(
            headers.get("warc-payload-digest")
        )
        verify_digest = rec_type == "response" and digest_expected is not None

        body_path = os.path.join(work_dir, f"{uid}.body")
        prefix_path = os.path.join(work_dir, f"{uid}.prefix")
        storage_hasher = hashlib.sha256()
        digest_hasher = hashlib.new(digest_algo) if verify_digest and digest_algo else None
        digest_actual_hex: Optional[str] = None

        f.seek(body_start)
        remaining = body_len
        with open(body_path, "wb") as out:
            while remaining > 0:
                chunk = f.read(min(CHUNK, remaining))
                if not chunk:
                    raise WarcError(
                        "RECORD_TRUNCATED",
                        f"压缩字节偏移 {offset} 的记录正文读取截断：还剩 {remaining} 字节",
                        offset=offset, member_index=member_index,
                    )
                remaining -= len(chunk)
                out.write(chunk)
                storage_hasher.update(chunk)
                if digest_hasher is not None:
                    digest_hasher.update(chunk)

        if digest_hasher is not None and digest_expected is not None:
            actual = digest_hasher.digest()
            digest_actual_hex = actual.hex()
            if not _constant_time_eq(actual, digest_expected):
                raise WarcError(
                    "DIGEST_MISMATCH",
                    f"WARC-Payload-Digest 校验不符（{digest_algo}，校验 HTTP 头之后正文）："
                    f"期望 {digest_expected.hex()}，实际 {actual.hex()}",
                    offset=offset, member_index=member_index,
                    detail=headers.get("warc-payload-digest"),
                )

        # Prefix = every byte of the decompressed member before the dedup
        # payload.  Together with the blob body and the exact tail it
        # reconstructs the original record byte-for-byte.
        f.seek(0)
        with open(prefix_path, "wb") as out:
            left = body_start
            while left > 0:
                chunk = f.read(min(CHUNK, left))
                if not chunk:
                    raise WarcError(
                        "RECORD_TRUNCATED",
                        f"压缩字节偏移 {offset} 的记录前缀读取截断",
                        offset=offset, member_index=member_index,
                    )
                left -= len(chunk)
                out.write(chunk)

    return RecordParts(
        uid=uid,
        member_index=member_index,
        offset=offset,
        warc_record_id=record_id,
        rec_type=rec_type,
        url=url,
        digest_algo=digest_algo if verify_digest else digest_algo,
        digest_expected=digest_expected.hex() if digest_expected else None,
        digest_actual=digest_actual_hex,
        body_key=storage_hasher.hexdigest(),
        body_size=body_len,
        record_size=size_on_disk,
        prefix_path=prefix_path,
        body_path=body_path,
        tail=tail,
        headers=headers,
        body_start_in_member=body_start,
    )


def _constant_time_eq(a: bytes, b: bytes) -> bool:
    import hmac

    return hmac.compare_digest(a, b)


# ---------------------------------------------------------------------------
# Builders (used by the sample generator and tests)
# ---------------------------------------------------------------------------

def gzip_member_bytes(data: bytes, *, mtime: int = 0, level: int = 6) -> bytes:
    """Compress ``data`` as a single standalone gzip member (streaming zlib)."""

    co = zlib.compressobj(level, zlib.DEFLATED, 31, 9, zlib.Z_DEFAULT_STRATEGY)
    out = bytearray()
    out += co.compress(data)
    out += co.flush()
    # zlib's gzip wrapper already emits header + CRC32 + ISIZE; normalize the
    # MTIME field to 0 for deterministic fixtures if a nonzero value slipped.
    if len(out) >= 10 and out[0:2] == GZIP_MAGIC and out[2] == 8:
        out[4:8] = struct.pack("<I", mtime & 0xFFFFFFFF)
    return bytes(out)


def warc_digest_for_body(body: bytes, algo: str = "sha1") -> str:
    """WARC-style digest header value: ``algo:`` + unpadded RFC4648 base32."""

    raw = hashlib.new(algo, body).digest()
    b32 = base64.b32encode(raw).decode("ascii").rstrip("=")
    return f"{algo}:{b32}"


def build_response_record(
    *,
    record_id: str,
    url: str,
    body: bytes,
    http_headers: Optional[list[tuple[str, str]]] = None,
    warc_headers: Optional[list[tuple[str, str]]] = None,
    date: str = "2026-12-11T10:00:00Z",
    digest_algo: str = "sha1",
    tail: bytes = DOUBLE_CRLF,
    include_digest: bool = True,
) -> bytes:
    """Build one complete WARC/1.1 response record with HTTP envelope.

    The block is ``HTTP headers + CRLF CRLF + body`` and the WARC tail is
    two CRLFs by the task's fixture convention.
    """

    hdrs: list[tuple[str, str]] = [
        ("HTTP/1.1", "200 OK"),
        ("Content-Type", "text/html; charset=utf-8"),
        ("Content-Length", str(len(body))),
        ("Server", "archive-crawler/1.0"),
    ]
    if http_headers:
        hdrs.extend(http_headers)
    http_block = b""
    for name, value in hdrs:
        if name == "HTTP/1.1":
            http_block += f"{value}\r\n".encode()
        else:
            http_block += f"{name}: {value}\r\n".encode()
    http_block += CRLF + body

    wh: list[tuple[str, str]] = [
        ("WARC-Record-ID", f"<{record_id}>"),
        ("WARC-Type", "response"),
        ("WARC-Date", date),
        ("WARC-Target-URI", url),
    ]
    if include_digest:
        wh.append(("WARC-Payload-Digest", warc_digest_for_body(body, digest_algo)))
    wh.append(("Content-Length", str(len(http_block))))
    if warc_headers:
        wh.extend(warc_headers)

    record = WARC_VERSION + CRLF
    for name, value in wh:
        record += f"{name}: {value}\r\n".encode("utf-8")
    record += CRLF + http_block + tail
    return record


def build_raw_record(
    *,
    record_id: str,
    block: bytes,
    rec_type: str = "response",
    url: Optional[str] = None,
    extra_headers: Optional[list[tuple[str, str]]] = None,
    version: bytes = WARC_VERSION,
    tail: bytes = DOUBLE_CRLF,
    include_record_id: bool = True,
    include_content_length: bool = True,
    content_length_override: Optional[int] = None,
) -> bytes:
    """Low-level record builder used to craft corruption fixtures."""

    lines = [version + CRLF]
    if include_record_id:
        lines.append(f"WARC-Record-ID: <{record_id}>\r\n".encode())
    lines.append(f"WARC-Type: {rec_type}\r\n".encode())
    if url is not None:
        lines.append(f"WARC-Target-URI: {url}\r\n".encode())
    if extra_headers:
        for name, value in extra_headers:
            lines.append(f"{name}: {value}\r\n".encode("utf-8"))
    if include_content_length:
        cl = len(block) if content_length_override is None else content_length_override
        lines.append(f"Content-Length: {cl}\r\n".encode())
    lines.append(CRLF)
    return b"".join(lines) + block + tail
