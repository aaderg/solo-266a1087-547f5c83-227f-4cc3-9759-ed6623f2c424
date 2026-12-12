#!/usr/bin/env python3
"""Generate the shipped WARC sample corpus.

Outputs (under ``samples/`` next to the repository root):

* ``multi_fetch.warc.gz`` — several crawls of three URLs; repeated fetches
  share identical HTTP bodies (content-addressed dedup) while every WARC
  Record-ID is unique.  Each record is its own gzip member.
* ``corrupt/*.warc.gz`` — one file per rejection clause from the task, plus
  ``corrupt/manifest.json`` with the expected error code and compressed
  member offset for each.

Run:  python3 tools/make_samples.py
"""

from __future__ import annotations

import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from warcarchive import warc  # noqa: E402

SAMPLES = os.path.join(ROOT, "samples")
CORRUPT = os.path.join(SAMPLES, "corrupt")


def write_gzip_members(path: str, records: list[bytes]) -> list[int]:
    """Concatenate per-record gzip members; return member start offsets."""
    offsets: list[int] = []
    pos = 0
    with open(path, "wb") as f:
        for rec in records:
            member = warc.gzip_member_bytes(rec)
            offsets.append(pos)
            f.write(member)
            pos += len(member)
    return offsets


def make_multi_fetch() -> None:
    home_body = (
        b"<!doctype html><html><head><title>Example Home</title></head>"
        b"<body><h1>Example Domain</h1>"
        + b"<p>Repeated crawl body with stable content.</p>" * 40
        + b"</body></html>"
    )
    page_a_body = (
        b"<!doctype html><html><body><h1>Page A</h1>"
        + b"<p>Shared article text.</p>" * 60
        + b"</body></html>"
    )
    page_b_body = b"<!doctype html><html><body><h1>Page B</h1><p>Unique.</p></body></html>"

    records: list[bytes] = []
    # Three repeated fetches of the home page: same body, different metadata.
    for i, date in enumerate((
        "2026-12-01T08:00:00Z",
        "2026-12-05T09:30:00Z",
        "2026-12-10T11:45:00Z",
    )):
        records.append(
            warc.build_response_record(
                record_id=f"urn:uuid:home-fetch-{i+1:03d}-0000-4000-8000-00000000000{i+1}",
                url="http://example.com/",
                body=home_body,
                date=date,
                http_headers=[("X-Fetch-Seq", str(i + 1)), ("Cache-Control", "no-cache")],
            )
        )
    # Two fetches of page A with the same body.
    for i, date in enumerate(("2026-12-02T10:00:00Z", "2026-12-08T12:00:00Z")):
        records.append(
            warc.build_response_record(
                record_id=f"urn:uuid:pagea-fetch-{i+1:03d}-0000-4000-8000-00000000001{i+1}",
                url="http://example.com/page-a",
                body=page_a_body,
                date=date,
            )
        )
    # One fetch of page B.
    records.append(
        warc.build_response_record(
            record_id="urn:uuid:pageb-fetch-001-0000-4000-8000-00000000002",
            url="http://example.com/page-b",
            body=page_b_body,
            date="2026-12-09T15:00:00Z",
        )
    )
    offsets = write_gzip_members(os.path.join(SAMPLES, "multi_fetch.warc.gz"), records)
    meta = {
        "file": "multi_fetch.warc.gz",
        "record_count": len(records),
        "urls": {
            "http://example.com/": 3,
            "http://example.com/page-a": 2,
            "http://example.com/page-b": 1,
        },
        "unique_bodies": 3,
        "member_offsets": offsets,
        "bodies": {
            "http://example.com/": len(home_body),
            "http://example.com/page-a": len(page_a_body),
            "http://example.com/page-b": len(page_b_body),
        },
    }
    with open(os.path.join(SAMPLES, "multi_fetch.manifest.json"), "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=2, ensure_ascii=False)
    print(f"wrote multi_fetch.warc.gz with {len(records)} records, offsets={offsets}")


def make_corrupt() -> dict:
    os.makedirs(CORRUPT, exist_ok=True)
    body = b"<html><body>corruption fixture body</body></html>" * 24
    good = warc.build_response_record(
        record_id="urn:uuid:corrupt-good-0000-4000-8000-000000000001",
        url="http://corrupt.example/",
        body=body,
    )
    good_member = warc.gzip_member_bytes(good)
    manifest: dict[str, dict] = {}

    def emit(name: str, data: bytes, code: str, offset: int = 0, note: str = "") -> None:
        path = os.path.join(CORRUPT, name)
        with open(path, "wb") as f:
            f.write(data)
        manifest[name] = {"code": code, "offset": offset, "note": note}
        print(f"wrote corrupt/{name} -> {code} @ {offset} ({len(data)} bytes)")

    # 1. Wrong version line.
    rec = warc.build_raw_record(
        record_id="urn:uuid:v", block=b"HTTP/1.1 200 OK\r\n\r\nx", version=b"WARC/1.0"
    )
    emit("bad_version.warc.gz", warc.gzip_member_bytes(rec), "BAD_VERSION", note="WARC/1.0 instead of WARC/1.1")

    # 2. Missing WARC-Record-ID.
    rec = warc.build_raw_record(
        record_id="unused", block=b"HTTP/1.1 200 OK\r\n\r\nx", include_record_id=False
    )
    emit("missing_record_id.warc.gz", warc.gzip_member_bytes(rec), "MISSING_RECORD_ID")

    # 3. Missing Content-Length.
    rec = warc.build_raw_record(
        record_id="urn:uuid:cl", block=b"HTTP/1.1 200 OK\r\n\r\nx", include_content_length=False
    )
    emit("missing_content_length.warc.gz", warc.gzip_member_bytes(rec), "MISSING_CONTENT_LENGTH")

    # 4. Content-Length out of bounds.
    rec = warc.build_raw_record(
        record_id="urn:uuid:oob", block=b"abc", content_length_override=1_000_000
    )
    emit("length_out_of_bounds.warc.gz", warc.gzip_member_bytes(rec), "LENGTH_OUT_OF_BOUNDS")

    # 5. Truncated record block (gzip member itself intact).
    full = warc.build_raw_record(record_id="urn:uuid:tr", block=b"Z" * 4096)
    emit(
        "truncated_record.warc.gz",
        warc.gzip_member_bytes(full[: len(full) - 64]),
        "LENGTH_OUT_OF_BOUNDS",
        note="declared Content-Length exceeds the truncated member",
    )

    # 6. Missing the two trailing CRLFs.
    emit(
        "missing_tail_crlf.warc.gz",
        warc.gzip_member_bytes(good[: -len(warc.DOUBLE_CRLF)]),
        "TAIL_CRLF_MISSING",
        note="final CRLF CRLF terminator removed",
    )

    # 7. Corrupt gzip member (flip a deflate-stream byte).
    buf = bytearray(good_member)
    buf[min(64, len(buf) - 20)] ^= 0xFF
    emit("corrupt_gzip_member.warc.gz", bytes(buf), "GZIP_CORRUPT", note="flipped deflate byte")

    # 8. Truncated gzip member (compressed tail cut).
    emit(
        "truncated_gzip_member.warc.gz",
        good_member[: max(1, len(good_member) - 24)],
        "GZIP_TRUNCATED",
        note="compressed member cut before CRC/ISIZE trailer",
    )

    # 9. Digest mismatch.
    bad_digest = warc.warc_digest_for_body(b"totally different body bytes")
    rec = warc.build_response_record(
        record_id="urn:uuid:digest-bad",
        url="http://digest.example/",
        body=body,
        include_digest=False,
        warc_headers=[("WARC-Payload-Digest", bad_digest)],
    )
    emit("bad_digest.warc.gz", warc.gzip_member_bytes(rec), "DIGEST_MISMATCH")

    # 10. Duplicate WARC-Record-ID across two members; error offset is the
    #     start of the second member.
    rec_a = warc.build_response_record(
        record_id="urn:uuid:duplicate-id", url="http://dup.example/a", body=b"AAAA" * 32
    )
    rec_b = warc.build_response_record(
        record_id="urn:uuid:duplicate-id", url="http://dup.example/b", body=b"BBBB" * 32
    )
    member_a = warc.gzip_member_bytes(rec_a)
    member_b = warc.gzip_member_bytes(rec_b)
    emit(
        "duplicate_record_id.warc.gz",
        member_a + member_b,
        "DUPLICATE_RECORD_ID",
        offset=len(member_a),
        note="second member reuses the first member's WARC-Record-ID",
    )

    # 11. Bad gzip magic / non-gzip bytes.
    emit("bad_gzip_magic.warc.gz", b"THIS IS NOT A GZIP MEMBER" * 4, "GZIP_BAD_MAGIC")

    with open(os.path.join(CORRUPT, "manifest.json"), "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2, ensure_ascii=False)
    print(f"wrote corrupt/manifest.json with {len(manifest)} cases")
    return manifest


def main() -> int:
    os.makedirs(SAMPLES, exist_ok=True)
    make_multi_fetch()
    make_corrupt()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
