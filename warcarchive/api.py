"""HTTP API for the persistent WARC ingestion service (stdlib only).

Endpoints (all under both /api/... and short aliases)::

    GET    /health                         liveness
    GET    /api/stats                      volume / dedup accounting
    PUT    /api/uploads/<request_id>       upload WARC.gz with request number
    POST   /api/uploads/<request_id>       same (POST alias)
    POST   /api/uploads                    request id via X-Request-Id / query / form
    GET    /api/uploads                    list receipts
    GET    /api/uploads/<request_id>        original receipt
    DELETE /api/uploads/<request_id>        delete a whole upload + its fetches
    GET    /api/urls                       URLs with fetch counts
    GET    /api/urls/<url>                 all fetches of a URL (metadata)
    DELETE /api/urls/<url>                 delete all fetches of a URL
    GET    /api/export?url=<url>           streaming WARC.gz export of a URL
    GET    /api/urls/<url>/export          same, URL in path
    GET    /api/uploads/<request_id>/export streaming export of one upload
    GET    /api/records?url=<url>           record metadata list
    DELETE /api/records/<ref>              delete one fetch (uid or WARC-Record-ID)

Request numbers are accepted from the path, ``X-Request-Id`` (plus several
common alias headers), ``request_id``/``request_no`` query parameters and
multipart form fields.  Upload bodies are raw WARC-per-record-gzip bytes;
``multipart/form-data`` with a ``file`` field is also accepted.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import time
import traceback
import urllib.parse
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Optional

from . import warc
from .export import stream_export
from .multipart import extract_multipart
from .storage import Store

REQUEST_ID_HEADERS = (
    "X-Request-Id",
    "X-Request-ID",
    "X-Request-No",
    "X-Request-Number",
    "X-Request-Key",
    "X-Idempotency-Key",
    "X-Idempotency-Key-Id",
    "Request-Id",
)
REQUEST_ID_QUERY = ("request_id", "requestId", "request_no", "requestNo", "request_number", "id")
FILE_FIELD_NAMES = ("file", "warc", "warcfile", "upload", "data", "archive")
RID_RE = re.compile(r"^[A-Za-z0-9._:-]{1,160}$")


class ApiError(Exception):
    def __init__(self, status: int, code: str, reason: str, **extra: Any) -> None:
        super().__init__(reason)
        self.status = status
        self.code = code
        self.reason = reason
        self.extra = extra


class ChunkedWriter:
    """Minimal HTTP/1.1 chunked framing writer."""

    def __init__(self, wfile: Any) -> None:
        self.wfile = wfile

    @staticmethod
    def _write_all(wfile: Any, data: bytes) -> None:
        view = memoryview(data)
        while view:
            n = wfile.write(view)
            if not n:
                raise OSError("short write to client socket")
            view = view[n:]

    def write(self, data: bytes) -> None:
        if not data:
            return
        self._write_all(self.wfile, f"{len(data):X}\r\n".encode("ascii"))
        self._write_all(self.wfile, data)
        self._write_all(self.wfile, b"\r\n")

    def close(self) -> None:
        self._write_all(self.wfile, b"0\r\n\r\n")
        try:
            self.wfile.flush()
        except OSError:
            pass


def write_all(wfile: Any, data: bytes) -> None:
    ChunkedWriter._write_all(wfile, data)


def make_handler(store: Store, cfg: Any) -> type[BaseHTTPRequestHandler]:
    class WarcApiHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "WarcArchive/1.0"
        sys_version = ""

        # -- logging --------------------------------------------------------

        def log_message(self, fmt: str, *args: Any) -> None:
            if getattr(cfg, "quiet", False):
                return
            try:
                print(
                    f"[{time.strftime('%Y-%m-%dT%H:%M:%S')}] {self.address_string()} "
                    f"{self.command} {self.path} - {fmt % args}",
                    flush=True,
                )
            except Exception:
                pass

        # -- low level helpers ----------------------------------------------

        def _parsed(self) -> urllib.parse.SplitResult:
            return urllib.parse.urlsplit(self.path)

        def _query(self) -> dict[str, list[str]]:
            return urllib.parse.parse_qs(self._parsed().query, keep_blank_values=True)

        def _q(self, name: str, default: Optional[str] = None) -> Optional[str]:
            q = self._query()
            if name in q and q[name]:
                return q[name][0]
            return default

        def _header_first(self, names: tuple[str, ...]) -> Optional[str]:
            for name in names:
                val = self.headers.get(name)
                if val and val.strip():
                    return val.strip()
            return None

        def send_json(
            self,
            status: int,
            obj: Optional[dict[str, Any]] = None,
            *,
            raw_body: Optional[bytes] = None,
            headers: Optional[dict[str, str]] = None,
        ) -> None:
            if raw_body is None:
                body = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            else:
                body = raw_body
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("X-WARC-Archive", "1")
            if headers:
                for k, v in headers.items():
                    self.send_header(k, v)
            self.end_headers()
            if self.command != "HEAD":
                write_all(self.wfile, body)

        def send_warc_error(self, err: warc.WarcError) -> None:
            payload: dict[str, Any] = {"ok": False}
            err_dict = err.to_dict()
            err_dict["message"] = err.reason
            payload["error"] = err_dict
            # Top-level aliases so simple test clients can read reason/offset.
            payload["code"] = err.code
            payload["reason"] = err.reason
            payload["message"] = err.reason
            payload["offset"] = err.offset
            payload["compressed_offset"] = err.offset
            payload["member_index"] = err.member_index
            self.send_json(400, payload)
            self.log_message(
                "reject code=%s offset=%s member=%s reason=%s",
                err.code, err.offset, err.member_index, err.reason,
            )

        def send_api_error(self, err: ApiError) -> None:
            payload: dict[str, Any] = {
                "ok": False,
                "code": err.code,
                "reason": err.reason,
                "message": err.reason,
                "error": {"code": err.code, "reason": err.reason,
                          "message": err.reason, **err.extra},
                **err.extra,
            }
            self.send_json(err.status, payload)

        def read_body_spool(self, dest: str) -> tuple[str, int]:
            """Stream the request body to ``dest``; return (sha256, size)."""

            length_hdr = self.headers.get("Content-Length")
            te = (self.headers.get("Transfer-Encoding") or "").lower()
            hasher = hashlib.sha256()
            size = 0
            with open(dest, "wb") as out:
                if "chunked" in te:
                    while True:
                        line = self.rfile.readline()
                        if not line:
                            break
                        size_part = line.split(b";", 1)[0].strip()
                        if not size_part:
                            continue
                        chunk_len = int(size_part, 16)
                        if chunk_len == 0:
                            while True:
                                trailer = self.rfile.readline()
                                if trailer in (b"\r\n", b"\n", b""):
                                    break
                            break
                        remaining = chunk_len
                        while remaining > 0:
                            chunk = self.rfile.read(min(1 << 16, remaining))
                            if not chunk:
                                raise ApiError(400, "BAD_REQUEST", "chunked 请求体提前结束")
                            remaining -= len(chunk)
                            out.write(chunk)
                            hasher.update(chunk)
                            size += len(chunk)
                        crlf = self.rfile.read(2)
                        if crlf not in (b"\r\n",):
                            # Be lenient if a proxy omitted the framing CRLF.
                            pass
                else:
                    if length_hdr is None:
                        raise ApiError(411, "LENGTH_REQUIRED", "上传请求缺少 Content-Length")
                    try:
                        remaining = int(length_hdr)
                    except ValueError:
                        raise ApiError(400, "BAD_CONTENT_LENGTH", "Content-Length 非法")
                    if remaining < 0:
                        raise ApiError(400, "BAD_CONTENT_LENGTH", "Content-Length 非法")
                    while remaining > 0:
                        chunk = self.rfile.read(min(1 << 16, remaining))
                        if not chunk:
                            break
                        remaining -= len(chunk)
                        out.write(chunk)
                        hasher.update(chunk)
                        size += len(chunk)
                    if remaining > 0:
                        raise ApiError(400, "REQUEST_TRUNCATED", "上传请求体不完整（连接提前结束）")
            return hasher.hexdigest(), size

        def spool_multipart(self) -> tuple[str, dict[str, str], str, int]:
            """Stream a multipart/form-data body; extract the WARC file part."""

            ctype = self.headers.get("Content-Type", "") or ""
            m = re.search(r'boundary=("?)([^";]+)\1', ctype)
            if not m:
                raise ApiError(400, "BAD_MULTIPART", "multipart 请求缺少 boundary")
            boundary = m.group(2).encode("ascii")
            raw_path = os.path.join(store.incoming_dir, f"{uuid.uuid4().hex}.raw")
            self.read_body_spool(raw_path)
            try:
                fields, files = extract_multipart(raw_path, boundary, store.incoming_dir)
            finally:
                try:
                    os.unlink(raw_path)
                except OSError:
                    pass
            if not files:
                raise ApiError(400, "NO_FILE_PART", "multipart 表单中未找到 WARC 文件字段")
            # Prefer a conventionally named file field, else the only file.
            warc_path = None
            for name in FILE_FIELD_NAMES:
                if name in files:
                    warc_path = files[name]
                    break
            if warc_path is None:
                warc_path = next(iter(files.values()))
            hasher = hashlib.sha256()
            size = 0
            with open(warc_path, "rb") as wf:
                while True:
                    chunk = wf.read(1 << 16)
                    if not chunk:
                        break
                    hasher.update(chunk)
                    size += len(chunk)
            return warc_path, fields, hasher.hexdigest(), size

        # -- upload orchestration -------------------------------------------

        def validate_rid(self, rid: str) -> str:
            rid = rid.strip()
            if not rid or not RID_RE.match(rid):
                raise ApiError(
                    400,
                    "BAD_REQUEST_ID",
                    f"请求号非法：{rid!r}；允许字母数字及 . _ : -，长度 1..160",
                )
            return rid

        def ingest_file(
            self, request_id: str, warc_path: str, sha: str, size: int
        ) -> dict[str, Any]:
            attempt = os.path.join(
                store.attempts_dir, f"attempt-{uuid.uuid4().hex}"
            )
            os.makedirs(attempt, exist_ok=True)
            parts: list[warc.RecordParts] = []
            seen_ids: set[str] = set()
            try:
                # Contract: the upload is a concatenation of gzip members,
                # one WARC record per member.  A bad magic is reported as a
                # GZIP_BAD_MAGIC error at compressed offset 0.
                for member in warc.iter_gzip_members(warc_path, attempt):
                    uid = uuid.uuid4().hex
                    part = warc.parse_warc_member(
                        member.spool_path,
                        uid=uid,
                        offset=member.start_offset,
                        member_index=member.index,
                        work_dir=attempt,
                    )
                    # The decompressed member spool is no longer needed: the
                    # parser staged prefix + body parts for reconstruction.
                    try:
                        os.unlink(member.spool_path)
                    except OSError:
                        pass
                    if part.warc_record_id in seen_ids:
                        raise warc.WarcError(
                            "DUPLICATE_RECORD_ID",
                            f"记录号重复：WARC-Record-ID {part.warc_record_id!r} "
                            f"在同一上传的第 {member.index + 1} 条记录（压缩偏移 "
                            f"{member.start_offset}）中再次出现，整份拒收",
                            offset=member.start_offset,
                            member_index=member.index,
                        )
                    seen_ids.add(part.warc_record_id)
                    parts.append(part)

                if not parts:
                    raise warc.WarcError(
                        "EMPTY_WARC",
                        "上传文件中没有解析到任何 WARC 记录",
                        offset=0,
                    )

                receipt = self.build_receipt(request_id, sha, size, parts)
                store.commit_ingestion(
                    request_id=request_id,
                    content_sha256=sha,
                    size_bytes=size,
                    receipt=receipt,
                    parts=parts,
                )
                return receipt
            finally:
                # Always remove staging (member spools and any un-published
                # parts).  On success prefix/body parts were atomically moved
                # into the store; on rejection nothing was committed and the
                # whole attempt disappears, leaving existing data untouched.
                shutil.rmtree(attempt, ignore_errors=True)

        @staticmethod
        def build_receipt(
            request_id: str, sha: str, size: int, parts: list[warc.RecordParts]
        ) -> dict[str, Any]:
            return {
                "ok": True,
                "id": request_id,
                "request_id": request_id,
                "status": "committed",
                "content_sha256": sha,
                "size_bytes": size,
                "record_count": len(parts),
                "response_count": sum(1 for p in parts if p.rec_type == "response"),
                "committed_at": time.time(),
                "records": [
                    {
                        "index": i,
                        "id": p.uid,
                        "uid": p.uid,
                        "record_id": p.warc_record_id,
                        "warc_record_id": p.warc_record_id,
                        "type": p.rec_type,
                        "rec_type": p.rec_type,
                        "url": p.url,
                        "member_index": p.member_index,
                        "offset": p.offset,
                        "compressed_offset": p.offset,
                        "record_size": p.record_size,
                        "body_size": p.body_size,
                        "digest": (
                            f"{p.digest_algo}:{p.digest_expected}"
                            if p.digest_algo and p.digest_expected
                            else None
                        ),
                    }
                    for i, p in enumerate(parts)
                ],
            }

        def handle_upload(self, rid_path: Optional[str]) -> None:
            warc_path: Optional[str] = None
            try:
                q = self._query()
                rid = rid_path or self._header_first(REQUEST_ID_HEADERS)
                if not rid:
                    for name in REQUEST_ID_QUERY:
                        if q.get(name):
                            rid = q[name][0]
                            break
                ctype = self.headers.get("Content-Type", "") or ""
                form_fields: dict[str, str] = {}
                if ctype.lower().startswith("multipart/form-data"):
                    warc_path, form_fields, sha, size = self.spool_multipart()
                    if not rid:
                        for name in REQUEST_ID_QUERY + ("request_id", "requestId"):
                            if form_fields.get(name):
                                rid = form_fields[name]
                                break
                else:
                    token = uuid.uuid4().hex
                    warc_path = os.path.join(store.incoming_dir, f"{token}.warc")
                    sha, size = self.read_body_spool(warc_path)

                if not rid:
                    rid = uuid.uuid4().hex
                    rid_generated = True
                else:
                    rid = self.validate_rid(rid)
                    rid_generated = False

                with store.ingest_lock:
                    existing = store.get_upload(rid)
                    if existing is not None:
                        if (
                            existing["content_sha256"] == sha
                            and int(existing["size_bytes"]) == size
                        ):
                            # Same request number + identical content: return
                            # the original receipt verbatim.
                            body = existing["receipt_json"].encode("utf-8")
                            self.send_json(
                                200,
                                raw_body=body,
                                headers={"X-Idempotent-Replay": "true",
                                         "X-Request-Id": rid},
                            )
                            return
                        raise ApiError(
                            409,
                            "REQUEST_ID_CONFLICT",
                            f"请求号 {rid!r} 已用于另一份内容不同的上传：同号重交必须内容一致",
                            request_id=rid,
                            existing_content_sha256=existing["content_sha256"],
                            provided_content_sha256=sha,
                            existing_size_bytes=int(existing["size_bytes"]),
                            provided_size_bytes=size,
                        )

                    receipt = self.ingest_file(rid, warc_path, sha, size)
                    if rid_generated:
                        receipt["request_id"] = rid
                    self.send_json(200, receipt, headers={"X-Request-Id": rid})
            except ApiError as e:
                self.send_api_error(e)
            except warc.WarcError as e:
                self.send_warc_error(e)
            except Exception as e:  # noqa: BLE001 - never let one upload kill the server
                traceback.print_exc()
                self.send_json(
                    500,
                    {
                        "ok": False,
                        "code": "INTERNAL_ERROR",
                        "reason": f"服务器内部错误：{e}",
                        "error": {"code": "INTERNAL_ERROR", "reason": str(e)},
                    },
                )
            finally:
                if warc_path and os.path.exists(warc_path):
                    try:
                        os.unlink(warc_path)
                    except OSError:
                        pass

        # -- read handlers ---------------------------------------------------

        def handle_health(self) -> None:
            self.send_json(200, {
                "ok": True,
                "status": "alive",
                "service": "warc-archive",
                "time": time.time(),
                "data_dir": store.data_dir,
            })

        def handle_info(self) -> None:
            self.send_json(200, {
                "ok": True,
                "service": "warc-archive",
                "description": "Persistent-volume WARC/1.1 per-member-gzip ingestion API",
                "endpoints": [
                    "PUT/POST /api/uploads/<request_id>",
                    "GET /api/uploads/<request_id>",
                    "DELETE /api/uploads/<request_id>",
                    "GET /api/urls",
                    "GET /api/urls/<url>",
                    "GET /api/export?url=<url>",
                    "GET /api/records?url=<url>",
                    "DELETE /api/records/<record_id>",
                    "DELETE /api/urls/<url>",
                    "GET /api/stats",
                    "GET /health",
                ],
                "time": time.time(),
            })

        def handle_stats(self) -> None:
            try:
                self.send_json(200, store.stats())
            except Exception as e:  # noqa: BLE001
                traceback.print_exc()
                self.send_json(500, {"ok": False, "code": "STATS_ERROR", "reason": str(e)})

        def handle_list_uploads(self) -> None:
            self.send_json(200, {"ok": True, "uploads": store.list_uploads()})

        def handle_get_upload(self, rid: str) -> None:
            row = store.get_upload(rid)
            if row is None:
                raise ApiError(404, "UPLOAD_NOT_FOUND", f"请求号 {rid!r} 没有已回执的上传")
            self.send_json(200, raw_body=row["receipt_json"].encode("utf-8"))

        def record_to_dict(self, r: Any) -> dict[str, Any]:
            return {
                "id": r["uid"],
                "uid": r["uid"],
                "record_id": r["warc_record_id"],
                "warc_record_id": r["warc_record_id"],
                "request_id": r["request_id"],
                "seq": r["seq"],
                "member_index": r["member_index"],
                "offset": r["compressed_offset"],
                "compressed_offset": r["compressed_offset"],
                "url": r["url"],
                "type": r["rec_type"],
                "rec_type": r["rec_type"],
                "digest_algo": r["digest_algo"],
                "digest": (
                    f"{r['digest_algo']}:{r['digest_value']}"
                    if r["digest_algo"] and r["digest_value"]
                    else None
                ),
                "body_key": r["body_key"],
                "body_size": r["body_size"],
                "record_size": r["record_size"],
                "created_at": r["created_at"],
            }

        def handle_list_urls(self) -> None:
            urls = store.list_urls()
            self.send_json(200, {"ok": True, "urls": urls})

        def handle_url_records(self, url: str) -> None:
            url = urllib.parse.unquote(url)
            rows = store.records_for_url(url)
            self.send_json(200, {
                "ok": True,
                "url": url,
                "count": len(rows),
                "records": [self.record_to_dict(r) for r in rows],
            })

        def handle_records_query(self) -> None:
            url = self._q("url")
            if not url:
                # Maybe list all records.
                conn = store.connect()
                try:
                    rows = conn.execute(
                        "SELECT * FROM records ORDER BY seq DESC LIMIT 1000"
                    ).fetchall()
                finally:
                    conn.close()
                self.send_json(200, {
                    "ok": True, "count": len(rows),
                    "records": [self.record_to_dict(r) for r in rows],
                })
                return
            rows = store.records_for_url(url)
            self.send_json(200, {
                "ok": True, "url": url, "count": len(rows),
                "records": [self.record_to_dict(r) for r in rows],
            })

        def handle_get_record(self, ref: str) -> None:
            rows = store.find_record_ref(urllib.parse.unquote(ref))
            if not rows:
                raise ApiError(404, "RECORD_NOT_FOUND", f"记录 {ref!r} 不存在")
            self.send_json(200, {"ok": True, "records": [self.record_to_dict(r) for r in rows]})

        # -- export ----------------------------------------------------------

        def handle_export(
            self, *, url: Optional[str] = None, request_id: Optional[str] = None
        ) -> None:
            fmt = (self._q("format", "gz") or "gz").lower()
            if fmt in ("gzip", "gz", "warc.gz", "warc_gz", "application/gzip"):
                fmt = "gz"
            elif fmt in ("warc", "raw", "plain", "application/warc"):
                fmt = "warc"
            else:
                fmt = "gz"

            if url is not None:
                url = urllib.parse.unquote(url)
                rows = store.records_for_url(url)
                subject = url
                kind = "url"
            elif request_id is not None:
                request_id = urllib.parse.unquote(request_id)
                rows = store.records_for_upload(request_id)
                subject = request_id
                kind = "upload"
            else:
                url_q = self._q("url")
                if not url_q:
                    raise ApiError(
                        400, "MISSING_URL",
                        "导出需要 ?url=<网址>（或使用 /api/urls/<url>/export）",
                    )
                url = url_q
                rows = store.records_for_url(url)
                subject = url
                kind = "url"

            if not rows:
                raise ApiError(
                    404, "EXPORT_EMPTY",
                    f"没有找到 {kind}={subject!r} 的任何已回执抓取，无法导出",
                    url=url if kind == "url" else None,
                    request_id=request_id if kind == "upload" else None,
                )

            # Query + hardlink snapshot in one locked transaction.
            if kind == "url":
                token, items = store.snapshot_for_url(url)
            else:
                token, items = store.snapshot_for_upload(request_id)
            if not items:
                store.discard_snapshot(token)
                raise ApiError(404, "EXPORT_EMPTY", "导出快照创建时记录已被删除")

            fname_base = re.sub(r"[^A-Za-z0-9._-]+", "_", subject)[:80] or "export"
            ext = "warc.gz" if fmt == "gz" else "warc"
            try:
                self.send_response(200)
                self.send_header(
                    "Content-Type",
                    "application/warc+gzip" if fmt == "gz" else "application/warc",
                )
                self.send_header(
                    "Content-Disposition",
                    f'attachment; filename="{fname_base}.{ext}"',
                )
                self.send_header("Transfer-Encoding", "chunked")
                self.send_header("X-Record-Count", str(len(items)))
                self.send_header("X-Export-Format", "warc-gzip-members" if fmt == "gz" else "warc")
                self.send_header("Cache-Control", "no-store")
                self.end_headers()

                writer = ChunkedWriter(self.wfile)
                try:
                    stream_export(writer.write, items, fmt)
                    writer.close()
                except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                    self.close_connection = True
                    return
                except OSError as e:
                    # Client went away mid-stream; nothing more to report.
                    self.close_connection = True
                    print(f"export {subject!r} aborted: {e}", flush=True)
                    return
            finally:
                store.discard_snapshot(token)

        # -- deletion --------------------------------------------------------

        def handle_delete_upload(self, rid: str) -> None:
            rid = urllib.parse.unquote(rid)
            if store.get_upload(rid) is None:
                raise ApiError(404, "UPLOAD_NOT_FOUND", f"请求号 {rid!r} 不存在")
            result = store.delete_upload(rid)
            self.send_json(200, {"ok": True, "deleted": {"request_id": rid, **result}})

        def handle_delete_record(self, ref: str) -> None:
            ref = urllib.parse.unquote(ref)
            result = store.delete_records([ref])
            if result["records_deleted"] == 0:
                raise ApiError(404, "RECORD_NOT_FOUND", f"记录 {ref!r} 不存在")
            self.send_json(200, {"ok": True, "deleted": result})

        def handle_delete_url(self, url: str) -> None:
            url = urllib.parse.unquote(url)
            result = store.delete_url(url)
            self.send_json(200, {"ok": True, "deleted": {"url": url, **result}})

        def handle_delete_url_query(self) -> None:
            url = self._q("url")
            if not url:
                raise ApiError(400, "MISSING_URL", "删除按网址的抓取需要 ?url=<网址>")
            result = store.delete_url(url)
            self.send_json(200, {"ok": True, "deleted": {"url": url, **result}})

        # -- routing ---------------------------------------------------------

        def do_GET(self) -> None:  # noqa: N802
            self._dispatch("GET")

        def do_POST(self) -> None:  # noqa: N802
            self._dispatch("POST")

        def do_PUT(self) -> None:  # noqa: N802
            self._dispatch("PUT")

        def do_DELETE(self) -> None:  # noqa: N802
            self._dispatch("DELETE")

        def do_HEAD(self) -> None:  # noqa: N802
            self._dispatch("HEAD")

        def _dispatch(self, method: str) -> None:
            try:
                path = self._parsed().path
                self._route(method, path)
            except ApiError as e:
                try:
                    self.send_api_error(e)
                except Exception:
                    self.close_connection = True
            except warc.WarcError as e:
                try:
                    self.send_warc_error(e)
                except Exception:
                    self.close_connection = True
            except Exception:  # noqa: BLE001
                traceback.print_exc()
                try:
                    self.send_json(500, {
                        "ok": False,
                        "code": "INTERNAL_ERROR",
                        "reason": "服务器内部错误，服务继续运行",
                    })
                except Exception:
                    self.close_connection = True

        def _route(self, method: str, path: str) -> None:
            p = path.rstrip("/") or "/"
            # Normalize duplicated slashes only for the scheme-bearing URL
            # path params? No: keep path params intact; match exact patterns.

            if method in ("GET", "HEAD") and p in ("/", "/index.html"):
                return self.handle_info()
            if method in ("GET", "HEAD") and p in ("/health", "/healthz", "/api/health", "/api/v1/health"):
                return self.handle_health()
            if method in ("GET", "HEAD") and p in ("/stats", "/api/stats", "/api/v1/stats"):
                return self.handle_stats()

            # Upload by path request id.
            m = re.fullmatch(r"/(?:api/)?(?:v1/)?uploads/(?P<rid>[^/]+)", p)
            if m:
                rid = urllib.parse.unquote(m.group("rid"))
                if method in ("PUT", "POST"):
                    return self.handle_upload(rid)
                if method in ("GET", "HEAD"):
                    return self.handle_get_upload(rid)
                if method == "DELETE":
                    return self.handle_delete_upload(rid)
                self.send_json(405, {"ok": False, "code": "METHOD_NOT_ALLOWED",
                                     "reason": f"方法 {method} 不允许"})
                return

            # Export of one upload.
            m = re.fullmatch(r"/(?:api/)?(?:v1/)?uploads/(?P<rid>[^/]+)/export", p)
            if m and method in ("GET", "HEAD"):
                return self.handle_export(request_id=urllib.parse.unquote(m.group("rid")))

            # Upload with request id supplied via header/query/body.
            if p in (
                "/api/uploads", "/uploads", "/api/ingest", "/ingest",
                "/api/v1/uploads", "/api/v1/ingest",
            ):
                if method in ("POST", "PUT"):
                    return self.handle_upload(None)
                if method == "GET":
                    return self.handle_list_uploads()
                self.send_json(405, {"ok": False, "code": "METHOD_NOT_ALLOWED",
                                     "reason": f"方法 {method} 不允许"})
                return

            if p in ("/api/requests", "/requests", "/api/v1/requests") and method == "GET":
                return self.handle_list_uploads()
            m = re.fullmatch(r"/(?:api/)?(?:v1/)?requests/(?P<rid>[^/]+)", p)
            if m and method in ("GET", "HEAD"):
                return self.handle_get_upload(urllib.parse.unquote(m.group("rid")))

            # Receipt aliases: /receipt/<id>, /api/receipt/<id>
            m = re.fullmatch(r"/(?:api/)?(?:v1/)?receipt/(?P<rid>[^/]+)", p)
            if m and method in ("GET", "HEAD"):
                return self.handle_get_upload(urllib.parse.unquote(m.group("rid")))

            # URL collection.
            if p in ("/api/urls", "/urls", "/api/v1/urls"):
                if method in ("GET", "HEAD"):
                    return self.handle_list_urls()
                if method == "DELETE":
                    return self.handle_delete_url_query()
                self.send_json(405, {"ok": False, "code": "METHOD_NOT_ALLOWED", "reason": "方法不允许"})
                return

            # Export by URL in path: /api/urls/<url>/export|warc
            m = re.fullmatch(r"/(?:api/)?(?:v1/)?urls/(?P<url>.+?)/(?:export|warc\.gz|warc)", p)
            if m and method in ("GET", "HEAD"):
                return self.handle_export(url=m.group("url"))

            # URL records / delete URL.
            m = re.fullmatch(r"/(?:api/)?(?:v1/)?urls/(?P<url>.+)", p)
            if m:
                url = m.group("url")
                if method in ("GET", "HEAD"):
                    return self.handle_url_records(url)
                if method == "DELETE":
                    return self.handle_delete_url(url)
                self.send_json(405, {"ok": False, "code": "METHOD_NOT_ALLOWED", "reason": "方法不允许"})
                return

            # Export query form.
            if p in (
                "/api/export", "/export", "/api/v1/export",
                "/api/warc/export", "/warc/export", "/api/warc-export",
            ) and method in ("GET", "HEAD"):
                return self.handle_export()

            # Records / fetches collection.
            if p in (
                "/api/records", "/records", "/api/v1/records",
                "/api/fetches", "/fetches", "/api/v1/fetches",
            ):
                if method in ("GET", "HEAD"):
                    return self.handle_records_query()
                self.send_json(405, {"ok": False, "code": "METHOD_NOT_ALLOWED", "reason": "方法不允许"})
                return
            m = re.fullmatch(r"/(?:api/)?(?:v1/)?records/(?P<ref>.+)", p)
            if m:
                ref = m.group("ref")
                if method in ("GET", "HEAD"):
                    return self.handle_get_record(ref)
                if method == "DELETE":
                    return self.handle_delete_record(ref)
                self.send_json(405, {"ok": False, "code": "METHOD_NOT_ALLOWED", "reason": "方法不允许"})
                return

            # "fetch" aliases for a single crawl record.
            m = re.fullmatch(r"/(?:api/)?(?:v1/)?fet?ch(?:es)?/(?P<ref>.+)", p)
            if m:
                ref = m.group("ref")
                if method in ("GET", "HEAD"):
                    return self.handle_get_record(ref)
                if method == "DELETE":
                    return self.handle_delete_record(ref)
                self.send_json(405, {"ok": False, "code": "METHOD_NOT_ALLOWED", "reason": "方法不允许"})
                return

            self.send_json(404, {
                "ok": False,
                "code": "NOT_FOUND",
                "reason": f"未知路径 {method} {self._parsed().path}",
                "error": {"code": "NOT_FOUND", "reason": "请参考 / 返回的端点列表"},
            })

    return WarcApiHandler


def create_server(cfg: Any, store: Store, port: Optional[int] = None) -> ThreadingHTTPServer:
    handler_cls = make_handler(store, cfg)

    class _Server(ThreadingHTTPServer):
        daemon_threads = True
        allow_reuse_address = True

    httpd = _Server((cfg.host, cfg.port if port is None else port), handler_cls)
    return httpd
