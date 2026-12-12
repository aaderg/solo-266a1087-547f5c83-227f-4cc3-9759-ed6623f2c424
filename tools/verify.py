#!/usr/bin/env python3
"""End-to-end verification for the WARC ingestion service.

Can run against a live server::

    python3 tools/verify.py --base-url http://127.0.0.1:8080

Or spawn its own server (default) with an isolated temp data dir and run the
full scenario including SIGKILL/restart durability and disk reclamation::

    python3 tools/verify.py

Exit code is 0 only if every check passes.  Uses only the Python stdlib.
"""

from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
from typing import Optional

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from warcarchive import warc  # noqa: E402

SAMPLES = os.path.join(ROOT, "samples")

PASS = 0
FAIL = 0
FAILURES: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}" + (f"  ({detail})" if detail else ""))
    else:
        FAIL += 1
        FAILURES.append(f"{name}: {detail}")
        print(f"  FAIL  {name}  {detail}")


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def member_decompressed_hashes(path: str, work: str) -> list[str]:
    """Return ordered sha256 of each gzip member's decompressed bytes."""
    sys.path.insert(0, ROOT)
    from warcarchive import warc  # local import keeps --base-url mode light

    os.makedirs(work, exist_ok=True)
    hashes: list[str] = []
    for m in warc.iter_gzip_members(path, work):
        hashes.append(sha256_file(m.spool_path))
    return hashes


class Client:
    def __init__(self, host: str, port: int) -> None:
        self.host = host
        self.port = port

    def request(
        self,
        method: str,
        path: str,
        body: Optional[bytes] = None,
        headers: Optional[dict[str, str]] = None,
        timeout: float = 120.0,
    ) -> tuple[int, dict[str, str], bytes]:
        conn = http.client.HTTPConnection(self.host, self.port, timeout=timeout)
        try:
            conn.request(method, path, body=body, headers=headers or {})
            resp = conn.getresponse()
            data = resp.read()
            return resp.status, {k.lower(): v for k, v in resp.getheaders()}, data
        finally:
            conn.close()

    def json(self, method: str, path: str, body: Optional[bytes] = None,
             headers: Optional[dict[str, str]] = None, timeout: float = 120.0
             ) -> tuple[int, dict, dict[str, str], bytes]:
        h = {"Content-Type": "application/gzip"}
        if headers:
            h.update(headers)
        status, hdrs, data = self.request(method, path, body, h, timeout=timeout)
        try:
            parsed = json.loads(data.decode("utf-8"))
        except Exception:
            parsed = {"_raw": data[:500].decode("utf-8", "replace")}
        return status, parsed, hdrs, data

    def raw_socket_export_with_delete(
        self, url_path: str, delete_method: str, delete_path: str,
        pace: float = 0.02, read_pace: float = 0.005,
    ) -> bytes:
        """Stream an export slowly; fire a delete mid-stream; return body."""
        conn = http.client.HTTPConnection(self.host, self.port, timeout=60)
        conn.request("GET", url_path, headers={"Accept": "application/warc+gzip"})
        resp = conn.getresponse()
        check("race export status 200", resp.status == 200, f"got {resp.status}")
        chunks: list[bytes] = []
        deleted = False
        total = 0
        while True:
            chunk = resp.read(65536)
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
            if not deleted and total > 65536:
                # The export is in flight (snapshot already taken before the
                # response headers); delete a fetch now.
                deleted = True
                dconn = http.client.HTTPConnection(self.host, self.port, timeout=30)
                dconn.request(delete_method, delete_path)
                dr = dconn.getresponse()
                dbody = dr.read()
                check("mid-export DELETE returned 200", dr.status == 200,
                      f"status={dr.status} body={dbody[:160]!r}")
                dconn.close()
                time.sleep(pace)
            time.sleep(read_pace)
        conn.close()
        check("race delete was issued", deleted, "never reached mid-stream point")
        return b"".join(chunks)


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def wait_health(client: Client, timeout: float = 15.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            st, body, _h, _d = client.json("GET", "/health")
            if st == 200 and body.get("ok"):
                return True
        except Exception:
            pass
        time.sleep(0.2)
    return False


def spawn_server(datadir: str, port: int, log_path: str) -> subprocess.Popen:
    os.makedirs(datadir, exist_ok=True)
    log = open(log_path, "wb")
    env = dict(os.environ)
    env["WARC_DATA_DIR"] = datadir
    env["WARC_PORT"] = str(port)
    env["WARC_QUIET"] = "1"
    env["PYTHONUNBUFFERED"] = "1"
    proc = subprocess.Popen(
        [sys.executable, "-m", "warcarchive.server"],
        cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    return proc


def kill9(proc: subprocess.Popen) -> None:
    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
    except ProcessLookupError:
        pass
    proc.wait(timeout=10)


def terminate(proc: subprocess.Popen) -> None:
    try:
        proc.terminate()
        proc.wait(timeout=10)
    except Exception:
        try:
            kill9(proc)
        except Exception:
            pass


def multipart_body(fields: dict[str, str], file_field: str, filename: str,
                   file_bytes: bytes, boundary: str) -> bytes:
    out = bytearray()
    for name, value in fields.items():
        out += f"--{boundary}\r\n".encode()
        out += f'Content-Disposition: form-data; name="{name}"\r\n\r\n'.encode()
        out += value.encode() + b"\r\n"
    out += f"--{boundary}\r\n".encode()
    out += (
        f'Content-Disposition: form-data; name="{file_field}"; filename="{filename}"\r\n'
        f"Content-Type: application/gzip\r\n\r\n"
    ).encode()
    out += file_bytes + b"\r\n"
    out += f"--{boundary}--\r\n".encode()
    return bytes(out)


def run(base_url: Optional[str], keep_dir: bool) -> int:
    tmp = tempfile.mkdtemp(prefix="warc-verify-")
    print(f"work dir: {tmp}")
    own_server: Optional[subprocess.Popen] = None
    if base_url:
        u = urllib.parse.urlsplit(base_url)
        client = Client(u.hostname or "127.0.0.1", u.port or 8080)
        datadir = None
        print(f"using live server {base_url}")
    else:
        port = free_port()
        datadir = os.path.join(tmp, "data")
        log_path = os.path.join(tmp, "server.log")
        own_server = spawn_server(datadir, port, log_path)
        client = Client("127.0.0.1", port)
        if not wait_health(client):
            print("SERVER FAILED TO START; log:")
            print(open(log_path, encoding="utf-8", errors="replace").read())
            return 2
        print(f"spawned server on port {port}, data={datadir}")

    multi_path = os.path.join(SAMPLES, "multi_fetch.warc.gz")
    multi_bytes = open(multi_path, "rb").read()
    multi_manifest = json.load(open(os.path.join(SAMPLES, "multi_fetch.manifest.json"), encoding="utf-8"))
    corrupt_dir = os.path.join(SAMPLES, "corrupt")
    corrupt_manifest = json.load(open(os.path.join(corrupt_dir, "manifest.json"), encoding="utf-8"))

    try:
        # ---- T1 health/info ---------------------------------------------
        st, body, _h, _d = client.json("GET", "/health")
        check("health 200 ok", st == 200 and body.get("status") == "alive", f"status={st}")
        st, info, _h, _d = client.json("GET", "/")
        check("root info lists endpoints", st == 200 and "endpoints" in info, f"status={st}")

        # ---- T2 upload multi-fetch with request number in path ----------
        rid = "req-multi-001"
        st, receipt, hdrs, raw = client.json(
            "PUT", f"/api/uploads/{rid}", body=multi_bytes,
            headers={"Content-Type": "application/gzip"},
        )
        check("upload multi_fetch -> 200", st == 200, f"status={st} body={raw[:300]!r}")
        check("receipt record_count=6", receipt.get("record_count") == 6, str(receipt.get("record_count")))
        check("receipt response_count=6", receipt.get("response_count") == 6)
        recs = receipt.get("records", [])
        check("receipt has 6 record entries", len(recs) == 6, f"len={len(recs)}")
        expected_offsets = multi_manifest["member_offsets"]
        got_offsets = [r.get("offset") for r in recs]
        check("receipt compressed offsets match member starts", got_offsets == expected_offsets,
              f"got={got_offsets} expected={expected_offsets}")
        original_receipt_bytes = raw
        original_receipt = receipt

        # ---- T3 idempotent replay (same path rid + header rid) -----------
        st, replay, _h, replay_raw = client.json(
            "PUT", f"/api/uploads/{rid}", body=multi_bytes,
            headers={"Content-Type": "application/gzip"},
        )
        check("same request+content replay -> 200", st == 200, f"status={st}")
        check("replay returns original receipt bytes", replay_raw == original_receipt_bytes,
              "receipt bytes identical")
        check("replay header X-Idempotent-Replay", _h.get("x-idempotent-replay") == "true",
              str(_h.get("x-idempotent-replay")))
        st, replay2, _h, raw2 = client.json(
            "POST", "/api/uploads", body=multi_bytes,
            headers={"Content-Type": "application/gzip", "X-Request-Id": rid},
        )
        check("POST + X-Request-Id replay -> original receipt",
              st == 200 and raw2 == original_receipt_bytes, f"status={st}")
        st, got_receipt, _h, got_raw = client.json("GET", f"/api/uploads/{rid}")
        check("GET receipt returns original", st == 200 and got_raw == original_receipt_bytes,
              f"status={st}")

        # ---- T4 conflict on same number, different content --------------
        different = warc_bytes_simple(b"conflict-different-body")
        st, conflict, _h, _d = client.json(
            "PUT", f"/api/uploads/{rid}", body=different,
            headers={"Content-Type": "application/gzip"},
        )
        check("same rid different content -> 409", st == 409, f"status={st}")
        check("conflict code REQUEST_ID_CONFLICT",
              conflict.get("code") == "REQUEST_ID_CONFLICT", str(conflict.get("code")))
        st, after, _h, after_raw = client.json("GET", f"/api/uploads/{rid}")
        check("conflict did not overwrite receipt", after_raw == original_receipt_bytes)
        # And the original content still replays.
        st, _r, _h, replay3 = client.json("PUT", f"/api/uploads/{rid}", body=multi_bytes)
        check("original content still idempotent after conflict", replay3 == original_receipt_bytes)

        # ---- T5 corruption corpus: whole-file rejection, offset ----------
        for name, exp in corrupt_manifest.items():
            data = open(os.path.join(corrupt_dir, name), "rb").read()
            bad_rid = f"bad-{name.replace('.', '-')}"
            st, err, _h, raw_err = client.json(
                "PUT", f"/api/uploads/{bad_rid}", body=data,
                headers={"Content-Type": "application/gzip"},
            )
            ok_status = st == 400
            code = err.get("code")
            code_ok = code == exp["code"]
            offset_ok = err.get("offset") == exp["offset"]
            reason_ok = bool(err.get("reason"))
            check(f"corrupt/{name} rejected 400", ok_status, f"status={st} body={raw_err[:200]!r}")
            check(f"corrupt/{name} code={exp['code']}", code_ok, f"got code={code} err={raw_err[:240]!r}")
            check(f"corrupt/{name} offset={exp['offset']}", offset_ok,
                  f"got offset={err.get('offset')} member={err.get('member_index')}")
            check(f"corrupt/{name} reason present", reason_ok, "")

        # Existing data untouched after all rejections.
        st, stats, _h, _d = client.json("GET", "/api/stats")
        check("stats after corruptions: records still 6", stats.get("records") == 6,
              f"records={stats.get('records')}")
        check("stats after corruptions: uploads still 1", stats.get("uploads") == 1,
              f"uploads={stats.get('uploads')}")

        # ---- T6 streaming export byte-identity by URL --------------------
        ref_work = os.path.join(tmp, "ref-members")
        ref_hashes = member_decompressed_hashes(multi_path, ref_work)
        check("reference corpus has 6 members", len(ref_hashes) == 6, str(len(ref_hashes)))

        url_expect = multi_manifest["urls"]
        url_member_indices = {
            "http://example.com/": [0, 1, 2],
            "http://example.com/page-a": [3, 4],
            "http://example.com/page-b": [5],
        }
        export_dir = os.path.join(tmp, "exports")
        os.makedirs(export_dir, exist_ok=True)
        for url, idxs in url_member_indices.items():
            q = urllib.parse.quote(url, safe="")
            st, hdrs, body = client.request("GET", f"/api/export?url={q}")
            check(f"export {url} 200", st == 200, f"status={st}")
            check(f"export {url} content-type gzip",
                  "gzip" in hdrs.get("content-type", ""), hdrs.get("content-type", ""))
            check(f"export {url} record count header",
                  hdrs.get("x-record-count") == str(len(idxs)), hdrs.get("x-record-count"))
            out_path = os.path.join(export_dir, "export-" + hashlib.sha1(url.encode()).hexdigest()[:8] + ".warc.gz")
            with open(out_path, "wb") as f:
                f.write(body)
            got_hashes = member_decompressed_hashes(out_path, os.path.join(export_dir, "m-" + str(len(idxs))))
            want_hashes = [ref_hashes[i] for i in idxs]
            check(f"export {url} member count", len(got_hashes) == len(idxs),
                  f"got {len(got_hashes)}")
            check(f"export {url} decompressed bytes identical to source records",
                  got_hashes == want_hashes,
                  f"got={got_hashes} want={want_hashes}")
            # Path-style export too.
            st2, _h2, body2 = client.request("GET", f"/api/urls/{q}/export")
            check(f"path-style export {url} 200 + identical",
                  st2 == 200 and hashlib.sha256(body2).hexdigest() == hashlib.sha256(body).hexdigest(),
                  f"status={st2}")

        # Plain WARC format export must equal concatenated decompressed records.
        url = "http://example.com/page-b"
        q = urllib.parse.quote(url, safe="")
        st, _h, plain = client.request("GET", f"/api/export?url={q}&format=warc")
        ref_plain = b"".join(
            open(os.path.join(ref_work, f"member-{i:04d}.warc"), "rb").read() for i in [5]
        )
        check("plain warc export byte-identical", st == 200 and plain == ref_plain,
              f"status={st} len={len(plain)} vs {len(ref_plain)}")

        # ---- T7 dedup accounting -----------------------------------------
        st, stats, _h, _d = client.json("GET", "/api/stats")
        check("dedup: 3 unique blobs for 6 records", stats.get("blobs") == 3,
              f"blobs={stats.get('blobs')}")
        expected_live = sum(multi_manifest["bodies"].values())
        check("dedup: live_blob_bytes == sum of unique bodies",
              stats.get("live_blob_bytes") == expected_live,
              f"live={stats.get('live_blob_bytes')} expected={expected_live}")
        if datadir:
            blob_files = os.listdir(os.path.join(datadir, "blobs"))
            check("dedup: exactly 3 blob files on volume", len(blob_files) == 3, str(blob_files))

        # ---- T8 listing endpoints ----------------------------------------
        st, urls_resp, _h, _d = client.json("GET", "/api/urls")
        urls_map = {u["url"]: u["fetch_count"] for u in urls_resp.get("urls", [])}
        check("urls list counts", urls_map == url_expect, str(urls_map))
        st, urec, _h, _d = client.json("GET", f"/api/urls/{urllib.parse.quote('http://example.com/', safe='')}")
        check("url records listing count", st == 200 and urec.get("count") == 3,
              f"status={st} count={urec.get('count')}")
        st, qrec, _h, _d = client.json("GET", f"/api/records?url={urllib.parse.quote('http://example.com/page-a', safe='')}")
        check("records query count", st == 200 and qrec.get("count") == 2)

        # ---- T8b multipart upload of same corpus (cross-request dedup) ----
        boundary = "----warcverifyboundary1234"
        mp_body = multipart_body(
            {"request_id": "req-mp-001"}, "file", "multi_fetch.warc.gz", multi_bytes, boundary
        )
        st, mp_receipt, hdrs, raw_mp = client.json(
            "POST", "/api/uploads", body=mp_body,
            headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
        )
        check("multipart upload -> 200 with 6 records",
              st == 200 and mp_receipt.get("record_count") == 6,
              f"status={st} body={raw_mp[:300]!r}")
        # Same WARC bytes via raw PUT under the multipart request id -> replay.
        st, _r, h_replay, raw_mp_replay = client.json(
            "PUT", "/api/uploads/req-mp-001", body=multi_bytes,
        )
        check("multipart request id replay via raw PUT returns original receipt",
              st == 200 and h_replay.get("x-idempotent-replay") == "true"
              and raw_mp_replay == raw_mp,
              f"status={st} replay_header={h_replay.get('x-idempotent-replay')}")
        st, stats2, _h, _d = client.json("GET", "/api/stats")
        check("cross-upload dedup: 12 records but still 3 blobs",
              stats2.get("records") == 12 and stats2.get("blobs") == 3,
              f"records={stats2.get('records')} blobs={stats2.get('blobs')}")

        # ---- T9 slow export + concurrent delete snapshot semantics --------
        race_url = "http://race.example/slow"
        # Incompressible-ish bodies so the export stays in flight long enough
        # for the mid-stream delete to race with actual server streaming.
        race_bodies = [os.urandom(512 * 1024) + f"--race-marker-{i}--".encode()
                       for i in range(6)]
        race_records = [
            warc.build_response_record(
                record_id=f"urn:uuid:race-{i:03d}-0000-4000-8000-0000000000{i}",
                url=race_url, body=b, date=f"2026-12-11T1{i}:00:00Z",
            ) for i, b in enumerate(race_bodies)
        ]
        race_path = os.path.join(tmp, "race.warc.gz")
        with open(race_path, "wb") as f:
            for r in race_records:
                f.write(warc.gzip_member_bytes(r))
        race_bytes = open(race_path, "rb").read()
        st, race_receipt, _h, raw_race = client.json(
            "PUT", "/api/uploads/req-race", body=race_bytes,
        )
        check("race corpus upload", st == 200 and race_receipt.get("record_count") == 6,
              f"status={st} {raw_race[:200]!r}")
        victim_rid = race_receipt["records"][1]["record_id"]
        victim_uid = race_receipt["records"][1]["uid"]
        qurl = urllib.parse.quote(race_url, safe="")
        del_path = f"/api/records/{urllib.parse.quote(victim_rid, safe='')}"
        exported_race = client.raw_socket_export_with_delete(
            f"/api/export?url={qurl}", "DELETE", del_path, pace=0.05
        )
        race_export_path = os.path.join(tmp, "race-exported.warc.gz")
        with open(race_export_path, "wb") as f:
            f.write(exported_race)
        race_got = member_decompressed_hashes(race_export_path, os.path.join(tmp, "race-exp-members"))
        race_ref = member_decompressed_hashes(race_path, os.path.join(tmp, "race-ref-members"))
        check("in-flight export still contains all 6 fetches incl. deleted",
              len(race_got) == 6 and race_got == race_ref,
              f"got {len(race_got)} members; identity={race_got == race_ref}")
        st, after_del, _h, _d = client.json("GET", f"/api/urls/{qurl}")
        check("delete took effect: 5 fetches remain", after_del.get("count") == 5,
              f"count={after_del.get('count')}")
        st, _dr, _h, _d = client.json("DELETE", del_path)
        check("second delete of same record -> 404", st == 404, f"status={st}")
        st, _h5, body5 = client.request("GET", f"/api/export?url={qurl}")
        race5_path = os.path.join(tmp, "race-export5.warc.gz")
        with open(race5_path, "wb") as f:
            f.write(body5)
        race5_hashes = member_decompressed_hashes(race5_path, os.path.join(tmp, "race5-members"))
        check("post-delete export has 5 records matching survivors",
              st == 200 and len(race5_hashes) == 5 and race5_hashes == [race_ref[i] for i in (0, 2, 3, 4, 5)],
              f"status={st} count={len(race5_hashes)}")
        # Delete by internal uid alias works too.
        st, dresp, _h, _d = client.json("DELETE", f"/api/records/{victim_uid}")
        check("delete by uid of already-deleted -> 404", st == 404, f"status={st}")

        # ---- T9b shared-body delete/upload race ---------------------------
        # Delete of upload A and re-upload of the *same bytes* under B race.
        # B is acknowledged (200 + full receipt) but dedups against a body A
        # owns; a delete that commits between publish and commit could unlink
        # it.  Every acknowledged upload must stay fully exportable by request
        # id and by URL, byte-for-byte, in any interleaving.
        race_url = "http://race-shared.example/body"
        shared_body = (b"shared-body-delete-upload-race-pattern-" * 4096)
        last_round_ref: list[str] = []
        race_ok = True
        race_detail = ""
        for round_no in range(24):
            old_rid = f"race-old-{round_no}"
            new_rid = f"race-new-{round_no}"
            round_url = f"http://race-shared.example/body/{round_no}"
            round_records = [
                warc.build_response_record(
                    record_id=f"urn:uuid:shared-{round_no}-{i}-0000-4000-8000-0000000000{i}",
                    url=round_url, body=shared_body + f"#{i}".encode(),
                ) for i in range(2)
            ]
            round_bytes = b"".join(warc.gzip_member_bytes(r) for r in round_records)
            round_ref = [hashlib.sha256(r).hexdigest() for r in round_records]
            last_round_ref = round_ref
            qround = urllib.parse.quote(round_url, safe="")
            st, _r, _h, _raw = client.json("PUT", f"/api/uploads/{old_rid}", body=round_bytes)
            if st != 200:
                race_ok = False
                race_detail = f"round {round_no}: seed upload status {st}"
                break
            result: dict = {}

            def _upload(rid: str = new_rid, body: bytes = round_bytes) -> None:
                try:
                    result["put"] = client.json("PUT", f"/api/uploads/{rid}", body=body)
                except Exception as exc:  # noqa: BLE001
                    result["exc"] = repr(exc)

            t = threading.Thread(target=_upload)
            t.start()
            time.sleep(0.0005 + 0.0002 * (round_no % 8))
            dst, _d, _h, draw = client.json("DELETE", f"/api/uploads/{old_rid}")
            t.join(timeout=120)
            if "exc" in result:
                race_ok = False
                race_detail = f"round {round_no}: upload exception {result['exc']}"
                break
            ust, _ur, _uh, uraw = result["put"]
            if dst != 200 or ust != 200:
                race_ok = False
                race_detail = f"round {round_no}: delete={dst} upload={ust} {draw[:120]!r} {uraw[:120]!r}"
                break
            for path, want in (
                (f"/api/uploads/{new_rid}/export", 2),
                (f"/api/export?url={qround}", 2),
            ):
                est, eh, ebody = client.request("GET", path)
                epath = os.path.join(tmp, "race-shared.warc.gz")
                with open(epath, "wb") as f:
                    f.write(ebody)
                got = member_decompressed_hashes(
                    epath, os.path.join(tmp, f"race-shared-m-{round_no}")
                )
                if est != 200 or eh.get("x-record-count") != str(want) or got != round_ref:
                    race_ok = False
                    race_detail = (
                        f"round {round_no}: {path} status={est} "
                        f"count={eh.get('x-record-count')} bytes_equal={got == round_ref}"
                    )
                    break
            if not race_ok:
                break
            # The deleted upload must stay gone (receipt + exports 404).
            st, _r, _h, _raw = client.json("GET", f"/api/uploads/{old_rid}")
            if st != 404:
                race_ok = False
                race_detail = f"round {round_no}: deleted receipt still visible ({st})"
                break
        check("delete/upload race: acknowledged upload exports all records by id and URL",
              race_ok, race_detail)

        # The survivors must also be intact after a hard kill + restart.
        if own_server is not None and datadir is not None and race_ok:
            kill9(own_server)
            own_server = spawn_server(datadir, port, os.path.join(tmp, "server.log.restart"))
            check("restart after race: server healthy", wait_health(client, timeout=25), "restart failed")
            new_rid = "race-new-23"
            st, _h, ebody = client.request("GET", f"/api/uploads/{new_rid}/export")
            epath = os.path.join(tmp, "race-shared-restart.warc.gz")
            with open(epath, "wb") as f:
                f.write(ebody)
            got = member_decompressed_hashes(epath, os.path.join(tmp, "race-shared-restart-m-final"))
            check("restart after race: acknowledged upload still byte-identical",
                  st == 200 and got == last_round_ref, f"status={st} equal={got == last_round_ref}")
            st, _r, _h, _raw = client.json("GET", "/api/uploads/race-old-23")
            check("restart after race: deleted upload stays absent",
                  st == 404, f"status={st}")
            if race_ok:
                for round_no in range(24):
                    client.json("DELETE", f"/api/uploads/race-new-{round_no}")

        # ---- T10 large record streaming + bounded RSS -------------------
        big_url = "http://big.example/large"
        big_body = (b"WARC-ARCHIVE-STREAMING-MEMORY-TEST-PATTERN-0123456789\n" * 40000)  # ~2.4MB? compute
        big_body = big_body * 8  # ~19 MB per record
        big_records = [
            warc.build_response_record(
                record_id=f"urn:uuid:big-{i}-0000-4000-8000-0000000000{i}",
                url=big_url, body=big_body + f"#{i}".encode(),
            ) for i in range(2)
        ]
        big_path = os.path.join(tmp, "big.warc.gz")
        with open(big_path, "wb") as f:
            for r in big_records:
                f.write(warc.gzip_member_bytes(r))
        big_bytes = open(big_path, "rb").read()
        rss_before = read_rss(own_server) if own_server else None
        t0 = time.time()
        st, big_receipt, _h, raw_big = client.json("PUT", "/api/uploads/req-big", body=big_bytes, timeout=300)
        check("large corpus upload (2x~19MB)", st == 200 and big_receipt.get("record_count") == 2,
              f"status={st} {raw_big[:200]!r}")
        rss_after_upload = read_rss(own_server) if own_server else None
        qbig = urllib.parse.quote(big_url, safe="")
        st, _h, big_export = client.request("GET", f"/api/export?url={qbig}", timeout=300)
        big_exp_path = os.path.join(tmp, "big-export.warc.gz")
        with open(big_exp_path, "wb") as f:
            f.write(big_export)
        big_got = member_decompressed_hashes(big_exp_path, os.path.join(tmp, "big-exp"))
        big_ref = member_decompressed_hashes(big_path, os.path.join(tmp, "big-ref"))
        check("large export byte-identical", st == 200 and big_got == big_ref,
              f"status={st} identity={big_got == big_ref}")
        rss_after_export = read_rss(own_server) if own_server else None
        if rss_before and rss_after_export:
            growth_kb = rss_after_export - rss_before
            print(f"  INFO  server VmRSS before={rss_before/1024:.1f}MB after_upload={rss_after_upload/1024:.1f}MB "
                  f"after_export={rss_after_export/1024:.1f}MB growth={growth_kb/1024:.1f}MB "
                  f"(big body ~{len(big_body)/1e6:.1f}MB x2, elapsed {time.time()-t0:.1f}s)")
            check("server RSS growth bounded (<128MB) despite ~38MB records",
                  growth_kb < 128 * 1024, f"growth={growth_kb/1024:.1f}MB")

        # ---- T11 delete everything and reclaim volume --------------------
        for rid in ("req-multi-001", "req-mp-001", "req-race", "req-big"):
            st, d, _h, raw_d = client.json("DELETE", f"/api/uploads/{rid}")
            check(f"delete upload {rid}", st == 200 and d.get("ok"), f"status={st} {raw_d[:200]!r}")
        # Any leftover URL-scoped data? All uploads covered above.
        st, stats0, _h, _d = client.json("GET", "/api/stats")
        check("after full delete: uploads=0", stats0.get("uploads") == 0, str(stats0.get("uploads")))
        check("after full delete: records=0", stats0.get("records") == 0, str(stats0.get("records")))
        check("after full delete: blobs=0", stats0.get("blobs") == 0, str(stats0.get("blobs")))
        time.sleep(0.5)
        if datadir:
            total_apparent = dir_apparent(datadir)
            check("volume usage <= 2 MiB with zero live bytes",
                  total_apparent <= 2 * 1024 * 1024,
                  f"apparent={total_apparent} bytes ({total_apparent/1024:.1f} KiB); stats={stats0}")
            leftovers = []
            for sub in ("blobs", "records", "tmp"):
                p = os.path.join(datadir, sub)
                for root, _d, files in os.walk(p):
                    leftovers += [os.path.join(root, x) for x in files]
            check("no leftover blob/record/tmp files", len(leftovers) == 0,
                  f"{len(leftovers)} files: {leftovers[:5]}")
        else:
            print("  SKIP  volume accounting (live server mode)")

        # ---- T12 durability: SIGKILL + restart, only acked uploads -----
        if own_server is not None and datadir is not None:
            phase2_dir = os.path.join(tmp, "data2")
            port2 = free_port()
            log2 = os.path.join(tmp, "server2.log")
            srv2 = spawn_server(phase2_dir, port2, log2)
            c2 = Client("127.0.0.1", port2)
            try:
                healthy2 = wait_health(c2, timeout=25)
                check("phase2 server healthy", healthy2, f"port={port2}")
                if not healthy2:
                    print("--- phase2 server log ---")
                    try:
                        print(open(log2, encoding="utf-8", errors="replace").read()[-4000:])
                    except OSError:
                        pass
                else:
                    st, r1, _h, raw1 = c2.json("PUT", "/api/uploads/dur-ack", body=multi_bytes)
                    check("durability: acknowledged upload before kill",
                          st == 200 and r1.get("record_count") == 6, f"status={st}")
                    # Partial in-flight upload that never gets a receipt.
                    sock = socket.create_connection(("127.0.0.1", port2), timeout=10)
                    partial = multi_bytes[:200]
                    sock.sendall(
                        b"PUT /api/uploads/dur-partial HTTP/1.1\r\n"
                        b"Host: 127.0.0.1\r\n"
                        b"Content-Type: application/gzip\r\n"
                        + f"Content-Length: {len(multi_bytes)}\r\n\r\n".encode()
                        + partial
                    )
                    time.sleep(0.5)
                    kill9(srv2)
                    sock.close()
                    print("  INFO  sent SIGKILL to server mid-upload")
                    srv2 = spawn_server(phase2_dir, port2, log2 + ".restart")
                    c2 = Client("127.0.0.1", port2)
                    check("restarted server healthy", wait_health(c2, timeout=20), "restart failed")
                    st, ack, _h, ack_raw = c2.json("GET", "/api/uploads/dur-ack")
                    check("after kill -9: acked receipt survives",
                          st == 200 and ack.get("record_count") == 6 and ack_raw == raw1,
                          f"status={st}")
                    st, _partial_resp, _h, _d = c2.json("GET", "/api/uploads/dur-partial")
                    check("after kill -9: unacked partial upload absent (404)",
                          st == 404, f"status={st}")
                    q = urllib.parse.quote("http://example.com/", safe="")
                    st, _h, exp = c2.request("GET", f"/api/export?url={q}")
                    p2 = os.path.join(tmp, "dur-export.warc.gz")
                    with open(p2, "wb") as f:
                        f.write(exp)
                    dur_hashes = member_decompressed_hashes(p2, os.path.join(tmp, "dur-exp"))
                    check("after restart: exported data byte-identical",
                          st == 200 and dur_hashes == ref_hashes[:3],
                          f"status={st} match={dur_hashes == ref_hashes[:3]}")
                    st, stats_dur, _h, _d = c2.json("GET", "/api/stats")
                    check("after restart: only acked upload counted",
                          stats_dur.get("uploads") == 1 and stats_dur.get("records") == 6,
                          str({k: stats_dur.get(k) for k in ('uploads', 'records', 'blobs')}))
            finally:
                terminate(srv2)
        else:
            print("  SKIP  kill -9 durability phase (live server mode)")

        # ---- T13 misc HTTP contracts -------------------------------------
        st, _b, _h, _d = client.json("GET", "/api/uploads/does-not-exist")
        check("unknown receipt -> 404", st == 404, f"status={st}")
        st, _h404, _body404 = client.request("GET", "/api/no-such-path")
        check("unknown path -> 404 JSON", st == 404, f"status={st}")
        st, _b, _h, _d = client.json("GET", "/api/export")
        check("export without url -> 400", st == 400, f"status={st}")

    finally:
        if own_server is not None:
            terminate(own_server)
        if not keep_dir:
            shutil.rmtree(tmp, ignore_errors=True)
        else:
            print(f"kept work dir: {tmp}")

    print("\n" + "=" * 70)
    print(f"TOTAL: {PASS} passed, {FAIL} failed")
    if FAILURES:
        print("FAILURES:")
        for f in FAILURES:
            print("  -", f)
        return 1
    print("ALL CHECKS PASSED")
    return 0


def warc_bytes_simple(body: bytes) -> bytes:
    sys.path.insert(0, ROOT)
    from warcarchive import warc
    rec = warc.build_response_record(
        record_id="urn:uuid:conflict-different", url="http://conflict.example/", body=body
    )
    return warc.gzip_member_bytes(rec)


def read_rss(proc: Optional[subprocess.Popen]) -> Optional[int]:
    if proc is None:
        return None
    try:
        with open(f"/proc/{proc.pid}/status", encoding="ascii") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])  # kB
    except Exception:
        return None
    return None


def dir_apparent(path: str) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            try:
                total += os.path.getsize(os.path.join(root, name))
            except OSError:
                pass
    return total


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default=None)
    ap.add_argument("--keep-dir", action="store_true")
    args = ap.parse_args()
    return run(args.base_url, args.keep_dir)


if __name__ == "__main__":
    raise SystemExit(main())
