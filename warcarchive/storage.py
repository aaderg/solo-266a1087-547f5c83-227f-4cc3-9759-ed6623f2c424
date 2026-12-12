"""Persistent storage for the WARC ingestion API.

On-disk layout under the persistent volume (``WARC_DATA_DIR``, default
``/data``)::

    /data
      warcarchive.sqlite3        # receipts / records / blob refcounts
      blobs/<sha256>             # content-addressed HTTP bodies (deduped)
      records/<uid>.prefix       # exact record bytes before the body
      tmp/incoming/<token>.warc  # spooled upload being received
      tmp/attempt-<uuid>/        # per-upload parse staging
      tmp/export-<token>/        # hardlink snapshots pinning files for exports

A WARC record is reconstructed byte-for-byte as
``records/<uid>.prefix + blobs/<body_key> + tail`` where ``tail`` is kept in
the database.  Identical response bodies share one ``blobs/<sha256>`` file
with a reference count.

Commit protocol (crash safe):
  * all staged parts live in ``tmp/attempt-*`` while validating;
  * after full validation, parts are published with atomic renames into
    ``records/`` and ``blobs/`` (content-addressed);
  * one SQLite transaction commits upload + records + blob refcounts;
  * on startup ``recover()`` wipes ``tmp/`` and removes every file that is
    not referenced by the database, so a hard kill can never leave visible
    data from an un-acknowledged upload.
"""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Any, Callable, Optional

from .warc import RecordParts

SCHEMA = """
CREATE TABLE IF NOT EXISTS uploads (
    request_id TEXT PRIMARY KEY,
    content_sha256 TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    committed_at REAL NOT NULL,
    receipt_json TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'committed'
);
CREATE TABLE IF NOT EXISTS records (
    uid TEXT PRIMARY KEY,
    request_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    warc_record_id TEXT NOT NULL,
    member_index INTEGER NOT NULL,
    compressed_offset INTEGER NOT NULL,
    url TEXT,
    rec_type TEXT NOT NULL DEFAULT 'unknown',
    digest_algo TEXT,
    digest_value TEXT,
    body_key TEXT NOT NULL,
    body_size INTEGER NOT NULL,
    record_size INTEGER NOT NULL,
    prefix_path TEXT NOT NULL,
    tail BLOB NOT NULL,
    created_at REAL NOT NULL,
    UNIQUE(request_id, warc_record_id)
);
CREATE INDEX IF NOT EXISTS idx_records_url ON records(url);
CREATE INDEX IF NOT EXISTS idx_records_request ON records(request_id);
CREATE INDEX IF NOT EXISTS idx_records_warc_id ON records(warc_record_id);
CREATE TABLE IF NOT EXISTS blobs (
    key TEXT PRIMARY KEY,
    size INTEGER NOT NULL,
    refcount INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS meta (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
"""


@dataclass
class SnapshotItem:
    uid: str
    record_id: str
    url: Optional[str]
    seq: int
    member_index: int
    compressed_offset: int
    record_size: int
    prefix_path: str  # snapshot hardlink
    body_path: str  # snapshot hardlink
    tail: bytes
    body_size: int


class StorageError(Exception):
    pass


class Store:
    def __init__(self, data_dir: str) -> None:
        self.data_dir = os.path.abspath(data_dir)
        self.db_path = os.path.join(self.data_dir, "warcarchive.sqlite3")
        self.blobs_dir = os.path.join(self.data_dir, "blobs")
        self.records_dir = os.path.join(self.data_dir, "records")
        self.tmp_dir = os.path.join(self.data_dir, "tmp")
        self.incoming_dir = os.path.join(self.tmp_dir, "incoming")
        self.attempts_dir = os.path.join(self.tmp_dir, "attempts")
        self.exports_dir = os.path.join(self.tmp_dir, "exports")
        for d in (
            self.data_dir,
            self.blobs_dir,
            self.records_dir,
            self.incoming_dir,
            self.attempts_dir,
            self.exports_dir,
        ):
            os.makedirs(d, exist_ok=True)
        self._ingest_lock = threading.Lock()
        # Serializes *publishing/unpublishing* files against metadata commits.
        # Ingestion publishes bodies/prefixes and commits rows while holding
        # this lock; deletion commits row removals and unlinks files under the
        # same lock.  Without it, an upload that deduplicates against a body
        # owned by an upload being deleted could commit a row whose blob file
        # the deletion then removes (or vice versa), producing receipts that
        # cannot be exported after a restart.
        self._mutation_lock = threading.RLock()
        self._init_db()

    # -- connection ---------------------------------------------------------

    def connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    def _init_db(self) -> None:
        conn = self.connect()
        try:
            # DELETE journal mode leaves no WAL files behind after crashes and
            # keeps the volume accounting simple.
            conn.execute("PRAGMA journal_mode=DELETE")
            conn.executescript(SCHEMA)
            conn.execute(
                "INSERT OR IGNORE INTO meta(k,v) VALUES('created_at', ?)",
                (repr(time.time()),),
            )
        finally:
            conn.close()

    @property
    def ingest_lock(self) -> threading.Lock:
        """Serializes ingestion (file publish + commit)."""
        return self._ingest_lock

    @property
    def mutation_lock(self) -> threading.RLock:
        """Serializes file publication vs. file removal + metadata commits."""
        return self._mutation_lock

    # -- startup recovery ---------------------------------------------------

    def recover(self) -> dict:
        """Remove transient state and orphan files after a restart."""
        removed_tmp = 0
        for name in ("incoming", "attempts", "exports"):
            p = os.path.join(self.tmp_dir, name)
            if os.path.isdir(p):
                for root, _dirs, files in os.walk(p):
                    removed_tmp += len(files)
                shutil.rmtree(p, ignore_errors=True)
            os.makedirs(p, exist_ok=True)

        conn = self.connect()
        removed_orphan_records = 0
        removed_orphan_blobs = 0
        try:
            live_uids = {
                r[0] for r in conn.execute("SELECT uid FROM records").fetchall()
            }
            live_keys = {
                r[0] for r in conn.execute("SELECT key FROM blobs").fetchall()
            }
        finally:
            conn.close()

        if os.path.isdir(self.records_dir):
            for name in os.listdir(self.records_dir):
                if not name.endswith(".prefix"):
                    continue
                uid = name[: -len(".prefix")]
                if uid not in live_uids:
                    try:
                        os.unlink(os.path.join(self.records_dir, name))
                        removed_orphan_records += 1
                    except OSError:
                        pass

        if os.path.isdir(self.blobs_dir):
            for name in os.listdir(self.blobs_dir):
                p = os.path.join(self.blobs_dir, name)
                if os.path.isfile(p) and name not in live_keys:
                    try:
                        os.unlink(p)
                        removed_orphan_blobs += 1
                    except OSError:
                        pass

        return {
            "removed_tmp_files": removed_tmp,
            "removed_orphan_record_files": removed_orphan_records,
            "removed_orphan_blob_files": removed_orphan_blobs,
        }

    # -- uploads / receipts -------------------------------------------------

    def get_upload(self, request_id: str) -> Optional[sqlite3.Row]:
        conn = self.connect()
        try:
            return conn.execute(
                "SELECT * FROM uploads WHERE request_id=?", (request_id,)
            ).fetchone()
        finally:
            conn.close()

    def list_uploads(self, limit: int = 500) -> list[dict[str, Any]]:
        conn = self.connect()
        try:
            rows = conn.execute(
                "SELECT request_id, content_sha256, size_bytes, committed_at, "
                "receipt_json, status FROM uploads ORDER BY committed_at DESC LIMIT ?",
                (limit,),
            ).fetchall()
        finally:
            conn.close()
        out = []
        for r in rows:
            try:
                receipt = json.loads(r["receipt_json"])
            except Exception:
                receipt = {"request_id": r["request_id"]}
            out.append(receipt)
        return out

    def next_seq(self, conn: sqlite3.Connection) -> int:
        row = conn.execute("SELECT COALESCE(MAX(seq), 0) + 1 FROM records").fetchone()
        return int(row[0])

    def commit_ingestion(
        self,
        *,
        request_id: str,
        content_sha256: str,
        size_bytes: int,
        receipt: dict[str, Any],
        parts: list[RecordParts],
    ) -> None:
        """Publish staged files and atomically commit all metadata."""

        receipt_json = json.dumps(receipt, ensure_ascii=False, separators=(",", ":"))
        with self._mutation_lock:
            self._commit_ingestion_locked(
                request_id=request_id,
                content_sha256=content_sha256,
                size_bytes=size_bytes,
                receipt_json=receipt_json,
                parts=parts,
            )

    def _commit_ingestion_locked(
        self,
        *,
        request_id: str,
        content_sha256: str,
        size_bytes: int,
        receipt_json: str,
        parts: list[RecordParts],
    ) -> None:
        conn = self.connect()
        published_prefixes: list[str] = []
        published_blobs: list[str] = []
        try:
            # 1) Publish immutable record prefixes (random uid names).
            for p in parts:
                dst = os.path.join(self.records_dir, f"{p.uid}.prefix")
                os.replace(p.prefix_path, dst)
                published_prefixes.append(dst)
                p.prefix_path = dst

            # 2) Publish content-addressed bodies (dedup across files).
            for p in parts:
                dst = os.path.join(self.blobs_dir, p.body_key)
                if os.path.exists(dst):
                    # Identical bytes already stored (same content key).
                    try:
                        os.unlink(p.body_path)
                    except OSError:
                        pass
                else:
                    os.replace(p.body_path, dst)
                    published_blobs.append(dst)
                    p.body_path = dst

            _fsync_dir(self.records_dir)
            _fsync_dir(self.blobs_dir)
            _fsync_dir(self.data_dir)

            # 3) One atomic metadata transaction.
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute(
                    "INSERT INTO uploads(request_id, content_sha256, size_bytes, "
                    "committed_at, receipt_json, status) VALUES (?,?,?,?,?, 'committed')",
                    (
                        request_id,
                        content_sha256,
                        size_bytes,
                        time.time(),
                        receipt_json,
                    ),
                )
                seq = self.next_seq(conn)
                for i, p in enumerate(parts):
                    conn.execute(
                        "INSERT INTO records(uid, request_id, seq, warc_record_id, "
                        "member_index, compressed_offset, url, rec_type, digest_algo, "
                        "digest_value, body_key, body_size, record_size, prefix_path, "
                        "tail, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            p.uid,
                            request_id,
                            seq + i,
                            p.warc_record_id,
                            p.member_index,
                            p.offset,
                            p.url,
                            p.rec_type,
                            p.digest_algo,
                            p.digest_expected,
                            p.body_key,
                            p.body_size,
                            p.record_size,
                            os.path.relpath(p.prefix_path, self.data_dir),
                            p.tail,
                            time.time(),
                        ),
                    )
                    conn.execute(
                        "INSERT INTO blobs(key, size, refcount) VALUES (?,?,1) "
                        "ON CONFLICT(key) DO UPDATE SET refcount=refcount+1, size=excluded.size",
                        (p.body_key, p.body_size),
                    )
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
        except Exception:
            # Publish/DB failure: remove files this attempt published and any
            # blob that no committed row references.
            self._cleanup_failed_publish(parts, published_prefixes, published_blobs)
            raise
        finally:
            conn.close()

    def _cleanup_failed_publish(
        self,
        parts: list[RecordParts],
        published_prefixes: list[str],
        published_blobs: list[str],
    ) -> None:
        for path in published_prefixes:
            try:
                os.unlink(path)
            except OSError:
                pass
        conn = self.connect()
        try:
            for p in parts:
                row = conn.execute(
                    "SELECT 1 FROM blobs WHERE key=?", (p.body_key,)
                ).fetchone()
                if row is None:
                    try:
                        os.unlink(os.path.join(self.blobs_dir, p.body_key))
                    except OSError:
                        pass
        finally:
            conn.close()

    # -- queries ------------------------------------------------------------

    def records_for_url(self, url: str) -> list[sqlite3.Row]:
        conn = self.connect()
        try:
            return conn.execute(
                "SELECT * FROM records WHERE url=? ORDER BY seq ASC", (url,)
            ).fetchall()
        finally:
            conn.close()

    def records_for_upload(self, request_id: str) -> list[sqlite3.Row]:
        conn = self.connect()
        try:
            return conn.execute(
                "SELECT * FROM records WHERE request_id=? ORDER BY seq ASC",
                (request_id,),
            ).fetchall()
        finally:
            conn.close()

    def list_urls(self) -> list[dict[str, Any]]:
        conn = self.connect()
        try:
            rows = conn.execute(
                "SELECT url, COUNT(*) AS fetch_count, MIN(created_at) AS first_seen, "
                "MAX(created_at) AS last_seen, SUM(body_size) AS body_bytes "
                "FROM records GROUP BY url ORDER BY MAX(created_at) DESC"
            ).fetchall()
        finally:
            conn.close()
        return [dict(r) for r in rows]

    def find_record_ref(self, ref: str) -> list[sqlite3.Row]:
        """Resolve a record id: internal uid or WARC-Record-ID value."""
        conn = self.connect()
        try:
            rows = conn.execute(
                "SELECT * FROM records WHERE uid=? OR warc_record_id=? ORDER BY seq",
                (ref, ref),
            ).fetchall()
            if not rows:
                # WARC-Record-IDs are stored without angle brackets in the
                # parsed value? We keep the raw header value (which includes
                # brackets); also try a bracket-insensitive match.
                stripped = ref.strip("<>")
                rows = conn.execute(
                    "SELECT * FROM records WHERE uid=? OR "
                    "REPLACE(REPLACE(warc_record_id,'<',''),'>','')=? ORDER BY seq",
                    (ref, stripped),
                ).fetchall()
            return rows
        finally:
            conn.close()

    # -- deletion -----------------------------------------------------------

    def delete_upload(self, request_id: str) -> dict[str, int]:
        with self._mutation_lock:
            return self._delete_upload_locked(request_id)

    def _delete_upload_locked(self, request_id: str) -> dict[str, int]:
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            rows = conn.execute(
                "SELECT uid, prefix_path, body_key FROM records WHERE request_id=?",
                (request_id,),
            ).fetchall()
            keys: dict[str, int] = {}
            for r in rows:
                keys[r["body_key"]] = keys.get(r["body_key"], 0) + 1
            conn.execute("DELETE FROM records WHERE request_id=?", (request_id,))
            conn.execute("DELETE FROM uploads WHERE request_id=?", (request_id,))
            reclaimed_blobs = 0
            for key, dec in keys.items():
                conn.execute(
                    "UPDATE blobs SET refcount=refcount-? WHERE key=? AND refcount>=?",
                    (dec, key, dec),
                )
                row = conn.execute("SELECT refcount FROM blobs WHERE key=?", (key,)).fetchone()
                if row is not None and row["refcount"] <= 0:
                    conn.execute("DELETE FROM blobs WHERE key=?", (key,))
                    reclaimed_blobs += 1
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

        self._unlink_record_files(rows)
        self._unlink_zero_blobs(keys.keys())
        self._vacuum_best_effort()
        return {"records_deleted": len(rows), "blobs_reclaimed": reclaimed_blobs}

    def delete_records(self, refs: list[str]) -> dict[str, Any]:
        """Delete records matching internal uid or WARC-Record-ID."""
        with self._mutation_lock:
            return self._delete_records_locked(refs)

    def _delete_records_locked(self, refs: list[str]) -> dict[str, Any]:
        matched: list[sqlite3.Row] = []
        seen_uids: set[str] = set()
        for ref in refs:
            for r in self.find_record_ref(ref):
                if r["uid"] not in seen_uids:
                    seen_uids.add(r["uid"])
                    matched.append(r)
        if not matched:
            return {"records_deleted": 0, "blobs_reclaimed": 0, "uids": []}

        uids = [r["uid"] for r in matched]
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            placeholders = ",".join("?" * len(uids))
            rows = conn.execute(
                f"SELECT uid, prefix_path, body_key FROM records WHERE uid IN ({placeholders})",
                uids,
            ).fetchall()
            keys: dict[str, int] = {}
            for r in rows:
                keys[r["body_key"]] = keys.get(r["body_key"], 0) + 1
            conn.execute(
                f"DELETE FROM records WHERE uid IN ({placeholders})", uids
            )
            reclaimed_blobs = 0
            for key, dec in keys.items():
                conn.execute(
                    "UPDATE blobs SET refcount=refcount-? WHERE key=? AND refcount>=?",
                    (dec, key, dec),
                )
                row = conn.execute("SELECT refcount FROM blobs WHERE key=?", (key,)).fetchone()
                if row is not None and row["refcount"] <= 0:
                    conn.execute("DELETE FROM blobs WHERE key=?", (key,))
                    reclaimed_blobs += 1
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

        self._unlink_record_files(rows)
        self._unlink_zero_blobs(keys.keys())
        self._vacuum_best_effort()
        return {
            "records_deleted": len(rows),
            "blobs_reclaimed": reclaimed_blobs,
            "uids": uids,
        }

    def delete_url(self, url: str) -> dict[str, int]:
        rows = self.records_for_url(url)
        if not rows:
            return {"records_deleted": 0, "blobs_reclaimed": 0}
        return self.delete_records([r["uid"] for r in rows])

    def _unlink_record_files(self, rows: list[sqlite3.Row]) -> None:
        for r in rows:
            rel = r["prefix_path"]
            path = rel if os.path.isabs(rel) else os.path.join(self.data_dir, rel)
            try:
                os.unlink(path)
            except OSError:
                pass

    def _unlink_zero_blobs(self, keys) -> None:
        conn = self.connect()
        try:
            for key in keys:
                row = conn.execute(
                    "SELECT 1 FROM blobs WHERE key=?", (key,)
                ).fetchone()
                if row is None:
                    try:
                        os.unlink(os.path.join(self.blobs_dir, key))
                    except OSError:
                        pass
        finally:
            conn.close()

    def _vacuum_best_effort(self) -> None:
        try:
            conn = self.connect()
            try:
                conn.execute("VACUUM")
            finally:
                conn.close()
        except Exception:
            pass

    # -- export snapshots --------------------------------------------------

    def snapshot_for_url(self, url: str) -> tuple[str, list[SnapshotItem]]:
        return self._snapshot(
            lambda conn: conn.execute(
                "SELECT * FROM records WHERE url=? ORDER BY seq ASC", (url,)
            ).fetchall()
        )

    def snapshot_for_upload(self, request_id: str) -> tuple[str, list[SnapshotItem]]:
        return self._snapshot(
            lambda conn: conn.execute(
                "SELECT * FROM records WHERE request_id=? ORDER BY seq ASC",
                (request_id,),
            ).fetchall()
        )

    def _snapshot(self, query: Callable[[sqlite3.Connection], list[sqlite3.Row]]
                  ) -> tuple[str, list[SnapshotItem]]:
        """Create a hardlink snapshot pinning every file an export needs.

        The SELECT and the hardlink creation happen inside one read
        transaction (holding a SHARED lock): a concurrent DELETE's commit
        needs an exclusive lock and therefore waits until the snapshot is
        built.  Hard links share inode data (no extra body copies); later
        deletes may unlink the original directory entries but the snapshot
        keeps the bytes alive until the export finishes.
        """

        token = uuid.uuid4().hex
        snap_dir = os.path.join(self.exports_dir, token)
        os.makedirs(snap_dir, exist_ok=True)
        items: list[SnapshotItem] = []
        conn = self.connect()
        try:
            conn.execute("BEGIN")
            rows = query(conn)
            for i, r in enumerate(rows):
                prefix_src = r["prefix_path"]
                if not os.path.isabs(prefix_src):
                    prefix_src = os.path.join(self.data_dir, prefix_src)
                blob_src = os.path.join(self.blobs_dir, r["body_key"])
                prefix_dst = os.path.join(snap_dir, f"{i:06d}.prefix")
                blob_dst = os.path.join(snap_dir, f"{i:06d}.body")
                try:
                    os.link(prefix_src, prefix_dst)
                    os.link(blob_src, blob_dst)
                except FileNotFoundError:
                    # Defensive: row/file vanished despite the lock; skip it.
                    continue
                tail = r["tail"] if isinstance(r["tail"], bytes) else bytes(r["tail"])
                items.append(
                    SnapshotItem(
                        uid=r["uid"],
                        record_id=r["warc_record_id"],
                        url=r["url"],
                        seq=int(r["seq"]),
                        member_index=int(r["member_index"]),
                        compressed_offset=int(r["compressed_offset"]),
                        record_size=int(r["record_size"]),
                        prefix_path=prefix_dst,
                        body_path=blob_dst,
                        tail=tail,
                        body_size=int(r["body_size"]),
                    )
                )
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            self.discard_snapshot(token)
            raise
        finally:
            conn.close()
        return token, items

    def discard_snapshot(self, token: str) -> None:
        shutil.rmtree(os.path.join(self.exports_dir, token), ignore_errors=True)

    # -- stats / accounting -------------------------------------------------

    def stats(self) -> dict[str, Any]:
        conn = self.connect()
        try:
            uploads = int(conn.execute("SELECT COUNT(*) FROM uploads").fetchone()[0])
            records = int(conn.execute("SELECT COUNT(*) FROM records").fetchone()[0])
            urls = int(
                conn.execute("SELECT COUNT(DISTINCT url) FROM records").fetchone()[0]
            )
            blobs = int(conn.execute("SELECT COUNT(*) FROM blobs").fetchone()[0])
            live_blob_bytes = int(
                conn.execute("SELECT COALESCE(SUM(size),0) FROM blobs").fetchone()[0]
            )
            prefix_bytes = 0
            for r in conn.execute("SELECT prefix_path FROM records").fetchall():
                p = r["prefix_path"]
                if not os.path.isabs(p):
                    p = os.path.join(self.data_dir, p)
                try:
                    prefix_bytes += os.path.getsize(p)
                except OSError:
                    pass
        finally:
            conn.close()

        data_apparent = _dir_apparent_size(self.data_dir)
        data_disk = _dir_disk_usage(self.data_dir)
        tmp_bytes = _dir_apparent_size(self.tmp_dir)
        db_bytes = os.path.getsize(self.db_path) if os.path.exists(self.db_path) else 0
        return {
            "ok": True,
            "data_dir": self.data_dir,
            "uploads": uploads,
            "records": records,
            "urls": urls,
            "blobs": blobs,
            "live_blob_bytes": live_blob_bytes,
            "record_prefix_bytes": prefix_bytes,
            "live_bytes": live_blob_bytes + prefix_bytes + db_bytes,
            "sqlite_bytes": db_bytes,
            "tmp_bytes": tmp_bytes,
            "data_dir_apparent_bytes": data_apparent,
            "data_dir_disk_bytes": data_disk,
        }


def _fsync_dir(path: str) -> None:
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def _dir_apparent_size(path: str) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            try:
                total += os.path.getsize(os.path.join(root, name))
            except OSError:
                pass
    return total


def _dir_disk_usage(path: str) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            try:
                st = os.stat(os.path.join(root, name))
                total += st.st_blocks * 512
            except OSError:
                pass
    return total
