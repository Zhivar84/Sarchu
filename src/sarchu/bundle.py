"""Portable offline bundles, integrity verification, staged activation and delta sync.

Uses SQLite Online Backup API (safe while WAL is active), strips private crawl
state from distributed snapshots while keeping tombstones, verifies SHA-256
checksums and optional HMAC-SHA256 signatures, detects sequence gaps in deltas,
and swaps active bundle pointers atomically so corrupt bundles never break reads.
"""

import hashlib
import hmac
import json
import os
import shutil
import sqlite3
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from .search import Search, retrieve
from .store import SCHEMA, Document, database, upsert, verify

NORMALIZER_VERSION = 2
MANIFEST_NAME = "manifest.json"
BUNDLE_DB_NAME = "sarchu.sqlite3"
DELTA_FILE_NAME = "delta.jsonl"
POINTER_NAME = "active_bundle.txt"
APPLIED_SEQ_NAME = "applied_seq.txt"
_CHUNK = 64 * 1024


def _utc_now() -> str:
    return datetime.now(tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _sha256_file(path: Path) -> tuple[int, str]:
    hasher = hashlib.sha256()
    total = 0
    with path.open("rb") as fh:
        while chunk := fh.read(_CHUNK):
            hasher.update(chunk)
            total += len(chunk)
    return total, hasher.hexdigest()


def _safe_relpath(root: Path, rel: str) -> Path:
    if not rel or rel.startswith(("/", "\\")) or "\0" in rel:
        raise ValueError("unsafe-bundle-path")
    parts = Path(rel).parts
    if any(part in ("..", "") for part in parts) or ":" in parts[0]:
        raise ValueError("unsafe-bundle-path")
    resolved_root = root.resolve()
    target = (resolved_root / rel).resolve()
    if resolved_root not in target.parents:
        raise ValueError("unsafe-bundle-path")
    raw = root / rel
    if raw.is_symlink():
        raise ValueError("unsafe-bundle-symlink")
    return target


def _canonical_manifest_bytes(manifest: dict) -> bytes:
    payload = {k: v for k, v in manifest.items() if k != "signature"}
    return json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode(
        "utf-8"
    )


def _sign_manifest(manifest: dict, key: bytes) -> str:
    return hmac.new(key, _canonical_manifest_bytes(manifest), hashlib.sha256).hexdigest()


def _check_manifest_signature(manifest: dict, key: bytes | None, *, require: bool) -> None:
    sig = manifest.get("signature")
    if key is None:
        if require or sig is not None:
            raise ValueError("signature-key-required")
        return
    if not isinstance(sig, str) or not sig:
        raise ValueError("missing-signature")
    expected = _sign_manifest(manifest, key)
    if not hmac.compare_digest(sig, expected):
        raise ValueError("invalid-signature")


def _write_manifest(out_dir: Path, manifest: dict, *, signing_key: bytes | None) -> dict:
    doc = dict(manifest)
    if signing_key is not None:
        if not signing_key:
            raise ValueError("empty-signing-key")
        doc["signature"] = _sign_manifest(doc, signing_key)
    (out_dir / MANIFEST_NAME).write_text(
        json.dumps(doc, ensure_ascii=False, indent=2, sort_keys=True),
        encoding="utf-8",
    )
    return doc


def _read_manifest(bundle_dir: Path) -> dict:
    path = _safe_relpath(bundle_dir, MANIFEST_NAME)
    if not path.is_file():
        raise ValueError("missing-manifest")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError("invalid-manifest") from exc
    if not isinstance(data, dict):
        raise ValueError("invalid-manifest")
    return data


def _sanitize_snapshot(db_path: Path) -> None:
    with database(db_path, write=True) as snap:
        with snap:
            snap.execute("DELETE FROM crawl_queue")
            snap.execute("DELETE FROM crawl_validators")
            snap.execute("DELETE FROM crawl_usage")
            snap.execute("DELETE FROM outbox")
            snap.execute("UPDATE sources SET in_flight=0, next_allowed_at=0.0, robots_body=NULL")
            snap.execute(
                """UPDATE crawl_state SET paused=1, pause_reason='bundle-safe-default',
                   user_agent='SarchuBot/0.2 (+contact-not-configured)' WHERE singleton=1"""
            )
        verify(snap)


def create_full_bundle(
    source_db: Path,
    out_dir: Path,
    *,
    bundle_id: str,
    sanitize: bool = True,
    signing_key: bytes | None = None,
) -> dict:
    """Create a consistent SQLite Online Backup bundle with manifest and SHA-256 checksums."""
    if not bundle_id or "\0" in bundle_id or len(bundle_id) > 64:
        raise ValueError("invalid-bundle-id")
    if out_dir.exists() and any(out_dir.iterdir()):
        raise ValueError("output-dir-not-empty")
    out_dir.parent.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix=".sarchu-bundle-", dir=out_dir.parent))
    try:
        dest_db = stage / BUNDLE_DB_NAME
        with database(source_db) as src:
            dst = sqlite3.connect(dest_db)
            try:
                src.backup(dst)
            finally:
                dst.close()
        # Capture source metadata before optional outbox/crawl sanitization.
        with database(dest_db) as snap:
            doc_count = snap.execute("SELECT count(*) FROM documents").fetchone()[0]
            generation = snap.execute("SELECT generation FROM state").fetchone()[0]
            tomb_seq = snap.execute("SELECT COALESCE(MAX(seq), 0) FROM tombstones").fetchone()[0]
            outbox_seq = snap.execute("SELECT COALESCE(MAX(seq), 0) FROM outbox").fetchone()[0]
            licenses = [
                r[0]
                for r in snap.execute("SELECT DISTINCT license FROM documents ORDER BY license")
            ]
        if sanitize:
            _sanitize_snapshot(dest_db)
        else:
            with database(dest_db, write=True) as snap:
                verify(snap)

        size, digest = _sha256_file(dest_db)
        manifest = {
            "bundle_id": bundle_id,
            "kind": "full",
            "schema_version": SCHEMA,
            "normalizer_version": NORMALIZER_VERSION,
            "generation": generation,
            "tombstone_seq": tomb_seq,
            "outbox_seq": outbox_seq,
            "documents": doc_count,
            "licenses": licenses,
            "sanitized": sanitize,
            "created_at": _utc_now(),
            "files": {BUNDLE_DB_NAME: {"bytes": size, "sha256": digest}},
        }
        result = _write_manifest(stage, manifest, signing_key=signing_key)
        if out_dir.exists():
            out_dir.rmdir()
        stage.rename(out_dir)
        return result
    except BaseException:
        shutil.rmtree(stage, ignore_errors=True)
        raise


def verify_bundle(
    bundle_dir: Path,
    *,
    expected_kind: Literal["full", "delta"] | None = None,
    signing_key: bytes | None = None,
    require_signature: bool = False,
    smoke_query: str | None = None,
) -> dict:
    """Validate manifest, compatibility, checksums, signature and DB integrity."""
    manifest = _read_manifest(bundle_dir)
    kind = manifest.get("kind")
    if kind not in ("full", "delta"):
        raise ValueError("invalid-bundle-kind")
    if expected_kind is not None and kind != expected_kind:
        raise ValueError("unexpected-bundle-kind")
    if manifest.get("schema_version") != SCHEMA:
        raise ValueError("incompatible-schema-version")
    if manifest.get("normalizer_version") != NORMALIZER_VERSION:
        raise ValueError("incompatible-normalizer-version")
    _check_manifest_signature(manifest, signing_key, require=require_signature)

    files = manifest.get("files")
    if not isinstance(files, dict) or not files:
        raise ValueError("invalid-manifest-files")
    for rel, meta in files.items():
        if not isinstance(rel, str) or not isinstance(meta, dict):
            raise ValueError("invalid-manifest-files")
        target = _safe_relpath(bundle_dir, rel)
        if not target.is_file():
            raise ValueError("missing-bundle-file")
        actual_size, actual_hash = _sha256_file(target)
        if actual_size != meta.get("bytes") or actual_hash != meta.get("sha256"):
            raise ValueError("checksum-mismatch")

    if kind == "full":
        if BUNDLE_DB_NAME not in files:
            raise ValueError("missing-bundle-db")
        db_path = _safe_relpath(bundle_dir, BUNDLE_DB_NAME)
        with database(db_path) as snap:
            if snap.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                raise ValueError("corrupt-bundle-db")
            if snap.execute("PRAGMA foreign_key_check").fetchone():
                raise ValueError("corrupt-bundle-db")
            snap.execute("SELECT rowid FROM fts WHERE fts MATCH 'sarchuprobe' LIMIT 1").fetchone()
            if smoke_query:
                retrieve(snap, Search(query=smoke_query))
    else:
        if DELTA_FILE_NAME not in files:
            raise ValueError("missing-delta-file")
        base_seq = manifest.get("base_seq")
        target_seq = manifest.get("target_seq")
        if (
            isinstance(base_seq, bool)
            or not isinstance(base_seq, int)
            or isinstance(target_seq, bool)
            or not isinstance(target_seq, int)
            or base_seq < 0
            or target_seq < base_seq
        ):
            raise ValueError("invalid-delta-range")
    return manifest


def install_bundle(
    bundle_dir: Path,
    install_root: Path,
    *,
    signing_key: bytes | None = None,
    require_signature: bool = False,
    smoke_query: str | None = None,
) -> Path:
    """Verify, copy into a versioned release dir and swap active pointer atomically."""
    manifest = verify_bundle(
        bundle_dir,
        expected_kind="full",
        signing_key=signing_key,
        require_signature=require_signature,
        smoke_query=smoke_query,
    )
    bundle_id = str(manifest["bundle_id"])
    if not bundle_id or any(ch in bundle_id for ch in "/\\\0:."):
        raise ValueError("invalid-bundle-id")

    releases = install_root / "releases"
    releases.mkdir(parents=True, exist_ok=True)
    target = releases / bundle_id
    if target.exists():
        raise ValueError("bundle-already-installed")

    stage = Path(tempfile.mkdtemp(prefix=".sarchu-install-", dir=releases))
    try:
        for rel in manifest["files"]:
            src = _safe_relpath(bundle_dir, rel)
            dst = stage / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)
        shutil.copy2(_safe_relpath(bundle_dir, MANIFEST_NAME), stage / MANIFEST_NAME)
        verify_bundle(
            stage,
            expected_kind="full",
            signing_key=signing_key,
            require_signature=require_signature,
            smoke_query=smoke_query,
        )
        stage.rename(target)
    except BaseException:
        shutil.rmtree(stage, ignore_errors=True)
        raise

    _atomic_write_text(install_root / POINTER_NAME, f"{bundle_id}\n")
    _atomic_write_text(install_root / APPLIED_SEQ_NAME, f"{manifest['outbox_seq']}\n")
    return target / BUNDLE_DB_NAME


def rollback_bundle(
    install_root: Path,
    bundle_id: str,
    *,
    signing_key: bytes | None = None,
    require_signature: bool = False,
) -> Path:
    """Switch active pointer back to an already-installed verified release."""
    if not bundle_id or any(ch in bundle_id for ch in "/\\\0:."):
        raise ValueError("invalid-bundle-id")
    release_dir = install_root / "releases" / bundle_id
    if not release_dir.is_dir():
        raise ValueError("unknown-release")
    manifest = verify_bundle(
        release_dir,
        expected_kind="full",
        signing_key=signing_key,
        require_signature=require_signature,
    )
    _atomic_write_text(install_root / POINTER_NAME, f"{bundle_id}\n")
    _atomic_write_text(install_root / APPLIED_SEQ_NAME, f"{manifest['outbox_seq']}\n")
    return release_dir / BUNDLE_DB_NAME


def active_bundle_db(install_root: Path) -> Path:
    pointer = install_root / POINTER_NAME
    if not pointer.is_file():
        raise ValueError("no-active-bundle")
    bundle_id = pointer.read_text(encoding="utf-8").strip()
    if not bundle_id or any(ch in bundle_id for ch in "/\\\0:."):
        raise ValueError("invalid-active-bundle")
    db_path = install_root / "releases" / bundle_id / BUNDLE_DB_NAME
    if not db_path.is_file():
        raise ValueError("missing-active-db")
    return db_path


def _atomic_write_text(path: Path, content: str) -> None:
    fd, tmp_name = tempfile.mkstemp(prefix=".ptr-", dir=path.parent)
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(content)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def create_delta_bundle(
    source_db: Path,
    out_dir: Path,
    *,
    bundle_id: str,
    base_seq: int,
    signing_key: bytes | None = None,
) -> dict:
    """Export ordered upsert/delete records from outbox since base_seq."""
    if isinstance(base_seq, bool) or not isinstance(base_seq, int) or base_seq < 0:
        raise ValueError("invalid-base-seq")
    if not bundle_id or "\0" in bundle_id or len(bundle_id) > 64:
        raise ValueError("invalid-bundle-id")
    if out_dir.exists() and any(out_dir.iterdir()):
        raise ValueError("output-dir-not-empty")

    with database(source_db) as src:
        min_seq = src.execute("SELECT MIN(seq) FROM outbox").fetchone()[0]
        max_seq = src.execute("SELECT COALESCE(MAX(seq), 0) FROM outbox").fetchone()[0]
        if max_seq < base_seq:
            raise ValueError("base-seq-ahead")
        if min_seq is not None and base_seq > 0 and min_seq > base_seq + 1:
            raise ValueError("delta-gap")
        if base_seq == 0 and min_seq is not None and min_seq > 1:
            raise ValueError("delta-gap")
        events = src.execute(
            "SELECT seq, kind, doc_id, url, version, payload FROM outbox WHERE seq > ? ORDER BY seq",
            (base_seq,),
        ).fetchall()
        latest_by_url: dict[str, dict] = {}
        for event in events:
            url = event["url"]
            if not url:
                continue
            if event["kind"] == "delete":
                payload = json.loads(event["payload"]) if event["payload"] else {}
                latest_by_url[url] = {
                    "op": "delete",
                    "seq": event["seq"],
                    "url": url,
                    "reason": payload.get("reason", "deleted"),
                }
            elif event["kind"] == "upsert":
                row = src.execute("SELECT * FROM documents WHERE url=?", (url,)).fetchone()
                if row is None:
                    continue
                doc = Document(
                    url=row["url"],
                    title=row["title"],
                    lang=row["lang"],
                    kind=row["kind"],
                    content_level=row["level"],
                    license=row["license"],
                    text=row["body"],
                    aliases=json.loads(row["aliases"]),
                    topics=json.loads(row["topics"]),
                    fetched_at=row["fetched_at"],
                    published_at=row["published_at"],
                    doi=row["doi"],
                )
                latest_by_url[url] = {
                    "op": "upsert",
                    "seq": event["seq"],
                    "doc": doc.model_dump(),
                }

    ordered = sorted(latest_by_url.values(), key=lambda r: r["seq"])
    out_dir.parent.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix=".sarchu-delta-", dir=out_dir.parent))
    try:
        delta_path = stage / DELTA_FILE_NAME
        with delta_path.open("w", encoding="utf-8") as fh:
            for record in ordered:
                fh.write(json.dumps(record, ensure_ascii=False) + "\n")
        size, digest = _sha256_file(delta_path)
        manifest = {
            "bundle_id": bundle_id,
            "kind": "delta",
            "schema_version": SCHEMA,
            "normalizer_version": NORMALIZER_VERSION,
            "base_seq": base_seq,
            "target_seq": max_seq,
            "records": len(ordered),
            "created_at": _utc_now(),
            "files": {DELTA_FILE_NAME: {"bytes": size, "sha256": digest}},
        }
        result = _write_manifest(stage, manifest, signing_key=signing_key)
        if out_dir.exists():
            out_dir.rmdir()
        stage.rename(out_dir)
        return result
    except BaseException:
        shutil.rmtree(stage, ignore_errors=True)
        raise


def apply_delta_bundle(
    target_db: Path,
    bundle_dir: Path,
    *,
    expected_base_seq: int,
    signing_key: bytes | None = None,
    require_signature: bool = False,
) -> dict:
    """Verify sequence continuity and apply delta atomically without resurrecting deletes."""
    manifest = verify_bundle(
        bundle_dir,
        expected_kind="delta",
        signing_key=signing_key,
        require_signature=require_signature,
    )
    if manifest["base_seq"] != expected_base_seq:
        raise ValueError("delta-sequence-mismatch")

    delta_path = _safe_relpath(bundle_dir, DELTA_FILE_NAME)
    stats = {"upserted": 0, "blocked": 0, "deleted": 0, "target_seq": manifest["target_seq"]}
    with database(target_db, write=True) as db:
        with db:
            db.execute("BEGIN IMMEDIATE")
            for raw_line in delta_path.read_text(encoding="utf-8").splitlines():
                if not raw_line.strip():
                    continue
                rec = json.loads(raw_line)
                op = rec.get("op")
                if op == "delete":
                    delete_reason = str(rec.get("reason", "deleted"))
                    # Reuse inline delete logic inside the active transaction.
                    url = rec["url"]
                    if db.execute("SELECT 1 FROM tombstones WHERE url=?", (url,)).fetchone():
                        continue
                    row = db.execute(
                        "SELECT id, revision FROM documents WHERE url=?", (url,)
                    ).fetchone()
                    next_seq = db.execute(
                        "SELECT COALESCE(MAX(seq), 0) + 1 FROM tombstones"
                    ).fetchone()[0]
                    db.execute(
                        "INSERT INTO tombstones(url, deleted_at, reason, seq) "
                        "VALUES (?, datetime('now'), ?, ?)",
                        (url, delete_reason, next_seq),
                    )
                    db.execute("DELETE FROM documents WHERE url=?", (url,))
                    db.execute(
                        """INSERT OR IGNORE INTO outbox(
                             event_key, kind, doc_id, url, version, payload, created_at
                           ) VALUES(?, 'delete', ?, ?, ?, ?, datetime('now'))""",
                        (
                            f"delete:{url}:s{next_seq}",
                            row["id"] if row else None,
                            url,
                            row["revision"] if row else None,
                            json.dumps({"reason": delete_reason, "seq": next_seq}),
                        ),
                    )
                    stats["deleted"] += 1
                elif op == "upsert":
                    doc = Document.model_validate(rec["doc"])
                    outcome = upsert(db, doc)
                    if outcome == "blocked":
                        stats["blocked"] += 1
                    elif outcome in ("inserted", "updated"):
                        stats["upserted"] += 1
                else:
                    raise ValueError("invalid-delta-op")
        verify(db)
    return stats
