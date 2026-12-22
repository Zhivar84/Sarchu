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
from .store import SCHEMA, Document, canonical, database, upsert, verify

NORMALIZER_VERSION = 2
MANIFEST_NAME = "manifest.json"
BUNDLE_DB_NAME = "sarchu.sqlite3"
DELTA_FILE_NAME = "delta.jsonl"
POINTER_NAME = "active_bundle.txt"
APPLIED_SEQ_NAME = "applied_seq.txt"
TOMBSTONE_LEDGER_NAME = "tombstones.jsonl"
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


def _read_tombstone_ledger(install_root: Path) -> dict[str, dict[str, str]]:
    """Read authoritative mirror-level deletion ledger, failing closed if corrupt."""
    path = install_root / TOMBSTONE_LEDGER_NAME
    if not path.exists():
        return {}
    if path.is_symlink() or not path.is_file():
        raise ValueError("corrupt-tombstone-ledger")
    entries: dict[str, dict[str, str]] = {}
    try:
        raw_text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ValueError("corrupt-tombstone-ledger") from exc
    for raw_line in raw_text.splitlines():
        if not raw_line.strip():
            continue
        try:
            rec = json.loads(raw_line)
        except json.JSONDecodeError as exc:
            raise ValueError("corrupt-tombstone-ledger") from exc
        if not isinstance(rec, dict) or not isinstance(rec.get("url"), str):
            raise ValueError("corrupt-tombstone-ledger")
        url = canonical(rec["url"])
        reason = rec.get("reason", "deleted")
        deleted_at = rec.get("deleted_at", "")
        if not isinstance(reason, str) or not reason.strip() or "\0" in reason:
            raise ValueError("corrupt-tombstone-ledger")
        if not isinstance(deleted_at, str) or "\0" in deleted_at:
            raise ValueError("corrupt-tombstone-ledger")
        entries[url] = {
            "url": url,
            "reason": reason.strip()[:128],
            "deleted_at": deleted_at,
        }
    return entries


def _write_tombstone_ledger(install_root: Path, entries: dict[str, dict[str, str]]) -> None:
    lines = [
        json.dumps(entries[url], sort_keys=True, ensure_ascii=False) for url in sorted(entries)
    ]
    content = ("\n".join(lines) + "\n") if lines else ""
    _atomic_write_text(install_root / TOMBSTONE_LEDGER_NAME, content)


def _db_tombstones(db_path: Path) -> dict[str, dict[str, str]]:
    with database(db_path) as snap:
        rows = snap.execute("SELECT url, reason, deleted_at FROM tombstones ORDER BY url")
        return {
            str(r["url"]): {
                "url": str(r["url"]),
                "reason": str(r["reason"] or "deleted"),
                "deleted_at": str(r["deleted_at"] or ""),
            }
            for r in rows
        }


def _db_sync_state(db_path: Path) -> tuple[str, int]:
    with database(db_path) as snap:
        row = snap.execute(
            "SELECT stream_id, applied_seq FROM sync_state WHERE singleton=1"
        ).fetchone()
        if row is None:
            raise ValueError("missing-sync-state")
        return str(row["stream_id"]), int(row["applied_seq"])


def _merge_tombstones(
    *sources: dict[str, dict[str, str]],
) -> dict[str, dict[str, str]]:
    merged: dict[str, dict[str, str]] = {}
    for src in sources:
        for url, rec in src.items():
            if url not in merged:
                merged[url] = dict(rec)
    return merged


def _collect_authoritative_tombstones(
    install_root: Path,
) -> tuple[dict[str, dict[str, str]], tuple[str, int] | None]:
    """Union mirror ledger with the active release's tombstones; fail closed on corruption."""
    ledger = _read_tombstone_ledger(install_root)
    active_sync: tuple[str, int] | None = None
    pointer = install_root / POINTER_NAME
    if pointer.exists():
        try:
            active_db = active_bundle_db(install_root)
            active_tombs = _db_tombstones(active_db)
            active_sync = _db_sync_state(active_db)
        except Exception as exc:
            raise ValueError("cannot-read-active-tombstones") from exc
        ledger = _merge_tombstones(ledger, active_tombs)
    return ledger, active_sync


def _reconcile_stage_with_tombstones(
    stage_dir: Path,
    base_manifest: dict,
    missing: dict[str, dict[str, str]],
    *,
    reconciled_id: str,
    target_applied_seq: int | None,
    signing_key: bytes | None,
    require_signature: bool,
) -> dict:
    """Apply missing tombstones to a staged DB copy and rewrite manifest without mutating source."""
    if base_manifest.get("signature") is not None and signing_key is None:
        raise ValueError("signature-key-required")
    db_path = _safe_relpath(stage_dir, BUNDLE_DB_NAME)
    now = _utc_now()
    with database(db_path, write=True) as snap:
        with snap:
            snap.execute("BEGIN IMMEDIATE")
            next_seq = int(
                snap.execute("SELECT COALESCE(MAX(seq), 0) FROM tombstones").fetchone()[0]
            )
            for url in sorted(missing):
                rec = missing[url]
                next_seq += 1
                deleted_at = rec["deleted_at"] or now
                reason = rec["reason"] or "deleted"
                snap.execute(
                    """INSERT OR IGNORE INTO tombstones(url, deleted_at, reason, seq)
                       VALUES (?, ?, ?, ?)""",
                    (url, deleted_at, reason, next_seq),
                )
                snap.execute("DELETE FROM documents WHERE url=?", (url,))
                snap.execute("DELETE FROM crawl_validators WHERE url=?", (url,))
                snap.execute("DELETE FROM crawl_queue WHERE url=?", (url,))
            if target_applied_seq is not None:
                snap.execute(
                    """UPDATE sync_state
                       SET applied_seq=CASE WHEN applied_seq < ? THEN ? ELSE applied_seq END,
                           updated_at=?
                       WHERE singleton=1""",
                    (target_applied_seq, target_applied_seq, now),
                )
        verify(snap)
        doc_count = snap.execute("SELECT count(*) FROM documents").fetchone()[0]
        generation = snap.execute("SELECT generation FROM state").fetchone()[0]
        tomb_seq = snap.execute("SELECT COALESCE(MAX(seq), 0) FROM tombstones").fetchone()[0]
        sync_row = snap.execute(
            "SELECT stream_id, applied_seq FROM sync_state WHERE singleton=1"
        ).fetchone()
        stream_id = str(sync_row["stream_id"])
        applied_seq = int(sync_row["applied_seq"])
        licenses = [
            r[0] for r in snap.execute("SELECT DISTINCT license FROM documents ORDER BY license")
        ]

    size, digest = _sha256_file(db_path)
    new_manifest = {k: v for k, v in base_manifest.items() if k != "signature"}
    new_manifest.update(
        {
            "bundle_id": reconciled_id,
            "generation": generation,
            "tombstone_seq": tomb_seq,
            "outbox_seq": applied_seq,
            "stream_id": stream_id,
            "documents": doc_count,
            "licenses": licenses,
            "reconciled_from": base_manifest["bundle_id"],
            "created_at": now,
            "files": {BUNDLE_DB_NAME: {"bytes": size, "sha256": digest}},
        }
    )
    written = _write_manifest(stage_dir, new_manifest, signing_key=signing_key)
    verify_bundle(
        stage_dir,
        expected_kind="full",
        signing_key=signing_key,
        require_signature=require_signature,
    )
    return written


def _reconciled_bundle_id(base_id: str, missing: dict[str, dict[str, str]], seq: int | None) -> str:
    payload = json.dumps(
        {"urls": sorted(missing), "seq": seq},
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    digest = hashlib.sha256(payload).hexdigest()[:10]
    suffix = f"-rc-{digest}"
    return f"{base_id[: 64 - len(suffix)]}{suffix}"


def _mirror_root_for_db(target_db: Path) -> Path | None:
    resolved = target_db.resolve()
    if resolved.name == BUNDLE_DB_NAME and resolved.parent.parent.name == "releases":
        root = resolved.parent.parent.parent
        if (root / POINTER_NAME).is_file():
            return root
    return None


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
            sync_row = snap.execute("SELECT stream_id FROM sync_state WHERE singleton=1").fetchone()
            stream_id = str(sync_row["stream_id"])
            licenses = [
                r[0]
                for r in snap.execute("SELECT DISTINCT license FROM documents ORDER BY license")
            ]
        if sanitize:
            _sanitize_snapshot(dest_db)
        with database(dest_db, write=True) as snap:
            with snap:
                snap.execute(
                    """UPDATE sync_state SET stream_id=?, applied_seq=?, updated_at=?
                       WHERE singleton=1""",
                    (stream_id, outbox_seq, _utc_now()),
                )
            verify(snap)

        size, digest = _sha256_file(dest_db)
        manifest = {
            "bundle_id": bundle_id,
            "kind": "full",
            "schema_version": SCHEMA,
            "normalizer_version": NORMALIZER_VERSION,
            "stream_id": stream_id,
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

    existing_ledger, active_sync = _collect_authoritative_tombstones(install_root)
    stage = Path(tempfile.mkdtemp(prefix=".sarchu-install-", dir=releases))
    activated_id = bundle_id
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
        stage_db = stage / BUNDLE_DB_NAME
        stage_tombs = _db_tombstones(stage_db)
        stage_stream, stage_seq = _db_sync_state(stage_db)
        missing = {url: rec for url, rec in existing_ledger.items() if url not in stage_tombs}
        if missing:
            target_seq = (
                max(stage_seq, active_sync[1])
                if active_sync is not None and active_sync[0] == stage_stream
                else None
            )
            reconciled_id = _reconciled_bundle_id(bundle_id, missing, target_seq)
            reconciled_target = releases / reconciled_id
            if reconciled_target.exists():
                raise ValueError("bundle-already-installed")
            _reconcile_stage_with_tombstones(
                stage,
                manifest,
                missing,
                reconciled_id=reconciled_id,
                target_applied_seq=target_seq,
                signing_key=signing_key,
                require_signature=require_signature,
            )
            if smoke_query:
                with database(stage_db) as snap:
                    retrieve(snap, Search(query=smoke_query))
            activated_id = reconciled_id
            target = reconciled_target
            stage_tombs = _db_tombstones(stage_db)
            _, stage_seq = _db_sync_state(stage_db)
        merged_ledger = _merge_tombstones(existing_ledger, stage_tombs)
        stage.rename(target)
    except BaseException:
        shutil.rmtree(stage, ignore_errors=True)
        raise

    # Persist deletion ledger before swapping active pointer so crashes cannot drop tombstones.
    _write_tombstone_ledger(install_root, merged_ledger)
    _atomic_write_text(install_root / POINTER_NAME, f"{activated_id}\n")
    _atomic_write_text(install_root / APPLIED_SEQ_NAME, f"{stage_seq}\n")
    return target / BUNDLE_DB_NAME


def rollback_bundle(
    install_root: Path,
    bundle_id: str,
    *,
    signing_key: bytes | None = None,
    require_signature: bool = False,
) -> Path:
    """Switch active pointer back to a verified release reconciled against latest tombstones."""
    if not bundle_id or any(ch in bundle_id for ch in "/\\\0:."):
        raise ValueError("invalid-bundle-id")
    releases = install_root / "releases"
    release_dir = releases / bundle_id
    if not release_dir.is_dir():
        raise ValueError("unknown-release")
    manifest = verify_bundle(
        release_dir,
        expected_kind="full",
        signing_key=signing_key,
        require_signature=require_signature,
    )
    ledger, active_sync = _collect_authoritative_tombstones(install_root)
    release_db = release_dir / BUNDLE_DB_NAME
    target_tombs = _db_tombstones(release_db)
    target_stream, target_seq = _db_sync_state(release_db)
    missing = {url: rec for url, rec in ledger.items() if url not in target_tombs}

    if not missing:
        _write_tombstone_ledger(install_root, _merge_tombstones(ledger, target_tombs))
        _atomic_write_text(install_root / POINTER_NAME, f"{bundle_id}\n")
        _atomic_write_text(install_root / APPLIED_SEQ_NAME, f"{target_seq}\n")
        return release_db

    # Materialize a new immutable reconciled release so releases/<bundle_id> stays untouched.
    next_seq = (
        max(target_seq, active_sync[1])
        if active_sync is not None and active_sync[0] == target_stream
        else target_seq
    )
    reconciled_id = _reconciled_bundle_id(bundle_id, missing, next_seq)
    reconciled_dir = releases / reconciled_id
    if reconciled_dir.is_dir():
        verify_bundle(
            reconciled_dir,
            expected_kind="full",
            signing_key=signing_key,
            require_signature=require_signature,
        )
        rec_db = reconciled_dir / BUNDLE_DB_NAME
        rec_tombs = _db_tombstones(rec_db)
        if any(url not in rec_tombs for url in ledger):
            raise ValueError("rollback-missing-tombstones")
        _, rec_seq = _db_sync_state(rec_db)
        _write_tombstone_ledger(install_root, ledger)
        _atomic_write_text(install_root / POINTER_NAME, f"{reconciled_id}\n")
        _atomic_write_text(install_root / APPLIED_SEQ_NAME, f"{rec_seq}\n")
        return rec_db

    stage = Path(tempfile.mkdtemp(prefix=".sarchu-rollback-", dir=releases))
    try:
        for rel in manifest["files"]:
            src = _safe_relpath(release_dir, rel)
            dst = stage / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)
        shutil.copy2(_safe_relpath(release_dir, MANIFEST_NAME), stage / MANIFEST_NAME)
        _reconcile_stage_with_tombstones(
            stage,
            manifest,
            missing,
            reconciled_id=reconciled_id,
            target_applied_seq=next_seq,
            signing_key=signing_key,
            require_signature=require_signature,
        )
        stage.rename(reconciled_dir)
    except BaseException:
        shutil.rmtree(stage, ignore_errors=True)
        raise

    _, rec_seq = _db_sync_state(reconciled_dir / BUNDLE_DB_NAME)
    _write_tombstone_ledger(install_root, ledger)
    _atomic_write_text(install_root / POINTER_NAME, f"{reconciled_id}\n")
    _atomic_write_text(install_root / APPLIED_SEQ_NAME, f"{rec_seq}\n")
    return reconciled_dir / BUNDLE_DB_NAME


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
        sync_row = src.execute("SELECT stream_id FROM sync_state WHERE singleton=1").fetchone()
        stream_id = str(sync_row["stream_id"])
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
            "stream_id": stream_id,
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
    if (
        isinstance(expected_base_seq, bool)
        or not isinstance(expected_base_seq, int)
        or expected_base_seq < 0
    ):
        raise ValueError("invalid-base-seq")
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
    applied_deletes: dict[str, dict[str, str]] = {}
    raw_lines = [
        line for line in delta_path.read_text(encoding="utf-8").splitlines() if line.strip()
    ]
    if manifest["target_seq"] == manifest["base_seq"] and raw_lines:
        raise ValueError("invalid-delta-range")

    mirror_root = _mirror_root_for_db(target_db)
    existing_ledger = _read_tombstone_ledger(mirror_root) if mirror_root is not None else {}

    with database(target_db, write=True) as db:
        with db:
            db.execute("BEGIN IMMEDIATE")
            sync_row = db.execute(
                "SELECT stream_id, applied_seq FROM sync_state WHERE singleton=1"
            ).fetchone()
            if sync_row is None:
                raise ValueError("missing-sync-state")
            db_stream_id = str(sync_row["stream_id"])
            db_applied_seq = int(sync_row["applied_seq"])
            if "stream_id" in manifest:
                manifest_stream = manifest["stream_id"]
                if not isinstance(manifest_stream, str) or manifest_stream != db_stream_id:
                    raise ValueError("delta-stream-mismatch")
            if manifest["target_seq"] < db_applied_seq:
                raise ValueError("delta-sequence-regression")
            if manifest["base_seq"] != db_applied_seq:
                raise ValueError("delta-sequence-mismatch")
            now = _utc_now()
            for raw_line in raw_lines:
                rec = json.loads(raw_line)
                if not isinstance(rec, dict):
                    raise ValueError("invalid-delta-record")
                op = rec.get("op")
                if op == "delete":
                    delete_reason = str(rec.get("reason", "deleted")).strip()
                    if not delete_reason or "\0" in delete_reason or len(delete_reason) > 128:
                        raise ValueError("invalid-delete-reason")
                    raw_url = rec.get("url")
                    if not isinstance(raw_url, str):
                        raise ValueError("invalid-delta-record")
                    url = canonical(raw_url)
                    applied_deletes[url] = {
                        "url": url,
                        "reason": delete_reason,
                        "deleted_at": now,
                    }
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
            db.execute(
                "UPDATE sync_state SET applied_seq=?, updated_at=? WHERE singleton=1",
                (manifest["target_seq"], now),
            )
        verify(db)

    if mirror_root is not None:
        if applied_deletes:
            _write_tombstone_ledger(
                mirror_root, _merge_tombstones(existing_ledger, applied_deletes)
            )
        if active_bundle_db(mirror_root).resolve() == target_db.resolve():
            _atomic_write_text(mirror_root / APPLIED_SEQ_NAME, f"{manifest['target_seq']}\n")
    return stats
