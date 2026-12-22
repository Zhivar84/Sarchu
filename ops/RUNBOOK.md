# Sarchu Operations Runbook (Templates)

Do **not** install these templates onto a shared server without reviewing ports,
TLS certificates, users, disk space and existing services.

## Daily checks
- Free disk space (`df -h`), `MemAvailable` and swap-in activity.
- `GET http://127.0.0.1:8790/health/metrics` (latency p50/p95/p99, error rate).
- Queue depth, oldest pending `outbox` age, per-source errors and tombstone lag.
- Confirm last consistent Online Backup completed within 24 hours.

## Takedown / deletion procedure
1. Stop any active crawler for the affected source (`set_global_pause` or `set_source_pause`).
2. Run `sarchu --db data/sarchu.sqlite3 delete <url>` (records tombstone `seq`, deletes FTS/revisions/edges and enqueues an outbox delete event).
3. Propagate the delta bundle (`create_delta_bundle` -> `apply_delta_bundle`) to all mirror copies.

## Immutable bundle backup & rollback
- Keep each installed release directory `releases/<id>/` immutable so checksum verification in `rollback_bundle()` always passes.
- Apply incremental deltas only to a writable working copy.
- Never copy only the `.sqlite3` file from a live WAL database; use `create_full_bundle()` (SQLite Online Backup API).

## Monthly drill
- Restore a clean bundle on an empty directory, run `verify_bundle()`, start with outbound network disabled and execute a fresh query plus restart check.
