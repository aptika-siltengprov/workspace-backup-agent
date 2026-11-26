# 02: Local Storage Target upload & `auto` target-type fallback

**What to build:** Support for `local` **Storage Targets** via direct streaming upload and automatic target-type resolution (`BACKUP_STORAGE_TYPE=auto|s3|local`, defaulting to `auto`), so backups succeed seamlessly whether a **Project** uses an `s3` or `local` **Storage Target** — including when an operator overrides `storage_target_id` on a **Trigger**.

**Blocked by:** 01: End-to-end one-shot `run` backup to S3 (single-PUT)

**Status:** ready-for-agent

- [ ] Config validates `BACKUP_STORAGE_TYPE` accepting `auto` (default), `s3`, or `local` and rejecting unsupported values (including `sftp`).
- [ ] Local upload streams the staged archive via `PUT /api/backup-jobs/:id/upload?file_name=...` with `Authorization: Bearer <BACKUP_KEY>`, `Content-Type`, `Content-Length`, and `X-Content-SHA256` set to the locally computed 64-char hex digest.
- [ ] In `auto` mode, the **Backup Agent** attempts the S3 upload path first and automatically falls back to the Local direct upload path when MeeAtWork returns HTTP `400` indicating a **Storage Target** type mismatch.
- [ ] Explicit `s3` or `local` config uses only the configured path without fallback.
- [ ] End-to-end `httptest` tests verify direct `local` upload with `X-Content-SHA256`, `auto` fallback from S3 `400` to Local, and `local` failure reporting when the manager rejects a digest mismatch (`400`), passing under `go test -race ./...`.
