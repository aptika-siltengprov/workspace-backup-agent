# 03: S3 Multipart Upload for large archives

**What to build:** Automatic switching to S3 **Multipart Upload** when a staged archive exceeds `S3_MULTIPART_THRESHOLD_MB`, transferring the archive in independent parts with per-part retry, idempotent completion, and explicit abort cleanup on failure or cancellation.

**Blocked by:** 01: End-to-end one-shot `run` backup to S3 (single-PUT)

**Status:** ready-for-agent

- [ ] Config validates `S3_MULTIPART_THRESHOLD_MB` (default `64`) and `S3_PART_SIZE_MB` (default `16`, enforced `>= 5` MiB to satisfy S3's 5 MiB minimum non-final part size).
- [ ] For `s3` **Storage Targets**, archives strictly larger than the configured threshold initiate a **Multipart Upload** (`POST /api/backup-jobs/:id/multipart-uploads`), request per-part **Upload Grants** (`POST .../parts`), `PUT` each part directly to S3 without `BACKUP_KEY` while capturing the `ETag` response header, and finalize via `POST .../complete` with all `{ part_number, etag }` pairs.
- [ ] Transient per-part upload failures re-request the part's **Upload Grant** and retry only the failed part before failing the job.
- [ ] `/complete` retries safely on transient network errors, accepting idempotent `200 OK` replays.
- [ ] Any error or context cancellation after initiating a **Multipart Upload** triggers a best-effort `POST .../abort` call (treating `200` and `409` as benign) before reporting job failure to `/result`.
- [ ] In `auto` mode, if initiating a **Multipart Upload** returns HTTP `400` due to a `local` **Storage Target**, the agent falls back cleanly to Local upload when Local support is enabled.
- [ ] End-to-end `httptest` tests (using small byte thresholds in test config) verify multi-part slicing, per-part retry, `ETag` completion, `/result` reporting, and `/abort` on mid-upload failure or cancellation under `go test -race ./...`.
