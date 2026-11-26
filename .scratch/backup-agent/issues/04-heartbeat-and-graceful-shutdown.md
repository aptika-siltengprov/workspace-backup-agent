# 04: Heartbeat lease renewal, cancel-on-loss & graceful shutdown

**What to build:** Background **Backup Job** lease renewal via periodic heartbeats during command execution and upload, automatic job cancellation when the lease is lost or rejected, and graceful `SIGTERM`/`SIGINT` shutdown that aborts active work and reports failure so MeeAtWork releases the **Project** lock immediately.

**Blocked by:** 01: End-to-end one-shot `run` backup to S3 (single-PUT)

**Status:** ready-for-agent

- [ ] While a **Backup Job** is `in_progress`, a background goroutine sends `POST /api/backup-jobs/:id/heartbeat` every `HEARTBEAT_INTERVAL` (default `5m`) and stops cleanly when the job finishes.
- [ ] If a heartbeat receives `409 Conflict` (lease expired, cancelled, or terminal) or fails 3 consecutive times, the job context is cancelled immediately, terminating any running **Backup Command** or in-flight upload.
- [ ] On `SIGTERM` or `SIGINT`, the process cancels the active job context and uses a short bounded cleanup context to report `status: "failed"` to `/result` (and let any open **Multipart Upload** abort cleanly) before exiting.
- [ ] End-to-end `httptest` tests with short millisecond heartbeat intervals verify periodic renewal, immediate cancellation on `409`, cancellation after 3 consecutive heartbeat failures, and graceful shutdown failure reporting with no goroutine leaks under `go test -race ./...`.
