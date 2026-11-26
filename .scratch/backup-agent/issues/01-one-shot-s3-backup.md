# 01: End-to-end one-shot `run` backup to S3 (single-PUT)

**What to build:** A working one-shot `run` CLI entrypoint for `meeatwork-worspace-agent-golang` that validates environment-variable configuration at startup, starts a self-initiated **Backup Job** against MeeAtWork, executes the configured **Backup Command** into a staged temporary file, computes exact byte size and SHA-256, uploads the archive via a single-PUT S3 **Upload Grant**, reports completion (or failure) to `/result` with backoff retries, and cleans up temporary files.

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] Go module `meeatwork-worspace-agent-golang` is initialized using Go stdlib only (zero third-party dependencies).
- [ ] Startup config validation parses environment variables, expands `{{timestamp}}` in `BACKUP_FILE_NAME` as UTC `YYYYMMDDTHHMMSSZ` (default `backup-{{timestamp}}.tar.gz`), and rejects invalid basenames (`/`, `\`, `..`, `.`, empty, or null bytes) or missing required variables.
- [ ] Structured `log/slog` logging (`text` or `json`, configurable level) redacts **Backup Key**, **Trigger Token**, and presigned **Upload Grant** URLs from logs and errors.
- [ ] Self-initiated `POST /api/backup-jobs/start` sends `Authorization: Bearer <BACKUP_KEY>`, optional `storage_target_id`, and an `Idempotency-Key` header, retrying safely on transient network errors or `429`.
- [ ] The **Backup Command** runs via `bash -o pipefail -c` with `BACKUP_OUTPUT_FILE`, `BACKUP_JOB_ID`, and `BACKUP_FILE_NAME` set, respects `BACKUP_COMMAND_TIMEOUT`, rejects missing or zero-byte output files, computes exact byte size and SHA-256, and always removes the temporary job directory on exit.
- [ ] S3 single-PUT upload requests an **Upload Grant** (`POST /api/backup-jobs/:id/upload-url`) with `file_name`, `content_type`, `content_length`, and `sha256`, then `PUT`s the archive to `upload_url` with every header in `required_headers` and without sending the **Backup Key**.
- [ ] Completion reporting (`POST /api/backup-jobs/:id/result`) sends `status: "success"` with `bytes_uploaded`, `sha256`, `file_name`, and `duration_seconds`, or `status: "failed"` with a non-empty `error_message` (including command stderr tail on command failure), retrying with exponential backoff on `503`, `429` (honoring `Retry-After`), and transient network errors, and treating a `200` response with `status: "failed"` as a failed run.
- [ ] End-to-end tests using an in-process `httptest` fake MeeAtWork Manager and fake S3 server plus real lightweight shell commands pass under `go vet ./...` and `go test -race ./...`.
