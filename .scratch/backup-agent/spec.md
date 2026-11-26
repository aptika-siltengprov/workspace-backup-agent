# Spec: MeeAtWork Backup Agent (Go)

Status: ready-for-agent

## Problem Statement

An operator runs multiple heterogeneous Dockerized **Projects** (such as Laravel/PHP and Strapi CMS/Node.js stacks) on separate remote servers, while the MeeAtWork manager runs locally on the operator's laptop over Tailscale and is not online 24/7. Today, each **Project** lacks a standardized, lightweight client-side **Backup Agent** that can reliably execute backups on a schedule or on demand, handle the manager being temporarily offline without wasting server resources, stream or upload large archives securely to either `s3` or `local` **Storage Targets** without holding raw storage credentials, maintain **Backup Job** leases over long runs, and cleanly report verified results or failures back to MeeAtWork.

## Solution

Build `meeatwork-worspace-agent-golang`, a zero-dependency Go **Backup Agent** packaged as a lightweight Docker sidecar with common backup CLI tools preinstalled. Deployed alongside each **Project**, the **Backup Agent** executes a configured **Backup Command** that writes an archive to a staged temporary file, computes its exact byte size and SHA-256 digest, and completes the full MeeAtWork backup protocol over Tailscale/HTTP. It supports `self` (UTC cron-scheduled with a **Pre-flight Check** and `skip` **Offline Policy**), `trigger` (inbound **Trigger** HTTP listener), and `both` **Agent Modes**, plus a one-shot `run` command for manual execution and debugging.

## User Stories

1. As an operator, I want to deploy the **Backup Agent** as a Docker sidecar alongside any Laravel, Strapi, or custom Dockerized **Project**, so that every **Project** uses one consistent backup integration with MeeAtWork.
2. As an operator, I want to configure the **Backup Agent** exclusively through environment variables, so that I can manage all settings directly in Docker Compose without mounting extra config files.
3. As an operator, I want the **Backup Agent** to validate all required environment variables, file naming rules, and cron expressions at startup, so that misconfigurations fail fast with clear error messages instead of failing silently at backup time.
4. As an operator, I want to choose an **Agent Mode** of `self`, `trigger`, or `both`, so that each **Project** can run scheduled self-initiated backups, accept manager-initiated **Triggers**, or do both.
5. As an operator, I want a one-shot `run` subcommand in addition to the long-running `serve` subcommand, so that I can manually run or test a backup from the command line or an external scheduler.
6. As an operator, I want `self` mode to evaluate my configured 5-field cron schedule in UTC, so that client-side schedules match MeeAtWork's UTC schedule convention without timezone drift.
7. As an operator, I want `self` mode to run a short-timeout **Pre-flight Check** against the manager's active-job endpoint before invoking the **Backup Command**, so that the server does not waste CPU or disk dumping a backup when my laptop manager is offline.
8. As an operator, I want the **Backup Agent** to follow the `skip` **Offline Policy** when the **Pre-flight Check** finds the manager unreachable, so that it logs a clear warning and waits for the next scheduled tick without filling local disk.
9. As an operator, I want the **Backup Agent** to skip a scheduled `self` run when the **Pre-flight Check** reports an active **Backup Job** already exists for the **Project**, so that it does not collide with an ongoing manual or triggered backup.
10. As an operator, I want the **Backup Agent** to expose an inbound HTTP **Trigger** endpoint in `trigger` and `both` modes, so that I can trigger ad-hoc or manager-scheduled backups from MeeAtWork over Tailscale.
11. As an operator, I want the inbound **Trigger** endpoint to verify the **Trigger Token** using constant-time comparison and reject invalid or missing tokens with `401`, so that unauthorized callers cannot trigger backups.
12. As an operator, I want the inbound **Trigger** endpoint to validate the JSON payload (`job_id` and `storage_target_id`) and return `202 Accepted` immediately while executing the **Backup Job** asynchronously, so that the manager's 10-second trigger timeout is always respected.
13. As an operator, I want the **Backup Agent** to enforce single-flight execution so that at most one **Backup Job** runs at a time per agent instance, returning `409 Conflict` to concurrent **Triggers** and skipping overlapping scheduled ticks.
14. As an operator, I want the **Backup Agent** to expose an unauthenticated health endpoint, so that Docker `HEALTHCHECK` can monitor the sidecar's liveness without needing credentials.
15. As an operator, I want the **Backup Agent** to send an immediate heartbeat as soon as it accepts a `triggered` **Backup Job** (before running the **Backup Command**), so that the job transitions from `triggered` to `in_progress` well within MeeAtWork's 30-second startup window.
16. As an operator, I want the **Backup Agent** to send periodic heartbeats while a **Backup Command** or upload is running, so that long-running **Backup Jobs** keep their lease alive until completion.
17. As an operator, I want the **Backup Agent** to cancel the running **Backup Command** or upload immediately if a heartbeat returns `409 Conflict` or fails three consecutive times, so that cancelled or expired jobs stop consuming server resources right away.
18. As an operator, I want the **Backup Agent** to execute my configured **Backup Command** with `bash -o pipefail`, passing a dedicated temporary output file path and the active job ID in the environment, so that piped commands like `pg_dump | gzip` fail reliably if any stage fails.
19. As an operator, I want the **Backup Agent** to verify that the staged archive file exists and is non-empty after the **Backup Command** exits, so that empty or failed dumps are never uploaded as valid backups.
20. As an operator, I want the **Backup Agent** to always delete the temporary job staging directory after a **Backup Job** succeeds, fails, or is cancelled, so that temporary archives never accumulate on the server's disk.
21. As an operator, I want configurable archive file naming with UTC timestamp placeholder expansion (`{{timestamp}}`) and strict basename validation, so that archives have meaningful names that always comply with MeeAtWork's path rules.
22. As an operator, I want the **Backup Agent** to compute the archive's exact byte size and SHA-256 digest before uploading, so that both `s3` and `local` **Storage Targets** can verify integrity end-to-end.
23. As an operator, I want the **Backup Agent** to upload archives at or below the configured threshold to `s3` **Storage Targets** using a single-PUT **Upload Grant** with bound content length, content type, and SHA-256 checksum headers (without sending the **Backup Key** to S3), so that small backups complete in one fast, verified request.
24. As an operator, I want the **Backup Agent** to automatically switch to S3 **Multipart Upload** for archives exceeding the configured threshold, uploading in configurable parts (at least 5 MiB) with per-part retry on transient errors, so that large backups succeed reliably over imperfect networks.
25. As an operator, I want the **Backup Agent** to explicitly abort any open **Multipart Upload** if a local error, cancellation, or upload failure occurs, so that orphaned S3 parts are cleaned up immediately.
26. As an operator, I want the **Backup Agent** to upload archives to `local` **Storage Targets** via direct streaming `PUT` with the `X-Content-SHA256` header, so that the manager verifies transfer integrity as bytes arrive.
27. As an operator, I want the **Backup Agent** to default to automatic **Storage Target** type resolution (`auto`), falling back cleanly from S3 to Local when the manager rejects the S3 upload endpoint with `400`, while also allowing explicit `s3` or `local` configuration, so that operator-overridden `storage_target_id` **Triggers** work seamlessly regardless of target type.
28. As an operator, I want self-initiated `/start` requests to include an `Idempotency-Key` header and retry safely on transient network failures or `429` rate limits, so that dropped responses do not leave orphaned jobs.
29. As an operator, I want completion reporting (`/result`) to retry with exponential backoff on `503 Service Unavailable`, `429 Too Many Requests` (honoring `Retry-After`), and transient network errors, so that temporary storage or network blips do not fail an already-uploaded backup.
30. As an operator, I want any failure during command execution, hashing, or upload to report `status: "failed"` with a descriptive `error_message` (including recent command stderr) to `/result`, so that I can diagnose failures directly from MeeAtWork.
31. As an operator, I want graceful shutdown on `SIGTERM`/`SIGINT` to stop accepting new work, cancel any active job, abort any open **Multipart Upload**, and make a best-effort failure report to `/result`, so that container restarts release the **Project** lock immediately instead of waiting for lease expiry.
32. As an operator, I want structured logging (`text` or `json`) that never prints secrets (**Backup Key**, **Trigger Token**, or presigned **Upload Grant** URLs), so that container logs are safe to inspect and aggregate.
33. As an operator, I want a multi-stage Alpine Docker image with `bash`, `tar`, `gzip`, `ca-certificates`, `tzdata`, `postgresql-client`, `mariadb-client`, and `docker-cli` preinstalled, plus an example Docker Compose configuration, so that I can deploy sidecars for Laravel and Strapi **Projects** without building custom images.

## Implementation Decisions

- **Project identity and dependencies**: Keep the Go module and binary name as `meeatwork-worspace-agent-golang` targeting Go 1.27 with zero third-party dependencies, using only the Go standard library (`net/http`, `log/slog`, `crypto/sha256`, `crypto/subtle`, `os/exec`, `context`, `os/signal`, `testing`).
- **Simple, idiomatic module layout**: Organize the codebase into a thin CLI entrypoint package (`cmd`) and four cohesive internal packages organized by responsibility:
  - **Config module**: Parses and validates environment variables and defaults at startup (`BACKUP_MONITOR_URL`, `BACKUP_KEY`, `AGENT_MODE`, `TRIGGER_TOKEN`, `LISTEN_ADDR`, `BACKUP_SCHEDULE`, `BACKUP_COMMAND`, `BACKUP_FILE_NAME`, `BACKUP_CONTENT_TYPE`, `BACKUP_STORAGE_TARGET_ID`, `BACKUP_STORAGE_TYPE`, `BACKUP_TMP_DIR`, `BACKUP_COMMAND_TIMEOUT`, `PREFLIGHT_TIMEOUT`, `HEARTBEAT_INTERVAL`, `S3_MULTIPART_THRESHOLD_MB`, `S3_PART_SIZE_MB`, `LOG_FORMAT`, `LOG_LEVEL`). Enforces valid basenames (rejecting `/`, `\`, `..`, `.`, empty, or null bytes), `S3_PART_SIZE_MB >= 5`, required mode-dependent fields, and valid 5-field UTC cron syntax.
  - **Cron module**: Zero-dependency 5-field UTC cron parser and next-run scheduler supporting `*`, `*/n`, `a-b`, `a-b/n`, comma lists, and common aliases (`@hourly`, `@daily`, `@weekly`), with an injectable clock for deterministic testing.
  - **Protocol client module**: Implements the complete MeeAtWork client contract against `BACKUP_MONITOR_URL` with `Authorization: Bearer <BACKUP_KEY>`:
    - `GET /api/backup-jobs/active` (`200` active job, `204` none)
    - `POST /api/backup-jobs/start` (optional `storage_target_id`, `Idempotency-Key` header, `201` created, `409` conflict)
    - `POST /api/backup-jobs/:id/heartbeat` (`200` lease renewed, `409` terminal/expired)
    - `POST /api/backup-jobs/:id/upload-url` + direct `PUT` to S3 with `required_headers` (omitting `BACKUP_KEY`)
    - `POST /api/backup-jobs/:id/multipart-uploads`, `POST .../parts` (batchable, per-part retry on transient errors), direct `PUT` per part capturing `ETag`, `POST .../complete` (idempotent retry), and `POST .../abort`
    - `PUT /api/backup-jobs/:id/upload?file_name=...` with `X-Content-SHA256` and `Content-Type`
    - `POST /api/backup-jobs/:id/result` for both `success` and `failed`, retrying with exponential backoff on `503`, `429` (honoring `Retry-After`), and transient network errors; treats `200` with `status: "failed"` (`verification_failed`) as a failed job outcome.
  - **Agent orchestration module**: Deep module owning single-flight execution, `self`-mode **Pre-flight Check** and `skip` **Offline Policy**, staged **Backup Command** execution (`bash -o pipefail -c`, passing `BACKUP_OUTPUT_FILE`, `BACKUP_JOB_ID`, `BACKUP_FILE_NAME`), SHA-256 + byte-size calculation, guaranteed temp-dir cleanup, automatic upload path selection (`auto` tries S3 single-PUT or Multipart based on the `64 MiB` threshold and falls back to Local on HTTP `400` target-type mismatch), heartbeat goroutine with cancel-on-`409`-or-3-failures, HTTP server (`POST /api/backup/trigger`, `GET /healthz`), and graceful `SIGTERM`/`SIGINT` abort + failure reporting.
- **Generic command runner with staged file handoff**: Recorded in ADR `0001` — the agent executes a user-configured shell command that writes to a staged file rather than implementing framework-specific drivers or stdout streaming in v1.
- **Packaging**: Multi-stage `Dockerfile` building a static Go binary into Alpine Linux with `bash`, `tar`, `gzip`, `ca-certificates`, `tzdata`, `postgresql-client`, `mariadb-client`, and `docker-cli` preinstalled, accompanied by an example Docker Compose sidecar setup showing Tailscale IP port binding (`100.x.y.z:9090:9090`).

## Testing Decisions

- **What makes a good test**: Tests verify observable external behavior (HTTP requests/headers/bodies sent to MeeAtWork and S3, HTTP responses from the trigger/health endpoints, archive integrity, lease cancellation, cleanup of temp files, and error reporting) rather than internal implementation details or mocked internal helper calls. All tests must pass under `go test -race ./...`.
- **Primary testing seams**:
  1. **HTTP boundary seam (`net/http/httptest`)**: An in-process fake MeeAtWork Manager and fake S3 server verify the full **Backup Agent** lifecycle end-to-end across `run`, `POST /api/backup/trigger`, `GET /healthz`, and scheduled `self` runs — covering S3 single-PUT, S3 **Multipart Upload** (including part retry and abort on failure), Local direct stream, `auto` S3-to-Local fallback on `400`, **Pre-flight Check** offline `skip` and active-job `skip`, heartbeat `409` and 3-failure cancellation, `/result` `503`/`429` retries, and `SIGTERM` abort/fail reporting.
  2. **Real command & filesystem execution**: Tests run small real shell commands via `bash -o pipefail -c` writing into `t.TempDir()`, directly verifying staging, SHA-256 computation, stderr capture on failure, empty-file rejection, and temp-dir cleanup without mocking `os/exec`.
  3. **Short config durations & injectable clock**: Time-dependent behavior (cron scheduling and heartbeat loops) uses an injectable clock in the cron module and short millisecond intervals in tests so suites run deterministically in under a second.
- **Modules tested**: Config validation, Cron parser/scheduler, Protocol client (retries, S3/Local/Multipart edge cases), and Agent end-to-end orchestration (trigger HTTP server, `self` mode, `run` one-shot, concurrency, heartbeats, graceful shutdown).
- **Prior art**: None yet — this is a greenfield Go repository, so these tests establish the repository's testing pattern.

## Out of Scope

- `sftp` **Storage Targets** (disabled in MeeAtWork).
- Local disk **spooling** / deferred upload **Offline Policy** (only `skip` is implemented in v1).
- Stdout pipe streaming without staging to a temporary file (`stream` output mode).
- Built-in framework or database backup drivers (e.g., native Laravel, Strapi, Postgres, or MySQL Go adapters).
- YAML/TOML configuration files (environment variables only in v1).
- Multi-job queuing or concurrent backup execution within a single **Backup Agent** instance.

## Further Notes

- Domain terms in this spec align with `GLOSSARY.md` and MeeAtWork's upstream `CLIENT.md` protocol contract.
- Because `BACKUP_MONITOR_URL` is configured per sidecar and outbound **Triggers** never include a `callback_url`, all API URLs must be constructed exclusively from `BACKUP_MONITOR_URL`.
- Never log `BACKUP_KEY`, `TRIGGER_TOKEN`, or presigned **Upload Grant** URLs in logs or error messages.
