# 05: `serve` trigger mode (HTTP server, single-flight & 30s startup heartbeat)

**What to build:** The long-running `serve` subcommand supporting `AGENT_MODE=trigger`, exposing an authenticated inbound **Trigger** endpoint and a liveness health endpoint, enforcing single-flight execution, and immediately transitioning `triggered` **Backup Jobs** to `in_progress` via an initial heartbeat well within MeeAtWork's 30-second startup window.

**Blocked by:** 04: Heartbeat lease renewal, cancel-on-loss & graceful shutdown

**Status:** ready-for-agent

- [ ] `serve` is the default subcommand when no subcommand is given, and validates `AGENT_MODE`, `LISTEN_ADDR` (default `:9090`), and required `TRIGGER_TOKEN` when trigger mode is active.
- [ ] `POST /api/backup/trigger` authenticates `Authorization: Bearer <TRIGGER_TOKEN>` using constant-time comparison (`401` on missing/invalid token), validates JSON `{ job_id, storage_target_id }` (`400` on invalid body), enforces single-flight execution (`409 Conflict` if a **Backup Job** is already running), and returns `202 Accepted` immediately while running the backup asynchronously.
- [ ] Immediately upon accepting a `triggered` **Backup Job** (before spawning the **Backup Command**), the agent calls `POST /api/backup-jobs/:id/heartbeat` to transition `triggered` → `in_progress` and initialize the lease; if this initial heartbeat fails or returns `409`, the job aborts without running the command.
- [ ] `GET /healthz` responds `200 OK` without requiring authentication.
- [ ] Graceful shutdown (`SIGTERM`/`SIGINT`) stops accepting new HTTP requests, drains the server, cancels any active triggered job, and waits for best-effort cleanup before exiting.
- [ ] End-to-end `httptest` tests verify `202` async trigger execution, `401` unauthorized, `400` bad JSON, `409` concurrent trigger rejection, initial heartbeat ordering before command execution, and `/healthz` `200 OK` under `go test -race ./...`.
