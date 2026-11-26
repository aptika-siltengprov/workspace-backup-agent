# 06: `serve` self & both modes (UTC cron scheduler, Pre-flight Check & `skip` Offline Policy)

**What to build:** A zero-dependency 5-field UTC cron scheduler and `AGENT_MODE=self` / `AGENT_MODE=both` support in `serve`, executing a short-timeout **Pre-flight Check** before each scheduled backup and applying the `skip` **Offline Policy** when the MeeAtWork manager is unreachable or busy.

**Blocked by:** 05: `serve` trigger mode (HTTP server, single-flight & 30s startup heartbeat)

**Status:** ready-for-agent

- [ ] A zero-dependency 5-field UTC cron parser supports `*`, `*/n`, `a-b`, `a-b/n`, comma-separated lists, and aliases (`@hourly`, `@daily`, `@weekly`), rejecting invalid expressions at startup when `AGENT_MODE` is `self` or `both`.
- [ ] Before starting a scheduled `self` backup, the agent executes a **Pre-flight Check** (`GET /api/backup-jobs/active`) bounded by `PREFLIGHT_TIMEOUT` (default `5s`).
- [ ] Following the `skip` **Offline Policy**, if the **Pre-flight Check** fails (manager unreachable/timeout) or returns `200 OK` (an active **Backup Job** already exists for the **Project**), the agent logs a clear warning/info message and skips the tick without executing the **Backup Command** or calling `/start`.
- [ ] If a **Backup Job** is already running locally in the agent (e.g., from an inbound **Trigger** in `both` mode), overlapping scheduled ticks are skipped cleanly.
- [ ] When `GET /api/backup-jobs/active` returns `204 No Content`, the agent proceeds with a normal self-initiated `/start` → command → upload → `/result` cycle.
- [ ] Unit and end-to-end tests (using an injectable clock and `httptest`) verify UTC cron parsing/next-tick calculation, offline `skip`, remote active-job `skip`, local single-flight `skip`, and successful scheduled execution in both `self` and `both` modes under `go test -race ./...`.
