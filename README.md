# MeeAtWork Backup Agent (`meeatwork-worspace-agent-golang`)

Client-side Go **Backup Agent** for the MeeAtWork backup protocol.

## Usage: `serve` vs `run`

- `meeatwork-worspace-agent-golang run [--config path] [--project name]` — executes a single **Backup Job** immediately and exits (or runs all configured **Projects** when using a multi-project config without `--project`).
- `meeatwork-worspace-agent-golang serve [--config path]` — runs as a long-lived **Backup Agent** (default container command), serving `GET /healthz`, `POST /api/backup/trigger`, and `POST /api/projects/{name}/trigger` and/or running per-project UTC cron schedulers depending on `AGENT_MODE`.

## `AGENT_MODE` Options (`serve` only)

| Mode | HTTP Trigger (`POST /api/backup/trigger`) | UTC Cron Scheduler | Required Env Vars |
| :--- | :--- | :--- | :--- |
| `trigger` (default) | Enabled | Disabled | `TRIGGER_TOKEN` |
| `self` | Disabled | Enabled | `BACKUP_SCHEDULE` |
| `both` | Enabled | Enabled | `TRIGGER_TOKEN`, `BACKUP_SCHEDULE` |

## Offline Policy (`skip`)

In `self` and `both` modes, before running a scheduled **Backup Job**, the **Backup Agent** checks local single-flight (skipping if a job is already running locally) and performs a **Pre-flight Check** against `BACKUP_MONITOR_URL` (bounded by `PREFLIGHT_TIMEOUT`). If the MeeAtWork manager is unreachable or returns an error (logging an explicit error on `401`/`403`), or reports an active **Backup Job** already in progress (`200 OK`), the scheduled **Backup Job** is skipped (`skip` **Offline Policy**) rather than failing or queuing locally, and the agent waits for the next cron tick.

## Environment Variables

If a `.env` file exists in the current working directory (`./.env`), the agent loads it automatically on startup before reading configuration. Existing OS environment variables always take precedence over `.env` values.

| Variable | Default | Required When | Description |
| :--- | :--- | :--- | :--- |
| `BACKUP_MONITOR_URL` | — | Always | Base `http://` or `https://` URL of the MeeAtWork manager. |
| `BACKUP_KEY` | — | Always | **Backup Key** (`Authorization: Bearer <BACKUP_KEY>`). |
| `BACKUP_COMMAND` | — | `run` or `serve` | Shell command executed via `bash -o pipefail -c`; receives `BACKUP_OUTPUT_FILE`, `BACKUP_JOB_ID`, and `BACKUP_FILE_NAME` in the environment. |
| `AGENT_MODE` | `trigger` | `serve` (optional) | One of `trigger`, `self`, `both`. |
| `TRIGGER_TOKEN` | — | `serve` with `AGENT_MODE=trigger` or `both` | **Trigger Token** required on `POST /api/backup/trigger`. |
| `BACKUP_SCHEDULE` | — | `serve` with `AGENT_MODE=self` or `both` | 5-field UTC cron expression (e.g. `0 2 * * *`). |
| `LISTEN_ADDR` | `:9090` | `serve` (optional) | HTTP listen address for `/healthz` and `/api/backup/trigger`. |
| `PREFLIGHT_TIMEOUT` | `5s` | `serve` (optional) | Positive Go duration for **Pre-flight Check** timeout. |
| `BACKUP_FILE_NAME` | `backup-{{timestamp}}.tar.gz` | Optional | Output filename (basename only; `{{timestamp}}` expands to UTC `YYYYMMDDTHHMMSSZ`). |
| `BACKUP_CONTENT_TYPE` | `application/gzip` | Optional | MIME content type sent during upload. |
| `BACKUP_STORAGE_TYPE` | `auto` | Optional | Upload target mode: `auto` (tries S3, falls back to `local` on HTTP `400`), `s3`, or `local`. |
| `BACKUP_STORAGE_TARGET_ID` | — | Optional | Explicit **Storage Target** ID passed to the protocol. |
| `BACKUP_TMP_DIR` | OS temp dir | Optional | Directory for staging temporary backup archives. |
| `BACKUP_COMMAND_TIMEOUT` | `30m` | Optional | Positive Go duration for `BACKUP_COMMAND` execution. |
| `HEARTBEAT_INTERVAL` | `5m` | Optional | Positive Go duration between in-flight backup heartbeats. |
| `S3_MULTIPART_THRESHOLD_MB` | `64` | Optional | Positive integer (MiB) above which S3 uploads use multipart upload. |
| `S3_PART_SIZE_MB` | `16` | Optional | Integer `>= 5` (MiB) for each S3 multipart part. |
| `LOG_FORMAT` | `text` | Optional | Log output format: `text` or `json`. |
| `LOG_LEVEL` | `info` | Optional | Log level: `debug`, `info`, `warn`, or `error`. |
| `PROJECTS_CONFIG` | — | Optional | Path to a multi-project JSON config file (overridden by `--config`). When unset, single-project env vars above are used. |
| `MAX_CONCURRENT_JOBS` | `0` (unlimited) | Optional | Non-negative integer capping concurrent **Backup Jobs** across all **Projects**. |

## Multi-Project Mode (`projects.json`)

A single **Backup Agent** instance can manage multiple **Projects** and backup scripts by passing `--config /path/to/projects.json` or setting `PROJECTS_CONFIG=/path/to/projects.json`. Existing single-project `.env` / environment-variable configuration remains fully backward-compatible when `PROJECTS_CONFIG` is not set.

See [projects.example.json](projects.example.json) for a full example with shared `defaults`, per-project overrides, per-project `env` variables, and mixed `AGENT_MODE` settings.

- **Trigger routing**:
  - `POST /api/backup/trigger` — routes to the matching **Project** by its unique `trigger_token` (`Authorization: Bearer <trigger_token>`).
  - `POST /api/projects/{name}/trigger` — explicitly targets the named **Project** and verifies its `trigger_token`.
- **Concurrency & isolation**:
  - Each **Project** is strictly single-flight (`409 Conflict` if a job is already running for that project).
  - Different **Projects** can run concurrently up to `max_concurrent_jobs` (`MAX_CONCURRENT_JOBS`; `0` means unlimited).
  - Each **Backup Command** receives `BACKUP_PROJECT_NAME` plus its merged per-project `env` variables, while `BACKUP_KEY` and `TRIGGER_TOKEN` are always stripped from the child process environment and redacted from logs.
- **One-off runs**:
  - `meeatwork-worspace-agent-golang run --config projects.json --project laravel` — runs only `laravel`.
  - `meeatwork-worspace-agent-golang run --config projects.json` — runs all configured projects.

## Local Build & Verification

```bash
gofmt -l .
go vet ./...
go test -race ./...
```

## Docker Sidecar

See [docker-compose.example.yml](docker-compose.example.yml) for Laravel and Strapi sidecar examples bound to a Tailscale IP (`100.x.y.z:9090:9090`).
