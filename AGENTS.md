# AGENTS.md

Client-side Go **Backup Agent** (`meeatwork-worspace-agent-golang`) for the MeeAtWork backup protocol.

## Project Layout

- `cmd/meeatwork-worspace-agent-golang/` — thin CLI entrypoint (`serve` / `run`), signal handling, and wiring only.
- `internal/config/` — environment-variable parsing, defaults, and strict startup validation.
- `internal/cron/` — zero-dependency 5-field UTC cron parser and scheduler.
- `internal/logging/` — `log/slog` setup and secret/presigned-URL redaction.
- `internal/protocol/` — MeeAtWork HTTP API client, S3 single-PUT / Multipart Upload, and Local direct upload.
- `internal/agent/` — core orchestration: single-flight runner, Pre-flight Check, Backup Command staging/hashing, heartbeat lifecycle, and HTTP trigger server.

## Go Coding Rules

Follow `docs/agents/go-standards.md` for all Go changes. Apply these structural guardrails on every edit:

- **Split by responsibility within flat packages** — avoid monolithic files that mix unrelated concerns (e.g., transport, retries, uploads, heartbeats, subprocesses).
- **Group shared call-chain dependencies into an unexported struct** (e.g., `jobRunner`) — avoid threading 5+ parameters (`cfg`, `client`, `logger`, `now`) through internal helpers.
- **Pass `context.Context` explicitly and signal server shutdown via channels/methods** — avoid storing `context.Context` in a struct or mutating another type's `sync.WaitGroup` externally.
- **Decompose long setup/handler functions** into focused helpers and extract magic numbers into named constants — avoid 100+ line `Load`/handler functions or inline literals for timeouts, buffer sizes, and retry caps.
- **Prefer modern stdlib idioms** (`slog.DiscardHandler`, `strings.Cut`, `strings.SplitSeq`, `slices.Contains`, `min`/`max`, `errors.Is`/`errors.As`) — avoid manual index slicing, `== io.EOF`, or repeated `io.Discard` handler boilerplate.
- **Keep clocks live across duration measurements** — avoid passing a frozen `func() time.Time { return start }` closure that zeroes elapsed durations.
- **Keep HTTP and error boundaries clean** — avoid sending `Content-Type: application/json` on bodyless `GET` requests or wrapping raw errors that contain presigned URLs/secrets.

## Verification

Every Go change must pass:

```bash
gofmt -l .
go vet ./...
go test -race ./...
```

## Git Commits

- Use Conventional Commits format for the subject line (e.g., `feat(agent): ...`, `fix(protocol): ...`, `docs: ...`).
- Keep the commit body (long description) compact: **max 16 words** and **max 4 lines**.

## Agent Docs & Standards

- **Go coding & testing standards:** `docs/agents/go-standards.md` (stdlib-first, error wrapping, `context.Context`, `log/slog`, secret redaction, `httptest` seams).
- **Domain glossary & ADRs:** `GLOSSARY.md` and `docs/adr/` at repo root. See `docs/agents/domain.md`.
- **Issue tracker:** Local markdown specs and tickets under `.scratch/<feature>/`. See `docs/agents/issue-tracker.md`.
- **Triage labels:** `needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`. See `docs/agents/triage-labels.md`.
