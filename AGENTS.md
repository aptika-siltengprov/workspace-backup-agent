# AGENTS.md

Client-side Go **Backup Agent** (`meeatwork-worspace-agent-golang`) for the MeeAtWork backup protocol.

## Project Layout

- `cmd/meeatwork-worspace-agent-golang/` — thin CLI entrypoint (`serve` / `run`), signal handling, and wiring only.
- `internal/config/` — environment-variable parsing, defaults, and strict startup validation.
- `internal/cron/` — zero-dependency 5-field UTC cron parser and scheduler.
- `internal/protocol/` — MeeAtWork HTTP API client, S3 single-PUT / Multipart Upload, and Local direct upload.
- `internal/agent/` — core orchestration: single-flight runner, Pre-flight Check, Backup Command staging/hashing, heartbeat lifecycle, and HTTP trigger server.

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
