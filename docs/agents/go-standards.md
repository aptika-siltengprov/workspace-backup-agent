# Go Coding & Testing Standards

## Structure & Dependencies

- Keep `cmd/` thin (CLI flag/subcommand parsing, signal handling, and wiring only). Place all implementation in flat, responsibility-focused packages under `internal/`.
- Prefer the Go standard library (`net/http`, `log/slog`, `crypto/sha256`, `crypto/subtle`, `os/exec`, `testing`). Add a third-party dependency only when the standard library genuinely falls short.
- Pass concrete structs by default. Define small interfaces on the **consumer** side only at genuine testing or substitution seams.

## Errors, Contexts & Concurrency

- Wrap returned errors with call-site context using `fmt.Errorf("...: %w", err)`, and branch on errors with `errors.Is` or `errors.As`. Return errors rather than panicking in `internal/`.
- Pass `context.Context` as the first parameter to all I/O, network, command, and long-running functions.
- Give every spawned goroutine an explicit cancellation path and deterministic cleanup before shutdown.

## Logging & Security

- Log structured key-value events with `log/slog`.
- Redact secrets (`BACKUP_KEY`, `TRIGGER_TOKEN`, presigned Upload Grant URLs) from all logs and error messages; log only safe identifiers such as `job_id`, `storage_target_id`, and `file_name`.
- Compare secret tokens using `crypto/subtle.ConstantTimeCompare`.

## Testing & Verification

- Test observable external behavior at the highest practical seam: real HTTP via `net/http/httptest`, real lightweight shell commands against `t.TempDir()`, and injectable clocks or short intervals for time-based loops.
- Every change must pass `gofmt -l .` (empty output), `go vet ./...`, and `go test -race ./...`.
