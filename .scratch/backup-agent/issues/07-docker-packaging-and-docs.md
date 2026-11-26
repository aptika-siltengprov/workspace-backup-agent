# 07: Docker packaging, sidecar Compose example & operator README

**What to build:** Production-ready Docker packaging, an example Docker Compose sidecar setup for Laravel and Strapi **Projects** over Tailscale, and a concise operator README documenting all environment variables, modes, and verification commands.

**Blocked by:** 06: `serve` self & both modes (UTC cron scheduler, Pre-flight Check & `skip` Offline Policy)

**Status:** ready-for-agent

- [ ] Multi-stage `Dockerfile` builds a static Go binary of `meeatwork-worspace-agent-golang` into an Alpine Linux runtime image with `bash`, `tar`, `gzip`, `ca-certificates`, `tzdata`, `postgresql-client`, `mariadb-client`, and `docker-cli` preinstalled.
- [ ] Container defaults to running the `serve` subcommand and includes a Docker `HEALTHCHECK` against `GET /healthz`.
- [ ] Example Docker Compose configuration demonstrates deploying the **Backup Agent** as a sidecar with Tailscale-only host port binding (`100.x.y.z:9090:9090`), env-var configuration, and sample **Backup Commands** for Laravel and Strapi.
- [ ] Operator `README.md` documents all environment variables (defaults, required-when rules), `serve` vs `run` usage, `AGENT_MODE` options, **Offline Policy** behavior, and local build/test commands (`gofmt`, `go vet`, `go test -race ./...`).
