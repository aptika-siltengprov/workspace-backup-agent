---
status: accepted
---

# Generic Command Runner with Staged File Handoff

The **Backup Agent** runs alongside heterogeneous Dockerized **Projects** (such as Laravel/PHP and Strapi/Node.js with varying databases and volumes) and must support both `s3` and `local` **Storage Targets** with full SHA-256 verification and automatic target-type fallback. We decided to make the agent a generic shell command runner that stages the archive to a temporary file (`BACKUP_OUTPUT_FILE`) rather than embedding framework/database drivers or streaming raw stdout in v1.

## Considered Options

- **Built-in framework/database drivers**: Would require maintaining Go adapters for Postgres, MySQL, SQLite, Laravel, and Strapi inside the agent and rebuilding whenever a project's backup tooling changes.
- **Stdout streaming**: Avoids temporary disk usage, but prevents pre-computing exact byte size and SHA-256 before single-PUT S3 or Local uploads, complicates `auto` S3-to-Local fallback when a stream cannot be rewound, and does not fit tools like `strapi export` that write files to disk.

## Consequences

- Each **Project** configures its own **Backup Command** via environment variables, while the Docker image bundles common CLI tools (`bash`, `tar`, `gzip`, `postgresql-client`, `mariadb-client`, `docker-cli`).
- The sidecar requires temporary disk space for one compressed archive at a time, and always removes the temporary job directory when the **Backup Job** finishes or fails.
