# MeeAtWork Backup Agent

A client-side Go sidecar that runs alongside a Dockerized **Project**, produces backup archives, and executes the MeeAtWork backup protocol over Tailscale or HTTP.

## Language

### Agent Concepts

**Backup Agent**:
The client-side sidecar process deployed alongside a **Project** to execute backups and report results to the MeeAtWork manager.
_Avoid_: Client, daemon, worker, runner

**Agent Mode**:
How the **Backup Agent** initiates **Backup Jobs**: `self` (on its own UTC schedule), `trigger` (on inbound **Triggers** from the manager), or `both`.
_Avoid_: Run mode, operation mode, execution mode

**Backup Command**:
The configured shell command executed by the **Backup Agent** to produce a backup archive for its **Project**.
_Avoid_: Dump script, producer, backup hook

**Pre-flight Check**:
The lightweight active-job query performed before a `self`-mode **Backup Job** to verify the MeeAtWork manager is reachable and no **Backup Job** is already active for the **Project**.
_Avoid_: Health check, ping, connectivity check

**Offline Policy**:
How the **Backup Agent** behaves when a **Pre-flight Check** finds the manager unreachable; currently `skip` (abort the scheduled run without executing the **Backup Command**).
_Avoid_: Fallback mode, disconnect behavior, retry policy

### Upstream MeeAtWork Protocol Terms

**Project**:
The top-level software initiative or self-hosted system managed in MeeAtWork that owns this **Backup Agent**.
_Avoid_: App, application, workspace

**Backup Job**:
A single backup execution tracked by MeeAtWork for a **Project** and **Storage Target**, progressing through `triggered` → `in_progress` → `success`, `failed`, or `rejected`.
_Avoid_: Backup run, backup task, backup event

**Storage Target**:
A configured backup destination in MeeAtWork of type `s3` or `local`.
_Avoid_: Storage backend, destination, repository

**Backup Key**:
The **Project**-scoped bearer token (`mw_...`) used by the **Backup Agent** to authenticate outbound API requests to the MeeAtWork manager.
_Avoid_: API key, app key, app token

**Trigger Token**:
The **Project**-scoped bearer token (`trig_...`) used by the **Backup Agent** to authenticate inbound **Trigger** requests from the MeeAtWork manager.
_Avoid_: Webhook secret, trigger key, command token

**Trigger**:
An inbound HTTP command from the MeeAtWork manager instructing the **Backup Agent** to start a **Backup Job** asynchronously.
_Avoid_: Start backup, webhook push

**Upload Grant**:
A short-lived, **Backup Job**-scoped presigned URL issued by MeeAtWork allowing the **Backup Agent** to upload an archive (or part) directly to an `s3` **Storage Target** without holding S3 credentials.
_Avoid_: Presigned URL, upload token, upload ticket

**Multipart Upload**:
A stateful, **Backup Job**-scoped upload session (`open` → `completed` or `aborted`) used to upload large archives to an `s3` **Storage Target** in independent parts.
_Avoid_: Chunked upload, resumable session, MPU
