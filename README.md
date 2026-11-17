# Job Log Service

FastAPI + SQLite service for an append-only job log with crash-safe backup and
verified restore.  All key flows are usable from the interactive docs at
`/docs`.

## Run

```bash
docker compose up --build
```

The API listens on `http://localhost:8000` (`JOBLOG_PORT` overrides the port),
docs at `http://localhost:8000/docs`.  State lives in the `joblog-data` volume:
source database `/data/joblogs/source.db`, backups `/data/backups`, restored
targets `/data/restores`.

Without Docker (Python 3.11+):

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
JOBLOG_DATA_DIR=./data uvicorn joblog.main:app --port 8000
```

## API

| Method | Path | Purpose |
| ------ | ---- | ------- |
| `POST` | `/logs` | Append a log entry; returns only after the commit is durable |
| `GET`  | `/logs` | Query committed logs (`job_id`, `after_id`, `limit`) |
| `POST` | `/backups` | Create, verify and publish a backup; returns its backup id |
| `GET`  | `/backups` | List published backups |
| `GET`  | `/backups/{id}` | Get one published backup (id, SHA-256s, snapshot row count) |
| `GET`  | `/backups/{id}/verify` | Re-check manifest, SHA-256 and SQLite integrity |
| `GET`  | `/backups/{id}/download` | Download the verified `.db` file |
| `POST` | `/backups/{id}/restore` | Restore into an independent target (`target_name`, `overwrite`) |
| `GET`  | `/restores/{target_name}/logs` | Read logs from a restored target (read-only) |
| `GET`  | `/coverage-policy` | Protected position, pending amount and auto-backup status |
| `PUT`  | `/coverage-policy` | Set the positive-integer threshold and enable automatic backups |
| `DELETE` | `/coverage-policy` | Disable automatic backups (protection progress is retained) |
| `GET`  | `/health` | Liveness/readiness |

## Automatic backup coverage policy

Duty engineers can let the service keep recoverable versions without starting
backups by hand.

1. `PUT /coverage-policy` with `{"threshold": 100}` — a positive integer.
2. Whenever at least `threshold` **committed but not yet verifiably backed-up**
   log rows exist, one backup runs on a background worker thread.
3. `GET /coverage-policy` reports the protected position
   (`protected_max_id`, `protected_row_count` — the highest point covered by a
   re-verifiable published backup), the current source tip, the
   `pending_count` (`current_max_id - protected_max_id`), whether an automatic
   backup is running, the last automatic backup id/timestamp and the last
   error.
4. `DELETE /coverage-policy` stops automatic triggering; the configured
   progress is kept and manual backups still advance it.

Guarantees:

* **Append requests never wait.** `POST /logs` only commits and wakes the
  worker; the backup happens afterwards in the background.
* **Single automatic backup at a time.** All triggers are funnelled onto one
  worker guarded by an in-process flag, so a burst of concurrent appends starts
  at most one automatic backup. Logs committed while that backup runs are
  measured again when it finishes; if they still reach the threshold, the next
  backup starts immediately (back-to-back until the backlog is cleared).
* **Only real snapshots advance protection.** The protected position is the
  highest `snapshot_max_id` among published backups whose files are
  re-verified from disk (manifest, SHA-256, SQLite integrity). A corrupt or
  incomplete publication is demoted to `failed` and contributes nothing, so it
  can never masquerade as protection. Successful **manual** backups count as
  coverage too.
* **Failures and restarts do not erase the pending amount.** The threshold and
  protection progress are stored in the source database (`backup_policy`
  table). A failed automatic backup leaves the protected position untouched
  (the error is visible on `GET /coverage-policy` and a periodic worker sweep
  retries even without a new append, as does the next append/trigger); on
  startup the service recomputes protection from verifiable backups and
  resumes automatically if the threshold is already met.
* **Strict threshold semantics.** A backup is owed once
  `pending_count >= threshold`; fewer unprotected rows simply wait for the
  next threshold crossing, a threshold reconfiguration, or a restart.

### Typical flow (`/docs` order)

1. `POST /logs` a few entries.
2. `POST /backups` — the response contains the published `id`, the database
   SHA-256 and the manifest SHA-256.
3. `POST /logs` more entries (they must not appear in the backup).
4. `GET /backups/{id}/verify` — confirms the manifest still matches.
5. `POST /backups/{id}/restore` with `{"target_name": "incident-2026.db"}`.
6. `GET /restores/incident-2026.db/logs` — shows the logs committed before the
   backup and none appended afterwards.

## Guarantees and how they are achieved

* **Consistent snapshot under concurrent appends.**  A backup opens a
  read-only connection, starts a read transaction (`BEGIN` + a `SELECT`, which
  pins one committed WAL snapshot) and copies with SQLite's online-backup API.
  Writers keep appending on `BEGIN IMMEDIATE` transactions; rows committed
  after the snapshot are excluded, rows committed before are included.  The
  copy's `COUNT(*)`/`MAX(id)` are cross-checked against the frozen snapshot.
* **Backup id published only after verification.**  The copy is staged under
  `backups/.staging/`, checked with `PRAGMA integrity_check`, a
  `manifest.json` with SHA-256 digests is written, and the whole directory is
  re-verified from disk.  Only then is it atomically renamed to
  `backups/<id>` and the database row flipped to `ready`.  The API only ever
  exposes `ready` backups.
* **Interruption / restart safety.**  A backup row is inserted as `staging`
  before any copying.  Startup runs `recover_incomplete()`: staging directories
  are deleted, non-`ready` rows become `failed`, and `ready` rows whose files
  vanished are demoted to `failed`.  A partial or interrupted backup can never
  be listed, downloaded or restored.
* **Published backups are immutable.**  Backup files are made read-only
  (`0444`), stored outside the source database, and never touched by later
  appends.  The source is a normal WAL database and stays writable.
* **Verified restore.**  `POST /backups/{id}/restore` re-verifies the manifest
  hash, the database hash and `integrity_check` *before* touching the target.
  The restored copy is prepared and hashed in a private temp directory, then
  renamed into place.  An existing target (when `overwrite=true`) is moved
  aside first and put back on any failure, so the previous target survives
  bit-for-bit.
* **Independent target.**  Restore writes a separate database file under
  `/data/restores`; later appends to the source and later writes to the target
  are isolated from each other.  The restore endpoint never opens the source
  for writing.

## Tests

```bash
pip install -r requirements.txt pytest httpx
python -m pytest
```

The suite covers concurrent appends during a backup, frozen-snapshot
behaviour, immutable published backups, independent restore, corrupt-backup
restore with the target preserved, interrupted backups after restart,
`ready`-row demotion, backup failure, restart persistence and `/docs`.

`tests/test_coverage_policy.py` additionally covers the coverage policy:
threshold validation, threshold-triggered background backups with non-blocking
appends, single-flight automatic backups under concurrent triggers,
back-to-back backups for logs added while a backup runs, manual backups
advancing protection, failed backups retaining the pending amount and
retrying, the pending amount surviving a full process restart with automatic
resume, corrupt published backups being denied protection progress, disabling
the policy, and coexistence with verify/restore/manual backup.

## Notes / limits

* The service is a single process.  `recover_incomplete()` assumes it is the
  only writer to the backup directory at startup; do not run several API
  instances against the same `/data` volume.
* Backup files are hash-checked on every verify/download/restore, which is
  O(backup size).  Fine for job-log volumes; for very large databases this
  should be cached.
* Restore takes an explicit `target_name` (a filename under `/data/restores`);
  absolute host paths are deliberately not accepted through the API.
