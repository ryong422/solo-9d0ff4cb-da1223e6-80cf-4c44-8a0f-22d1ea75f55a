# Job Log Service

FastAPI + SQLite service for an append-only job log with per-job silence
alerts, crash-safe backup and verified restore.  All key flows are usable from
the interactive docs at `/docs`.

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
| `POST` | `/jobs/{job_id}/silence` | Register/replace the job's silence window (positive integer seconds) |
| `GET`  | `/jobs/{job_id}/silence` | Read the watch and its open alert, if any |
| `POST` | `/jobs/{job_id}/silence/check` | Check for silence; opens at most one alert per episode |
| `GET`  | `/alerts` | List alerts (`job_id`, `status=open`/`closed`, `limit`, `offset`) |
| `GET`  | `/alerts/open` | List currently open alerts |
| `POST` | `/backups` | Create, verify and publish a backup; returns its backup id |
| `GET`  | `/backups` | List published backups |
| `GET`  | `/backups/{id}` | Get one published backup (id, SHA-256s, snapshot row count) |
| `GET`  | `/backups/{id}/verify` | Re-check manifest, SHA-256 and SQLite integrity |
| `GET`  | `/backups/{id}/download` | Download the verified `.db` file |
| `POST` | `/backups/{id}/restore` | Restore into an independent target (`target_name`, `overwrite`) |
| `GET`  | `/restores/{target_name}/logs` | Read logs from a restored target (read-only) |
| `GET`  | `/restores/{target_name}/alerts` | Read alerts as of the backup (read-only) |
| `GET`  | `/health` | Liveness/readiness |

### Silence alerts

A watch is registered with a **positive integer** `silence_seconds`.  The
deadline starts at registration, or at the commit time of the latest log
committed after registration.  Calling `POST /jobs/{job_id}/silence/check`
after the deadline opens exactly one alert; repeated or concurrent checks
return the already-open alert with `alert_opened: false`.  A newly committed
log for that job closes its open alert and resets the deadline in the same
transaction as the log insert.  Alerts are kept (open and closed) for audit,
and survive restart.  Backups include the alert tables, so a restored target
shows the alert state at the moment of the snapshot.  A backup made before
alert support restores with `alert_table: false` and an empty alert list while
its logs remain readable.

### Typical flow (`/docs` order)

1. `POST /logs` a few entries.
2. `POST /jobs/{job_id}/silence` with, say, `{"silence_seconds": 300}`.
3. Wait past the deadline and `POST /jobs/{job_id}/silence/check`; repeat to
   see that no second alert is opened.
4. `POST /logs` for that job; the open alert is closed and the deadline reset.
5. `POST /backups` — the response contains the published `id`, the database
   SHA-256 and the manifest SHA-256.
6. `POST /logs` more entries (they must not appear in the backup).
7. `GET /backups/{id}/verify` — confirms the manifest still matches.
8. `POST /backups/{id}/restore` with `{"target_name": "incident-2026.db"}`.
9. `GET /restores/incident-2026.db/logs` and
   `GET /restores/incident-2026.db/alerts` — show exactly the logs and alert
   state committed before the backup, and nothing appended afterwards.

## Guarantees and how they are achieved

* **Logs, alert state and the backup come from one committed state.**  The
  `silence_watches` and `job_alerts` tables live in the same SQLite database as
  `job_logs`, and every mutation runs in a single `BEGIN IMMEDIATE`
  transaction.  `POST /logs` inserts the log, closes the job's open alert and
  resets the watch in one commit; a failure rolls back all of it, so there is
  never a stored log whose alert stayed open, nor a closed alert for a log that
  was not written.  `check` reads and conditionally inserts in one commit, and
  the partial unique index `ux_job_alerts_one_open` (`WHERE status='open'`)
  prevents a second open alert per job at the database level.  Backups snapshot
  exactly one committed state, so logs and alert history always agree.
* **At most one alert per silence episode.**  A check opens an alert only if
  none is open for the job, and closing happens only through a newly committed
  log; re-registering a watch changes the window but never manufactures or
  closes an alert.  Re-checking after an alert is open returns it with
  `alert_opened: false`.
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
`ready`-row demotion, backup failure, restart persistence, `/docs`, silence
registration and deadline reset, repeated/concurrent checks opening a single
alert, rollback of a failed append or check, alert close on the next log,
alert state across restart, alert-aware restore, legacy backups without alert
tables, and an interleaved append/check/backup stress run.

## Notes / limits

* Checks are pull-based: the service opens alerts when
  `POST /jobs/{job_id}/silence/check` (or any scheduler calling it) runs after
  a deadline.  There is no background scheduler in this service; wire the
  endpoint to your existing cron/monitoring.
* The deadline uses the service clock; register and check with the same clock
  source (the process clock by default) for predictable results.
* The service is a single process.  `recover_incomplete()` assumes it is the
  only writer to the backup directory at startup; do not run several API
  instances against the same `/data` volume.
* Backup files are hash-checked on every verify/download/restore, which is
  O(backup size).  Fine for job-log volumes; for very large databases this
  should be cached.
* Restore takes an explicit `target_name` (a filename under `/data/restores`);
  absolute host paths are deliberately not accepted through the API.
