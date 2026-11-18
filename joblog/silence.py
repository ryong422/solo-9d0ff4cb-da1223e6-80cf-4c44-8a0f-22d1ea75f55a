"""Per-job silence watches and the alerts derived from them.

The watch and alert tables live in the same SQLite database as ``job_logs``.
That is deliberate: every state change below runs inside one ``BEGIN
IMMEDIATE`` transaction, and a backup snapshot therefore captures logs and
alert state from the same committed version of the database.

Transactions
------------
``record_log``
    Inserts the log, closes every open alert for that job, and moves the watch
    baseline to the log's timestamp -- all in one commit.  A failure rolls the
    log back too, so there can be no log that was written but whose alert stayed
    open, and no alert that was closed for a log that was not committed.

``check``
    Reads the watch and the open alert, and if the deadline has passed opens at
    most one alert, again in one commit.  Concurrent/repeated checks serialise
    on SQLite's write lock and the partial unique index
    ``ux_job_alerts_one_open`` is the database-level backstop against a second
    open alert.

``register``
    Creates or replaces the watch for a job.  The deadline starts at the
    registration time; subsequent committed logs move it forward.  Registration
    never closes an existing alert -- only a newly committed log proves that
    collection has resumed.
"""

from __future__ import annotations

import sqlite3
import time
from datetime import datetime, timezone
from typing import Any, Callable

from .db import Database

ALERT_OPEN = "open"
ALERT_CLOSED = "closed"
ALERT_REASON = "log_silence"
ALERT_STATUSES = (ALERT_OPEN, ALERT_CLOSED)
# Ten years: far beyond any operationally meaningful silence window, while
# keeping the computed deadline inside datetime's representable range.
MAX_SILENCE_SECONDS = 10 * 365 * 24 * 60 * 60


class SilenceError(Exception):
    """Base class for expected silence-watch failures."""


class SilenceWatchNotFound(SilenceError):
    pass


class InvalidSilenceSeconds(SilenceError):
    pass


def iso_utc(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%S.%fZ"
    )


def parse_iso(stamp: str) -> float:
    return datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp()


def _alert_from_row(row: sqlite3.Row, prefix: str = "") -> dict[str, Any]:
    name = lambda column: f"{prefix}{column}"  # noqa: E731 - tiny local helper
    return {
        "id": row[name("id")],
        "job_id": row[name("job_id")],
        "status": row[name("status")],
        "reason": row[name("reason")],
        "silence_seconds": row[name("silence_seconds")],
        "baseline_at": row[name("baseline_at")],
        "deadline_at": row[name("deadline_at")],
        "opened_at": row[name("opened_at")],
        "closed_at": row[name("closed_at")],
        "last_log_id": row[name("last_log_id")],
        "closed_log_id": row[name("closed_log_id")],
    }


def _watch_from_row(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "job_id": row["job_id"],
        "silence_seconds": row["silence_seconds"],
        "registered_at": row["registered_at"],
        "baseline_at": row["baseline_at"],
        "deadline_at": row["deadline_at"],
        "last_log_id": row["last_log_id"],
        "updated_at": row["updated_at"],
    }


def _latest_log(conn: sqlite3.Connection, job_id: str) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT id, created_at FROM job_logs"
        " WHERE job_id = ? ORDER BY id DESC LIMIT 1",
        (job_id,),
    ).fetchone()


def _open_alert(conn: sqlite3.Connection, job_id: str) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM job_alerts WHERE job_id = ? AND status = 'open'"
        " ORDER BY id DESC LIMIT 1",
        (job_id,),
    ).fetchone()


class SilenceManager:
    def __init__(
        self, database: Database, *, clock: Callable[[], float] = time.time
    ) -> None:
        self.database = database
        self.clock = clock

    # -------------------------------------------------------------- register
    def register(self, job_id: str, silence_seconds: int) -> dict[str, Any]:
        if (
            isinstance(silence_seconds, bool)
            or not isinstance(silence_seconds, int)
            or silence_seconds <= 0
        ):
            raise InvalidSilenceSeconds("silence_seconds must be a positive integer")
        if silence_seconds > MAX_SILENCE_SECONDS:
            raise InvalidSilenceSeconds("silence_seconds is too large")

        now = float(self.clock())
        with self.database.writer() as conn:
            latest = _latest_log(conn, job_id)
            # "Registration or the latest log committed thereafter": if a log
            # slipped in between reading the clock and taking the write lock,
            # its commit time is the baseline.
            baseline_epoch = now
            if latest is not None:
                baseline_epoch = max(baseline_epoch, parse_iso(latest["created_at"]))
            baseline_at = iso_utc(baseline_epoch)
            deadline_epoch = baseline_epoch + silence_seconds
            deadline_at = iso_utc(deadline_epoch)
            conn.execute(
                "INSERT INTO silence_watches"
                " (job_id, silence_seconds, registered_at, baseline_at,"
                "  deadline_at, baseline_epoch, deadline_epoch, last_log_id,"
                "  updated_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
                " ON CONFLICT(job_id) DO UPDATE SET"
                "  silence_seconds=excluded.silence_seconds,"
                "  registered_at=excluded.registered_at,"
                "  baseline_at=excluded.baseline_at,"
                "  deadline_at=excluded.deadline_at,"
                "  baseline_epoch=excluded.baseline_epoch,"
                "  deadline_epoch=excluded.deadline_epoch,"
                "  last_log_id=excluded.last_log_id,"
                "  updated_at=excluded.updated_at",
                (
                    job_id,
                    silence_seconds,
                    iso_utc(now),
                    baseline_at,
                    deadline_at,
                    baseline_epoch,
                    deadline_epoch,
                    latest["id"] if latest is not None else None,
                    iso_utc(now),
                ),
            )
            row = self._watch_row(conn, job_id)
        return self._watch_view(row)

    def _watch_row(
        self, conn: sqlite3.Connection, job_id: str
    ) -> sqlite3.Row:
        row = conn.execute(
            "SELECT w.*,"
            " a.id AS alert_id, a.job_id AS alert_job_id,"
            " a.status AS alert_status, a.reason AS alert_reason,"
            " a.silence_seconds AS alert_silence_seconds,"
            " a.baseline_at AS alert_baseline_at,"
            " a.deadline_at AS alert_deadline_at,"
            " a.opened_at AS alert_opened_at,"
            " a.closed_at AS alert_closed_at,"
            " a.last_log_id AS alert_last_log_id,"
            " a.closed_log_id AS alert_closed_log_id"
            " FROM silence_watches w"
            " LEFT JOIN job_alerts a"
            "   ON a.job_id = w.job_id AND a.status = 'open'"
            " WHERE w.job_id = ?"
            " ORDER BY a.id DESC"
            " LIMIT 1",
            (job_id,),
        ).fetchone()
        if row is None:
            raise SilenceWatchNotFound(f"no silence watch for job {job_id!r}")
        return row

    def _watch_view(self, row: sqlite3.Row) -> dict[str, Any]:
        view = _watch_from_row(row)
        view["open_alert"] = (
            _alert_from_row(row, "alert_") if row["alert_id"] is not None else None
        )
        return view

    def get(self, job_id: str) -> dict[str, Any]:
        with self.database.reader() as conn:
            row = self._watch_row(conn, job_id)
        return self._watch_view(row)

    # ------------------------------------------------------------ append log
    def record_log(self, job_id: str, message: str) -> dict[str, Any]:
        """Commit a log and the resulting alert/watch state atomically."""
        now = float(self.clock())
        stamp = iso_utc(now)
        with self.database.writer() as conn:
            cur = conn.execute(
                "INSERT INTO job_logs (job_id, message, created_at)"
                " VALUES (?, ?, ?)",
                (job_id, message, stamp),
            )
            log_id = int(cur.lastrowid)
            # A committed log proves collection is alive: resolve the episode
            # and start a new deadline from this log.
            conn.execute(
                "UPDATE job_alerts SET status='closed', closed_at=?,"
                " closed_log_id=? WHERE job_id=? AND status='open'",
                (stamp, log_id, job_id),
            )
            watch = conn.execute(
                "SELECT silence_seconds, baseline_at FROM silence_watches"
                " WHERE job_id=?",
                (job_id,),
            ).fetchone()
            if watch is not None:
                # A committed log proves the job is not silent: close the
                # episode and start a fresh deadline from this log.  The clock
                # is read just before taking the write lock; if another log
                # committed in that window, never move the baseline backwards.
                baseline_epoch = max(now, parse_iso(watch["baseline_at"]))
                deadline_epoch = baseline_epoch + int(watch["silence_seconds"])
                conn.execute(
                    "UPDATE silence_watches SET baseline_at=?, deadline_at=?,"
                    " baseline_epoch=?, deadline_epoch=?, last_log_id=?,"
                    " updated_at=? WHERE job_id=?",
                    (
                        iso_utc(baseline_epoch),
                        iso_utc(deadline_epoch),
                        baseline_epoch,
                        deadline_epoch,
                        log_id,
                        stamp,
                        job_id,
                    ),
                )
            row = conn.execute(
                "SELECT id, job_id, message, created_at FROM job_logs"
                " WHERE id=?",
                (log_id,),
            ).fetchone()
        return dict(row)

    # ------------------------------------------------------------------ check
    def check(self, job_id: str) -> dict[str, Any]:
        """Evaluate one job and open at most one alert for the episode.

        ``BEGIN IMMEDIATE`` serialises checks against log appends, so normally
        the read and the conditional insert cannot interleave.  If a future
        writer manages to race us, the partial unique index rejects a second
        open alert; we then retry once and observe the winner's alert.
        """
        try:
            return self._check_once(job_id)
        except sqlite3.IntegrityError:
            return self._check_once(job_id)

    def _check_once(self, job_id: str) -> dict[str, Any]:
        now = float(self.clock())
        checked_at = iso_utc(now)
        with self.database.writer() as conn:
            watch = conn.execute(
                "SELECT * FROM silence_watches WHERE job_id=?", (job_id,)
            ).fetchone()
            if watch is None:
                raise SilenceWatchNotFound(f"no silence watch for job {job_id!r}")

            alert = _open_alert(conn, job_id)
            overdue = now >= float(watch["deadline_epoch"])
            alert_opened = False
            if overdue and alert is None:
                latest = _latest_log(conn, job_id)
                cur = conn.execute(
                    "INSERT INTO job_alerts"
                    " (job_id, status, reason, silence_seconds, baseline_at,"
                    "  deadline_at, opened_at, last_log_id)"
                    " VALUES (?, 'open', ?, ?, ?, ?, ?, ?)",
                    (
                        job_id,
                        ALERT_REASON,
                        watch["silence_seconds"],
                        watch["baseline_at"],
                        watch["deadline_at"],
                        checked_at,
                        latest["id"] if latest is not None else None,
                    ),
                )
                alert = conn.execute(
                    "SELECT * FROM job_alerts WHERE id=?", (cur.lastrowid,)
                ).fetchone()
                alert_opened = True

            latest = _latest_log(conn, job_id)
        return {
            "job_id": job_id,
            "checked_at": checked_at,
            "silence_seconds": watch["silence_seconds"],
            "baseline_at": watch["baseline_at"],
            "deadline_at": watch["deadline_at"],
            "overdue": overdue,
            "alert_opened": alert_opened,
            "alert": _alert_from_row(alert) if alert is not None else None,
            "latest_log_id": latest["id"] if latest is not None else None,
            "latest_log_at": latest["created_at"] if latest is not None else None,
        }

    # ---------------------------------------------------------------- queries
    def list_alerts(
        self,
        *,
        job_id: str | None = None,
        status: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[dict[str, Any]]:
        if status is not None and status not in ALERT_STATUSES:
            raise ValueError("status must be 'open' or 'closed'")
        sql = "SELECT * FROM job_alerts WHERE 1=1"
        params: list[Any] = []
        if job_id is not None:
            sql += " AND job_id = ?"
            params.append(job_id)
        if status is not None:
            sql += " AND status = ?"
            params.append(status)
        sql += " ORDER BY id DESC LIMIT ? OFFSET ?"
        params.extend([limit, offset])
        with self.database.reader() as conn:
            rows = conn.execute(sql, params).fetchall()
        return [_alert_from_row(row) for row in rows]
