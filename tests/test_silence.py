import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from joblog.backup import BackupManager
from joblog.db import Database
from joblog.main import create_app


class FakeClock:
    def __init__(self, start: float = 1_800_000_000.0):
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class SteppingClock:
    """Thread-safe clock that advances one second per call.

    Lets an interleaving stress test traverse deadlines without sleeping.
    """

    def __init__(self, start: float = 1_800_000_000.0):
        self._lock = threading.Lock()
        self.now = start

    def __call__(self) -> float:
        with self._lock:
            self.now += 1.0
            return self.now


@pytest.fixture()
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture()
def env(tmp_path: Path, clock: FakeClock):
    app = create_app(data_dir=tmp_path, clock=clock)
    client = TestClient(app)
    with client:
        yield {
            "app": app,
            "client": client,
            "root": tmp_path,
            "db": app.state.database,
            "manager": app.state.manager,
            "silences": app.state.silences,
            "restores": app.state.restore_dir,
            "clock": clock,
        }


def append(client: TestClient, job_id: str, message: str = "msg") -> dict:
    response = client.post("/logs", json={"job_id": job_id, "message": message})
    assert response.status_code == 201, response.text
    return response.json()


def register(client: TestClient, job_id: str, seconds: int) -> dict:
    response = client.post(f"/jobs/{job_id}/silence", json={"silence_seconds": seconds})
    assert response.status_code == 200, response.text
    return response.json()


def check(client: TestClient, job_id: str) -> dict:
    response = client.post(f"/jobs/{job_id}/silence/check")
    assert response.status_code == 200, response.text
    return response.json()


def alerts(client: TestClient, **params) -> list[dict]:
    response = client.get("/alerts", params=params)
    assert response.status_code == 200, response.text
    return response.json()["items"]


def test_registration_starts_deadline_and_latest_log_resets_it(env):
    client, clock = env["client"], env["clock"]
    append(client, "job-a", "old log")
    clock.advance(100)

    watch = register(client, "job-a", 10)
    # The deadline starts at registration, not at the older log.
    assert watch["baseline_at"] == "2027-01-15T08:01:40.000000Z"
    assert watch["deadline_at"] == "2027-01-15T08:01:50.000000Z"
    assert watch["last_log_id"] == 1

    clock.advance(9)
    result = check(client, "job-a")
    assert result["overdue"] is False
    assert result["alert"] is None
    assert result["alert_opened"] is False

    clock.advance(1)  # exactly at the deadline
    result = check(client, "job-a")
    assert result["overdue"] is True
    assert result["alert_opened"] is True
    assert result["alert"]["status"] == "open"
    assert result["alert"]["deadline_at"] == watch["deadline_at"]

    # A later committed log closes the alert and moves the deadline forward.
    clock.advance(1)
    log = append(client, "job-a", "recovered")
    watch = client.get("/jobs/job-a/silence").json()
    assert watch["baseline_at"] == log["created_at"]
    assert watch["deadline_at"] == "2027-01-15T08:02:01.000000Z"
    assert watch["open_alert"] is None

    closed = alerts(client, job_id="job-a")
    assert len(closed) == 1
    assert closed[0]["status"] == "closed"
    assert closed[0]["closed_log_id"] == log["id"]
    assert closed[0]["closed_at"] == log["created_at"]

    # After the reset deadline a new silence episode may open a new alert.
    clock.advance(12)
    result = check(client, "job-a")
    assert result["alert_opened"] is True
    assert result["alert"]["id"] == 2
    assert len(alerts(client, job_id="job-a")) == 2


def test_repeated_and_concurrent_checks_open_exactly_one_alert(env):
    client, clock = env["client"], env["clock"]
    register(client, "job-a", 5)
    clock.advance(6)

    def run_check(_: int) -> dict:
        return env["silences"].check("job-a")

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(run_check, range(16)))

    assert sum(1 for r in results if r["alert_opened"]) == 1
    assert {r["alert"]["id"] for r in results} == {1}
    assert len(alerts(client, job_id="job-a")) == 1

    # Repeated checks against the same open episode are idempotent.
    first = check(client, "job-a")
    second = check(client, "job-a")
    assert first["alert_opened"] is False
    assert second["alert_opened"] is False
    assert first["alert"]["id"] == second["alert"]["id"] == 1
    assert len(alerts(client)) == 1
    assert client.get("/alerts/open").json()["items"][0]["id"] == 1


def test_checks_are_isolated_per_job(env):
    client, clock = env["client"], env["clock"]
    register(client, "job-a", 10)
    register(client, "job-b", 100)
    clock.advance(11)

    assert check(client, "job-a")["alert_opened"] is True
    result = check(client, "job-b")
    assert result["alert_opened"] is False
    assert result["overdue"] is False
    assert [a["job_id"] for a in alerts(client, status="open")] == ["job-a"]


@pytest.mark.parametrize("seconds", [0, -1, 1.5, "5", True, None])
def test_registration_requires_a_positive_integer(env, seconds):
    response = env["client"].post(
        "/jobs/job-a/silence", json={"silence_seconds": seconds}
    )
    assert response.status_code == 422, response.text
    assert env["client"].get("/jobs/job-a/silence").status_code == 404


def test_check_and_get_unknown_job_return_404(env):
    client = env["client"]
    assert client.post("/jobs/missing/silence/check").status_code == 404
    assert client.get("/jobs/missing/silence").status_code == 404
    assert alerts(client) == []


def test_registration_replaces_the_watch_without_closing_an_alert(env):
    client, clock = env["client"], env["clock"]
    register(client, "job-a", 5)
    clock.advance(6)
    assert check(client, "job-a")["alert_opened"] is True

    watch = register(client, "job-a", 60)
    assert watch["silence_seconds"] == 60
    assert watch["open_alert"]["id"] == 1
    # Re-registration changes the deadline but cannot manufacture a new alert.
    assert check(client, "job-a")["alert_opened"] is False

    clock.advance(61)
    assert check(client, "job-a")["alert_opened"] is False
    assert len(alerts(client, job_id="job-a")) == 1


def test_failed_log_append_rolls_back_log_and_alert_close(env):
    client, clock, db = env["client"], env["clock"], env["db"]
    append(client, "job-a", "only")
    register(client, "job-a", 5)
    clock.advance(6)
    assert check(client, "job-a")["alert_opened"] is True

    # Make the alert-close step fail after the log insert has already executed.
    with db.writer() as conn:
        conn.execute(
            "CREATE TRIGGER fail_close BEFORE UPDATE ON job_alerts"
            " WHEN old.status = 'open'"
            " BEGIN SELECT RAISE(ABORT, 'simulated close failure'); END"
        )

    with pytest.raises(sqlite3.IntegrityError):
        env["silences"].record_log("job-a", "must-not-persist")

    with db.reader() as conn:
        log_count = conn.execute(
            "SELECT COUNT(*) FROM job_logs WHERE job_id='job-a'"
        ).fetchone()[0]
        open_alerts = conn.execute(
            "SELECT COUNT(*) FROM job_alerts WHERE job_id='job-a' AND status='open'"
        ).fetchone()[0]
    assert log_count == 1
    assert open_alerts == 1
    # The watch deadline was not reset either: everything rolled back together.
    assert client.get("/jobs/job-a/silence").json()["deadline_at"] == (
        "2027-01-15T08:00:05.000000Z"
    )

    with db.writer() as conn:
        conn.execute("DROP TRIGGER fail_close")

    append(client, "job-a", "after-failure")
    assert client.get("/alerts/open").json()["items"] == []
    assert alerts(client, status="closed")[0]["closed_log_id"] == 2


def test_failed_check_leaves_no_alert(env):
    client, clock, db = env["client"], env["clock"], env["db"]
    register(client, "job-a", 5)
    clock.advance(6)

    with db.writer() as conn:
        conn.execute(
            "CREATE TRIGGER fail_open BEFORE INSERT ON job_alerts"
            " BEGIN SELECT RAISE(ABORT, 'simulated open failure'); END"
        )

    with pytest.raises(sqlite3.IntegrityError):
        env["silences"].check("job-a")
    assert alerts(client) == []
    assert client.get("/alerts/open").json()["items"] == []

    with db.writer() as conn:
        conn.execute("DROP TRIGGER fail_open")

    result = check(client, "job-a")
    assert result["alert_opened"] is True
    assert len(alerts(client)) == 1


def test_backup_and_restore_capture_alerts_from_the_same_committed_state(env):
    client, clock = env["client"], env["clock"]
    clock_advance = clock.advance
    append(client, "job-a", "a1")
    append(client, "job-b", "b1")
    register(client, "job-a", 10)
    register(client, "job-b", 10)
    clock_advance(11)
    assert check(client, "job-a")["alert_opened"] is True
    assert check(client, "job-b")["alert_opened"] is True

    backup = client.post("/backups")
    assert backup.status_code == 201, backup.text
    backup_id = backup.json()["id"]

    # Move the live database on: job-a recovers, job-b stays silent.
    clock_advance(1)
    append(client, "job-a", "a2")
    assert [a["job_id"] for a in client.get("/alerts/open").json()["items"]] == [
        "job-b"
    ]

    restored = client.post(
        f"/backups/{backup_id}/restore", json={"target_name": "alerts-at-backup.db"}
    )
    assert restored.status_code == 200, restored.text
    assert restored.json()["row_count"] == 2

    restored_alerts = client.get("/restores/alerts-at-backup.db/alerts").json()
    assert restored_alerts["alert_table"] is True
    assert [(a["job_id"], a["status"]) for a in restored_alerts["items"]] == [
        ("job-b", "open"),
        ("job-a", "open"),
    ]
    assert [a["job_id"] for a in restored_alerts["items"]] == ["job-b", "job-a"]
    assert [a["opened_at"] for a in restored_alerts["items"]] == [
        "2027-01-15T08:00:11.000000Z",
        "2027-01-15T08:00:11.000000Z",
    ]
    # Historically the audit shows exactly the state at snapshot time.
    assert all(a["closed_log_id"] is None for a in restored_alerts["items"])

    # Logs and alerts in the restored target agree with each other.
    logs = client.get("/restores/alerts-at-backup.db/logs").json()["items"]
    for alert in restored_alerts["items"]:
        job_logs = [item for item in logs if item["job_id"] == alert["job_id"]]
        assert alert["last_log_id"] == max(item["id"] for item in job_logs)
        assert alert["deadline_at"] == "2027-01-15T08:00:10.000000Z"

    # Filtering works on the audit endpoint.
    only_b = client.get(
        "/restores/alerts-at-backup.db/alerts",
        params={"job_id": "job-b", "status": "open"},
    ).json()
    assert [a["job_id"] for a in only_b["items"]] == ["job-b"]


def test_backup_interleaved_with_append_keeps_snapshot_consistent(env):
    client, clock, manager = env["client"], env["clock"], env["manager"]
    append(client, "job-a", "a1")
    register(client, "job-a", 10)
    clock.advance(11)
    assert check(client, "job-a")["alert_opened"] is True

    def append_after_freeze():
        # Runs after the backup read transaction fixed its snapshot.
        env["silences"].record_log("job-a", "a2-during-backup")

    result = manager.create(after_freeze=append_after_freeze)
    assert result.snapshot_row_count == 1

    restored = client.post(
        f"/backups/{result.id}/restore", json={"target_name": "mid-flight.db"}
    )
    assert restored.status_code == 200, restored.text
    assert restored.json()["row_count"] == 1

    logs = client.get("/restores/mid-flight.db/logs").json()["items"]
    restored_alerts = client.get("/restores/mid-flight.db/alerts").json()["items"]
    assert [item["message"] for item in logs] == ["a1"]
    assert len(restored_alerts) == 1
    assert restored_alerts[0]["status"] == "open"
    assert restored_alerts[0]["last_log_id"] == logs[0]["id"]
    assert restored_alerts[0]["closed_log_id"] is None

    # The live database did process both the log and the close atomically.
    assert client.get("/alerts/open").json()["items"] == []
    live_alerts = alerts(client, job_id="job-a")
    assert len(live_alerts) == 1
    assert live_alerts[0]["status"] == "closed"
    assert live_alerts[0]["closed_log_id"] == 2


def test_interleaved_checks_logs_and_backups_hold_the_invariants(tmp_path: Path):
    """Stress the ordering rules with real threads, without sleeping.

    Workers append logs, run checks and take backups concurrently.  Afterwards:
    every closed alert was closed by a committed log of the same job with a
    greater id, no job has an open alert once it logged again, and each restored
    snapshot is internally consistent -- every open alert in it refers to the
    latest log of its job in that same snapshot.
    """
    clock = SteppingClock()
    app = create_app(data_dir=tmp_path, clock=clock)
    jobs = ["job-0", "job-1", "job-2"]
    errors: list[BaseException] = []
    workers = [("log", n) for n in range(3)] + [("check", n) for n in range(2)]
    workers.append(("backup", 0))
    barrier = threading.Barrier(len(workers) + 1)

    with TestClient(app) as client:
        for job in jobs:
            register(client, job, 3)

        def worker(kind: str, n: int) -> None:
            try:
                barrier.wait()
                for i in range(10):
                    job = jobs[(n + i) % len(jobs)]
                    if kind == "log":
                        append(client, job, f"{n}-{i}")
                    elif kind == "check":
                        check(client, job)
                    else:
                        assert client.post("/backups").status_code == 201
            except BaseException as exc:  # pragma: no cover - surfaced below
                errors.append(exc)

        threads = [
            threading.Thread(target=worker, args=(kind, n)) for kind, n in workers
        ]
        for thread in threads:
            thread.start()
        barrier.wait()
        for thread in threads:
            thread.join()
        assert not errors, errors

        # One more log per job leaves no open alert behind.
        for job in jobs:
            append(client, job, "settle")
        assert client.get("/alerts/open").json()["items"] == []

        all_alerts = alerts(client, limit=1000)
        assert all_alerts
        with app.state.database.reader() as conn:
            for job in jobs:
                job_alerts = [a for a in all_alerts if a["job_id"] == job]
                assert job_alerts
                for alert in job_alerts:
                    assert alert["status"] == "closed"
                    closer = conn.execute(
                        "SELECT job_id, id FROM job_logs WHERE id=?",
                        (alert["closed_log_id"],),
                    ).fetchone()
                    assert closer is not None and closer["job_id"] == job
                    assert alert["closed_log_id"] > (alert["last_log_id"] or 0)

        # Every published backup still verifies; each restored snapshot has
        # alerts and logs from the same committed state.
        backups = client.get("/backups", params={"limit": 1000}).json()["items"]
        assert backups
        for index, backup in enumerate(backups[:3]):
            assert client.get(f"/backups/{backup['id']}/verify").json()["verified"]
            target = f"stress-{index}.db"
            restored = client.post(
                f"/backups/{backup['id']}/restore", json={"target_name": target}
            )
            assert restored.status_code == 200, restored.text
            snapshot_logs = client.get(
                f"/restores/{target}/logs", params={"limit": 1000}
            ).json()["items"]
            snapshot_alerts = client.get(f"/restores/{target}/alerts").json()["items"]
            assert [a["id"] for a in snapshot_alerts] == sorted(
                (a["id"] for a in snapshot_alerts), reverse=True
            )
            open_per_job: dict[str, int] = {}
            for alert in snapshot_alerts:
                if alert["status"] != "open":
                    continue
                open_per_job[alert["job_id"]] = (
                    open_per_job.get(alert["job_id"], 0) + 1
                )
                job_logs = [x for x in snapshot_logs if x["job_id"] == alert["job_id"]]
                assert job_logs
                assert alert["last_log_id"] == max(x["id"] for x in job_logs)
                assert alert["closed_log_id"] is None
            assert all(count == 1 for count in open_per_job.values())


def test_open_and_closed_alerts_survive_restart(env, clock):
    client, root = env["client"], env["root"]
    append(client, "job-a", "a1")
    append(client, "job-b", "b1")
    register(client, "job-a", 5)
    register(client, "job-b", 5)
    clock.advance(6)
    check(client, "job-a")
    check(client, "job-b")
    append(client, "job-b", "b2")  # closes job-b's alert

    restarted = create_app(data_dir=root, clock=clock)
    with TestClient(restarted) as client2:
        all_items = alerts(client2)
        assert [(a["job_id"], a["status"]) for a in all_items] == [
            ("job-b", "closed"),
            ("job-a", "open"),
        ], all_items
        assert [a["job_id"] for a in client2.get("/alerts/open").json()["items"]] == [
            "job-a"
        ]

        # The watch deadline survived too: repeated checks stay idempotent.
        result = check(client2, "job-a")
        assert result["alert_opened"] is False
        assert result["alert"]["id"] == 1
        assert len(alerts(client2)) == 2

        clock.advance(10)
        # job-b's closed alert is a finished episode; its deadline has passed
        # again, so a new episode opens and is closed by the next log.
        result = check(client2, "job-b")
        assert result["alert_opened"] is True
        assert result["alert"]["id"] == 3
        append(client2, "job-b", "b3")
        assert [a["job_id"] for a in client2.get("/alerts/open").json()["items"]] == [
            "job-a"
        ]
        assert alerts(client2, job_id="job-b")[0]["closed_log_id"] == 4
        assert len(alerts(client2)) == 3


def _legacy_schema() -> str:
    """The pre-alert schema: logs and backup bookkeeping only."""
    return """
    CREATE TABLE job_logs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        job_id TEXT NOT NULL,
        message TEXT NOT NULL,
        created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
    );
    CREATE TABLE backups (
        id TEXT PRIMARY KEY,
        status TEXT NOT NULL CHECK (status IN ('staging','ready','failed')),
        root TEXT NOT NULL,
        snapshot_count INTEGER,
        snapshot_max_id INTEGER,
        db_file TEXT NOT NULL,
        db_sha256 TEXT NOT NULL,
        manifest_sha256 TEXT NOT NULL,
        failure_reason TEXT,
        created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
        completed_at TEXT
    );
    """


def test_restore_of_legacy_backup_returns_empty_alerts_and_keeps_logs(env, tmp_path):
    client, db = env["client"], env["db"]

    legacy_path = tmp_path / "legacy-source.db"
    with sqlite3.connect(legacy_path) as conn:
        conn.executescript(_legacy_schema())
        conn.execute(
            "INSERT INTO job_logs (job_id, message) VALUES ('legacy-job', 'old-a')"
        )
        conn.execute(
            "INSERT INTO job_logs (job_id, message) VALUES ('legacy-job', 'old-b')"
        )

    # Create a real, verified backup of the legacy database in the service's
    # own backups directory so the live service can verify and restore it.
    legacy_backups = env["root"] / "backups"
    legacy_manager = BackupManager(Database(legacy_path), legacy_backups)
    legacy_manager.ensure_dirs()
    created = legacy_manager.create()

    # Publish that backup's bookkeeping row into the live database so the live
    # service can verify and restore it like any other backup.
    with sqlite3.connect(legacy_path) as conn:
        conn.row_factory = sqlite3.Row
        row = dict(
            conn.execute("SELECT * FROM backups WHERE id=?", (created.id,)).fetchone()
        )
    with db.writer() as conn:
        columns = ", ".join(row)
        placeholders = ", ".join("?" for _ in row)
        conn.execute(
            f"INSERT INTO backups ({columns}) VALUES ({placeholders})",
            tuple(row.values()),
        )
    assert client.get(f"/backups/{created.id}/verify").json()["verified"] is True

    restored = client.post(
        f"/backups/{created.id}/restore", json={"target_name": "legacy.db"}
    )
    assert restored.status_code == 200, restored.text
    assert restored.json()["row_count"] == 2

    logs = client.get("/restores/legacy.db/logs").json()
    assert [item["message"] for item in logs["items"]] == ["old-a", "old-b"]

    restored_alerts = client.get("/restores/legacy.db/alerts")
    assert restored_alerts.status_code == 200, restored_alerts.text
    assert restored_alerts.json() == {
        "target_name": "legacy.db",
        "items": [],
        "alert_table": False,
    }


def test_existing_source_db_is_migrated_in_place_and_keeps_logs(tmp_path, clock):
    """Startup adds the alert tables to a pre-alert source database."""
    root = tmp_path
    db_file = root / "joblogs" / "source.db"
    db_file.parent.mkdir(parents=True)
    with sqlite3.connect(db_file) as conn:
        conn.executescript(_legacy_schema())
        conn.execute("INSERT INTO job_logs (job_id, message) VALUES ('old', 'kept')")

    app = create_app(data_dir=root, clock=clock)
    with TestClient(app) as client:
        logs = client.get("/logs").json()["items"]
        assert [item["message"] for item in logs] == ["kept"]
        assert client.get("/alerts").json()["items"] == []
        assert register(client, "old", 5)["silence_seconds"] == 5
        clock.advance(6)
        assert check(client, "old")["alert_opened"] is True
        # The pre-migration log is the alert's last log.
        assert alerts(client)[0]["last_log_id"] == 1


def test_docs_and_openapi_expose_alert_workflow(env):
    client = env["client"]
    assert client.get("/docs").status_code == 200
    schema = client.get("/openapi.json").json()
    for path in (
        "/jobs/{job_id}/silence",
        "/jobs/{job_id}/silence/check",
        "/alerts",
        "/alerts/open",
        "/restores/{target_name}/alerts",
    ):
        assert path in schema["paths"], path
    assert set(schema["paths"]["/jobs/{job_id}/silence"]) == {"get", "post"}
    assert "post" in schema["paths"]["/jobs/{job_id}/silence/check"]
    assert client.get("/health").json()["alerts_ready"] is True
