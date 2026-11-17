"""Tests for the threshold-driven automatic backup coverage policy."""

from __future__ import annotations

import threading
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from joblog.main import create_app


@pytest.fixture()
def env(tmp_path: Path):
    app = create_app(data_dir=tmp_path)
    client = TestClient(app)
    with client:
        yield {
            "app": app,
            "client": client,
            "root": tmp_path,
            "db": app.state.database,
            "manager": app.state.manager,
            "policy": app.state.policy,
            "restores": app.state.restore_dir,
        }


def append(client: TestClient, job_id: str, message: str) -> dict:
    response = client.post("/logs", json={"job_id": job_id, "message": message})
    assert response.status_code == 201, response.text
    return response.json()


def wait_until(predicate, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError("condition not met before timeout")


def get_policy(client: TestClient) -> dict:
    response = client.get("/coverage-policy")
    assert response.status_code == 200, response.text
    return response.json()


def test_policy_disabled_by_default_and_threshold_validated(env):
    client = env["client"]
    view = get_policy(client)
    assert view["enabled"] is False
    assert view["threshold"] is None
    assert view["protected_max_id"] == 0
    assert view["pending_count"] == 0
    assert view["auto_backup_running"] is False

    for bad in (0, -1, "x", 1.5):
        response = client.put("/coverage-policy", json={"threshold": bad})
        assert response.status_code == 422, (bad, response.text)


def test_automatic_backup_triggers_at_threshold_and_append_is_async(env):
    client = env["client"]
    response = client.put("/coverage-policy", json={"threshold": 3})
    assert response.status_code == 200
    assert response.json()["enabled"] is True

    # Below threshold: nothing happens.
    append(client, "job-a", "m1")
    append(client, "job-a", "m2")
    time.sleep(0.2)
    assert client.get("/backups").json()["items"] == []
    view = get_policy(client)
    assert view["pending_count"] == 2
    assert view["protected_max_id"] == 0

    # The third append crosses the threshold and must return immediately; the
    # backup happens in the background (worker picks it up asynchronously).
    start = time.monotonic()
    append(client, "job-a", "m3")
    assert time.monotonic() - start < 2.0

    wait_until(lambda: len(client.get("/backups").json()["items"]) == 1)
    view = get_policy(client)
    assert view["pending_count"] == 0
    assert view["protected_max_id"] == 3
    assert view["protected_row_count"] == 3
    assert view["last_auto_backup_id"] == client.get("/backups").json()["items"][0]["id"]
    assert view["auto_backup_running"] is False


def test_manual_backup_also_advances_protection(env):
    client = env["client"]
    for i in range(2):
        append(client, "job-a", f"m{i}")
    response = client.post("/backups")
    assert response.status_code == 201
    view = get_policy(client)
    assert view["protected_max_id"] == 2
    assert view["protected_row_count"] == 2
    assert view["pending_count"] == 0


def test_concurrent_triggers_start_only_one_automatic_backup(env):
    client = env["client"]
    policy = env["policy"]
    manager = env["manager"]
    entered = threading.Event()
    release = threading.Event()
    calls = {"n": 0}
    lock = threading.Lock()
    original_create = manager.create

    def gated_create(*args, **kwargs):
        with lock:
            calls["n"] += 1
        entered.set()
        assert release.wait(timeout=10)
        return original_create(*args, **kwargs)

    manager.create = gated_create  # type: ignore[method-assign]
    try:
        client.put("/coverage-policy", json={"threshold": 1})
        for i in range(5):
            append(client, "job-a", f"m{i}")
        assert entered.wait(timeout=5)
        # While the single automatic backup is in flight, more triggers must
        # not start a second one.
        for _ in range(5):
            policy.request_backup()
        time.sleep(0.2)
        assert calls["n"] == 1
        view = get_policy(client)
        assert view["auto_backup_running"] is True
        release.set()
        wait_until(lambda: calls["n"] == 1 and not get_policy(client)["auto_backup_running"])
        # Still only one backup was ever started while the gate was active.
        assert calls["n"] == 1
    finally:
        release.set()
        wait_until(lambda: not get_policy(client)["auto_backup_running"])
        manager.create = original_create  # type: ignore[method-assign]

    # The one gated backup already covered every committed row, so the pending
    # amount is zero and no further automatic backup is owed.
    view = get_policy(client)
    assert view["pending_count"] == 0
    assert view["protected_max_id"] == 5
    assert len(client.get("/backups").json()["items"]) == 1


def test_back_to_back_backups_cover_logs_added_during_running_backup(env):
    client = env["client"]
    manager = env["manager"]
    client.put("/coverage-policy", json={"threshold": 2})
    append(client, "job-a", "m1")
    append(client, "job-a", "m2")

    hook_fired = threading.Event()

    def append_during_backup():
        # Runs inside create() once the snapshot is frozen: these two rows are
        # committed while the first automatic backup is copying. One-shot: the
        # follow-up backup must run without injecting more rows.
        if hook_fired.is_set():
            return
        hook_fired.set()
        for i in range(2):
            with env["db"].writer() as conn:
                conn.execute(
                    "INSERT INTO job_logs(job_id, message) VALUES (?, ?)",
                    ("job-a", f"during-{i}"),
                )

    original_create = type(manager).create
    manager.create = _wrap_after_freeze(manager, append_during_backup)  # type: ignore[method-assign]
    try:
        wait_until(lambda: len(client.get("/backups").json()["items"]) >= 1)
        assert hook_fired.wait(timeout=5)
        wait_until(lambda: get_policy(client)["pending_count"] == 0)
    finally:
        manager.create = original_create.__get__(manager)  # type: ignore[method-assign]

    backups = client.get("/backups").json()["items"]
    assert len(backups) == 2
    view = get_policy(client)
    assert view["protected_max_id"] == 4
    assert view["protected_row_count"] == 4
    assert view["pending_count"] == 0


def _wrap_after_freeze(manager, hook):
    original_create = type(manager).create

    def wrapped(*, sleep_seconds: float = 0.0, after_freeze=None, **kwargs):
        def combined():
            hook()
            if after_freeze is not None:
                after_freeze()

        return original_create(
            manager,
            sleep_seconds=sleep_seconds,
            after_freeze=combined,
            **kwargs,
        )

    return wrapped


def test_failed_backup_keeps_pending_amount_and_retries_on_next_append(
    env, monkeypatch
):
    client = env["client"]
    manager = env["manager"]
    client.put("/coverage-policy", json={"threshold": 1})
    append(client, "job-a", "m1")

    def explode(path):
        raise OSError("disk full")

    monkeypatch.setattr(manager, "_finalize_snapshot_db", explode)
    wait_until(lambda: get_policy(client)["last_error"] is not None)
    view = get_policy(client)
    assert view["pending_count"] == 1
    assert view["protected_max_id"] == 0
    assert "disk full" in view["last_error"]
    # Nothing was published.
    assert client.get("/backups").json()["items"] == []

    monkeypatch.undo()
    append(client, "job-a", "m2")
    wait_until(lambda: get_policy(client)["pending_count"] == 0)
    view = get_policy(client)
    assert view["protected_max_id"] == 2
    assert view["last_error"] is None
    assert len(client.get("/backups").json()["items"]) == 1


def test_failed_backup_is_retried_by_periodic_sweep_without_new_append(
    env, monkeypatch
):
    client = env["client"]
    manager = env["manager"]
    client.put("/coverage-policy", json={"threshold": 1})
    append(client, "job-a", "m1")

    attempts = {"n": 0}
    original = manager._finalize_snapshot_db

    def flaky(path):
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise OSError("transient disk stall")
        return original(path)

    monkeypatch.setattr(manager, "_finalize_snapshot_db", flaky)
    # First attempt fails; no further append happens, but the sweep retries.
    wait_until(lambda: get_policy(client)["last_error"] is not None)
    wait_until(lambda: get_policy(client)["pending_count"] == 0, timeout=20)
    view = get_policy(client)
    assert view["protected_max_id"] == 1
    assert view["last_error"] is None
    assert attempts["n"] >= 2


def test_pending_amount_survives_restart_and_backup_resumes(env):
    client = env["client"]
    policy = env["policy"]
    client.put("/coverage-policy", json={"threshold": 1})
    for i in range(3):
        append(client, "job-a", f"m{i}")
    wait_until(lambda: get_policy(client)["pending_count"] == 0)
    assert get_policy(client)["protected_max_id"] == 3

    # Stop the worker (simulating the process going away) while keeping the
    # policy enabled, then commit logs that have no backup covering them.
    policy.stop()
    append(client, "job-a", "after-crash-1")
    append(client, "job-a", "after-crash-2")
    view = get_policy(client)
    assert view["pending_count"] == 2
    root = env["root"]

    restarted = create_app(data_dir=root)
    with TestClient(restarted) as client2:
        view = client2.get("/coverage-policy").json()
        assert view["enabled"] is True
        assert view["threshold"] == 1
        assert view["protected_max_id"] == 3
        assert view["pending_count"] == 2
        # Startup must have continued trying automatically.
        wait_until(
            lambda: client2.get("/coverage-policy").json()["pending_count"] == 0
        )
        view = client2.get("/coverage-policy").json()
        assert view["protected_max_id"] == 5


def test_corrupt_published_backup_does_not_count_as_protection(env):
    client = env["client"]
    manager = env["manager"]
    client.put("/coverage-policy", json={"threshold": 1})
    append(client, "job-a", "m1")
    wait_until(lambda: get_policy(client)["pending_count"] == 0)
    backup = client.get("/backups").json()["items"][0]

    # Corrupt the published database file behind the service's back.
    db_path = env["root"] / "backups" / backup["id"] / "joblogs.db"
    db_path.chmod(0o644)
    db_path.write_bytes(db_path.read_bytes()[:4096])

    # Recomputing protection must demote the corrupt backup instead of trusting
    # its 'ready' row; the log becomes pending again.
    env["policy"].refresh_protection()
    view = get_policy(client)
    assert view["protected_max_id"] == 0
    assert view["pending_count"] == 1
    assert client.get(f"/backups/{backup['id']}").status_code == 404

    # The next append triggers a fresh, valid backup that restores coverage.
    append(client, "job-a", "m2")
    wait_until(lambda: get_policy(client)["pending_count"] == 0)
    view = get_policy(client)
    assert view["protected_max_id"] == 2
    fresh = client.get("/backups").json()["items"]
    assert len(fresh) == 1
    assert fresh[0]["id"] != backup["id"]


def test_disable_stops_automatic_backups_but_keeps_progress(env):
    client = env["client"]
    client.put("/coverage-policy", json={"threshold": 1})
    append(client, "job-a", "m1")
    wait_until(lambda: get_policy(client)["pending_count"] == 0)

    response = client.delete("/coverage-policy")
    assert response.status_code == 200
    body = response.json()
    assert body["enabled"] is False
    assert body["protected_max_id"] == 1

    append(client, "job-a", "m2")
    time.sleep(0.3)
    view = get_policy(client)
    assert view["pending_count"] == 1
    assert len(client.get("/backups").json()["items"]) == 1

    # Re-enabling immediately schedules the overdue backup.
    client.put("/coverage-policy", json={"threshold": 1})
    wait_until(lambda: get_policy(client)["pending_count"] == 0)


def test_concurrent_appends_interleaved_with_automatic_backups(env):
    client = env["client"]
    client.put("/coverage-policy", json={"threshold": 7})
    errors: list[BaseException] = []

    def writer(n: int) -> None:
        try:
            for i in range(30):
                response = client.post(
                    "/logs", json={"job_id": f"j{n}", "message": f"{n}-{i}"}
                )
                assert response.status_code == 201, response.text
                time.sleep(0.001)
        except BaseException as exc:  # pragma: no cover - surfaced below
            errors.append(exc)

    threads = [threading.Thread(target=writer, args=(n,)) for n in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors, errors

    # Lower the threshold so any sub-threshold tail is also collected.
    client.put("/coverage-policy", json={"threshold": 1})
    wait_until(lambda: get_policy(client)["pending_count"] == 0)
    view = get_policy(client)
    assert view["current_row_count"] == 180
    assert view["protected_max_id"] == 180
    assert view["last_error"] is None

    backups = client.get("/backups", params={"limit": 1000}).json()["items"]
    assert len(backups) >= 2
    for backup in backups:
        response = client.get(f"/backups/{backup['id']}/verify")
        assert response.status_code == 200, response.text
    assert sorted(b["snapshot_max_id"] for b in backups)[-1] == 180


def test_policy_endpoints_present_in_openapi_and_docs(env):
    client = env["client"]
    assert client.get("/docs").status_code == 200
    schema = client.get("/openapi.json").json()
    for method, path in (
        ("GET", "/coverage-policy"),
        ("PUT", "/coverage-policy"),
        ("DELETE", "/coverage-policy"),
    ):
        assert path in schema["paths"]
        assert method.lower() in schema["paths"][path]


def test_restore_verify_and_manual_backup_still_work_alongside_policy(env):
    client = env["client"]
    client.put("/coverage-policy", json={"threshold": 2})
    append(client, "job-a", "m1")
    append(client, "job-a", "m2")
    wait_until(lambda: len(client.get("/backups").json()["items"]) == 1)
    backup = client.get("/backups").json()["items"][0]

    verify = client.get(f"/backups/{backup['id']}/verify")
    assert verify.status_code == 200
    assert verify.json()["verified"] is True

    restore = client.post(
        f"/backups/{backup['id']}/restore", json={"target_name": "snap.db"}
    )
    assert restore.status_code == 200, restore.text
    logs = client.get("/restores/snap.db/logs").json()
    assert logs["row_count"] == 2

    manual = client.post("/backups")
    assert manual.status_code == 201
    assert get_policy(client)["protected_max_id"] == 2
