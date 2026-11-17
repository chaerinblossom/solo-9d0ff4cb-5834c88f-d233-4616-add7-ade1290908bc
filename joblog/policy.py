"""Backup coverage policy: threshold-driven automatic backups.

The policy answers two questions at any moment:

* **Protected position** — the highest log id (and row count) that is covered
  by a *published, re-verifiable* backup.  A corrupt backup can never advance
  this position: protection is recomputed by re-verifying backup files from
  disk, not by trusting the ``ready`` flag in the database.
* **Pending amount** — how many committed log rows have no verified backup
  covering them yet (``current_max_id - protected_max_id``).

Durability model
----------------
Configuration (the threshold) and protection progress live in the
``backup_policy`` table of the source database, so a failed backup or a service
restart can never erase the pending amount.  Only the single in-process flag
"an automatic backup is currently running" is in-memory state.

Concurrency model
-----------------
All automatic backups run on one dedicated worker thread, which guarantees that
concurrent triggers start at most one automatic backup.  Append requests only
wake the worker and return immediately — they never wait for a backup.  After
every published backup the worker re-evaluates the pending amount and keeps
running backups while logs that accumulated during the previous backup still
meet the threshold.
"""

from __future__ import annotations

import sqlite3
import threading
from dataclasses import dataclass
from typing import Any

from .backup import BackupError, BackupManager, utc_now
from .db import Database

# Periodic safety-net sweep interval. Event-driven triggers stay
# threshold-based and instant; the sweep only retries a failed automatic
# backup without waiting for the next append.
SWEEP_INTERVAL_SECONDS = 5.0


@dataclass(frozen=True)
class PolicyState:
    enabled: bool
    threshold: int | None
    current_max_id: int
    current_row_count: int
    protected_max_id: int
    protected_row_count: int
    pending_count: int
    auto_backup_running: bool
    last_auto_backup_id: str | None
    last_auto_at: str | None
    last_error: str | None


class CoveragePolicy:
    """Thread-safe owner of the coverage policy and the auto-backup worker."""

    def __init__(self, database: Database, manager: BackupManager):
        self.database = database
        self.manager = manager
        # Held for every read/write of the policy row and for starting the
        # worker, so triggers from request threads cannot race each other.
        self._lock = threading.RLock()
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._worker: threading.Thread | None = None
        # In-memory only: after a restart no automatic backup is in flight and
        # any interrupted one was already turned into a hard "failed" row.
        self._auto_running = False

    # ------------------------------------------------------------- persistence
    def _read_row(self) -> sqlite3.Row:
        with self.database.reader() as conn:
            row = conn.execute(
                "SELECT * FROM backup_policy WHERE id = 1"
            ).fetchone()
        if row is None:  # pragma: no cover - the schema seeds the row
            raise BackupError("backup_policy row is missing")
        return row

    def get_state(self) -> PolicyState:
        """Return the current policy state from durable storage."""
        with self._lock:
            row = self._read_row()
            current_max_id, current_count = self._source_tip()
            protected_max_id = int(row["protected_max_id"] or 0)
            pending = max(0, current_max_id - protected_max_id)
            return PolicyState(
                enabled=row["threshold"] is not None,
                threshold=row["threshold"],
                current_max_id=current_max_id,
                current_row_count=current_count,
                protected_max_id=protected_max_id,
                protected_row_count=int(row["protected_row_count"] or 0),
                pending_count=pending,
                auto_backup_running=self._auto_running,
                last_auto_backup_id=row["last_auto_backup_id"],
                last_auto_at=row["last_auto_at"],
                last_error=row["last_error"],
            )

    def _source_tip(self) -> tuple[int, int]:
        with self.database.reader() as conn:
            row = conn.execute(
                "SELECT COALESCE(MAX(id), 0), COUNT(*) FROM job_logs"
            ).fetchone()
        return int(row[0]), int(row[1])

    def set_threshold(self, threshold: int) -> PolicyState:
        """Enable (or reconfigure) the policy with a positive integer threshold."""
        if not isinstance(threshold, int) or isinstance(threshold, bool):
            raise ValueError("threshold must be a positive integer")
        if threshold <= 0:
            raise ValueError("threshold must be a positive integer")
        with self._lock:
            with self.database.writer() as conn:
                conn.execute(
                    "UPDATE backup_policy SET threshold = ?, updated_at = ?"
                    " WHERE id = 1",
                    (threshold, utc_now()),
                )
            state = self.get_state()
            self._request_backup_locked(state)
            return state

    def disable(self) -> PolicyState:
        """Stop automatic triggering. Protection progress is retained."""
        with self._lock:
            with self.database.writer() as conn:
                conn.execute(
                    "UPDATE backup_policy SET threshold = NULL, updated_at = ?"
                    " WHERE id = 1",
                    (utc_now(),),
                )
            return self.get_state()

    def note_manual_publication(self) -> None:
        """Advance protection after a manually requested backup succeeded."""
        with self._lock:
            self.refresh_protection()

    # ---------------------------------------------------------- progress logic
    def refresh_protection(self) -> int:
        """Recompute the protected position from verifiable published backups.

        Published backups are taken at frozen points in time, so the highest
        ``snapshot_max_id`` among *re-verifiable* ``ready`` backups is the
        protected position.  A backup whose files are corrupt or missing is
        demoted to ``failed`` and contributes nothing.
        """
        with self._lock:
            with self.database.reader() as conn:
                rows = conn.execute(
                    "SELECT id, snapshot_count, snapshot_max_id FROM backups"
                    " WHERE status = 'ready' AND snapshot_max_id IS NOT NULL"
                    " ORDER BY snapshot_max_id DESC, created_at DESC"
                ).fetchall()

            best_max_id = 0
            best_count = 0
            for row in rows:
                try:
                    self.manager.verify(row["id"])
                except Exception:
                    # Corrupt or incomplete publication: it must not count as
                    # protection. Demote it so the regular API hides it too.
                    self._demote(row["id"], "published files failed verification")
                    continue
                best_max_id = int(row["snapshot_max_id"])
                best_count = int(row["snapshot_count"] or 0)
                break  # rows are ordered by max id descending

            with self.database.writer() as conn:
                conn.execute(
                    "UPDATE backup_policy SET protected_max_id = ?,"
                    " protected_row_count = ?, updated_at = ? WHERE id = 1",
                    (best_max_id, best_count, utc_now()),
                )
            return best_max_id

    def _demote(self, backup_id: str, reason: str) -> None:
        with self.database.writer() as conn:
            conn.execute(
                "UPDATE backups SET status = 'failed', failure_reason = ?,"
                " completed_at = COALESCE(completed_at, ?)"
                " WHERE id = ? AND status = 'ready'",
                (reason, utc_now(), backup_id),
            )

    # ----------------------------------------------------------------- worker
    def start(self) -> None:
        with self._lock:
            if self._worker is not None and self._worker.is_alive():
                return
            self._stop.clear()
            self._wake.clear()
            self._worker = threading.Thread(
                target=self._run, name="coverage-backup-worker", daemon=True
            )
            self._worker.start()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        worker = self._worker
        if worker is not None and worker.is_alive():
            worker.join(timeout=30)
        with self._lock:
            self._worker = None
            self._auto_running = False

    def request_backup(self) -> None:
        """Wake the worker if the current pending amount meets the threshold."""
        with self._lock:
            self._request_backup_locked(self.get_state())

    def _request_backup_locked(self, state: PolicyState) -> None:
        if not state.enabled or state.threshold is None:
            return
        if state.auto_backup_running:
            # The running worker re-evaluates pending amount after publishing,
            # so the trigger is not lost.
            self._wake.set()
            return
        if state.pending_count >= state.threshold:
            self._wake.set()

    def _run(self) -> None:
        while not self._stop.is_set():
            # Block until an append/configuration change wakes the worker, or
            # until the sweep interval expires. State is re-evaluated after the
            # wait, so a trigger arriving between a check and the wait is never
            # lost: its wake bit stays set until this clear(). The timeout also
            # gives a failed backup a periodic retry without needing an append.
            self._wake.wait(timeout=SWEEP_INTERVAL_SECONDS)
            self._wake.clear()
            if self._stop.is_set():
                return
            try:
                self._run_until_caught_up()
            except Exception as exc:  # pragma: no cover - defensive guard
                try:
                    self._record_error(exc)
                except Exception:
                    pass

    def _run_until_caught_up(self) -> None:
        while not self._stop.is_set():
            with self._lock:
                state = self.get_state()
                if not state.enabled or state.threshold is None:
                    return
                # Strict trigger: a backup is owed only once the unprotected
                # committed-log count reaches the configured threshold. A
                # smaller tail waits for the next crossing (or the next
                # threshold reconfiguration/startup check).
                if state.pending_count < state.threshold:
                    return
                if self._auto_running:
                    return
                self._auto_running = True

            backup_id: str | None = None
            try:
                result = self.manager.create()
                backup_id = result.id
                with self._lock:
                    self.refresh_protection()
                    with self.database.writer() as conn:
                        conn.execute(
                            "UPDATE backup_policy SET last_auto_backup_id = ?,"
                            " last_auto_at = ?, last_error = NULL,"
                            " updated_at = ? WHERE id = 1",
                            (backup_id, utc_now(), utc_now()),
                        )
            except Exception as exc:
                # The pending amount is untouched: the policy row keeps the
                # old protected position and the next trigger/appends retry.
                self._record_error(exc)
                return
            finally:
                with self._lock:
                    self._auto_running = False
            # Loop: logs committed during the backup may already meet the
            # threshold again, in which case another backup starts right away.

    def _record_error(self, exc: Exception) -> None:
        reason = f"{type(exc).__name__}: {exc}"[:500]
        with self._lock, self.database.writer() as conn:
            conn.execute(
                "UPDATE backup_policy SET last_error = ?, updated_at = ?"
                " WHERE id = 1",
                (reason, utc_now()),
            )

    # ------------------------------------------------------------------ views
    def public_view(self) -> dict[str, Any]:
        # Re-verify published backups from disk so corruption that happened
        # out-of-band is reflected immediately instead of masquerading as
        # protection progress.
        self.refresh_protection()
        state = self.get_state()
        return {
            "enabled": state.enabled,
            "threshold": state.threshold,
            "current_max_id": state.current_max_id,
            "current_row_count": state.current_row_count,
            "protected_max_id": state.protected_max_id,
            "protected_row_count": state.protected_row_count,
            "pending_count": state.pending_count,
            "auto_backup_running": state.auto_backup_running,
            "last_auto_backup_id": state.last_auto_backup_id,
            "last_auto_at": state.last_auto_at,
            "last_error": state.last_error,
        }
