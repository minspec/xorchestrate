"""PostgreSQL state and event log for one runtime per database or schema."""
from __future__ import annotations

import json
import os
import threading
from contextlib import contextmanager

from ..model import JSON, Conflict, OrchestrationError, Record
from .storage import _encode, _identity, _page, _Transaction, _version


def connect():
    """Keep database credentials outside project configuration and diagnostics."""
    dsn = os.environ.get("XORCHESTRATE_POSTGRES_DSN", "")
    if not dsn.strip():
        raise OrchestrationError("XORCHESTRATE_POSTGRES_DSN is required.", "invalid_configuration")
    try:
        import psycopg
    except ImportError:
        raise OrchestrationError("PostgreSQL storage requires psycopg 3.", "invalid_configuration") from None
    try:
        return psycopg.connect(dsn, autocommit=True, connect_timeout=5)
    except Exception:
        raise OrchestrationError("PostgreSQL connection failed.", "storage_error") from None


class _PostgresTransaction(_Transaction):
    def __init__(self, connection):
        super().__init__()
        self._connection = connection

    def _execute(self, statement, parameters):
        try:
            return self._connection.execute(statement, parameters)
        except self._connection.Error:
            self.abort()
            raise OrchestrationError("PostgreSQL statement failed.", "storage_error") from None

    def get(self, kind: str, key: str) -> Record | None:
        self._check()
        _identity(kind, key)
        row = self._execute("SELECT data, version FROM xo_records WHERE kind=%s AND key=%s",
                            (kind.encode(), key.encode())).fetchone()
        return Record(kind, key, json.loads(row[0]), row[1]) if row else None

    def list(self, kind: str) -> list[Record]:
        self._check()
        _identity(kind)
        rows = self._execute("SELECT key, data, version FROM xo_records WHERE kind=%s ORDER BY key", (kind.encode(),))
        return [Record(kind, key.decode(), json.loads(data), version) for key, data, version in rows]

    def put(self, kind: str, key: str, data: JSON, expected_version: int | None = None) -> Record:
        self._check()
        _identity(kind, key)
        encoded = _encode(data)
        if expected_version is None:
            cursor = self._execute(
                "INSERT INTO xo_records (kind, key, data, version) VALUES (%s, %s, %s, 1) "
                "ON CONFLICT DO NOTHING RETURNING version", (kind.encode(), key.encode(), encoded))
        else:
            _version(expected_version)
            cursor = self._execute(
                "UPDATE xo_records SET data=%s, version=version+1 WHERE kind=%s AND key=%s AND version=%s "
                "RETURNING version", (encoded, kind.encode(), key.encode(), expected_version))
        row = cursor.fetchone()
        if row is None:
            raise Conflict()
        return Record(kind, key, json.loads(encoded), row[0])

    def delete(self, kind: str, key: str, expected_version: int) -> None:
        self._check()
        _identity(kind, key)
        _version(expected_version)
        cursor = self._execute("DELETE FROM xo_records WHERE kind=%s AND key=%s AND version=%s",
                               (kind.encode(), key.encode(), expected_version))
        if cursor.rowcount != 1:
            raise Conflict()

    def emit(self, event: JSON) -> int:
        self._check()
        # The transaction lock orders writers. A rolled-back append consumes no cursor.
        return self._execute(
            "INSERT INTO xo_events (seq, data) SELECT COALESCE(MAX(seq), 0)+1, %s FROM xo_events RETURNING seq",
            (_encode(event),)).fetchone()[0]

    def event_position(self) -> int:
        self._check()
        return self._execute("SELECT COALESCE(MAX(seq), 0) FROM xo_events", ()).fetchone()[0]

    def events(self, after: int = 0, limit: int = 100) -> list[JSON]:
        self._check()
        _page(after, limit)
        rows = self._execute("SELECT seq, data FROM xo_events WHERE seq>%s ORDER BY seq LIMIT %s", (after, limit))
        return [{**json.loads(data), "seq": seq} for seq, data in rows]


class PostgresStore:
    """Serialize short transactions across threads and processes sharing this schema."""

    def __init__(self, options: dict):
        if not isinstance(options, dict) or options:
            raise OrchestrationError("PostgreSQL storage accepts no project options.", "invalid_configuration")
        self._lock = threading.RLock()
        self._active = False
        self._closed = False
        self._worker = False
        self._connection = db = connect()
        try:
            with db.transaction():
                # Serialize concurrent first opens before either table exists.
                db.execute("SELECT pg_advisory_xact_lock(hashtext(current_schema), hashtext('xorchestrate.state'))")
                # UTF-8 bytes sort by code point across collations and admit embedded NULs.
                db.execute("CREATE TABLE IF NOT EXISTS xo_records (kind BYTEA, key BYTEA, data TEXT NOT NULL, "
                           "version BIGINT NOT NULL, PRIMARY KEY (kind, key))")
                db.execute("CREATE TABLE IF NOT EXISTS xo_events (seq BIGINT PRIMARY KEY, data TEXT NOT NULL)")
        except db.Error:
            db.close()
            raise OrchestrationError("PostgreSQL initialization failed.", "storage_error") from None
        except BaseException:
            db.close()
            raise

    def claim_worker(self):
        # The database session owns this lock. A dead container needs no unlock RPC.
        claimed, = self._connection.execute(
            "SELECT pg_try_advisory_lock(hashtext(current_schema), hashtext('xorchestrate.worker'))"
        ).fetchone()
        if not claimed:
            raise Conflict("Another worker owns this store.")
        self._worker = True

    @contextmanager
    def transaction(self):
        with self._lock:
            if self._closed:
                raise RuntimeError("The state store is closed.")
            if self._active:
                raise RuntimeError("Nested transactions are not supported.")
            if self._connection.closed:
                if self._worker:
                    # Another controller may already hold the lock on a replacement connection.
                    raise OrchestrationError("Worker lost its database session.", "storage_error")
                self._connection = connect()
            db = self._connection
            tx = _PostgresTransaction(db)
            self._active = True
            try:
                with db.transaction():
                    db.execute("LOCK TABLE xo_records, xo_events IN EXCLUSIVE MODE")
                    yield tx
                    tx._check()
            except db.Error:
                raise OrchestrationError("PostgreSQL transaction failed.", "storage_error") from None
            finally:
                tx.active = False
                self._active = False

    def close(self) -> None:
        with self._lock:
            if self._active:
                raise RuntimeError("Cannot close a state store inside its transaction.")
            if not self._closed:
                self._connection.close()
                self._closed = True
