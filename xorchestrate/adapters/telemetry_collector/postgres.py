"""Append-only PostgreSQL observation corpus for one dataset and collector."""

from dataclasses import asdict

from ..postgres import connect
from .config import known
from .domain import (
    CaptureResult,
    Receipt,
    TelemetryError,
    canonical,
    observation_digest,
    validate,
)
from .ports import CollectorScope


class PostgresCorpus:
    locations = ()
    database_path = None

    def __init__(self, scope):
        self.identity = (scope.dataset_id, scope.collector_id)

    def initialize(self):
        with connect() as db, db.transaction():
            db.execute("SELECT pg_advisory_xact_lock(hashtext('xorchestrate.telemetry.initialize'))")
            db.execute("""CREATE TABLE IF NOT EXISTS xo_corpus (
                singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
                dataset_id text NOT NULL, collector_id text NOT NULL)""")
            db.execute("INSERT INTO xo_corpus(dataset_id,collector_id) VALUES (%s,%s) ON CONFLICT DO NOTHING",
                       self.identity)
            self._check(db)
            db.execute("""CREATE TABLE IF NOT EXISTS xo_observations (
                sequence bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, event_id text UNIQUE NOT NULL,
                digest text NOT NULL, captured_at text NOT NULL, project_id text NOT NULL,
                event_type text NOT NULL, observation json NOT NULL)""")
            db.execute("CREATE INDEX IF NOT EXISTS xo_scope ON xo_observations(project_id,event_type,sequence)")
            db.execute("CREATE TABLE IF NOT EXISTS xo_cursors (source_id text PRIMARY KEY, position text NOT NULL)")

    def _check(self, db):
        if db.execute("SELECT dataset_id,collector_id FROM xo_corpus").fetchone() != self.identity:
            raise TelemetryError("identity_mismatch", "different collector already initialized")

    def _open(self, readonly):
        db = connect()
        try:
            if readonly:
                db.execute("SET default_transaction_read_only = on")
            self._check(db)
            return _Repository(db, self.identity, readonly)
        except BaseException:
            db.close()
            raise

    def open(self):
        return self._open(False)

    def inspect(self, location=None):
        if location is not None:
            raise TelemetryError("invalid_config", "PostgreSQL does not open filesystem snapshots")
        return self._open(True)


class _Repository:
    def __init__(self, db, identity, readonly):
        self.db, self.identity, self.readonly = db, identity, readonly

    def close(self):
        self.db.close()

    def append(self, event, captured_at, cursor=None):
        if self.readonly:
            return CaptureResult("unavailable", reason="readonly")
        try:
            validate(event)
            digest = observation_digest(event)
        except (TelemetryError, ValueError, TypeError, OverflowError):
            return CaptureResult("rejected", reason="invalid_event")
        if (event.context.dataset_id, event.context.collector_id) != self.identity:
            return CaptureResult("rejected", reason="identity_mismatch")
        if cursor is not None and (not isinstance(cursor, (list, tuple)) or len(cursor) != 2
                                   or not all(isinstance(x, str) and x for x in cursor)):
            return CaptureResult("rejected", reason="invalid_event")
        with self.db.transaction():
            # Allocate sequences only after locking so later commits cannot skip a pending append.
            self.db.execute("SELECT singleton FROM xo_corpus FOR UPDATE")
            old = self.db.execute("SELECT sequence,digest,captured_at FROM xo_observations WHERE event_id=%s",
                                  (event.event_id,)).fetchone()
            if old and old[1] != digest:
                return CaptureResult("rejected", reason="conflict")
            if old:
                receipt = Receipt(event.event_id, *old)
            else:
                sequence, = self.db.execute("""INSERT INTO xo_observations
                    (event_id,digest,captured_at,project_id,event_type,observation)
                    VALUES (%s,%s,%s,%s,%s,%s) RETURNING sequence""",
                    (event.event_id, digest, captured_at, event.context.project_id, event.event_type,
                     canonical(asdict(event)))).fetchone()
                receipt = Receipt(event.event_id, sequence, digest, captured_at)
            if cursor is not None:
                self.db.execute("""INSERT INTO xo_cursors VALUES (%s,%s)
                    ON CONFLICT (source_id) DO UPDATE SET position=excluded.position""", cursor)
        return CaptureResult("duplicate" if old else "recorded", receipt)

    def get(self, event_id, *, project_id):
        row = self.db.execute("SELECT sequence FROM xo_observations WHERE event_id=%s AND project_id=%s",
                              (event_id, project_id)).fetchone()
        return self.query(project_id=project_id, after=row[0] - 1, limit=1)[0] if row else None

    def find_by_source(self, *, project_id, event_type, path, value):
        if not path or not all(isinstance(part, str) and part.isidentifier() for part in path):
            raise TelemetryError("invalid_query", "invalid source path")
        rows = self.db.execute("""SELECT observation FROM xo_observations
            WHERE project_id=%s AND event_type=%s AND
            ((observation->>'source_json')::json #> %s::text[])::jsonb = %s::jsonb ORDER BY sequence""",
            (project_id, event_type, list(path), canonical(value)))
        return [row[0] for row in rows]

    def query(self, *, project_id=None, event_type=None, after=0, limit=100):
        if type(limit) is not int or not 1 <= limit <= 1000 or type(after) is not int or after < 0:
            raise TelemetryError("invalid_query", "invalid query bounds")
        rows = self.db.execute("""SELECT observation,sequence,digest,captured_at,
            (SELECT json_agg(json_build_object('relation',link->>0,'target_id',link->>1))
             FROM json_array_elements(e.observation->'links') link WHERE NOT EXISTS
                (SELECT 1 FROM xo_observations t WHERE t.project_id=e.project_id AND t.event_id=link->>1))
            FROM xo_observations e WHERE sequence>%s AND project_id=coalesce(%s,project_id)
            AND event_type=coalesce(%s,event_type) ORDER BY sequence LIMIT %s""", (after, project_id, event_type, limit))
        return [dict(item, sequence=seq, digest=digest, captured_at=at, context_json=canonical(item["context"]),
                     unresolved_links=links or []) for item, seq, digest, at, links in rows]

    def publication_backlog(self, project_id, after):
        # Rolled-back identity allocations can leave gaps. Count actual rows.
        return self.db.execute("""SELECT count(*),
            (SELECT captured_at FROM xo_observations WHERE project_id=%s AND sequence>%s ORDER BY sequence LIMIT 1)
            FROM xo_observations WHERE project_id=%s AND sequence>%s""", (project_id, after) * 2).fetchone()

    def status(self):
        count, last, at, cursors = self.db.execute("""SELECT count(*),max(sequence),
            (SELECT captured_at FROM xo_observations ORDER BY sequence DESC LIMIT 1),
            (SELECT json_object_agg(source_id,position) FROM xo_cursors) FROM xo_observations""").fetchone()
        return {"event_count": count, "max_sequence": last, "last_capture": at, "cursors": cursors or {},
                "coverage": "observed" if count else "unknown", "publication": "unknown", "schema_version": 1,
                "dataset_id": self.identity[0], "collector_id": self.identity[1]}


def corpus(options: dict, scope: CollectorScope) -> PostgresCorpus:
    known(options, set(), "corpus")
    return PostgresCorpus(scope)
