"""Admission and termination for a single orchestration, independent of the HTTP server."""
import threading
import time
from datetime import UTC, datetime

from .capability_execution import observation_scope
from .communications import CURRENT_REQUEST, CommandRequest, ManagedCommands
from .model import Conflict, OrchestrationError, record_view
from .ports import WorkerDiagnostics
from .worker_status import organization, status

_CONTROL = {"worker_status", "diagnostics", "organization", "terminate", "termination"}
_READS = {"get_work", "events", "telemetry_events", "inbox"}


def _budget(value):
    try:
        deadline = datetime.fromisoformat(value)
        if "T" not in value or deadline.tzinfo is None:
            raise ValueError
        return min((deadline - datetime.now(UTC)).total_seconds(), threading.TIMEOUT_MAX)
    except (TypeError, ValueError, OverflowError):
        raise OrchestrationError("Supply an absolute deadline with a time zone.", "invalid_arguments") from None


def _backlog(position):
    if position is None:
        return None
    pending, oldest = position
    if pending is not None and pending < 0:
        return None
    age = None
    if oldest:
        try:
            age = max(0.0, (datetime.now(UTC) - datetime.fromisoformat(oldest)).total_seconds())
        except (TypeError, ValueError, OverflowError):
            pass  # Missing or unzoned timestamps do not invalidate the count.
    return {"pending": pending, "oldest_age_seconds": age}


class Worker:
    """Keep the controller and read ports alive even after all execution resources close."""

    def __init__(self, runtime, setup, outbox, diagnostics: WorkerDiagnostics):
        self.diagnostics = diagnostics
        self.runtime, self.setup, self.outbox = runtime, setup, outbox
        self.app = runtime.application
        self._started = time.monotonic()
        self.commands = ManagedCommands(self.app, setup)
        self._gate = threading.Condition()
        self._active = 0
        self._thread = None
        with self.app.store.transaction() as tx:
            record = tx.get("orchestration", "termination")
            self.previous = tx.get("orchestration", "provisioned") is not None
            # An interrupted drain cannot certify that all producers stopped or flushed.
            if record and record.data["state"] == "draining":
                record = tx.put("orchestration", "termination",
                                dict(record.data, state="interrupted", outcome="unconfirmed"), record.version)
        self.receipt = record.data if record else None

    def provision(self):
        if not self.previous and not self.receipt:
            self.commands.provision()
            with self.app.store.transaction() as tx:
                tx.put("orchestration", "provisioned", {"actor": self.setup["actor"]})

    def call(self, action, arguments, actor):
        if actor != self.setup["actor"]:
            raise OrchestrationError("Invalid controller.", "denied")
        if action in _CONTROL:
            self.app.authorize_command(action, arguments, actor)
            if action == "worker_status":
                phase = self.receipt["state"] if self.receipt else "running"
                result = status(self.app, self.setup, phase, self.outbox, _backlog)
                result.update(uptime_seconds=time.monotonic() - self._started,
                              last_command_at=self.commands.last_command_at)
                if self.previous and not self.receipt:
                    result["previous_exit"] = "unconfirmed"
                return result
            if action == "diagnostics":
                return {**self.diagnostics.sample(), "orchestration_id": self.setup["orchestration_id"],
                        "sampled_at": self.app.clock()}
            if action == "organization":
                return organization(self.app, self.setup)
            if action == "terminate":
                return self._terminate(arguments, actor)
            if not self.receipt:
                raise OrchestrationError("No termination requested.", "not_found")
            return self._read_receipt(actor)

        # Reading history must never advance either stream beyond the final receipt.
        if action in _READS:
            with observation_scope({"observation": "none"}):
                return self.commands.call(action, arguments, actor)
        with self._gate:
            if self.receipt:
                result = self.commands.replay(action, arguments, actor)
                if result is not None:
                    return result
                raise OrchestrationError("Worker is draining.", "server_draining")
            self._active += 1
        try:
            return self.commands.call(action, arguments, actor)
        finally:
            with self._gate:
                self._active -= 1
                self._gate.notify_all()

    def _read_receipt(self, actor):
        # Never imply there are no obligations just because policy hid one.
        receipt = self.receipt
        if receipt["state"] == "terminated":
            kinds = {"outstanding_work": "work", "interrupted_sessions": "session", "evidence": "evidence",
                     "outstanding_deliveries": "delivery", "unresolved_operations": "operation"}
            with self.app.store.transaction() as tx:
                refs = {field: (kind, [record_view(tx.get(kind, key)) for key in receipt[field]])
                        for field, kind in kinds.items()}
            visible, contexts = self.app.inspection.project_records("termination", actor, refs)
            if any(len(visible[field]) != len(receipt[field]) for field in kinds):
                raise OrchestrationError("Cannot disclose the complete receipt.", "denied")
            with self.app.store.transaction() as tx:
                self.app.inspection.verify_contexts(tx, contexts)
        return receipt

    def _terminate(self, args, actor):
        request = CommandRequest(actor, "terminate", args)
        if (not request.request_id or set(args) - {"deadline", "request_id", "reason"}
                or not isinstance(args.get("reason", ""), str)):
            raise OrchestrationError("Invalid termination request.", "invalid_arguments")
        with self._gate:
            with self.app.store.transaction() as tx:
                if original := request.lookup(tx):
                    return original
                if self.receipt:
                    raise Conflict("Termination already requested.")
                remaining = _budget(args.get("deadline"))
                if remaining <= 0:
                    raise OrchestrationError("Termination deadline already passed.", "invalid_arguments")
                end = time.monotonic() + remaining
                accepted = request.save(tx, {**args, "state": "draining", "orchestration_id": self.setup["orchestration_id"]})
                tx.put("orchestration", "termination", accepted)
                tx.emit({"type": "orchestration.draining", "actor": actor, "at": self.app.clock(),
                         "request_id": request.request_id})
            self.receipt = accepted
            self.commands.mark_activity()
            self._thread = threading.Thread(target=self._drain, args=(request, end), name="drain", daemon=True)
            self._thread.start()
            return accepted

    def _drain(self, request, end):
        CURRENT_REQUEST.set(request)
        try:
            with self._gate:
                if not self._gate.wait_for(lambda: self._active == 0, timeout=end - time.monotonic()):
                    raise TimeoutError
            # Starts admitted before the gate closed may have created more sessions.
            live = self.app.live_sessions() + [s.session_id for s in self.app.interrupted_sessions()]
            producers = self.runtime.close_execution()
            complete = self.app.telemetry is not None
            for resource in producers:
                drain = getattr(resource, "drain_telemetry", None)
                if callable(drain):
                    health = drain(timeout=max(0.001, end - time.monotonic()))
                    if health.get("pending"):
                        raise TimeoutError
                    if health.get("coverage") == "gap":
                        complete = False
            telemetry = self.app.telemetry.status() if self.app.telemetry is not None else {}
            if telemetry and telemetry.get("status") != "ready":
                raise OrchestrationError("Telemetry position unavailable.", "telemetry_unavailable")
            complete = complete and not telemetry.get("capture_failures")
            with self.app.store.transaction() as tx:
                if time.monotonic() >= end:
                    raise TimeoutError
                final = self._finish(tx, live, telemetry, complete)
                if time.monotonic() >= end:  # Roll back a late receipt and its terminal event together.
                    raise TimeoutError
            self.receipt = final
        except Exception as exc:
            failed = dict(self.receipt, state="interrupted", outcome="unconfirmed",
                          failure="deadline" if isinstance(exc, TimeoutError) else "cleanup_failed")
            self.receipt = failed
            with self.app.store.transaction() as tx:
                tx.put("orchestration", "termination", failed, 1)

    def _finish(self, tx, live, telemetry, complete):
        operations = [r for r in tx.list("operation") if r.data["status"] in {"pending", "unknown", "completed_unapplied"}]
        # A stopped conversation says nothing about acceptance of its work.
        decided = {d.data["work_id"] for d in tx.list("acceptance_decision")}
        outstanding = [r.key for r in tx.list("work")
                       if r.key not in decided or not self.app.work_acceptance.view(tx, r.key)["accepted"]]
        at = self.app.clock()
        seq = tx.emit({"type": "orchestration.terminated", "actor": self.setup["actor"], "at": at,
                       "request_id": self.receipt["request_id"]})
        # This final event is by definition pending publication at the instant of commit.
        final = dict(self.receipt, state="terminated", outcome="confirmed", completed_at=at,
                     interrupted_sessions=live, outstanding_work=outstanding,
                     outstanding_deliveries=[r.key for r in tx.list("delivery") if r.data["status"] in {"queued", "pending", "unknown"}],
                     interrupted_operations=[r.key for r in operations if r.data["status"] == "pending"],
                     unresolved_operations=[r.key for r in operations], evidence=[r.key for r in tx.list("evidence")],
                     durable_positions={"events": seq, "telemetry": telemetry.get("max_sequence") or 0},
                     telemetry_complete=complete, publication_pending=True)
        tx.put("orchestration", "termination", final, 1)
        return final

    def close(self):
        if self._thread:
            self._thread.join()
