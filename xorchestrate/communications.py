"""Managed work and publication over existing application actions and committed logs."""
import json
from contextvars import ContextVar

from .actions import ACTIONS
from .capability_execution import observation_scope
from .model import JSON, Conflict, OrchestrationError, canonical_digest
from .ports import EventPublisher
from .schema import validate


def _only(record, *fields):
    return {key: record[key] for key in fields if key in record}


def validate_team(config):
    """Reuse the same actor and directed edge contracts as interactive setup."""
    def check(condition):
        if not condition:
            raise OrchestrationError("Invalid agent, context or relationship in setup.", "invalid_configuration")

    def check_brief(item):
        check(isinstance(item.get("context", {}), dict) and isinstance(item.get("instructions", ""), str))

    check_brief(config)
    check(isinstance(config.get("actor"), str) and config["actor"].strip())
    check(isinstance(config.get("agents"), list) and isinstance(config.get("relationships", []), list))
    names = {config["actor"]}
    for agent in config["agents"]:
        check(isinstance(agent, dict) and isinstance(agent.get("driver"), str) and agent["driver"].strip())
        check_brief(agent)
        validate({k: v for k, v in agent.items() if k not in ("driver", "instructions", "context")},
                 ACTIONS["add_actor"].input_schema)
        check(agent["actor_id"] not in names)
        names.add(agent["actor_id"])
    check(isinstance(config.get("lead"), str) and config["lead"] in names - {config["actor"]})
    for edge in config.get("relationships", []):
        validate(edge, ACTIONS["relate"].input_schema)
        check({edge["source"], edge["target"]} <= names)


def _session(value):
    return _only(value, "id", "actor_id", "work_id", "status", "version")


def _message(value):
    return _only(value, "id", "thread_id", "sender", "body", "work_id", "created_at")


def _event(value):
    event = _only(value, "seq", "type", "request_id", "actor", "at", "record_id", "work_id", "session_id", "message_id",
                  "operation_id", "delivery_id", "replacement_session_id", "version", "target")
    if value["type"] in {"work.created", "work.updated"}:
        event["work_id"] = value["record_id"]
    return event


def _observation(raw):
    # Expose identifiers and explicitly typed replies, never driver handles, tool I/O or raw frames.
    row = _only(raw, "sequence", "event_id", "event_type", "captured_at", "completeness")
    row["context"] = _only(raw["context"], "work_id", "session_id", "operation_id", "actor", "action")
    run = raw["context"].get("run_id")
    if isinstance(run, str) and run.startswith(_COMMAND_RUN):
        row["context"]["request_id"] = run.removeprefix(_COMMAND_RUN)
    if raw["event_type"] == "native.native_notification" and raw["event_id"].startswith("native:"):
        payload = raw.get("payload")
        if isinstance(payload, dict) and isinstance(payload.get("agent_text"), str):
            row["text"] = payload["agent_text"]
    return row


_COMMAND_RUN = "worker-request:"
_SESSIONS = {"start_session", "send_session", "stop_session"}
_LOCAL = {"create_work", "assign", "send_message"}
CURRENT_REQUEST = ContextVar("command_request", default=None)


class CommandRequest:
    """One controller namespace per worker store. Persist only the public receipt."""

    def __init__(self, actor, action, arguments):
        self.actor, self.action = actor, action
        self.saved = False
        self.arguments = dict(arguments)
        identifier = self.arguments.pop("request_id", None)
        if "request_id" in arguments and (not isinstance(identifier, str) or not identifier.strip()):
            raise OrchestrationError("Expected a nonempty request_id.", "invalid_arguments")
        if action in _SESSIONS:
            # Existing session clients can keep using the effect journal's key.
            if identifier and self.arguments.get("idempotency_key", identifier) != identifier:
                raise OrchestrationError("Conflicting request identifiers.", "invalid_arguments")
            if identifier:
                self.arguments["idempotency_key"] = identifier
            identifier = self.arguments.get("idempotency_key")
            if not isinstance(identifier, str) or not identifier.strip():
                raise OrchestrationError("Supply a request_id.", "invalid_arguments")
        self.request_id = identifier
        self.run_id = _COMMAND_RUN + identifier if identifier else None
        self.key = canonical_digest([actor, identifier])
        self.fingerprint = canonical_digest([action, self.arguments])

    def _record(self, tx):
        record = tx.get("command", self.key)
        if record and record.data["fingerprint"] != self.fingerprint:
            raise Conflict("Request identifier already used for another command.")
        return record

    def lookup(self, tx):
        record = self._record(tx)
        return record.data.get("receipt") if record else None

    def reserve(self, tx):
        # A session effect spans transactions. Its own journal handles interrupted attempts.
        if not self._record(tx):
            tx.put("command", self.key, {"fingerprint": self.fingerprint})

    def save(self, tx, result):
        record = self._record(tx)
        if record and "receipt" in record.data:
            return record.data["receipt"]
        if self.action == "send_message":
            result = {"message": _message(result["message"])}
        receipt = {**result, "request_id": self.request_id}
        tx.put("command", self.key, {"fingerprint": self.fingerprint, "receipt": receipt},
               record.version if record else None)
        self.saved = True
        return receipt


def local_request(actor, action):
    request = CURRENT_REQUEST.get()
    return request if request and (actor, action) == (request.actor, request.action) else None


class ManagedCommands:
    """Provision named actors and launch only configured agents for assigned work."""

    def __init__(self, app, config: JSON):
        validate_team(config)
        self.app, self.config = app, config
        self.agents = {a["actor_id"]: a for a in config["agents"]}
        self.last_command_at = None

    def mark_activity(self):
        self.last_command_at = self.app.clock()

    def provision(self):
        actor = self.config["actor"]
        existing = {a["id"]: a for a in self.app.call("list_actors", {}, actor)["actors"]}
        for spec in [{"actor_id": actor}, *self.agents.values()]:
            identity = spec["actor_id"]
            fields = _only(spec, "name", "roles", "metadata")
            if identity not in existing:
                self.app.call("add_actor", {"actor_id": identity, **fields}, actor)
            elif any(existing[identity].get(k) != v for k, v in fields.items()):
                self.app.call("update_actor", {"actor_id": identity, "expected_version": existing[identity]["version"],
                                               "changes": fields}, actor)
        for edge in self.config.get("relationships", []):
            self.app.call("relate", edge, actor)

    def _start_arguments(self, arguments):
        selected = arguments.get("actor_id", self.config["lead"])
        if (set(arguments) - {"actor_id", "work_id", "idempotency_key"} or not isinstance(selected, str)
                or selected not in self.agents or "work_id" not in arguments):
            raise OrchestrationError("Choose a configured agent and work.", "invalid_arguments")
        return {**arguments, "actor_id": selected, "driver": self.agents[selected]["driver"], "specification": {}}

    def _start(self, arguments, actor):
        agent = self.agents[arguments["actor_id"]]
        work = self.app.call("get_work", {"work_id": arguments["work_id"]}, actor)["work"]
        brief = {"work": _only(work, "id", "goal", "inputs", "context"), "reply_to": actor,
                 "lead": self.config["lead"], "shared": _only(self.config, "instructions", "context"),
                 "agent": _only(agent, "actor_id", "roles", "instructions", "context"),
                 "team": [_only(a, "actor_id", "name", "roles") for a in self.agents.values()],
                 "relationships": [_only(r, "source", "target", "relationship")
                                   for r in self.config.get("relationships", [])]}
        result = self.app.call("start_session", arguments, actor)
        session = result["session"]
        # Starting a harness and submitting its first turn are distinct journaled effects.
        self.app.call("send_session", {"session_id": session["id"], "idempotency_key": "brief:" + result["operation_id"],
                                      "message": {"text": json.dumps(brief, ensure_ascii=False)}}, actor)
        return {"session": _session(session), "operation_id": result["operation_id"]}

    def replay(self, action, arguments, actor):
        """Recover a committed response during drain without admitting a new effect."""
        return self._command(action, arguments, actor, replay_only=True)

    def call(self, action, arguments, actor):
        return self._command(action, arguments, actor, replay_only=False)

    def _command(self, action, arguments, actor, *, replay_only):
        if actor != self.config["actor"]:
            raise OrchestrationError("Invalid controller.", "denied")
        if action not in _LOCAL | _SESSIONS:
            return None if replay_only else self._execute(action, arguments, actor)
        request = CommandRequest(actor, action, arguments)
        arguments = request.arguments
        if action == "start_session":
            arguments = self._start_arguments(arguments)
        if action == "send_session":
            message = arguments.get("message")
            if not isinstance(message, dict) or set(message) != {"text"} or not isinstance(message["text"], str):
                raise OrchestrationError("Expected a text message.", "invalid_arguments")
        if not request.request_id:
            if replay_only:
                return None
            result = self._execute(action, arguments, actor)
            self.mark_activity()
            return result
        validate(arguments, ACTIONS[action].input_schema)
        with self.app.store.transaction() as tx:
            receipt = request.lookup(tx)
            if not replay_only and action in _SESSIONS and receipt is None:
                request.reserve(tx)
        if receipt is not None:
            if action in _SESSIONS:
                # Reuse journal authorization against the actual resolved driver, without new telemetry.
                with observation_scope({"observation": "none"}):
                    self.app.call(action, arguments, actor, replay_only=True)
            else:
                self.app.authorize_command(action, arguments, actor)
            return receipt
        if replay_only:
            return None
        token = CURRENT_REQUEST.set(request)
        try:
            result = self._execute(action, arguments, actor)
        finally:
            CURRENT_REQUEST.reset(token)
        if action in _SESSIONS:
            with self.app.store.transaction() as tx:
                result = request.save(tx, result)
        # Concurrent retries may both miss the initial lookup. Only the writer counts.
        if request.saved:
            self.mark_activity()
        return {**result, "request_id": request.request_id}

    def _execute(self, action, arguments, actor):
        if action == "start_session":
            return self._start(arguments, actor)
        result = self.app.call(action, arguments, actor)
        if action in {"send_session", "stop_session"}:
            return {"session": _session(result["session"]), "operation_id": result["operation_id"]}
        if action == "get_work":
            reported = [_only(e, "id", "label", "result", "created_by", "created_at")
                        for e in result["evidence"] if e["source"]["type"] == "caller"]
            return {"work": result["work"], "assignments": result["assignments"], "results": reported,
                    "sessions": [_session(s) for s in result["sessions"]]}
        if action == "send_message":
            return {"message": _message(result["message"])}
        if action == "inbox":
            return {"messages": [_message(m) for m in result["messages"]]}
        if action == "telemetry_events":
            return {**result, "events": [_observation(e) for e in result["events"]]}
        if action == "events":
            return {"events": [_event(e) for e in result["events"]]}
        return result


class Outbox:
    """One publisher per stream. A failed send leaves the cursor at the last confirmed event."""

    def __init__(self, app, publisher: EventPublisher, *, stream: str, actor: str):
        self.app, self.publisher, self.actor = app, publisher, actor
        self.orchestration_id = stream
        self.stream = canonical_digest([stream, actor])
        self.publication = "unknown"

    def _cursor(self, tx, source):
        key = self.stream + ":" + source
        cursor = tx.get("publication_cursor", key)
        return key, cursor, cursor.data["after"] if cursor else 0

    def positions(self):
        """Read both durable cursors and the application log in one snapshot."""
        with self.app.store.transaction() as tx:
            _, _, after = self._cursor(tx, "events")
            _, _, telemetry_after = self._cursor(tx, "telemetry_events")
            latest = getattr(tx, "event_position", None)
            if latest is None:
                return None, telemetry_after
            pending = latest() - after
            first = tx.events(after=after, limit=1) if pending > 0 else []
            return (pending, first[0].get("at") if first else None), telemetry_after

    def flush(self, limit=100, *, telemetry=False):
        source = "telemetry_events" if telemetry else "events"
        with self.app.store.transaction() as tx:
            key, cursor, after = self._cursor(tx, source)
        # Reading the outbox must not produce new observations of the read itself.
        with observation_scope({"observation": "none"}):
            page = self.app.call(source, {"after": after, "limit": limit}, self.actor)
            events = page["events"]
            inbox = {}
            if not telemetry and any(e["type"] == "message.created" for e in events):
                try:
                    messages = self.app.call("inbox", {"include_acknowledged": True}, self.actor)
                    inbox = {m["id"]: _message(m) for m in messages["messages"]}
                except OrchestrationError as error:
                    if error.code not in {"denied", "review_required"}:
                        raise
        for raw in events:
            if telemetry:
                row = _observation(raw)
                event = {"type": "telemetry", "seq": row["sequence"], "observation_id": row["event_id"],
                         **_only(row, "event_type", "text", "captured_at", "completeness"), **row["context"]}
            else:
                event = _event(raw)
                if event["type"] == "message.created" and event["record_id"] in inbox:
                    event["message"] = inbox[event["record_id"]]
            event["event_id"] = "urn:xorchestrate:" + canonical_digest([key, event["seq"]])
            event["orchestration_id"] = self.orchestration_id
            try:
                self.publisher.publish(event["event_id"], event)
            except Exception:
                self.publication = "unavailable"
                raise
            self.publication = "healthy"
            after = event["seq"]
            with self.app.store.transaction() as tx:
                cursor = tx.put("publication_cursor", key, {"after": after}, cursor.version if cursor else None)
        if telemetry and page["next_after"] > after:  # Also advance past filtered observations.
            with self.app.store.transaction() as tx:
                tx.put("publication_cursor", key, {"after": page["next_after"]}, cursor.version if cursor else None)
        return len(events)
