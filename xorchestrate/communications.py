"""Managed work and publication over existing application actions and committed logs."""
import json

from .actions import ACTIONS
from .capability_execution import observation_scope
from .model import JSON, OrchestrationError, canonical_digest
from .ports import CommandPort, EventPublisher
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
    event = _only(value, "seq", "type", "actor", "at", "record_id", "work_id", "session_id", "message_id",
                  "operation_id", "delivery_id", "replacement_session_id", "version", "target")
    if value["type"] in {"work.created", "work.updated"}:
        event["work_id"] = value["record_id"]
    return event


def _observation(raw):
    # Expose identifiers and explicitly typed replies, never driver handles, tool I/O or raw frames.
    row = _only(raw, "sequence", "event_id", "event_type", "captured_at", "completeness")
    row["context"] = _only(raw["context"], "work_id", "session_id", "operation_id", "actor", "action")
    if raw["event_type"] == "native.native_notification" and raw["event_id"].startswith("native:"):
        payload = raw.get("payload")
        if isinstance(payload, dict) and isinstance(payload.get("agent_text"), str):
            row["text"] = payload["agent_text"]
    return row


class ManagedCommands:
    """Provision named actors and launch only configured agents for assigned work."""

    def __init__(self, app: CommandPort, config: JSON):
        validate_team(config)
        self.app, self.config = app, config
        self.agents = {a["actor_id"]: a for a in config["agents"]}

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

    def _start(self, arguments, actor):
        selected = arguments.get("actor_id", self.config["lead"])
        if (set(arguments) - {"actor_id", "work_id", "idempotency_key"} or not isinstance(selected, str)
                or selected not in self.agents or "work_id" not in arguments):
            raise OrchestrationError("Choose a configured agent and work.", "invalid_arguments")
        agent = self.agents[selected]
        work = self.app.call("get_work", {"work_id": arguments["work_id"]}, actor)["work"]
        brief = {"work": _only(work, "id", "goal", "inputs", "context"), "reply_to": actor,
                 "lead": self.config["lead"], "shared": _only(self.config, "instructions", "context"),
                 "agent": _only(agent, "actor_id", "roles", "instructions", "context"),
                 "team": [_only(a, "actor_id", "name", "roles") for a in self.agents.values()],
                 "relationships": [_only(r, "source", "target", "relationship")
                                   for r in self.config.get("relationships", [])]}
        result = self.app.call("start_session", {**arguments, "actor_id": selected, "driver": agent["driver"],
                                                 "specification": {}}, actor)
        session = result["session"]
        # Starting a harness and submitting its first turn are distinct journaled effects.
        self.app.call("send_session", {"session_id": session["id"], "idempotency_key": "brief:" + result["operation_id"],
                                      "message": {"text": json.dumps(brief, ensure_ascii=False)}}, actor)
        return {"session": _session(session), "operation_id": result["operation_id"]}

    def call(self, action, arguments, actor):
        if actor != self.config["actor"]:
            raise OrchestrationError("Invalid controller.", "denied")
        if action == "start_session":
            return self._start(arguments, actor)
        if action == "send_session":
            message = arguments.get("message")
            if not isinstance(message, dict) or set(message) != {"text"} or not isinstance(message["text"], str):
                raise OrchestrationError("Expected a text message.", "invalid_arguments")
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

    def flush(self, limit=100, *, telemetry=False):
        source = "telemetry_events" if telemetry else "events"
        key = self.stream + ":" + source
        with self.app.store.transaction() as tx:
            cursor = tx.get("publication_cursor", key)
        after = cursor.data["after"] if cursor else 0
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
            self.publisher.publish(event["event_id"], event)
            after = event["seq"]
            with self.app.store.transaction() as tx:
                cursor = tx.put("publication_cursor", key, {"after": after}, cursor.version if cursor else None)
        if telemetry and page["next_after"] > after:  # Also advance past filtered observations.
            with self.app.store.transaction() as tx:
                tx.put("publication_cursor", key, {"after": page["next_after"]}, cursor.version if cursor else None)
        return len(events)
