"""Worker identity across deployments and read-only controller views."""
from .capability_execution import observation_scope
from .model import OrchestrationError, canonical_digest, record_view


def validate_version(setup):
    version = setup.get("setup_version", 1)
    if type(version) is not int or version != 1:
        raise OrchestrationError("Unsupported worker setup_version.", "invalid_configuration")


def _identity(setup):
    # Moving the listener or publisher does not change the team or the private audience.
    runtime = {"version": 1, **setup["runtime"]}
    if runtime.get("telemetry") is None:
        runtime.pop("telemetry", None)
    agents = [{"name": a["actor_id"], "roles": [], "metadata": {}, "context": {}, "instructions": "", **a}
              for a in setup["agents"]]
    return canonical_digest({
        "setup_version": 1, "orchestration_id": setup["orchestration_id"], "actor": setup["actor"],
        "lead": setup["lead"], "agents": agents, "relationships": setup.get("relationships", []),
        "context": setup.get("context", {}), "instructions": setup.get("instructions", ""),
        "runtime": runtime, "topic": setup["mercure"]["topic"],
    })


def bind_setup(store, setup):
    """Upgrade the old whole-document digest only on presentation of the original setup."""
    identity = setup["orchestration_id"]
    binding = {"id": identity, "setup_version": 1, "setup": _identity(setup)}
    with store.transaction() as tx:
        owner = tx.get("orchestration", "owner")
        if owner is None:
            if tx.events(limit=1):
                raise OrchestrationError("Worker storage already contains unrelated events.", "invalid_configuration")
            tx.put("orchestration", "owner", binding)
        elif owner.data != binding:
            original = {k: v for k, v in setup.items() if k != "setup_version"}
            if owner.data != {"id": identity, "setup": canonical_digest(original)}:
                raise OrchestrationError("This store belongs to a different orchestration or setup.", "invalid_configuration")
            tx.put("orchestration", "owner", binding, owner.version)


def _visible(app, actor, action, arguments):
    result = app.call(action, arguments, actor)
    visible, contexts = app.inspection.project_result(action, actor, action, result, {})
    with app.store.transaction() as tx:
        app.inspection.verify_contexts(tx, contexts)
    return visible


def _sessions(app, actor):
    # An old active record can outlive the container that owned its driver.
    live = set(app.live_sessions())
    rows = _visible(app, actor, "list_sessions", {})["sessions"]
    return [{**{k: row.get(k) for k in ("id", "actor_id", "work_id", "status")},
             "active": row["id"] in live and row["status"] == "active"} for row in rows]


def _capabilities(app, actor):
    """Report authorized local descriptors without starting processes during a health check."""
    names = []
    complete = True
    for name, provider in app.providers.items():
        if getattr(provider, "discovery_is_local", False) is not True:
            complete = False
            continue
        try:
            visible = _visible(app, actor, "capabilities", {"provider": name})
            names.extend(item["name"] for item in visible["capabilities"])
        except OrchestrationError:
            complete = False
    return sorted(names), complete


def status(app, setup, state, outbox, describe_backlog):
    actor = setup["actor"]
    active = None
    storage = "available"
    names, complete = [], False
    with observation_scope({"observation": "none"}):
        try:
            sessions = _sessions(app, actor)
            active = sorted({s["actor_id"] for s in sessions if s["active"] and s["actor_id"]})
        except OrchestrationError as error:
            if error.code not in {"denied", "review_required"}:
                storage = "unavailable"
        except Exception:
            storage = "unavailable"
        if storage == "available" and state == "running":
            names, complete = _capabilities(app, actor)
    try:
        events, after = outbox.positions()
    except Exception:
        events, after = None, None
    backlog = {"events": describe_backlog(events), "telemetry": None}
    telemetry = "disabled"
    if app.telemetry is not None:
        try:
            inspect = getattr(app.telemetry, "publication_backlog", None)
            position = inspect(after) if after is not None and callable(inspect) else None
            if position is not None:
                backlog["telemetry"] = describe_backlog(position)
                telemetry = "available"
            else:
                telemetry = "available" if app.telemetry.status()["status"] == "ready" else "unavailable"
        except Exception:
            telemetry = "unavailable"
    ready = state == "running" and storage == "available"
    operations = ["worker_status", "diagnostics", "organization", "get_work", "events", "inbox", "termination"]
    if telemetry == "available":
        operations.append("telemetry_events")
    if ready:
        operations.extend(["create_work", "assign", "start_session", "send_message", "send_session", "stop_session", "terminate"])
    return {"orchestration_id": setup["orchestration_id"], "state": state, "ready": ready, "accepting_work": ready,
            "supported_versions": {"api": [1], "setup": [1], "runtime": [1]}, "operations": operations,
            "capabilities": names, "capabilities_complete": complete, "storage": storage, "telemetry": telemetry,
            "http": "available", "publication": outbox.publication, "publication_backlog": backlog,
            "configured_agents": [a["actor_id"] for a in setup["agents"]],
            "active_agents": active}


def organization(app, setup):
    actor = setup["actor"]
    with observation_scope({"observation": "none"}):
        actors = _visible(app, actor, "list_actors", {})["actors"]
        sessions = _sessions(app, actor)
        with app.store.transaction() as tx:
            edges = [record_view(r) for r in tx.list("relation")]
            assignments = [record_view(r) for r in tx.list("assignment")]
        graph, contexts = app.inspection.project_records("organization", actor, {"edges": ("relation", edges)})
        work, checks = app.inspection.project_records("get_work", actor, {"assignments": ("assignment", assignments)})
        with app.store.transaction() as tx:
            app.inspection.verify_contexts(tx, contexts + checks)
    active = {s["actor_id"] for s in sessions if s["active"]}
    return {"orchestration_id": setup["orchestration_id"], "lead": setup["lead"], "sessions": sessions,
            "agents": [{"actor_id": a["id"], "roles": a["roles"], "name": a["name"], "active": a["id"] in active}
                       for a in actors if a["id"] != actor],
            "relationships": [{k: r[k] for k in ("source", "target", "relationship")} for r in graph["edges"]],
            "assignments": [{k: a[k] for k in ("id", "work_id", "actor_id", "role")} for a in work["assignments"]]}
