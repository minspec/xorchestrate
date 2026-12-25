"""External service commands and delivery of committed private events."""
import os
from contextlib import closing
from functools import partial

import pytest
from xcontracts.testing import state_store

from tests.hexagonal.contracts.communications import assert_private_update, assert_session_replay
from tests.hexagonal.support.application import application, make_store
from tests.hexagonal.support.communications import TOKEN, hub, postgres_schema, request
from tests.hexagonal.support.delivery import Native
from xorchestrate.adapters.http_api import HttpApi
from xorchestrate.adapters.mercure import MercurePublisher
from xorchestrate.adapters.policies import RuleGuardrail
from xorchestrate.adapters.postgres import PostgresStore
from xorchestrate.adapters.process import command_options
from xorchestrate.communications import ManagedCommands, Outbox
from xorchestrate.external import worker_runtime
from xorchestrate.model import OrchestrationError

TOPIC = "https://example.test/runs/1"
PUBLISHER = "inert-publisher-credential"


def test_http_credentials_routes_and_policy_precede_work_creation():
    app = application()
    api = HttpApi(app, actor="controller", token=TOKEN)
    post = partial(request, api, "POST", "/v1/work")
    body = {"goal": "inspect"}
    for token in (None, "incorrect"):
        assert post(body, token=token)[0] == 401
    assert request(api, "POST", "/v1/invoke", {})[0] == 404
    assert post({**body, "actor": "owner"})[0] == 400
    assert post(b'{"goal":"first","goal":"second"}')[0] == 400
    assert post({"goal": "a" * 1048576})[0] == 413
    app.guardrail = RuleGuardrail({"rules": [{"actors": ["controller"], "actions": ["create_work"], "effect": "deny"}]})
    assert post(body)[0] == 403
    assert app.call("list_work", {})["work"] == []


def test_http_work_assignment_message_and_event_cursor():
    app = application()
    app.call("add_actor", {"actor_id": "lead"})
    api = HttpApi(app, actor="controller", token=TOKEN)
    status, created = request(api, "POST", "/v1/work", {"goal": "inspect"})
    assert status == 200 and created["work"]["created_by"] == "controller"
    work = created["work"]["id"]
    status, assigned = request(api, "POST", "/v1/assignments", {"actor_id": "lead", "work_id": work})
    assert status == 200
    status, snapshot = request(api, "GET", f"/v1/work/{work}")
    assert status == 200 and snapshot["assignments"] == [assigned["assignment"]]
    body = {"thread_id": "review", "work_id": work, "destination": {"actor": "lead"}, "body": "Check tests"}
    assert request(api, "POST", "/v1/messages", body)[0] == 200
    message, = app.call("inbox", {"work_id": work}, actor="lead")["messages"]
    assert (message["sender"], message["thread_id"], message["body"]) == ("controller", "review", "Check tests")
    status, page = request(api, "GET", "/v1/events?after=1&limit=1")
    assert status == 200
    event, = page["events"]
    assert (event["type"], event["seq"]) == ("work.created", 2)


def test_http_direct_session_targets_older_conversation_once():
    driver = Native()
    app = application(driver=driver)
    api = HttpApi(app, actor="controller", token=TOKEN)
    first, second = [app.call("start_session", {"driver": "agent", "specification": {}, "idempotency_key": key})["session"]
                     for key in ("older", "newer")]
    assert first["backend"] != second["backend"]
    assert_session_replay(partial(request, api, "POST"), first, second, driver)


def test_mercure_retries_committed_event_after_restart_and_retains_progress(tmp_path):
    path = tmp_path / "state.db"
    with hub(503, 200) as (url, received):
        publisher = MercurePublisher(url, TOPIC, PUBLISHER)
        with closing(make_store("sqlite", path)) as store:
            with pytest.raises(RuntimeError, match="abort"):
                with store.transaction() as tx:
                    tx.emit({"type": "work.created", "record_id": "aborted"})
                    raise RuntimeError("abort")
            work = application(store).call("create_work", {"goal": "keep"})["work"]
            with pytest.raises(OSError):
                Outbox(application(store), publisher, stream="test", actor="controller").flush()
        with closing(make_store("sqlite", path)) as store:
            assert Outbox(application(store), publisher, stream="test", actor="controller").flush() == 1
        with closing(make_store("sqlite", path)) as store:
            assert Outbox(application(store), publisher, stream="test", actor="controller").flush() == 0
    first, retry = [assert_private_update(sent, TOPIC, PUBLISHER) for sent in received]
    assert first == retry
    assert (first["type"], first["work_id"], first["seq"]) == ("work.created", work["id"], 1)


def test_mercure_refuses_redirect_without_forwarding_publisher_credentials():
    with hub(307) as (url, received):
        with pytest.raises(OSError):
            MercurePublisher(url, TOPIC, PUBLISHER).publish("urn:uuid:b5fb3d80-485a-46df-a042-213de592adf5", {})
    assert len(received) == 1


@pytest.fixture
def managed_config():
    return {
        "actor": "controller", "lead": "primary", "instructions": "Keep it small", "context": {"repo": "demo"},
        "agents": [
            {"actor_id": "primary", "roles": ["lead"], "driver": "agent",
             "instructions": "Check changes", "context": {"language": "python"}},
            {"actor_id": "reader", "roles": ["reviewer"], "driver": "agent", "instructions": "Reader only"},
        ],
        "relationships": [{"source": "primary", "target": "reader", "relationship": "supervises"}],
    }


def test_managed_start_provisions_routing_and_sends_only_the_leads_brief_once(managed_config):
    driver = Native()
    app = application(driver=driver)
    managed = ManagedCommands(app, managed_config)
    managed.provision()
    managed.provision()
    destination = {"relationship": {"name": "supervises"}}
    routed = app.call("send_message", {"destination": destination, "body": "Review"}, actor="primary")
    assert routed["message"]["recipients"] == ["reader"]
    assert len(routed["message"]["routing_snapshot"]["relations"]) == 1
    api = HttpApi(managed, actor="controller", token=TOKEN)
    post = partial(request, api, "POST")
    status, created = post("/v1/work", {"goal": "Investigate regression"})
    assert status == 200
    work = created["work"]["id"]
    app.call("record_result", {"work_id": work, "result": {"finding": "Regressed"}}, actor="reader")
    status, snapshot = request(api, "GET", f"/v1/work/{work}")
    assert status == 200 and snapshot["results"][0]["result"] == {"finding": "Regressed"}
    start = {"work_id": work, "idempotency_key": "go"}
    for override in ({"driver": "other"}, {"specification": {"command": ["other"]}}):
        assert post("/v1/sessions", {**start, **override})[0] == 400
    status, receipt = post("/v1/sessions", start)
    assert status == 200 and "backend" not in receipt["session"]
    assert post("/v1/sessions", start)[1]["session"]["id"] == receipt["session"]["id"]
    session, = app.call("list_sessions", {"work_id": start["work_id"]})["sessions"]
    assert session["id"] == receipt["session"]["id"] and session["actor_id"] == "primary"
    assert driver.count == 1
    (method, backend, message), = driver.calls
    assert method == "send" and backend == session["backend"]
    for fragment in ("Investigate regression", "Keep it small", "Check changes", "demo", "python", "supervises", "reader"):
        assert fragment in message["text"]
    assert "Reader only" not in message["text"]


def test_worker_credentials_do_not_pass_to_harnesses_by_inheritance(monkeypatch):
    names = {"XORCHESTRATE_HTTP_TOKEN", "XORCHESTRATE_MERCURE_TOKEN", "XORCHESTRATE_POSTGRES_DSN"}
    for name in names:
        monkeypatch.setenv(name, "private")
    monkeypatch.setenv("AGENT_SETTING", "available")
    env = command_options({"command": ["agent"], "inherit_env": True})["env"]
    assert env["AGENT_SETTING"] == "available" and not names.intersection(env)


def test_container_boot_validates_before_setup_and_resumes_only_its_own_work(tmp_path, monkeypatch, managed_config):
    home, state = tmp_path / "home", tmp_path / "store.db"
    monkeypatch.setenv("XORCHESTRATE_HOME", str(home))
    monkeypatch.setenv("XORCHESTRATE_HTTP_TOKEN", TOKEN)
    monkeypatch.setenv("XORCHESTRATE_MERCURE_TOKEN", PUBLISHER)
    runtime = {"store": {"adapter": "sqlite", "options": {"path": str(state)}},
               "sessions": {"agent": {"adapter": "jsonrpc", "options": {"command": ["inert"]}}},
               "telemetry": {"enabled": False}}
    with hub() as (url, received):
        config = {**managed_config, "orchestration_id": "demo-1", "http": {"port": 8080},
                  "mercure": {"hub": url, "topic": TOPIC}, "runtime": runtime}
        invalid = {**config, "relationships": [{**config["relationships"][0], "target": "absent"}]}
        with pytest.raises(OrchestrationError), worker_runtime(invalid):
            pytest.fail("An unknown relationship target reached startup")
        assert not state.exists() and not received
        with worker_runtime(config) as (api, _):
            status, created = request(api, "POST", "/v1/work", {"goal": "Persist across restart"})
            assert status == 200 and created["work"]["created_by"] == "controller"
        with pytest.raises(OrchestrationError), worker_runtime({**config, "orchestration_id": "demo-2"}):
            pytest.fail("A different orchestration reused the worker store")
        with worker_runtime(config) as (api, outbox):
            status, snapshot = request(api, "GET", f"/v1/work/{created['work']['id']}")
            assert status == 200 and snapshot["work"] == created["work"]
            assert outbox.flush() > 0
    assert not home.exists()
    events = [assert_private_update(sent, TOPIC, PUBLISHER) for sent in received]
    assert [e["work_id"] for e in events if e["type"] == "work.created"] == [created["work"]["id"]]


def test_controller_receives_its_reply_over_http_and_mercure_without_peer_content(managed_config):
    app = application()
    commands = ManagedCommands(app, managed_config)
    commands.provision()
    api = HttpApi(commands, actor="controller", token=TOKEN)
    for recipient, body in (("controller", "Ready for review"), ("reader", "Peer notes")):
        app.call("send_message", {"destination": {"actor": recipient}, "thread_id": "review", "body": body},
                 actor="primary")
    status, inbox = request(api, "GET", "/v1/inbox")
    assert status == 200
    reply, = inbox["messages"]
    assert (reply["sender"], reply["thread_id"], reply["body"]) == ("primary", "review", "Ready for review")
    with hub() as (url, received):
        Outbox(app, MercurePublisher(url, TOPIC, PUBLISHER), stream="test", actor="controller").flush()
    events = [assert_private_update(sent, TOPIC, PUBLISHER) for sent in received]
    assert [e["message"] for e in events if "message" in e] == [reply]
    assert "Peer notes" not in str(events) and "routing_snapshot" not in reply
    app.guardrail = RuleGuardrail({"rules": [{"actors": ["controller"], "actions": ["inbox"], "effect": "deny"}]})
    assert request(api, "GET", "/v1/inbox")[0] == 403
    with hub() as (url, received):
        Outbox(app, MercurePublisher(url, TOPIC, PUBLISHER), stream="restricted", actor="controller").flush()
    updates = [assert_private_update(sent, TOPIC, PUBLISHER) for sent in received]
    assert sum(event["type"] == "message.created" for event in updates) == 2
    assert all("message" not in event for event in updates)


def test_postgres_store_contracts_and_worker_telemetry_survive_replacement(tmp_path, monkeypatch, managed_config):
    dsn = os.environ.get("XORCHESTRATE_TEST_POSTGRES_DSN")
    if not dsn:
        pytest.skip("Set XORCHESTRATE_TEST_POSTGRES_DSN for PostgreSQL conformance and restart")
    for check in state_store.CHECKS:
        with postgres_schema(dsn, monkeypatch):
            check(lambda: PostgresStore({}))
    monkeypatch.setenv("XORCHESTRATE_HTTP_TOKEN", TOKEN)
    monkeypatch.setenv("XORCHESTRATE_MERCURE_TOKEN", PUBLISHER)
    config = {**managed_config, "orchestration_id": "pg-demo", "http": {"port": 8080},
              "mercure": {"hub": "https://example.test/.well-known/mercure", "topic": TOPIC},
              "runtime": {"store": {"adapter": "postgres"},
                          "sessions": {"agent": {"adapter": "jsonrpc", "options": {"command": ["inert"]}}}}}
    with postgres_schema(dsn, monkeypatch):
        monkeypatch.chdir(tmp_path)
        with worker_runtime(config) as (api, _):
            status, created = request(api, "POST", "/v1/work", {"goal": "Preserve evidence"})
            assert status == 200
            work_id = created["work"]["id"]
        (tmp_path / "replacement").mkdir()
        monkeypatch.chdir(tmp_path / "replacement")
        with worker_runtime(config) as (api, _):
            status, page = request(api, "GET", "/v1/telemetry")
            assert status == 200
            assert any(e["event_type"] == "application.completed" and e["context"].get("work_id") == work_id
                       for e in page["events"])
            status, snapshot = request(api, "GET", f"/v1/work/{work_id}")
            assert status == 200 and snapshot["work"] == created["work"]


def test_worker_publishes_agent_text_beyond_the_poll_buffer(tmp_path, monkeypatch, managed_config):
    from tests.hexagonal.support.native import peer_options

    monkeypatch.setenv("XORCHESTRATE_HTTP_TOKEN", TOKEN)
    monkeypatch.setenv("XORCHESTRATE_MERCURE_TOKEN", PUBLISHER)
    monkeypatch.chdir(tmp_path)
    options = peer_options("codex", fixture="session", max_pending_messages=2)
    runtime = {"store": {"adapter": "sqlite", "options": {"path": str(tmp_path / "work.db")}},
               "sessions": {"agent": {"adapter": "codex", "options": options}}}
    with hub() as (url, received):
        setup = {**managed_config, "orchestration_id": "test", "runtime": runtime,
                 "http": {"port": 8080}, "mercure": {"hub": url, "topic": TOPIC}}
        with worker_runtime(setup) as (api, outbox):
            post = partial(request, api, "POST")
            work = post("/v1/work", {"goal": "Plan changes"})[1]["work"]
            status, started = post("/v1/sessions", {"work_id": work["id"], "idempotency_key": "start"})
            assert status == 200
            session = started["session"]["id"]
            for text in ("one", "two", "three"):
                assert post(f"/v1/sessions/{session}/messages", {"idempotency_key": text, "message": {"text": text}})[0] == 200
            assert post(f"/v1/sessions/{session}/stop", {"idempotency_key": "stop"})[0] == 200
            status, page = request(api, "GET", "/v1/telemetry")
            assert status == 200 and page["events"]
            assert all("payload" not in event and "backend" not in event for event in page["events"])
            outbox.flush(telemetry=True)
    updates = [assert_private_update(sent, TOPIC, PUBLISHER) for sent in received]
    assert [u["text"] for u in updates if u.get("session_id") == session and "text" in u][-3:] == [
        "echo:one", "echo:two", "echo:three"]
