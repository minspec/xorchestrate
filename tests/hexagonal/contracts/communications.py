"""Expectations observed at the two external communication boundaries."""
import json


def assert_private_update(request, topic, token):
    path, headers, form = request
    assert path == "/.well-known/mercure"
    assert headers.get_content_type() == "application/x-www-form-urlencoded"
    assert headers["Authorization"] == "Bearer " + token
    assert form.get("private") == ["on"]
    assert form["topic"] == [topic]
    data, = form["data"]
    event = json.loads(data)
    assert event["event_id"] and form["id"] == [event["event_id"]]
    return event


def assert_session_replay(post, first, second, driver):
    path = f"/v1/sessions/{first['id']}/messages"
    message = {"message": {"text": "Hold for review"}, "idempotency_key": "steer"}
    assert post(path, {**message, "session_id": second["id"]})[0] == 400
    status, receipt = post(path, message)
    assert status == 200
    assert post(path, message) == (200, receipt)
    assert post(path, {**message, "message": {"text": "Resume"}})[0] == 409
    assert driver.calls == [("send", first["backend"], message["message"])]
    assert post(f"/v1/sessions/{first['id']}/stop", {"idempotency_key": "cancel"})[0] == 200
    assert driver.calls[1:] == [("stop", first["backend"])]


def assert_command_events(events):
    expected = [
        ("work.created", "create"), ("assignment.created", "assign"), ("message.created", "enqueue"),
        ("session.start", "launch"), ("session.send", "launch"), ("session.send", "steer"), ("session.stop", "stop"),
    ]
    kinds = {kind for kind, _ in expected}
    assert [(e["type"], e.get("request_id")) for e in events if e["type"] in kinds] == expected


def assert_sealed_worker(get, receipt):
    status, current = get("/v1/termination")
    assert status == 200 and current == receipt
    status, worker = get("/v1/status")
    assert status == 200 and worker["state"] == "terminated" and not worker["accepting_work"]
    status, sample = get("/v1/diagnostics")
    assert status == 200 and sample["orchestration_id"] == receipt["orchestration_id"]
    status, events = get("/v1/events?limit=1000")
    assert status == 200
    status, observations = get("/v1/telemetry?limit=1000")
    assert status == 200 and observations["complete"] and observations["events"]
    assert receipt["durable_positions"] == {"events": events["events"][-1]["seq"], "telemetry": observations["cutoff"]}
