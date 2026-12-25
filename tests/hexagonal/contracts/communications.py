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
