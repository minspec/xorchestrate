"""Authenticated WSGI input for a single configured service actor."""
import hmac
from http import HTTPStatus
from urllib.parse import parse_qsl

from ..model import OrchestrationError
from ..ports import CommandPort
from .process import decode_json, encode_json

_POST = {"work": "create_work", "assignments": "assign", "messages": "send_message", "sessions": "start_session"}
_PAGES = {"events": "events", "telemetry": "telemetry_events"}
_SESSION = {"messages": "send_session", "stop": "stop_session"}
_STATUS = {
    "storage_error": 503, "server_draining": 503, "invalid_request": 400, "invalid_arguments": 400, "no_recipients": 400,
    "denied": 403, "forbidden": 403, "review_required": 403, "not_found": 404,
    "conflict": 409, "invalid_state": 409, "stale_session": 409, "operation_unresolved": 409,
    "operation_unknown": 409, "result_unapplied": 409, "operation_failed": 502, "telemetry_unavailable": 503,
}


def _route(path, method):
    match path.split("/"):
        case ["", "v1", "status"]:
            return "GET", "worker_status", {}
        case ["", "v1", "diagnostics"]:
            return "GET", "diagnostics", {}
        case ["", "v1", "organization"]:
            return "GET", "organization", {}
        case ["", "v1", "termination"]:
            if method == "POST":
                return "POST", "terminate", {}
            return "GET", "termination", {}
        case ["", "v1", "inbox"]:
            return "GET", "inbox", {}
        case ["", "v1", name] if name in _POST:
            return "POST", _POST[name], {}
        case ["", "v1", name] if name in _PAGES:
            return "GET", _PAGES[name], {}
        case ["", "v1", "work", key] if key:
            return "GET", "get_work", {"work_id": key}
        case ["", "v1", "sessions", key, name] if key and name in _SESSION:
            return "POST", _SESSION[name], {"session_id": key}
    return None


class HttpApi:
    """Map a closed set of routes to application commands. Identity comes from configuration."""

    def __init__(self, commands: CommandPort, *, actor: str, token: str):
        if not isinstance(actor, str) or not actor.strip():
            raise ValueError("A service actor is required.")
        if not isinstance(token, str) or not token or not token.isascii() or not token.isprintable() or " " in token:
            raise ValueError("A nonempty bearer token without whitespace is required.")
        self._commands = commands
        self._actor = actor
        self._token = token

    def __call__(self, environ, start_response):
        headers = [("Content-Type", "application/json"), ("Cache-Control", "no-store")]
        try:
            status, result = self._dispatch(environ, headers)
            body = encode_json(result)
        except Exception:
            # An unexpected failure can contain credentials or private session data.
            status, body = 500, b'{"error":"internal_error"}'
        headers.append(("Content-Length", str(len(body))))
        start_response(f"{status} {HTTPStatus(status).phrase}", headers)
        return [body]

    def _dispatch(self, environ, headers):
        scheme, _, token = environ.get("HTTP_AUTHORIZATION", "").partition(" ")
        if scheme.lower() != "bearer" or not token.isascii() or not hmac.compare_digest(token, self._token):
            headers.append(("WWW-Authenticate", "Bearer"))
            return 401, {"error": "unauthorized"}
        try:
            # WSGI exposes the unquoted request path as Latin-1 encoded octets.
            route = _route(environ.get("PATH_INFO", "").encode("latin-1").decode("utf-8"), environ["REQUEST_METHOD"])
            if route is None:
                return 404, {"error": "not_found"}
            method, action, arguments = route
            if environ["REQUEST_METHOD"] != method:
                headers.append(("Allow", "GET, POST" if action == "termination" else method))
                return 405, {"error": "method_not_allowed"}
            query = environ.get("QUERY_STRING", "")
            if query and action not in _PAGES.values():
                return 400, {"error": "invalid_query"}
            for name, value in parse_qsl(query, keep_blank_values=True, strict_parsing=True, max_num_fields=2):
                if name not in ("after", "limit") or name in arguments or not value.isascii() or not value.isdecimal():
                    return 400, {"error": "invalid_query"}
                arguments[name] = int(value)
                if arguments[name] > 2**63 - 1:
                    return 400, {"error": "invalid_query"}
            if method == "POST":
                if environ.get("CONTENT_TYPE", "").partition(";")[0].strip().lower() != "application/json":
                    return 415, {"error": "unsupported_media_type"}
                length = environ.get("CONTENT_LENGTH", "")
                if not length.isascii() or not length.isdecimal():
                    return 400, {"error": "invalid_length"}
                size = int(length)
                if size > 1024 * 1024:
                    return 413, {"error": "body_too_large"}
                raw = environ["wsgi.input"].read(size)
                if len(raw) != size:
                    return 400, {"error": "incomplete_body"}
                body = decode_json(raw)
                if not isinstance(body, dict) or "actor" in body or arguments.keys() & body.keys():
                    return 400, {"error": "invalid_arguments"}
                arguments.update(body)
        except ValueError:
            return 400, {"error": "invalid_request"}
        try:
            return (202 if action == "terminate" else 200), self._commands.call(action, arguments, self._actor)
        except OrchestrationError as error:
            if error.code not in _STATUS:
                return 500, {"error": "internal_error"}
            return _STATUS[error.code], {"error": error.code}
