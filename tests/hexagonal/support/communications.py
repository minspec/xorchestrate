"""WSGI client and local HTTP peer with controllable publication receipts."""
import hashlib
import json
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
from io import BytesIO
from threading import Thread
from urllib.parse import parse_qs
from wsgiref.util import setup_testing_defaults

TOKEN = "inert-controller-credential"


def request(api, method, path, body=None, *, token=TOKEN):
    route, _, query = path.partition("?")
    raw = body if isinstance(body, bytes) else json.dumps(body).encode() if body is not None else b""
    env = {"REQUEST_METHOD": method, "PATH_INFO": route, "QUERY_STRING": query,
           "CONTENT_TYPE": "application/json", "CONTENT_LENGTH": str(len(raw)), "wsgi.input": BytesIO(raw)}
    setup_testing_defaults(env)
    if token is not None:
        env["HTTP_AUTHORIZATION"] = "Bearer " + token
    response = {}

    def start_response(status, headers):
        response["status"] = int(status.split()[0])
        response["headers"] = dict(headers)

    content = b"".join(api(env, start_response))
    assert response["headers"]["Content-Type"].startswith("application/json")
    return response["status"], json.loads(content)


@contextmanager
def hub(*statuses):
    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            form = parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode(), keep_blank_values=True)
            received.append((self.path, self.headers, form))
            status = statuses[len(received) - 1] if len(received) <= len(statuses) else 200
            self.send_response(status)
            if status == 307:
                self.send_header("Location", "/redirected")
            self.send_header("Content-Type", "text/plain")
            self.end_headers()
            self.wfile.write(b"urn:uuid:fa370a2c-8d16-4920-bf94-d59cd72aa214")

        def log_message(self, *args):
            pass

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        worker = Thread(target=server.serve_forever, args=(0.01,), daemon=True)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/.well-known/mercure", received
        finally:
            server.shutdown()
            worker.join(2)


@contextmanager
def postgres_schema(dsn, monkeypatch):
    """Isolate each store contract in a schema created only for that check."""
    from uuid import uuid4

    import psycopg

    name = "xo_test_" + uuid4().hex
    schema = psycopg.sql.Identifier(name)
    with psycopg.connect(dsn, autocommit=True) as db, monkeypatch.context() as env:
        db.execute(psycopg.sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            scoped = psycopg.conninfo.make_conninfo(dsn, options="-csearch_path=" + name)
            env.setenv("XORCHESTRATE_POSTGRES_DSN", scoped)
            yield
        finally:
            db.execute(psycopg.sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


def legacy_binding(config):
    """The original managed worker hashed the entire unversioned startup document."""
    wire = json.dumps(config, sort_keys=True, separators=(",", ":")).encode()
    return {"id": config["orchestration_id"], "setup": hashlib.sha256(wire).hexdigest()}
