"""One configured orchestration per worker process. Nothing is installed in the operator's home."""
import logging
import os
import signal
import sys
import threading
from contextlib import contextmanager
from pathlib import Path

from .adapters.http_api import HttpApi
from .adapters.mercure import MercurePublisher
from .communications import ManagedCommands, Outbox, validate_team
from .composition import TelemetryDefaults, build, load_config, read_json
from .model import OrchestrationError, canonical_digest, public_error_code

_LOG = logging.getLogger(__name__)


def _check(condition, message):
    if not condition:
        raise OrchestrationError(message, "invalid_configuration")


@contextmanager
def worker_runtime(setup):
    """Compose from a trusted deployment document, before opening the HTTP listener."""
    allowed = {"orchestration_id", "runtime", "actor", "agents", "lead", "relationships", "context",
               "instructions", "http", "mercure"}
    _check(isinstance(setup, dict) and not setup.keys() - allowed, "Unexpected worker setup fields.")
    identity = setup.get("orchestration_id")
    _check(isinstance(identity, str) and identity.strip(), "Supply an orchestration_id.")
    validate_team(setup)
    http, hub = setup.get("http"), setup.get("mercure")
    _check(isinstance(http, dict) and not http.keys() - {"host", "port"} and type(http.get("port")) is int
           and 1 <= http["port"] <= 65535 and isinstance(http.get("host", "127.0.0.1"), str)
           and http.get("host", "127.0.0.1").strip(),
           "Supply an HTTP port and optional bind host.")
    _check(isinstance(hub, dict) and set(hub) == {"hub", "topic"}, "Supply the Mercure hub and private topic.")
    config = setup.get("runtime")
    _check(isinstance(config, dict) and isinstance(config.get("store"), dict), "Select a persistent runtime store.")
    store = config["store"]
    _check(store.get("adapter") != "memory" and isinstance(store.get("options", {}), dict)
           and store.get("options", {}).get("path") != ":memory:",
           "A managed worker requires persistent state.")
    try:
        publisher = MercurePublisher(hub["hub"], hub["topic"], os.getenv("XORCHESTRATE_MERCURE_TOKEN"))
        token = os.getenv("XORCHESTRATE_HTTP_TOKEN")
        _check(token and token != os.getenv("XORCHESTRATE_MERCURE_TOKEN"), "Supply separate worker credentials.")
    except ValueError as exc:
        raise OrchestrationError("Invalid Mercure settings or worker credentials.", "invalid_configuration") from exc

    # The existing collector keeps its protection and authorization rules for both stores.
    if config.get("telemetry") is None:
        telemetry = TelemetryDefaults(Path.cwd() / ".xorchestrate" / "telemetry", identity, identity).specification()
        if store.get("adapter") == "postgres":
            telemetry["options"].update(corpus={"adapter": "postgres"},
                                        artifacts={"adapter": "filesystem", "enabled": False})
        config = {**config, "telemetry": telemetry}
    with build(config) as runtime:
        app = runtime.application
        _check(all(a["driver"] in app.sessions for a in setup["agents"]), "An agent references an unknown driver.")
        if app.telemetry is not None:
            _check(app.telemetry.status().get("status") != "unavailable", "Configured telemetry is unavailable.")
        commands = ManagedCommands(app, setup)
        try:
            api = HttpApi(commands, actor=setup["actor"], token=token)
        except ValueError as exc:
            raise OrchestrationError("Invalid HTTP service credential.", "invalid_configuration") from exc
        # A restarted container may resume its log. A different session must use fresh storage.
        with app.store.transaction() as tx:
            owner = tx.get("orchestration", "owner")
            binding = {"id": identity, "setup": canonical_digest(setup)}
            if owner is None:
                _check(not tx.events(limit=1), "Worker storage already contains unrelated events.")
                tx.put("orchestration", "owner", binding)
            else:
                _check(owner.data == binding, "This store belongs to a different orchestration or setup.")
        for driver in app.sessions.values():
            use_log = getattr(driver, "use_observer_only", None)
            if callable(use_log):
                use_log()
        commands.provision()
        yield api, Outbox(app, publisher, stream=identity, actor=setup["actor"])


def _publish(outbox, stop):
    delay = 0
    while not stop.wait(delay):
        try:
            count = outbox.flush(limit=25)
            if outbox.app.telemetry is not None and not stop.is_set():
                count += outbox.flush(limit=25, telemetry=True)
            delay = 0 if count else 0.5
        except Exception as error:
            _LOG.warning("Publication pending (%s), retrying in 2 seconds.", public_error_code(error))
            delay = 2


def run_worker(path):
    try:
        from waitress.server import create_server
    except ImportError:
        raise OrchestrationError("Install the communications extra to run a worker.", "invalid_configuration") from None
    setup = read_json(sys.stdin.read()) if path == "-" else load_config(path)[0]
    with worker_runtime(setup) as (api, outbox):
        http = setup["http"]
        server = create_server(api, host=http.get("host", "127.0.0.1"), port=http["port"],
                               max_request_body_size=1048576)
        stop = threading.Event()
        sender = threading.Thread(target=_publish, args=(outbox, stop), name="publish", daemon=True)
        sender.start()
        previous = signal.signal(signal.SIGTERM, signal.default_int_handler)
        try:
            server.run()
        finally:
            signal.signal(signal.SIGTERM, previous)
            server.close()
            stop.set()
            sender.join(timeout=6)
