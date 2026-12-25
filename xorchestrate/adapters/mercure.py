"""Publish private Mercure updates to one operator-configured topic."""

from contextlib import closing
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from threading import TIMEOUT_MAX
from urllib.parse import urlencode, urlsplit

from ..model import JSON
from .process import encode_json


class MercurePublisher:
    """One attempt per call. The outbox owns retries and the stable event ID."""

    def __init__(self, hub: str, topic: str, token: str, *, timeout: float = 5.0):
        if not all(isinstance(s, str) and s and s.isprintable() and s == s.strip() for s in (hub, topic, token)):
            raise ValueError("Mercure requires a hub, topic and publisher token.")
        if not token.isascii() or " " in token or topic == "*":
            raise ValueError("Invalid Mercure token or topic.")
        if type(timeout) not in (int, float) or not 0 < timeout <= TIMEOUT_MAX:
            raise ValueError("Invalid Mercure socket timeout.")
        try:
            endpoint = urlsplit(hub)
            port = endpoint.port
        except ValueError:
            raise ValueError("Invalid Mercure hub URL.") from None
        local = endpoint.scheme == "http" and endpoint.hostname in {"localhost", "127.0.0.1", "::1"}
        if (not endpoint.hostname or endpoint.username is not None or port == 0
                or not hub.isascii() or " " in hub or endpoint.query or endpoint.fragment
                or (endpoint.scheme != "https" and not local)):
            raise ValueError("Use an HTTPS Mercure hub without credentials, query or fragment (HTTP only on loopback).")
        self._connection = HTTPConnection if local else HTTPSConnection
        self._host = endpoint.hostname
        self._port = port or self._connection.default_port
        self._path = endpoint.path or "/"
        self._topic = topic
        self._token = token
        self._timeout = timeout

    def publish(self, event_id: str, event: JSON) -> None:
        if (not isinstance(event_id, str) or not event_id or event_id == "earliest" or event_id.startswith("#")
                or not event_id.isascii() or not event_id.isprintable() or event_id != event_id.strip()):
            raise ValueError("Invalid Mercure event ID.")
        body = urlencode({"topic": self._topic, "private": "on", "id": event_id, "data": encode_json(event)})
        headers = {"Content-Type": "application/x-www-form-urlencoded", "Authorization": "Bearer " + self._token}
        # A direct connection never forwards credentials to proxies or follows redirects.
        try:
            with closing(self._connection(self._host, self._port, timeout=self._timeout)) as connection:
                connection.request("POST", self._path, body, headers)
                with connection.getresponse() as response:
                    media_type = response.getheader("Content-Type", "").partition(";")[0].strip().lower()
                    if response.status == 200 and media_type == "text/plain":
                        # The hub may assign its own cursor instead of echoing the supplied ID.
                        receipt = response.read(4097)
                        if (response.length in (None, 0) and len(receipt) <= 4096
                                and receipt.strip() and receipt.decode("utf-8").isprintable()):
                            return
        except (OSError, HTTPException, ValueError):
            raise OSError("Mercure publication could not be confirmed.") from None
        raise OSError(f"Invalid Mercure acknowledgement (HTTP {response.status}).")
