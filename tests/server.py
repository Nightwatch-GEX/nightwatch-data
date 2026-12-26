"""A local stand-in for the API that follows its documented rules."""

import gzip
import json
import threading
from collections import deque
from email.utils import formatdate
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from websockets.exceptions import ConnectionClosed
from websockets.sync.server import serve

TOKEN = {"token": "t0k3n", "expires_at": "2099-01-01T00:00:00.000Z"}


class FakeApi:
    """Answers requests from a script: a list of (status, headers, body) per path."""

    def __init__(self):
        self.script, self.seen, self.connections = {}, [], set()
        api = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            disable_nagle_algorithm = True

            def answer(self):
                path = self.path.split("?")[0]
                length = int(self.headers.get("Content-Length") or 0)
                api.seen.append((self.command, self.path, dict(self.headers), self.rfile.read(length)))
                api.connections.add(self.client_address)
                steps = api.script[path]
                step = steps.pop(0) if len(steps) > 1 else steps[0]
                step = step() if callable(step) else step
                if step == "cut":
                    self.close_connection = True
                    self.connection.close()
                    return
                status, headers, body = step
                if status == 200 and headers.get("ETag") and self.headers.get("If-None-Match") == headers["ETag"]:
                    status, body = 304, b""
                raw = body if isinstance(body, bytes) else json.dumps(body).encode()
                if "gzip" in self.headers.get("Accept-Encoding", "") and raw:
                    raw = gzip.compress(raw)
                    headers = {**headers, "Content-Encoding": "gzip"}
                self.send_response_only(status)
                self.send_header("Date", headers.get("Date", formatdate(usegmt=True)))
                for name, value in {"Content-Type": "application/json", **headers}.items():
                    if name != "Date":
                        self.send_header(name, value)
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            do_GET = do_POST = answer

            def log_message(self, *_):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, args=(0.02,), daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


class FakeStream:
    """Runs one scripted function per connection. The last one is repeated."""

    def __init__(self, *scripts, refuse=None, hello=True, retry_after=None):
        self.hello = hello
        self.received, self.connections, self.protocols = [], 0, []
        self.agents = []
        refusals = list(refuse or [])

        def handle(socket):
            number = self.connections
            self.connections += 1
            try:
                if self.hello:
                    socket.send(json.dumps({"type": "hello", "heartbeat_interval_seconds": 0.1}))
                scripts[min(number, len(scripts) - 1)](Peer(self, socket))
            except ConnectionClosed:
                pass

        def process_request(connection, request):
            self.protocols.append(request.headers.get("Sec-WebSocket-Protocol"))
            self.agent = request.headers.get("User-Agent")
            self.agents.append(self.agent)
            self.compressed = "permessage-deflate" in request.headers.get("Sec-WebSocket-Extensions", "")
            if refusals:
                response = connection.respond(refusals.pop(0), "refused")
                if retry_after is not None:
                    response.headers["Retry-After"] = str(retry_after)
                return response
            return None

        self.server = serve(
            handle, "127.0.0.1", 0, subprotocols=["dataplus-v1"], process_request=process_request, close_timeout=1
        )
        self.url = f"ws://127.0.0.1:{self.server.socket.getsockname()[1]}/v1/stream"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()


class Peer:
    def __init__(self, stream, socket):
        self.stream, self.socket = stream, socket
        self._early = deque()

    def send(self, message):
        self.socket.send(message if isinstance(message, (str, bytes)) else json.dumps(message))

    def receive(self, timeout=5):
        return self._early.popleft() if self._early else self._read(timeout)

    def _read(self, timeout=5):
        message = json.loads(self.socket.recv(timeout=timeout))
        self.stream.received.append(message)
        return message

    def accept(self):
        """Read a subscribe message and confirm it, as the server does."""
        message = self.receive()
        self.send({**message, "type": "subscribed"})
        return message

    def ping(self):
        self.send({"type": "ping"})
        # A request can be on its way before the client sees the ping. Keep it for the next receive.
        while (message := self._read())["type"] != "pong":
            self._early.append(message)

    def end(self, code, reason=""):
        self.socket.close(code, reason)
