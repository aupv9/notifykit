#!/usr/bin/env python3
"""Runs an SDK's tests against real NotifyKit servers.

    python3 sdks/harness/run.py [--no-build] -- <command> [args...]

Starts, on free loopback ports:

* a server in dev auth mode (identity from `x-notifykit-tenant` /
  `x-notifykit-user` headers or `?tenant=&user=`),
* a server in JWT mode (HS256 secret, leeway 0, so expiry is exact),
* a control endpoint that makes TCP proxies in front of either server
  (to cut or freeze connections) and mints tokens for the JWT server,

then runs the command with these variables set, and stops everything when
it exits (its exit code is ours):

    NOTIFYKIT_TEST_URL       http://127.0.0.1:<port>   (dev auth)
    NOTIFYKIT_TEST_JWT_URL   http://127.0.0.1:<port>   (JWT auth)
    NOTIFYKIT_TEST_CONTROL   http://127.0.0.1:<port>   (see below)

Both servers send SSE heartbeats every second and tell clients to retry
after 100-200 ms, so drop and idle scenarios run fast, and allow any
browser origin (CORS), for in-browser tests.

Control API (JSON):

    POST   /proxies                {"upstream": "dev"|"jwt"}  -> 201 {"id", "url"}
    GET    /proxies/<id>           -> {"active": n, "total": n}   connections
    POST   /proxies/<id>/cut       close every open connection (new ones work)
    POST   /proxies/<id>/freeze    open connections stop carrying anything,
                                   data or closes, both ways (new ones work)
    DELETE /proxies/<id>
    POST   /token                  {"sub", "tenant_id"?, "scope"?, "ttl_secs"?,
                                    "exp"?} -> {"token"}   HS256 for the JWT server
    GET    /hooks?id=<notification id>
                                   -> [{"path", "attempt", "signature_valid", "body"}]
                                   webhooks the servers delivered for it
    PUT    /hook-secrets/<path>    {"secret"}: check webhooks POSTed to
                                   /hooks/<path> with this secret (tenant
                                   endpoints have their own)

Both servers have external delivery enabled: a webhook endpoint named
"sdk-tests" subscribed to every `WEBHOOK_*` notification, pointing back at
the control endpoint (which checks its Standard Webhooks signature). So
device registration and delivery reports work, and a durable
`WEBHOOK_*` notification shows up under `/hooks`. Tenants may register
their own endpoints (`/v1/webhooks`), plain HTTP and loopback included, so
they can point them at `<control>/hooks/<path>`.

Uses only the Python standard library.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import hashlib
import hmac
import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SECRET = "notifykit-sdk-tests-secret-0123456789abcdef"
WEBHOOK_SECRET = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"
ISSUER = "notifykit-sdk-tests"
AUDIENCE = "notifykit"


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def mint(claims: dict) -> str:
    now = int(time.time())
    body = {"iss": ISSUER, "aud": AUDIENCE, "iat": now}
    ttl = claims.pop("ttl_secs", 300)
    body["exp"] = claims.pop("exp", now + ttl)
    body.update(claims)
    header = b64url(json.dumps({"alg": "HS256", "typ": "JWT"}).encode())
    payload = b64url(json.dumps(body).encode())
    signature = hmac.new(SECRET.encode(), f"{header}.{payload}".encode(), hashlib.sha256)
    return f"{header}.{payload}.{b64url(signature.digest())}"


class Proxy:
    """A TCP proxy whose open connections can be cut or frozen."""

    def __init__(self, upstream_port: int):
        self.upstream_port = upstream_port
        self.connections: set[Connection] = set()
        self.total = 0
        self.server: asyncio.base_events.Server | None = None

    async def start(self) -> int:
        self.server = await asyncio.start_server(self.accept, "127.0.0.1", 0)
        return self.server.sockets[0].getsockname()[1]

    async def accept(self, client_reader, client_writer):
        try:
            server_reader, server_writer = await asyncio.open_connection(
                "127.0.0.1", self.upstream_port
            )
        except OSError:
            client_writer.close()
            return
        connection = Connection(client_writer, server_writer)
        self.connections.add(connection)
        self.total += 1
        try:
            await asyncio.gather(
                connection.pump(client_reader, server_writer),
                connection.pump(server_reader, client_writer),
            )
        finally:
            connection.close()
            self.connections.discard(connection)

    def cut(self):
        for connection in list(self.connections):
            connection.close()

    def freeze(self):
        for connection in self.connections:
            connection.frozen = True

    async def stop(self):
        self.cut()
        if self.server:
            self.server.close()


class Connection:
    def __init__(self, client_writer, server_writer):
        self.writers = (client_writer, server_writer)
        self.frozen = False

    async def pump(self, reader, writer):
        try:
            while data := await reader.read(65536):
                if not self.frozen:
                    writer.write(data)
                    await writer.drain()
        except (OSError, asyncio.CancelledError):
            pass
        finally:
            # Frozen, the path is a black hole: one side closing goes
            # unnoticed by the other, which must time out on its own.
            if not self.frozen:
                self.close()

    def close(self):
        for writer in self.writers:
            if not writer.is_closing():
                # Abort (RST) rather than close: like a dropped network
                # path, nothing is flushed.
                transport = writer.transport
                transport.abort()


def webhook_signature_valid(headers: dict[str, str], body: bytes, secret: str) -> bool:
    key = base64.b64decode(secret.removeprefix("whsec_"))
    message = f"{headers.get('webhook-id')}.{headers.get('webhook-timestamp')}.".encode() + body
    expected = "v1," + base64.b64encode(hmac.new(key, message, hashlib.sha256).digest()).decode()
    return expected in headers.get("webhook-signature", "").split()


class Control:
    def __init__(self):
        self.upstreams: dict[str, int] = {}
        self.proxies: dict[str, Proxy] = {}
        self.hooks: list[dict] = []
        self.hook_secrets: dict[str, str] = {}

    async def handle(self, reader, writer):
        try:
            request_line = (await reader.readline()).decode().strip()
            if not request_line:
                return
            method, target, _ = request_line.split(" ", 2)
            path, _, query = target.partition("?")
            headers = {}
            while (line := (await reader.readline()).decode().strip()) != "":
                name, _, value = line.partition(":")
                headers[name.strip().lower()] = value.strip()
            length = int(headers.get("content-length", "0"))
            raw = await reader.readexactly(length) if length else b""
            if path.startswith("/hooks/"):
                hook_path = path.removeprefix("/hooks/")
                secret = self.hook_secrets.get(hook_path, WEBHOOK_SECRET)
                self.hooks.append(
                    {
                        "id": headers.get("webhook-id"),
                        "path": hook_path,
                        "attempt": int(headers.get("notifykit-attempt", "0")),
                        "signature_valid": webhook_signature_valid(headers, raw, secret),
                        "body": json.loads(raw),
                    }
                )
                status, reply = 204, None
            else:
                body = json.loads(raw) if raw.strip() else {}
                params = dict(pair.partition("=")[::2] for pair in query.split("&") if pair)
                status, reply = await self.route(method, path.rstrip("/"), body, params)
        except Exception as err:  # noqa: BLE001 - report anything to the test
            status, reply = 400, {"error": str(err)}
        payload = b"" if reply is None else json.dumps(reply).encode()
        reason = {200: "OK", 201: "Created", 204: "No Content", 400: "Bad Request", 404: "Not Found"}
        head = f"HTTP/1.1 {status} {reason.get(status, 'Status')}\r\n"
        head += f"Content-Length: {len(payload)}\r\nContent-Type: application/json\r\n"
        head += "Connection: close\r\n\r\n"
        writer.write(head.encode() + payload)
        await writer.drain()
        writer.close()

    async def route(self, method: str, path: str, body: dict, params: dict):
        parts = [part for part in path.split("/") if part]
        if method == "PUT" and len(parts) == 2 and parts[0] == "hook-secrets":
            self.hook_secrets[parts[1]] = body["secret"]
            return 204, None
        if method == "GET" and parts == ["hooks"]:
            wanted = params.get("id")
            hooks = [hook for hook in self.hooks if wanted is None or hook["id"] == wanted]
            return 200, [{k: v for k, v in hook.items() if k != "id"} for hook in hooks]
        if method == "POST" and parts == ["token"]:
            return 200, {"token": mint(dict(body))}
        if method == "POST" and parts == ["proxies"]:
            upstream = body.get("upstream", "dev")
            proxy = Proxy(self.upstreams[upstream])
            port = await proxy.start()
            self.proxies[str(port)] = proxy
            return 201, {"id": str(port), "url": f"http://127.0.0.1:{port}"}
        if len(parts) >= 2 and parts[0] == "proxies" and parts[1] in self.proxies:
            proxy = self.proxies[parts[1]]
            action = parts[2] if len(parts) > 2 else None
            if method == "GET" and action is None:
                return 200, {"active": len(proxy.connections), "total": proxy.total}
            if method == "POST" and action == "cut":
                proxy.cut()
                return 204, None
            if method == "POST" and action == "freeze":
                proxy.freeze()
                return 204, None
            if method == "DELETE" and action is None:
                await proxy.stop()
                del self.proxies[parts[1]]
                return 204, None
        return 404, {"error": f"no route for {method} {path}"}


def start_server(binary: Path, port: int, extra: dict[str, str], log) -> subprocess.Popen:
    env = dict(os.environ)
    env.update(
        {
            "NOTIFYKIT_CONFIG": "/nonexistent/notifykit.toml",
            "NOTIFYKIT_LISTEN": f"127.0.0.1:{port}",
            "NOTIFYKIT_METRICS__ENABLED": "false",
            "NOTIFYKIT_GRPC__ENABLED": "false",
            "NOTIFYKIT_SSE__KEEP_ALIVE_SECS": "1",
            "NOTIFYKIT_SSE__RETRY_BASE_MS": "100",
            "NOTIFYKIT_SSE__RETRY_JITTER_MS": "100",
            "NOTIFYKIT_CHANNELS__RETRY_BASE_MS": "100",
            "NOTIFYKIT_CHANNELS__POLL_INTERVAL_MS": "50",
            # Browser tests load their page from another port.
            "NOTIFYKIT_CORS__ALLOWED_ORIGINS": "*",
            "RUST_LOG": os.environ.get("NOTIFYKIT_TEST_LOG", "warn"),
        }
    )
    env.update(extra)
    return subprocess.Popen([str(binary)], env=env, stdout=log, stderr=log)


def wait_healthy(url: str, process: subprocess.Popen, deadline: float):
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise SystemExit(f"server for {url} exited with {process.returncode}")
        try:
            with urllib.request.urlopen(f"{url}/healthz", timeout=1) as response:
                if response.status == 200:
                    return
        except OSError:
            time.sleep(0.05)
    raise SystemExit(f"server at {url} did not become healthy")


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--no-build", action="store_true", help="use the existing binary")
    parser.add_argument("--server", type=Path, help="notifykit-server binary to run")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        parser.error("missing the command to run")

    binary = args.server or ROOT / "target" / "debug" / "notifykit-server"
    if not args.server and not args.no_build:
        subprocess.run(
            ["cargo", "build", "--quiet", "-p", "notifykit-server"], cwd=ROOT, check=True
        )

    log_path = Path(os.environ.get("NOTIFYKIT_TEST_SERVER_LOG", os.devnull))
    log = open(log_path, "ab")
    # The control endpoint first: the servers deliver webhooks to it.
    control = Control()
    control_server = await asyncio.start_server(control.handle, "127.0.0.1", 0)
    control_port = control_server.sockets[0].getsockname()[1]
    webhooks = {
        "NOTIFYKIT_CHANNELS__WEBHOOKS": (
            f'[{{name="sdk-tests", url="http://127.0.0.1:{control_port}/hooks/sdk-tests", '
            f'secret="{WEBHOOK_SECRET}", event_types=["WEBHOOK_*"]}}]'
        ),
        "NOTIFYKIT_CHANNELS__TENANT_WEBHOOKS__ENABLED": "true",
        "NOTIFYKIT_CHANNELS__TENANT_WEBHOOKS__ALLOW_HTTP": "true",
        "NOTIFYKIT_CHANNELS__TENANT_WEBHOOKS__ALLOW_PRIVATE_NETWORKS": "true",
    }
    dev_port, jwt_port = free_port(), free_port()
    control.upstreams.update({"dev": dev_port, "jwt": jwt_port})
    servers = [
        start_server(binary, dev_port, webhooks, log),
        start_server(
            binary,
            jwt_port,
            {
                **webhooks,
                "NOTIFYKIT_AUTH__MODE": "jwt",
                "NOTIFYKIT_AUTH__HS256_SECRET": SECRET,
                "NOTIFYKIT_AUTH__ISSUER": ISSUER,
                "NOTIFYKIT_AUTH__AUDIENCE": AUDIENCE,
                "NOTIFYKIT_AUTH__LEEWAY_SECS": "0",
            },
            log,
        ),
    ]
    try:
        deadline = time.monotonic() + 30
        dev_url, jwt_url = f"http://127.0.0.1:{dev_port}", f"http://127.0.0.1:{jwt_port}"
        wait_healthy(dev_url, servers[0], deadline)
        wait_healthy(jwt_url, servers[1], deadline)

        env = dict(os.environ)
        env.update(
            {
                "NOTIFYKIT_TEST_URL": dev_url,
                "NOTIFYKIT_TEST_JWT_URL": jwt_url,
                "NOTIFYKIT_TEST_CONTROL": f"http://127.0.0.1:{control_port}",
            }
        )
        child = await asyncio.create_subprocess_exec(*command, env=env)
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, child.send_signal, sig)
        return await child.wait()
    finally:
        control_server.close()
        for server in servers:
            server.terminate()
        for server in servers:
            try:
                server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                server.kill()
        log.close()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
