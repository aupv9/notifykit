"""Access to the harness's servers (sdks/harness/run.py) for the conformance
scenarios: addresses, proxies that cut or freeze connections, tokens."""

from __future__ import annotations

import os
import secrets
from dataclasses import dataclass
from typing import Any, Optional

import httpx
import pytest

from notifykit import Target

DEV_URL = os.environ.get("NOTIFYKIT_TEST_URL", "")
JWT_URL = os.environ.get("NOTIFYKIT_TEST_JWT_URL", "")
CONTROL = os.environ.get("NOTIFYKIT_TEST_CONTROL", "")
WAIT = 10.0

requires_harness = pytest.mark.skipif(
    not (DEV_URL and JWT_URL and CONTROL),
    reason="needs the harness: python3 ../harness/run.py -- .venv/bin/pytest",
)


def control(method: str, path: str, body: Optional[dict[str, Any]] = None) -> Any:
    response = httpx.request(method, f"{CONTROL}{path}", json=body, timeout=10)
    assert response.is_success, f"control {method} {path}: {response.status_code} {response.text}"
    return None if response.status_code == 204 else response.json()


def hooks(notification_id: str) -> list[dict[str, Any]]:
    """Webhooks the harness received for a notification: at the static
    `sdk-tests` endpoint (``path`` ``sdk-tests``) and at tenant endpoints."""
    return list(control("GET", f"/hooks?id={notification_id}"))


def new_hook_path() -> tuple[str, str]:
    """A path no other run uses, and the harness URL that receives webhooks at it."""
    path = f"tenant-{secrets.token_hex(6)}"
    return path, f"{CONTROL}/hooks/{path}"


def expect_hook_secret(path: str, secret: str) -> None:
    """Webhooks POSTed to the path are checked against this secret."""
    control("PUT", f"/hook-secrets/{path}", {"secret": secret})


def mint(**claims: Any) -> str:
    return str(control("POST", "/token", claims)["token"])


def service_token(tenant_id: str) -> str:
    return mint(sub="billing-service", tenant_id=tenant_id, scope="notifykit:publish")


@dataclass
class Proxy:
    id: str
    url: str

    def cut(self) -> None:
        control("POST", f"/proxies/{self.id}/cut")

    def freeze(self) -> None:
        control("POST", f"/proxies/{self.id}/freeze")

    def stats(self) -> dict[str, int]:
        return dict(control("GET", f"/proxies/{self.id}"))

    def delete(self) -> None:
        control("DELETE", f"/proxies/{self.id}")


def new_proxy(upstream: str = "dev") -> Proxy:
    answer = control("POST", "/proxies", {"upstream": upstream})
    return Proxy(answer["id"], answer["url"])


def identity() -> tuple[str, str]:
    """A fresh tenant and user, so scenarios can't see each other's notifications."""
    suffix = secrets.token_hex(4)
    return f"t-{suffix}", f"u-{suffix}"


def durable(tenant_id: str, user_id: str, payload: Any, idempotency_key: Optional[str] = None) -> dict[str, Any]:
    return {
        "tenant_id": tenant_id,
        "target": Target.user(user_id),
        "event_type": "ORDER_COMPLETED",
        "delivery_mode": "durable",
        "payload": payload,
        "idempotency_key": idempotency_key,
    }


RICH_PAYLOAD = {
    "text": 'héllo "quoted" ✓ 🎉\n',
    "n": 12345678901,
    "f": 1.5,
    "nested": {"list": [1, None, True]},
}
