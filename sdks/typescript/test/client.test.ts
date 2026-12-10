/**
 * Request semantics against a scripted HTTP server: what is retried, with
 * which idempotency key, and how errors surface.
 */
import assert from "node:assert/strict";
import { type IncomingMessage, type ServerResponse, createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { after, describe, test } from "node:test";

import { ApiError, ConnectionError, NotifyKit, NotifyKitError, Target } from "../src/index.ts";

interface Seen {
  method: string;
  url: string;
  headers: IncomingMessage["headers"];
  body: unknown;
}

type Reply = (response: ServerResponse) => void;

/** Answers requests with `replies` in turn and records them. */
async function scripted(...replies: Reply[]) {
  const seen: Seen[] = [];
  const server = createServer(async (request, response) => {
    let raw = "";
    for await (const chunk of request) raw += chunk;
    seen.push({
      method: request.method ?? "",
      url: request.url ?? "",
      headers: request.headers,
      body: raw ? JSON.parse(raw) : undefined,
    });
    const reply = replies[Math.min(seen.length, replies.length) - 1];
    reply?.(response);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  servers.push(server);
  const { port } = server.address() as AddressInfo;
  return { url: `http://127.0.0.1:${port}`, seen };
}

const servers: ReturnType<typeof createServer>[] = [];
after(() => {
  for (const server of servers) server.close();
});

const json =
  (status: number, body: unknown, headers: Record<string, string> = {}): Reply =>
  (response) => {
    response.writeHead(status, { "content-type": "application/json", ...headers });
    response.end(JSON.stringify(body));
  };
const accepted = json(202, { id: "n1", cursor: "7", duplicate: false });
const unavailable = json(503, { error: "unavailable", message: "temporarily unable to accept notifications" });

const durable = {
  tenantId: "acme",
  target: Target.user("alice"),
  eventType: "ORDER_COMPLETED",
  deliveryMode: "durable" as const,
  payload: { orderId: "SO123" },
};

describe("publish", () => {
  test("durable: retried on 503 with one generated idempotency key", async () => {
    const server = await scripted(unavailable, unavailable, accepted);
    const client = new NotifyKit({ baseUrl: server.url, maxRetries: 2 });
    const receipt = await client.publish(durable);

    assert.deepEqual(receipt, { id: "n1", cursor: "7", duplicate: false });
    assert.equal(server.seen.length, 3);
    const keys = server.seen.map((request) => (request.body as { idempotency_key?: string }).idempotency_key);
    assert.match(keys[0] ?? "", /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
    assert.deepEqual(new Set(keys).size, 1, "the same key on every attempt");
    assert.deepEqual(server.seen[0]?.body, {
      tenant_id: "acme",
      target: { type: "user", id: "alice" },
      event_type: "ORDER_COMPLETED",
      delivery_mode: "durable",
      idempotency_key: keys[0],
      payload: { orderId: "SO123" },
    });
  });

  test("durable: the caller's key is kept; retries stop after maxRetries", async () => {
    const server = await scripted(unavailable);
    const client = new NotifyKit({ baseUrl: server.url, maxRetries: 1 });
    const error = await client.publish({ ...durable, idempotencyKey: "order-SO123" }).catch((err: unknown) => err);

    assert.ok(error instanceof ApiError);
    assert.equal(error.status, 503);
    assert.equal(error.code, "unavailable");
    assert.equal(server.seen.length, 2);
    for (const request of server.seen) {
      assert.equal((request.body as { idempotency_key: string }).idempotency_key, "order-SO123");
    }
  });

  test("ephemeral: never retried, no key added", async () => {
    const server = await scripted(unavailable, accepted);
    const client = new NotifyKit({ baseUrl: server.url });
    const error = await client
      .publish({ tenantId: "acme", target: Target.broadcast(), eventType: "TYPING" })
      .catch((err: unknown) => err);

    assert.ok(error instanceof ApiError && error.status === 503);
    assert.equal(server.seen.length, 1);
    assert.deepEqual(server.seen[0]?.body, {
      tenant_id: "acme",
      target: { type: "broadcast" },
      event_type: "TYPING",
      delivery_mode: "ephemeral",
      payload: null,
    });
  });

  test("a refused notification is not retried", async () => {
    const server = await scripted(json(422, { error: "invalid_notification", message: "event_type is empty" }));
    const client = new NotifyKit({ baseUrl: server.url });
    const error = await client.publish(durable).catch((err: unknown) => err);

    assert.ok(error instanceof ApiError);
    assert.deepEqual([error.status, error.code, error.retryable], [422, "invalid_notification", false]);
    assert.match(error.message, /event_type is empty/);
    assert.equal(server.seen.length, 1);
  });

  test("Retry-After is honoured", async () => {
    const server = await scripted(json(429, { error: "busy", message: "slow down" }, { "retry-after": "0.3" }), accepted);
    const client = new NotifyKit({ baseUrl: server.url });
    const started = performance.now();
    await client.publish(durable);
    assert.ok(performance.now() - started >= 280, "waited for Retry-After");
  });

  test("a proxy's HTML error page still becomes an ApiError", async () => {
    const server = await scripted((response) => {
      response.writeHead(502, { "content-type": "text/html" });
      response.end("<html>Bad Gateway</html>");
    });
    const client = new NotifyKit({ baseUrl: server.url, maxRetries: 0 });
    const error = await client.publish(durable).catch((err: unknown) => err);
    assert.ok(error instanceof ApiError);
    assert.deepEqual([error.status, error.code], [502, "http_502"]);
  });

  test("no answer: ConnectionError, after retries for durable", async () => {
    const server = await scripted(() => {}); // never answers
    const client = new NotifyKit({ baseUrl: server.url, timeoutMs: 100, maxRetries: 1 });
    const error = await client.publish(durable).catch((err: unknown) => err);
    assert.ok(error instanceof ConnectionError, String(error));
    assert.match(error.message, /timed out after 100 ms/);
    assert.equal(server.seen.length, 2);

    const refused = new NotifyKit({ baseUrl: "http://127.0.0.1:1", maxRetries: 0 });
    assert.ok((await refused.publish(durable).catch((err: unknown) => err)) instanceof ConnectionError);
  });

  test("a 2xx answer that isn't JSON is final, not retried", async () => {
    const server = await scripted((response) => {
      response.writeHead(202, { "content-type": "text/html" });
      response.end("<html>captive portal</html>");
    });
    const client = new NotifyKit({ baseUrl: server.url });
    const error = await client.publish(durable).catch((err: unknown) => err);
    assert.ok(error instanceof NotifyKitError && !(error instanceof ConnectionError), String(error));
    assert.match(error.message, /expected JSON/);
    assert.equal(server.seen.length, 1);
  });

  test("the caller's abort wins and is not retried", async () => {
    const server = await scripted(() => {});
    const client = new NotifyKit({ baseUrl: server.url });
    const controller = new AbortController();
    setTimeout(() => controller.abort(new Error("user gave up")), 50);
    const error = await client.publish(durable, { signal: controller.signal }).catch((err: unknown) => err);
    assert.ok(error instanceof Error);
    assert.equal(error.message, "user gave up");
    assert.equal(server.seen.length, 1);
  });
});

describe("credentials", () => {
  test("a rejected token is replaced once by asking the provider again", async () => {
    const server = await scripted(json(401, { error: "unauthorized", message: "expired" }), json(200, { unread: 3 }));
    const calls: boolean[] = [];
    const client = new NotifyKit({
      baseUrl: server.url,
      token: ({ forceRefresh }) => {
        calls.push(forceRefresh);
        return forceRefresh ? "fresh" : "stale";
      },
    });
    assert.equal(await client.inbox.unreadCount(), 3);
    assert.deepEqual(calls, [false, true]);
    assert.deepEqual(
      server.seen.map((request) => request.headers.authorization),
      ["Bearer stale", "Bearer fresh"],
    );
  });

  test("a static token rejected is final", async () => {
    const server = await scripted(json(401, { error: "unauthorized", message: "expired" }));
    const client = new NotifyKit({ baseUrl: server.url, token: "static" });
    const error = await client.inbox.unreadCount().catch((err: unknown) => err);
    assert.ok(error instanceof ApiError && error.status === 401);
    assert.equal(server.seen.length, 1);
  });

  test("dev identity and custom headers", async () => {
    const server = await scripted(json(200, { unread: 0 }));
    const client = new NotifyKit({
      baseUrl: `${server.url}/`,
      devIdentity: { tenantId: "acme", userId: "alice" },
      headers: { "x-request-source": "tests" },
    });
    await client.inbox.unreadCount();
    const { headers, url } = server.seen[0]!;
    assert.equal(url, "/v1/inbox/unread-count");
    assert.equal(headers["x-notifykit-tenant"], "acme");
    assert.equal(headers["x-notifykit-user"], "alice");
    assert.equal(headers["x-request-source"], "tests");
    assert.equal(headers.authorization, undefined);
  });
});

describe("inbox", () => {
  test("query parameters and decoding", async () => {
    const item = {
      id: "n2",
      cursor: "9",
      type: "ORDER_COMPLETED",
      created_at: "2026-12-01T10:00:00.123456Z",
      payload: { orderId: "SO1" },
      read: false,
    };
    const server = await scripted(
      json(200, { items: [item], next_before: "9" }),
      (response) => {
        response.writeHead(204);
        response.end();
      },
      json(200, { read_through: "9" }),
    );
    const client = new NotifyKit({ baseUrl: server.url });

    const page = await client.inbox.list({ before: "12", limit: 1, unread: true });
    assert.equal(server.seen[0]?.url, "/v1/inbox?before=12&limit=1&unread=true");
    assert.deepEqual(page, {
      items: [
        {
          id: "n2",
          cursor: "9",
          type: "ORDER_COMPLETED",
          createdAt: new Date("2026-12-01T10:00:00.123Z"),
          payload: { orderId: "SO1" },
          read: false,
        },
      ],
      nextBefore: "9",
    });

    await client.inbox.markRead("a/b c");
    assert.equal(server.seen[1]?.url, "/v1/inbox/a%2Fb%20c/read");
    assert.equal(server.seen[1]?.method, "POST");

    assert.equal(await client.inbox.markAllRead({ through: "9" }), "9");
    assert.deepEqual(server.seen[2]?.body, { through: "9" });
  });
});

describe("external delivery", () => {
  const noContent: Reply = (response) => {
    response.writeHead(204);
    response.end();
  };
  const notFound = json(404, { error: "not_found", message: "no such device for this user" });

  test("channels are encoded snake_case, only what's set", async () => {
    const server = await scripted(accepted);
    const client = new NotifyKit({ baseUrl: server.url });
    await client.publish({
      ...durable,
      channels: {
        push: { title: "Order completed", body: "SO123", data: { orderId: "SO123" } },
        email: { to: ["a@example.com"], subject: "Done", html: "<p>Done</p>", replyTo: "help@example.com" },
      },
    });
    assert.deepEqual((server.seen[0]?.body as { channels: unknown }).channels, {
      push: { title: "Order completed", body: "SO123", data: { orderId: "SO123" } },
      email: { to: ["a@example.com"], subject: "Done", html: "<p>Done</p>", reply_to: "help@example.com" },
    });
    const plain = await scripted(accepted);
    await new NotifyKit({ baseUrl: plain.url }).publish(durable);
    assert.equal("channels" in (plain.seen[0]?.body as object), false);
  });

  test("devices: methods, encoded paths, unregister's 404 is false", async () => {
    const server = await scripted(
      noContent,
      noContent,
      notFound,
      json(200, {
        devices: [{ platform: "fcm", token: "tok:en/1", registered_at: "2026-12-01T10:00:00.5Z" }],
      }),
    );
    const client = new NotifyKit({ baseUrl: server.url, token: "user" });
    await client.devices.register("fcm", "tok:en/1");
    assert.equal(await client.devices.unregister("fcm", "tok:en/1"), true);
    assert.equal(await client.devices.unregister("apns", "a b"), false);
    assert.deepEqual(await client.devices.list(), [
      { platform: "fcm", token: "tok:en/1", registeredAt: new Date("2026-12-01T10:00:00.5Z") },
    ]);
    assert.deepEqual(
      server.seen.map((request) => [request.method, request.url]),
      [
        ["PUT", "/v1/devices"],
        ["DELETE", "/v1/devices/fcm/tok%3Aen%2F1"],
        ["DELETE", "/v1/devices/apns/a%20b"],
        ["GET", "/v1/devices"],
      ],
    );
    assert.deepEqual(server.seen[0]?.body, { platform: "fcm", token: "tok:en/1" });
  });

  test("delivery report: decoded, 404 is null, other errors throw", async () => {
    const server = await scripted(
      json(200, {
        dispatching: false,
        deliveries: [
          {
            channel: "push",
            destination: "fcm:…a1b2c3",
            recipient: "alice",
            state: "pending",
            attempts: 2,
            last_error: "503",
            next_attempt_at: "2026-12-01T10:00:05Z",
          },
          { channel: "webhook", destination: "billing", state: "delivered", attempts: 1, delivered_at: "2026-12-01T10:00:01Z" },
        ],
      }),
      json(404, { error: "not_found", message: "no such durable notification in this tenant" }),
      json(403, { error: "forbidden_tenant", message: "not allowed to read tenant other" }),
    );
    const client = new NotifyKit({ baseUrl: server.url, token: "service" });
    assert.deepEqual(await client.deliveryReport("acme", "n/1"), {
      dispatching: false,
      deliveries: [
        {
          channel: "push",
          destination: "fcm:…a1b2c3",
          recipient: "alice",
          state: "pending",
          attempts: 2,
          lastError: "503",
          nextAttemptAt: new Date("2026-12-01T10:00:05Z"),
        },
        { channel: "webhook", destination: "billing", state: "delivered", attempts: 1, deliveredAt: new Date("2026-12-01T10:00:01Z") },
      ],
    });
    assert.equal(server.seen[0]?.url, "/v1/notifications/n%2F1/deliveries?tenant_id=acme");
    assert.equal(await client.deliveryReport("acme", "unknown"), null);
    const error = await client.deliveryReport("other", "x").catch((err: unknown) => err);
    assert.ok(error instanceof ApiError && error.code === "forbidden_tenant");
  });
});

describe("webhook endpoints", () => {
  const view = {
    id: "wh_1",
    url: "https://hooks.example.com/a",
    description: "",
    event_types: ["ORDER_*"],
    enabled: true,
    created_at: "2026-12-01T10:00:00Z",
    updated_at: "2026-12-01T10:00:00Z",
  };

  test("bodies, paths, and 404s", async () => {
    const server = await scripted(
      json(201, { ...view, secret: "whsec_abc" }),
      json(200, { endpoints: [view] }),
      json(404, { error: "not_found", message: "no such webhook endpoint in this tenant" }),
      json(200, { ...view, enabled: false }),
      json(404, { error: "not_found", message: "no such webhook endpoint in this tenant" }),
      json(200, { ...view, secret: "whsec_new", previous_secret_expires_at: "2026-12-02T10:00:00Z" }),
    );
    const client = new NotifyKit({ baseUrl: server.url, token: "service" });
    const created = await client.webhooks.create("acme", { url: view.url, eventTypes: ["ORDER_*"] });
    assert.equal(created.secret, "whsec_abc");
    assert.deepEqual(created.createdAt, new Date("2026-12-01T10:00:00Z"));
    assert.deepEqual((await client.webhooks.list("acme")).map((e) => e.id), ["wh_1"]);
    assert.equal(await client.webhooks.get("acme", "wh/x"), null);
    assert.equal((await client.webhooks.update("acme", "wh_1", { enabled: false }))?.enabled, false);
    assert.equal(await client.webhooks.delete("acme", "wh_1"), false);
    const rotated = await client.webhooks.rotateSecret("acme", "wh_1", { graceSecs: 60 });
    assert.equal(rotated?.secret, "whsec_new");
    assert.ok(rotated?.previousSecretExpiresAt instanceof Date);
    assert.deepEqual(
      server.seen.map((r) => [r.method, r.url, r.body]),
      [
        ["POST", "/v1/webhooks?tenant_id=acme", { url: view.url, event_types: ["ORDER_*"] }],
        ["GET", "/v1/webhooks?tenant_id=acme", undefined],
        ["GET", "/v1/webhooks/wh%2Fx?tenant_id=acme", undefined],
        ["PATCH", "/v1/webhooks/wh_1?tenant_id=acme", { enabled: false }],
        ["DELETE", "/v1/webhooks/wh_1?tenant_id=acme", undefined],
        ["POST", "/v1/webhooks/wh_1/rotate-secret?tenant_id=acme", { grace_secs: 60 }],
      ],
    );
  });

  test("create and rotate aren't retried; list is", async () => {
    const created = await scripted(unavailable, json(201, { ...view, secret: "whsec_abc" }));
    const client = new NotifyKit({ baseUrl: created.url, token: "service" });
    const error = await client.webhooks.create("acme", { url: view.url }).catch((err: unknown) => err);
    assert.ok(error instanceof ApiError && error.status === 503);
    assert.equal(created.seen.length, 1, "a repeat would create a second endpoint");

    const rotated = await scripted(unavailable);
    const rotating = new NotifyKit({ baseUrl: rotated.url, token: "service" });
    assert.ok((await rotating.webhooks.rotateSecret("acme", "wh_1").catch((err: unknown) => err)) instanceof ApiError);
    assert.equal(rotated.seen.length, 1);

    const listed = await scripted(unavailable, json(200, { endpoints: [] }));
    const listing = new NotifyKit({ baseUrl: listed.url, token: "service" });
    assert.deepEqual(await listing.webhooks.list("acme"), []);
    assert.equal(listed.seen.length, 2);
  });
});
