/**
 * The shared conformance scenarios (sdks/README.md) against real servers.
 * Run through the harness, which starts them:
 *
 *   npm run test:conformance
 */
import assert from "node:assert/strict";
import { after, describe, test } from "node:test";

import {
  ApiError,
  ConnectionError,
  type Notification,
  NotifyKit,
  type NotifyKitError,
  type OpenInfo,
  type ReconnectInfo,
  type SubscribeOptions,
  type Subscription,
  Target,
  type TokenProvider,
} from "../src/index.ts";

const DEV_URL = process.env.NOTIFYKIT_TEST_URL ?? "";
const JWT_URL = process.env.NOTIFYKIT_TEST_JWT_URL ?? "";
const CONTROL = process.env.NOTIFYKIT_TEST_CONTROL ?? "";
const skip = DEV_URL ? false : "needs the harness: npm run test:conformance";
const WAIT_MS = 10_000;

// ---------------------------------------------------------------- helpers

async function control(method: string, path: string, body?: unknown): Promise<any> {
  const response = await fetch(`${CONTROL}${path}`, {
    method,
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  assert.ok(response.ok, `control ${method} ${path}: ${response.status}`);
  return response.status === 204 ? undefined : response.json();
}

async function mint(claims: Record<string, unknown>): Promise<string> {
  return (await control("POST", "/token", claims)).token;
}

async function proxy(upstream: "dev" | "jwt" = "dev") {
  const { id, url } = await control("POST", "/proxies", { upstream });
  proxies.push(id);
  return {
    url: url as string,
    cut: () => control("POST", `/proxies/${id}/cut`),
    freeze: () => control("POST", `/proxies/${id}/freeze`),
    stats: (): Promise<{ active: number; total: number }> => control("GET", `/proxies/${id}`),
  };
}
const proxies: string[] = [];

/** A fresh tenant and user per test, so tests can't see each other's notifications. */
function identity() {
  const suffix = Math.random().toString(36).slice(2, 10);
  return { tenantId: `t-${suffix}`, userId: `u-${suffix}` };
}

const publisher = () => new NotifyKit({ baseUrl: DEV_URL });

function durable(tenantId: string, userId: string, payload: unknown, idempotencyKey?: string) {
  return {
    tenantId,
    target: Target.user(userId),
    eventType: "ORDER_COMPLETED",
    deliveryMode: "durable" as const,
    payload,
    ...(idempotencyKey === undefined ? {} : { idempotencyKey }),
  };
}

/** Records everything a subscription reports, and waits for it. */
class Recorder {
  notifications: Notification[] = [];
  opens: OpenInfo[] = [];
  reconnects: ReconnectInfo[] = [];
  closes: (NotifyKitError | undefined)[] = [];
  subscription!: Subscription;
  #waiters: (() => void)[] = [];

  static start(client: NotifyKit, options: Partial<SubscribeOptions> = {}): Recorder {
    const recorder = new Recorder();
    const notify = () => recorder.#waiters.forEach((wake) => wake());
    recorder.subscription = client.subscribe({
      ...options,
      onNotification: (n) => {
        recorder.notifications.push(n);
        notify();
      },
      onOpen: (info) => {
        recorder.opens.push(info);
        notify();
      },
      onReconnecting: (info) => {
        recorder.reconnects.push(info);
        notify();
      },
      onClose: (error) => {
        recorder.closes.push(error);
        notify();
      },
    });
    subscriptions.push(recorder.subscription);
    return recorder;
  }

  async until(what: string, done: (recorder: Recorder) => boolean, ms = WAIT_MS): Promise<void> {
    if (done(this)) return;
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.#waiters = this.#waiters.filter((wake) => wake !== check);
        reject(new Error(`timed out waiting for ${what}; got ${JSON.stringify(this.summary())}`));
      }, ms);
      const check = () => {
        if (!done(this)) return;
        clearTimeout(timer);
        this.#waiters = this.#waiters.filter((wake) => wake !== check);
        resolve();
      };
      this.#waiters.push(check);
    });
  }

  opened(count = 1) {
    return this.until(`${count} open(s)`, (r) => r.opens.length >= count);
  }

  received(count: number) {
    return this.until(`${count} notification(s)`, (r) => r.notifications.length >= count);
  }

  payloads(): unknown[] {
    return this.notifications.map((n) => n.payload);
  }

  summary() {
    return {
      payloads: this.payloads(),
      opens: this.opens,
      reconnects: this.reconnects.map((r) => r.error.message),
      closes: this.closes.map((e) => e?.message),
    };
  }
}
const subscriptions: Subscription[] = [];

after(async () => {
  for (const subscription of subscriptions) subscription.close();
  for (const id of proxies) await control("DELETE", `/proxies/${id}`).catch(() => {});
});

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

// ---------------------------------------------------------------- publish

describe("publish", { skip }, () => {
  test("C1 durable publish returns a receipt; the same key is a duplicate", async () => {
    const { tenantId, userId } = identity();
    const first = await publisher().publish(durable(tenantId, userId, { n: 1 }, "order-1"));
    assert.ok(first.id && first.cursor, JSON.stringify(first));
    assert.equal(first.duplicate, false);

    const again = await publisher().publish(durable(tenantId, userId, { n: 2 }, "order-1"));
    assert.deepEqual(again, { ...first, duplicate: true });
  });

  test("C2 ephemeral publish has no cursor", async () => {
    const { tenantId } = identity();
    const receipt = await publisher().publish({ tenantId, target: Target.broadcast(), eventType: "TYPING" });
    assert.ok(receipt.id);
    assert.equal(receipt.cursor, undefined);
    assert.equal(receipt.duplicate, false);
  });

  test("C3 an invalid notification is an ApiError 422", async () => {
    const { tenantId, userId } = identity();
    const error = await publisher()
      .publish({ tenantId, target: Target.user(userId), eventType: "" })
      .catch((err: unknown) => err);
    assert.ok(error instanceof ApiError, String(error));
    assert.equal(error.status, 422);
    assert.equal(error.code, "invalid_notification");
  });
});

// ---------------------------------------------------------------- streams

describe("stream", { skip }, () => {
  test("C4 live notifications arrive in order, payloads intact", async () => {
    const { tenantId, userId } = identity();
    const client = new NotifyKit({ baseUrl: DEV_URL, devIdentity: { tenantId, userId } });
    const recorder = Recorder.start(client);
    await recorder.opened();

    const payload = { text: 'héllo "quoted" ✓ 🎉\n', n: 12345678901, f: 1.5, nested: { list: [1, null, true] } };
    const receipt = await publisher().publish(durable(tenantId, userId, payload));
    await publisher().publish({
      tenantId,
      target: Target.users([userId, "someone-else"]),
      eventType: "TYPING",
      payload: { typing: true },
    });
    await recorder.received(2);

    const [first, second] = recorder.notifications;
    assert.equal(first?.id, receipt.id);
    assert.equal(first?.cursor, receipt.cursor);
    assert.equal(first?.type, "ORDER_COMPLETED");
    assert.deepEqual(first?.payload, payload);
    assert.ok(first!.createdAt instanceof Date && Math.abs(first!.createdAt.getTime() - Date.now()) < 60_000);
    assert.equal(second?.type, "TYPING");
    assert.equal(second?.cursor, undefined, "ephemeral: no cursor");
    assert.equal(recorder.subscription.cursor, receipt.cursor, "ephemeral notifications don't move the cursor");
  });

  test("C5 a new subscription resumes after a saved cursor", async () => {
    const { tenantId, userId } = identity();
    const client = new NotifyKit({ baseUrl: DEV_URL, devIdentity: { tenantId, userId } });

    // Saved before any notification: the stream's starting position.
    const first = Recorder.start(client);
    await first.opened();
    const position = first.subscription.cursor;
    assert.ok(position);
    assert.equal(first.opens[0]?.position, position);
    first.subscription.close();

    await publisher().publish(durable(tenantId, userId, { n: 1 }));
    const second = Recorder.start(client, { cursor: position! });
    await second.received(1);
    assert.equal(second.opens[0]?.resumedFrom, position);
    assert.deepEqual(second.payloads(), [{ n: 1 }]);
    const saved = second.subscription.cursor;
    second.subscription.close();

    await publisher().publish(durable(tenantId, userId, { n: 2 }));
    await publisher().publish(durable(tenantId, userId, { n: 3 }));
    const third = Recorder.start(client, { cursor: saved! });
    await third.received(2);
    await sleep(300);
    assert.deepEqual(third.payloads(), [{ n: 2 }, { n: 3 }], "exactly what was missed");
  });

  test("C6 after the connection drops, it reconnects and replays what was missed", async () => {
    const { tenantId, userId } = identity();
    const link = await proxy();
    const client = new NotifyKit({ baseUrl: link.url, devIdentity: { tenantId, userId } });
    const recorder = Recorder.start(client);
    await recorder.opened();
    await publisher().publish(durable(tenantId, userId, { n: 1 }));
    await recorder.received(1);

    await link.cut();
    await publisher().publish(durable(tenantId, userId, { n: 2 }));
    await recorder.opened(2);
    await publisher().publish(durable(tenantId, userId, { n: 3 }));
    await recorder.received(3);
    await sleep(300);

    assert.deepEqual(recorder.payloads(), [{ n: 1 }, { n: 2 }, { n: 3 }]);
    assert.ok(recorder.reconnects.length >= 1);
    assert.ok(recorder.reconnects[0]!.error instanceof ConnectionError);
    assert.equal(recorder.opens[1]?.resumedFrom, recorder.notifications[0]?.cursor);
    assert.ok((await link.stats()).total >= 2);
  });

  test("C7 a silent connection is detected by the idle timeout", async () => {
    const { tenantId, userId } = identity();
    const link = await proxy();
    const client = new NotifyKit({ baseUrl: link.url, devIdentity: { tenantId, userId } });
    // The harness's servers send a heartbeat every second.
    const recorder = Recorder.start(client, { idleTimeoutMs: 2_500 });
    await recorder.opened();

    await link.freeze();
    await publisher().publish(durable(tenantId, userId, { n: 1 }));
    await recorder.received(1);

    assert.equal(recorder.opens.length, 2);
    assert.match(recorder.reconnects[0]?.error.message ?? "", /no data for 2500 ms/);
  });

  test("C8 a cursor the server rejects: restart from now, reported", async () => {
    const { tenantId, userId } = identity();
    const client = new NotifyKit({ baseUrl: DEV_URL, devIdentity: { tenantId, userId } });
    const recorder = Recorder.start(client, { cursor: "not-a-cursor" });
    await recorder.opened();

    const rejected = recorder.reconnects[0]?.error;
    assert.ok(rejected instanceof ApiError);
    assert.deepEqual([rejected.status, rejected.code], [400, "invalid_last_event_id"]);
    assert.equal(recorder.opens[0]?.resumedFrom, undefined);

    await publisher().publish(durable(tenantId, userId, { n: 1 }));
    await recorder.received(1);
  });

  test("C9 close() stops delivery and reports once, without an error", async () => {
    const { tenantId, userId } = identity();
    const client = new NotifyKit({ baseUrl: DEV_URL, devIdentity: { tenantId, userId } });
    const recorder = Recorder.start(client);
    await recorder.opened();
    recorder.subscription.close();
    recorder.subscription.close();
    await publisher().publish(durable(tenantId, userId, { n: 1 }));
    await sleep(300);
    assert.deepEqual(recorder.notifications, []);
    assert.deepEqual(recorder.closes, [undefined]);
  });
});

// ---------------------------------------------------------------- inbox

describe("inbox", { skip }, () => {
  test("C10 pages, unread count, mark read, mark all read", async () => {
    const { tenantId, userId } = identity();
    const client = new NotifyKit({ baseUrl: DEV_URL, devIdentity: { tenantId, userId } });
    const receipts = [];
    for (const n of [1, 2, 3]) receipts.push(await publisher().publish(durable(tenantId, userId, { n })));
    await publisher().publish({ tenantId, target: Target.user(userId), eventType: "TYPING" }); // not stored

    const page = await client.inbox.list({ limit: 2 });
    assert.deepEqual(
      page.items.map((item) => [item.id, item.payload, item.read]),
      [
        [receipts[2]!.id, { n: 3 }, false],
        [receipts[1]!.id, { n: 2 }, false],
      ],
    );
    assert.ok(page.nextBefore);
    const last = await client.inbox.list({ limit: 2, before: page.nextBefore! });
    assert.deepEqual(
      last.items.map((item) => item.id),
      [receipts[0]!.id],
    );
    assert.equal(last.nextBefore, undefined);
    assert.equal(await client.inbox.unreadCount(), 3);

    await client.inbox.markRead(receipts[0]!.id);
    await client.inbox.markRead(receipts[0]!.id); // idempotent
    assert.equal(await client.inbox.unreadCount(), 2);
    const unread = await client.inbox.list({ unread: true });
    assert.deepEqual(
      unread.items.map((item) => item.id),
      [receipts[2]!.id, receipts[1]!.id],
    );

    const missing = await client.inbox.markRead("01900000-0000-7000-8000-000000000000").catch((err: unknown) => err);
    assert.ok(missing instanceof ApiError);
    assert.deepEqual([missing.status, missing.code], [404, "not_found"]);

    assert.equal(await client.inbox.markAllRead({ through: receipts[1]!.cursor! }), receipts[1]!.cursor);
    assert.equal(await client.inbox.unreadCount(), 1);
    // The store's head: with the memory store (one sequence for all tenants)
    // it may be another tenant's cursor, so only check that there is one.
    assert.ok(await client.inbox.markAllRead());
    assert.equal(await client.inbox.unreadCount(), 0);
  });
});

// ---------------------------------------------------------------- JWT

describe("jwt", { skip }, () => {
  const service = (tenantId: string) =>
    mint({ sub: "billing-service", tenant_id: tenantId, scope: "notifykit:publish" });

  test("C11 publishing needs a service token for the tenant", async () => {
    const { tenantId, userId } = identity();
    const client = new NotifyKit({ baseUrl: JWT_URL, token: await service(tenantId) });
    assert.equal((await client.publish(durable(tenantId, userId, { n: 1 }))).duplicate, false);

    const other = await client.publish(durable(`${tenantId}-other`, userId, {})).catch((err: unknown) => err);
    assert.ok(other instanceof ApiError);
    assert.deepEqual([other.status, other.code], [403, "forbidden_tenant"]);

    const anonymous = await new NotifyKit({ baseUrl: JWT_URL })
      .publish(durable(tenantId, userId, {}))
      .catch((err: unknown) => err);
    assert.ok(anonymous instanceof ApiError);
    assert.deepEqual([anonymous.status, anonymous.code], [401, "unauthorized"]);
  });

  test("C12 streams and inboxes with a user token", async () => {
    const { tenantId, userId } = identity();
    const user = new NotifyKit({
      baseUrl: JWT_URL,
      token: () => mint({ sub: userId, tenant_id: tenantId }),
    });
    const recorder = Recorder.start(user);
    await recorder.opened();
    const sender = new NotifyKit({ baseUrl: JWT_URL, token: await service(tenantId) });
    await sender.publish(durable(tenantId, userId, { n: 1 }));
    await recorder.received(1);
    assert.equal((await user.inbox.list()).items.length, 1);
  });

  test("C13 an expiring token is replaced and the stream resumes without gaps", async () => {
    const { tenantId, userId } = identity();
    const calls: boolean[] = [];
    const token: TokenProvider = ({ forceRefresh }) => {
      calls.push(forceRefresh);
      return mint({ sub: userId, tenant_id: tenantId, ttl_secs: 2 });
    };
    const recorder = Recorder.start(new NotifyKit({ baseUrl: JWT_URL, token }));
    await recorder.opened();
    const sender = new NotifyKit({ baseUrl: JWT_URL, token: await service(tenantId) });
    await sender.publish(durable(tenantId, userId, { n: 1 }));
    await recorder.received(1);

    // The server ends the stream at expiry; the client gets a new token.
    await recorder.opened(2);
    await sender.publish(durable(tenantId, userId, { n: 2 }));
    await recorder.received(2);
    await sleep(300);

    assert.deepEqual(recorder.payloads(), [{ n: 1 }, { n: 2 }]);
    assert.equal(recorder.opens[1]?.resumedFrom, recorder.notifications[0]?.cursor);
    assert.deepEqual(calls.slice(0, 2), [false, true]);
    assert.match(recorder.reconnects[0]?.error.message ?? "", /expired/);
  });

  test("C14 a token the server keeps rejecting ends the subscription", async () => {
    const calls: boolean[] = [];
    const recorder = Recorder.start(
      new NotifyKit({
        baseUrl: JWT_URL,
        token: ({ forceRefresh }) => {
          calls.push(forceRefresh);
          return "not-a-jwt";
        },
      }),
    );
    await recorder.until("close", (r) => r.closes.length > 0);
    const error = recorder.closes[0];
    assert.ok(error instanceof ApiError);
    assert.equal(error.status, 401);
    assert.deepEqual(calls, [false, true], "asked for a fresh token once");
    assert.equal(recorder.opens.length, 0);
  });

  test("C15 a request with a rejected token is retried once with a fresh one", async () => {
    const { tenantId, userId } = identity();
    const calls: boolean[] = [];
    const client = new NotifyKit({
      baseUrl: JWT_URL,
      token: ({ forceRefresh }) => {
        calls.push(forceRefresh);
        return forceRefresh ? mint({ sub: userId, tenant_id: tenantId }) : "stale";
      },
    });
    assert.equal(await client.inbox.unreadCount(), 0);
    assert.deepEqual(calls, [false, true]);
  });
});

// ---------------------------------------------------------------- external delivery

describe("external delivery", { skip }, () => {
  test("C17 a durable WEBHOOK_ notification reaches the subscribed webhook, signed", async () => {
    const { tenantId, userId } = identity();
    const suffix = tenantId.slice(2).toUpperCase();
    const receipt = await publisher().publish({
      tenantId,
      target: Target.user(userId),
      eventType: `WEBHOOK_${suffix}`,
      deliveryMode: "durable",
      payload: { order: "SO123", n: 1 },
    });
    let report = await publisher().deliveryReport(tenantId, receipt.id);
    for (let tries = 0; report?.deliveries[0]?.state !== "delivered"; tries++) {
      assert.ok(tries < 100, `not delivered: ${JSON.stringify(report)}`);
      await sleep(50);
      report = await publisher().deliveryReport(tenantId, receipt.id);
    }
    assert.equal(report.dispatching, false);
    assert.deepEqual(
      report.deliveries.map((d) => [d.channel, d.destination, d.state, d.attempts]),
      [["webhook", "sdk-tests", "delivered", 1]],
    );
    assert.ok(report.deliveries[0]?.deliveredAt instanceof Date);
    const hooks = await control("GET", `/hooks?id=${receipt.id}`);
    assert.equal(hooks.length, 1);
    assert.equal(hooks[0].signature_valid, true);
    assert.deepEqual(hooks[0].body.payload, { order: "SO123", n: 1 });

    const other = await publisher().publish(durable(tenantId, userId, { n: 2 }));
    await sleep(200);
    assert.deepEqual(await publisher().deliveryReport(tenantId, other.id), { dispatching: false, deliveries: [] });
  });

  test("C18 devices belong to the user and can be listed and removed", async () => {
    const { tenantId, userId } = identity();
    const client = new NotifyKit({ baseUrl: DEV_URL, devIdentity: { tenantId, userId } });
    await client.devices.register("fcm", "fcm:token-1");
    await client.devices.register("apns", "a1b2c3");
    await client.devices.register("apns", "a1b2c3");
    assert.deepEqual(
      (await client.devices.list()).map((d) => [d.platform, d.token]),
      [
        ["fcm", "fcm:token-1"],
        ["apns", "a1b2c3"],
      ],
    );
    assert.equal(await client.devices.unregister("fcm", "fcm:token-1"), true);
    assert.equal(await client.devices.unregister("fcm", "fcm:token-1"), false);
    assert.deepEqual(
      (await client.devices.list()).map((d) => d.token),
      ["a1b2c3"],
    );
    const invalid = await client.devices.register("sms", "x").catch((err: unknown) => err);
    assert.ok(invalid instanceof ApiError);
    assert.deepEqual([invalid.status, invalid.code], [422, "invalid_device"]);
  });

  test("C19 channels need a durable notification and a configured channel", async () => {
    const { tenantId, userId } = identity();
    const push = { push: { title: "Order completed", body: "SO123" } };
    const ephemeral = await publisher()
      .publish({ tenantId, target: Target.user(userId), eventType: "X", channels: push })
      .catch((err: unknown) => err);
    assert.ok(ephemeral instanceof ApiError);
    assert.deepEqual([ephemeral.status, ephemeral.code], [422, "invalid_notification"]);
    const unavailable = await publisher()
      .publish({ ...durable(tenantId, userId, {}), channels: push })
      .catch((err: unknown) => err);
    assert.ok(unavailable instanceof ApiError);
    assert.deepEqual([unavailable.status, unavailable.code], [422, "channel_unavailable"]);
  });

  test("C20 reports: unknown is null, other tenants forbidden", async () => {
    const { tenantId, userId } = identity();
    assert.equal(await publisher().deliveryReport(tenantId, "01900000-0000-7000-8000-000000000000"), null);
    const token = await mint({ sub: "svc", tenant_id: tenantId, scope: "notifykit:publish" });
    const client = new NotifyKit({ baseUrl: JWT_URL, token });
    const receipt = await client.publish(durable(tenantId, userId, {}));
    assert.deepEqual(await client.deliveryReport(tenantId, receipt.id), { dispatching: false, deliveries: [] });
    const forbidden = await client.deliveryReport(`${tenantId}-other`, receipt.id).catch((err: unknown) => err);
    assert.ok(forbidden instanceof ApiError);
    assert.deepEqual([forbidden.status, forbidden.code], [403, "forbidden_tenant"]);
  });
});

// ---------------------------------------------------------------- webhook endpoints

describe("webhook endpoints", { skip }, () => {
  test("C21 a tenant's endpoint receives its notifications, signed with its own secret", async () => {
    const { tenantId, userId } = identity();
    const path = `tenant-${tenantId}`;
    const admin = publisher();
    const created = await admin.webhooks.create(tenantId, {
      url: `${CONTROL}/hooks/${path}`,
      eventTypes: ["WEBHOOK_*"],
      description: "conformance",
    });
    assert.match(created.id, /^wh_/);
    assert.match(created.secret, /^whsec_/);
    await control("PUT", `/hook-secrets/${path}`, { secret: created.secret });

    const receipt = await admin.publish({ ...durable(tenantId, userId, { n: 1 }), eventType: "WEBHOOK_TENANT" });
    let report = await admin.deliveryReport(tenantId, receipt.id);
    const mine = () => report?.deliveries.find((d) => d.destination === created.id);
    for (let tries = 0; mine()?.state !== "delivered"; tries++) {
      assert.ok(tries < 100, `not delivered: ${JSON.stringify(report)}`);
      await sleep(50);
      report = await admin.deliveryReport(tenantId, receipt.id);
    }
    const hooks = (await control("GET", `/hooks?id=${receipt.id}`)).filter((h: { path: string }) => h.path === path);
    assert.equal(hooks.length, 1);
    assert.equal(hooks[0].signature_valid, true);

    const listed = await admin.webhooks.list(tenantId);
    assert.deepEqual(
      listed.map((e) => e.id),
      [created.id],
    );
    assert.equal("secret" in listed[0]!, false);
    assert.equal((await admin.webhooks.get(tenantId, created.id))?.url, created.url);
    assert.equal((await admin.webhooks.update(tenantId, created.id, { enabled: false }))?.enabled, false);
    const rotated = await admin.webhooks.rotateSecret(tenantId, created.id);
    assert.ok(rotated && rotated.secret !== created.secret);
    assert.equal(await admin.webhooks.delete(tenantId, created.id), true);
    assert.equal(await admin.webhooks.delete(tenantId, created.id), false);
    assert.equal(await admin.webhooks.get(tenantId, created.id), null);
  });

  test("C22 the policy and the tenant scope apply", async () => {
    const { tenantId } = identity();
    const invalid = await publisher()
      .webhooks.create(tenantId, { url: "ftp://hooks.example.com/" })
      .catch((err: unknown) => err);
    assert.ok(invalid instanceof ApiError);
    assert.deepEqual([invalid.status, invalid.code], [422, "invalid_endpoint"]);

    const token = await mint({ sub: "svc", tenant_id: tenantId, scope: "notifykit:publish" });
    const scoped = new NotifyKit({ baseUrl: JWT_URL, token });
    const forbidden = await scoped.webhooks
      .create(`${tenantId}-other`, { url: "https://hooks.example.com/" })
      .catch((err: unknown) => err);
    assert.ok(forbidden instanceof ApiError);
    assert.deepEqual([forbidden.status, forbidden.code], [403, "forbidden_tenant"]);
  });
});

