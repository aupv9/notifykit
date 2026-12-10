/**
 * The built package in a real browser, against a server on another origin:
 * streaming `fetch` with custom headers (CORS preflight), resuming with
 * `Last-Event-ID`, publishing and the inbox.
 *
 *   CHROME=/path/to/chrome npm run test:browser
 *
 * Any Chromium works (Chrome, Edge, Playwright's chrome-headless-shell).
 */
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { extname, join, normalize } from "node:path";
import { test } from "node:test";

const CHROME = process.env.CHROME ?? "";
const SERVER = process.env.NOTIFYKIT_TEST_URL ?? "";
const DIST = join(import.meta.dirname, "..", "dist");
const skip = CHROME && SERVER ? false : "set CHROME and run through the harness: npm run test:browser";

/** Runs in the page; reports back to /result. */
const PAGE = `<!doctype html>
<meta charset="utf-8">
<script type="module">
import { NotifyKit, Target } from "/dist/index.js";

const server = new URLSearchParams(location.search).get("server");
const id = Math.random().toString(36).slice(2, 10);
const tenantId = "browser-" + id, userId = "u-" + id;
const report = (result) => fetch("/result", { method: "POST", body: JSON.stringify(result) });

function subscribe(client, cursor) {
  const got = [];
  let opened, arrived;
  const open = new Promise((resolve) => (opened = resolve));
  const first = new Promise((resolve) => (arrived = resolve));
  const subscription = client.subscribe({
    ...(cursor ? { cursor } : {}),
    onOpen: opened,
    onNotification: (n) => { got.push(n); arrived(); },
  });
  return { subscription, got, open, first };
}

try {
  const user = new NotifyKit({ baseUrl: server, devIdentity: { tenantId, userId } });
  const publisher = new NotifyKit({ baseUrl: server });
  const durable = (payload) => publisher.publish({
    tenantId, target: Target.user(userId), eventType: "BROWSER", deliveryMode: "durable", payload,
  });

  const live = subscribe(user);
  await live.open;
  const receipt = await durable({ text: "héllo ✓", n: 1 });
  await live.first;
  live.subscription.close();
  const saved = live.subscription.cursor;

  await durable({ n: 2 });
  const resumed = subscribe(user, saved);
  const info = await resumed.open;
  await resumed.first;
  resumed.subscription.close();

  await report({
    ok: true,
    receipt,
    live: live.got.map((n) => ({ id: n.id, cursor: n.cursor, payload: n.payload, date: n.createdAt instanceof Date })),
    resumedFrom: info.resumedFrom,
    saved,
    resumed: resumed.got.map((n) => n.payload),
    unread: await user.inbox.unreadCount(),
  });
} catch (error) {
  await report({ ok: false, error: String(error?.stack ?? error) });
}
</script>`;

const TYPES: Record<string, string> = { ".js": "text/javascript", ".map": "application/json" };

test("C-browser: stream, resume, publish and inbox from another origin", { skip, timeout: 30_000 }, async () => {
  let deliver!: (result: any) => void;
  const result = new Promise<any>((resolve) => (deliver = resolve));
  const page = createServer(async (request, response) => {
    const path = new URL(request.url ?? "/", "http://page").pathname;
    if (path === "/result") {
      let body = "";
      for await (const chunk of request) body += chunk;
      response.end();
      deliver(JSON.parse(body));
    } else if (path.startsWith("/dist/")) {
      const file = normalize(join(DIST, path.slice("/dist/".length)));
      if (!file.startsWith(DIST)) return void response.writeHead(403).end();
      try {
        response.writeHead(200, { "content-type": TYPES[extname(file)] ?? "application/octet-stream" });
        response.end(readFileSync(file));
      } catch {
        response.writeHead(404).end();
      }
    } else {
      response.writeHead(200, { "content-type": "text/html; charset=utf-8" }).end(PAGE);
    }
  });
  await new Promise<void>((resolve) => page.listen(0, "127.0.0.1", resolve));
  const { port } = page.address() as AddressInfo;
  const profile = mkdtempSync(join(tmpdir(), "notifykit-browser-"));
  const browser = spawn(
    CHROME,
    [
      "--headless",
      "--disable-gpu",
      "--no-first-run",
      "--no-default-browser-check",
      `--user-data-dir=${profile}`,
      `http://127.0.0.1:${port}/?server=${encodeURIComponent(SERVER)}`,
    ],
    { stdio: "ignore" },
  );
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const outcome = await Promise.race([
      result,
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error("no result from the page")), 25_000);
      }),
    ]);
    assert.equal(outcome.ok, true, outcome.error);
    assert.deepEqual(outcome.live, [
      { id: outcome.receipt.id, cursor: outcome.receipt.cursor, payload: { text: "héllo ✓", n: 1 }, date: true },
    ]);
    assert.equal(outcome.saved, outcome.receipt.cursor);
    assert.equal(outcome.resumedFrom, outcome.saved);
    assert.deepEqual(outcome.resumed, [{ n: 2 }]);
    assert.equal(outcome.unread, 2);
  } finally {
    clearTimeout(timer);
    browser.kill();
    page.close();
    rmSync(profile, { recursive: true, force: true });
  }
});
