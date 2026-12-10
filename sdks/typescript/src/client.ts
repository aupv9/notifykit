import { ApiError, ConnectionError, NotifyKitError } from "./errors.ts";
import { Subscription, type SubscribeOptions } from "./subscription.ts";
import { Deadline, describe, randomUuid, sleep } from "./util.ts";
import {
  type DeliveryReport,
  type Device,
  type InboxPage,
  type PublishRequest,
  type Receipt,
  decodeDeliveryReport,
  decodeDevices,
  decodeInboxPage,
  decodeReceipt,
  decodeWebhookEndpoint,
  decodeWebhookEndpoints,
  decodeWebhookEndpointWithSecret,
  encodePublishRequest,
  encodeWebhookEndpoint,
  type NewWebhookEndpoint,
  type WebhookEndpoint,
  type WebhookEndpointUpdate,
  type WebhookEndpointWithSecret,
} from "./types.ts";

/**
 * Returns a bearer token. Called before every request and every stream
 * connection, so return a cached token while it is valid. `forceRefresh` is
 * set after the server rejected or expired the previous one.
 */
export type TokenProvider = (context: { forceRefresh: boolean }) => string | Promise<string>;

export interface ClientOptions {
  /** Where the server is, e.g. `https://notify.example.com` (without `/v1`). */
  baseUrl: string;
  /**
   * A service token (publishing) or a user token (inbox, streams), or a
   * function returning one. Omit for a server in dev auth mode.
   */
  token?: string | TokenProvider;
  /**
   * Dev auth mode only: the identity to claim. The server trusts it blindly,
   * so this never works against a server in JWT mode.
   */
  devIdentity?: { tenantId: string; userId: string };
  /** Sent with every request. */
  headers?: Record<string, string>;
  /** A `fetch` to use instead of the global one. */
  fetch?: typeof globalThis.fetch;
  /** Per attempt, in milliseconds. Default 10 000. */
  timeoutMs?: number;
  /** Retries of requests that are safe to repeat. Default 2. */
  maxRetries?: number;
}

export interface RequestOptions {
  signal?: AbortSignal;
  /** Overrides `ClientOptions.timeoutMs` for this request. */
  timeoutMs?: number;
}

export interface ListOptions extends RequestOptions {
  /** A cursor: only items older than it (a previous page's `nextBefore`). */
  before?: string;
  /** 1–100, default 20. */
  limit?: number;
  /** Only unread items. */
  unread?: boolean;
}

interface Call<T> extends RequestOptions {
  method: "GET" | "POST" | "PUT" | "PATCH" | "DELETE";
  path: string;
  query?: Record<string, string>;
  body?: unknown;
  /** Safe to send twice. */
  idempotent: boolean;
  parse: (response: Response) => Promise<T>;
  /** The answer to a 404, when it isn't an error. */
  notFound?: () => T;
}

const RETRY_BASE_MS = 500;
const RETRY_MAX_MS = 8_000;
const RETRY_AFTER_MAX_MS = 60_000;

/**
 * A NotifyKit server client.
 *
 * ```ts
 * const notify = new NotifyKit({ baseUrl: "https://notify.example.com", token: serviceToken });
 * await notify.publish({
 *   tenantId: "acme",
 *   target: Target.user("alice"),
 *   eventType: "ORDER_COMPLETED",
 *   deliveryMode: "durable",
 *   payload: { orderId: "SO123" },
 * });
 * ```
 */
export class NotifyKit {
  /** The authenticated user's inbox (needs a user token). */
  readonly inbox: Inbox;
  /** The authenticated user's push devices (needs a user token). */
  readonly devices: Devices;
  /** A tenant's own webhook endpoints (needs a service token). */
  readonly webhooks: Webhooks;
  readonly #baseUrl: string;
  readonly #token: string | TokenProvider | undefined;
  readonly #devIdentity: { tenantId: string; userId: string } | undefined;
  readonly #headers: Record<string, string>;
  readonly #fetch: typeof globalThis.fetch;
  readonly #timeoutMs: number;
  readonly #maxRetries: number;

  constructor(options: ClientOptions) {
    if (!options.baseUrl) throw new NotifyKitError("baseUrl is required");
    this.#baseUrl = options.baseUrl.replace(/\/+$/, "");
    this.#token = options.token;
    this.#devIdentity = options.devIdentity;
    this.#headers = { ...options.headers };
    const fetchImpl = options.fetch ?? globalThis.fetch;
    if (typeof fetchImpl !== "function") throw new NotifyKitError("no fetch available; pass one in options.fetch");
    // Unbound, the browser's fetch throws "Illegal invocation".
    this.#fetch = options.fetch ?? globalThis.fetch.bind(globalThis);
    this.#timeoutMs = options.timeoutMs ?? 10_000;
    this.#maxRetries = Math.max(0, options.maxRetries ?? 2);
    this.inbox = new Inbox(this);
    this.devices = new Devices(this);
    this.webhooks = new Webhooks(this);
  }

  /**
   * Accepts a notification (`202`). Durable notifications are retried on
   * network errors and `5xx` (with the same idempotency key, so at most one
   * is delivered); ephemeral ones are never retried.
   */
  publish(request: PublishRequest, options: RequestOptions = {}): Promise<Receipt> {
    const durable = request.deliveryMode === "durable";
    const key = request.idempotencyKey ?? (durable ? randomUuid() : undefined);
    return this.call({
      ...options,
      method: "POST",
      path: "/v1/notifications",
      body: encodePublishRequest(request, key),
      idempotent: durable,
      parse: async (response) => decodeReceipt(await readJson(response)),
    });
  }

  /**
   * What became of a durable notification's external deliveries (webhooks,
   * email, push); `null` if the tenant has no such notification. Needs a
   * service token for the tenant.
   */
  deliveryReport(tenantId: string, notificationId: string, options: RequestOptions = {}): Promise<DeliveryReport | null> {
    return this.call<DeliveryReport | null>({
      ...options,
      method: "GET",
      path: `/v1/notifications/${encodeURIComponent(notificationId)}/deliveries`,
      query: { tenant_id: tenantId },
      idempotent: true,
      parse: async (response) => decodeDeliveryReport(await readJson(response)),
      notFound: () => null,
    });
  }

  /**
   * Streams the authenticated user's notifications (Server-Sent Events),
   * reconnecting and resuming after the last cursor until `close()`.
   */
  subscribe<P = unknown>(options: SubscribeOptions<P>): Subscription<P> {
    return new Subscription<P>(this, options);
  }

  /** @internal */
  url(path: string, query?: Record<string, string>): string {
    const search = query && Object.keys(query).length > 0 ? `?${new URLSearchParams(query)}` : "";
    return `${this.#baseUrl}${path}${search}`;
  }

  /** @internal */
  get fetch(): typeof globalThis.fetch {
    return this.#fetch;
  }

  /** @internal Whether a rejected token can be replaced by asking again. */
  get refreshableToken(): boolean {
    return typeof this.#token === "function";
  }

  /** @internal Headers for a request: defaults, the caller's, then credentials. */
  async headers(forceRefresh: boolean, extra: Record<string, string>): Promise<Record<string, string>> {
    const headers: Record<string, string> = { ...extra, ...this.#headers };
    const token = typeof this.#token === "function" ? await this.#token({ forceRefresh }) : this.#token;
    if (token) headers.authorization = `Bearer ${token}`;
    if (this.#devIdentity) {
      headers["x-notifykit-tenant"] = this.#devIdentity.tenantId;
      headers["x-notifykit-user"] = this.#devIdentity.userId;
    }
    return headers;
  }

  /** @internal */
  async call<T>(call: Call<T>): Promise<T> {
    let attempt = 0;
    let forceRefresh = false;
    let refreshed = false;
    for (;;) {
      const headers = await this.headers(forceRefresh, {
        accept: "application/json",
        ...(call.body === undefined ? {} : { "content-type": "application/json" }),
      });
      const timeoutMs = call.timeoutMs ?? this.#timeoutMs;
      const deadline = new Deadline(call.signal, timeoutMs);
      let error: NotifyKitError;
      let retryAfter: number | undefined;
      try {
        const init: RequestInit = { method: call.method, headers, signal: deadline.signal };
        if (call.body !== undefined) init.body = JSON.stringify(call.body);
        const response = await this.#fetch(this.url(call.path, call.query), init);
        if (response.ok) return await call.parse(response);
        if (response.status === 404 && call.notFound) {
          await response.body?.cancel();
          return call.notFound();
        }
        error = await ApiError.from(response);
        retryAfter = parseRetryAfter(response.headers.get("retry-after"));
      } catch (err) {
        if (call.signal?.aborted) throw call.signal.reason ?? err;
        if (deadline.timedOut) {
          error = new ConnectionError(`${call.method} ${call.path} timed out after ${timeoutMs} ms`, { cause: err });
        } else if (err instanceof NotifyKitError) {
          throw err; // a malformed answer: retrying won't help
        } else {
          error = new ConnectionError(`${call.method} ${call.path} failed: ${describe(err)}`, { cause: err });
        }
      } finally {
        deadline.clear();
      }
      if (error instanceof ApiError && error.status === 401 && this.refreshableToken && !refreshed) {
        refreshed = forceRefresh = true;
        continue;
      }
      const retryable = error instanceof ConnectionError || (error instanceof ApiError && error.retryable);
      if (!call.idempotent || !retryable || attempt >= this.#maxRetries) throw error;
      await sleep(retryAfter ?? backoff(attempt), call.signal);
      attempt++;
    }
  }
}

/**
 * A tenant's own webhook endpoints, with a service token for the tenant.
 * Durable notifications whose type matches an endpoint's `eventTypes` are
 * POSTed to it, signed per Standard Webhooks with its secret.
 */
export class Webhooks {
  readonly #client: NotifyKit;

  constructor(client: NotifyKit) {
    this.#client = client;
  }

  #path(id?: string, suffix = ""): string {
    return id === undefined ? "/v1/webhooks" : `/v1/webhooks/${encodeURIComponent(id)}${suffix}`;
  }

  /** The secret comes back only here and from `rotateSecret`: keep it. Not retried. */
  create(tenantId: string, endpoint: NewWebhookEndpoint, options: RequestOptions = {}): Promise<WebhookEndpointWithSecret> {
    return this.#client.call({
      ...options,
      method: "POST",
      path: this.#path(),
      query: { tenant_id: tenantId },
      body: encodeWebhookEndpoint(endpoint),
      idempotent: false,
      parse: async (response) => decodeWebhookEndpointWithSecret(await readJson(response)),
    });
  }

  /** Oldest first, without secrets. */
  list(tenantId: string, options: RequestOptions = {}): Promise<WebhookEndpoint[]> {
    return this.#client.call({
      ...options,
      method: "GET",
      path: this.#path(),
      query: { tenant_id: tenantId },
      idempotent: true,
      parse: async (response) => decodeWebhookEndpoints(await readJson(response)),
    });
  }

  /** `null` if the tenant has no such endpoint. */
  get(tenantId: string, id: string, options: RequestOptions = {}): Promise<WebhookEndpoint | null> {
    return this.#client.call<WebhookEndpoint | null>({
      ...options,
      method: "GET",
      path: this.#path(id),
      query: { tenant_id: tenantId },
      idempotent: true,
      parse: async (response) => decodeWebhookEndpoint(await readJson(response)),
      notFound: () => null,
    });
  }

  /** Changes what's given; `null` if the tenant has no such endpoint. */
  update(
    tenantId: string,
    id: string,
    update: WebhookEndpointUpdate,
    options: RequestOptions = {},
  ): Promise<WebhookEndpoint | null> {
    return this.#client.call<WebhookEndpoint | null>({
      ...options,
      method: "PATCH",
      path: this.#path(id),
      query: { tenant_id: tenantId },
      body: encodeWebhookEndpoint(update),
      idempotent: true,
      parse: async (response) => decodeWebhookEndpoint(await readJson(response)),
      notFound: () => null,
    });
  }

  /** `false` if the tenant had no such endpoint. */
  delete(tenantId: string, id: string, options: RequestOptions = {}): Promise<boolean> {
    return this.#client.call({
      ...options,
      method: "DELETE",
      path: this.#path(id),
      query: { tenant_id: tenantId },
      idempotent: true,
      parse: async () => true,
      notFound: () => false,
    });
  }

  /**
   * A new secret; the old one keeps signing for `graceSecs` (default a day)
   * so receivers can switch over. `null` if there is no such endpoint. Not
   * retried.
   */
  rotateSecret(
    tenantId: string,
    id: string,
    options: RequestOptions & { graceSecs?: number } = {},
  ): Promise<WebhookEndpointWithSecret | null> {
    return this.#client.call<WebhookEndpointWithSecret | null>({
      ...options,
      method: "POST",
      path: this.#path(id, "/rotate-secret"),
      query: { tenant_id: tenantId },
      body: options.graceSecs === undefined ? {} : { grace_secs: options.graceSecs },
      idempotent: false,
      parse: async (response) => decodeWebhookEndpointWithSecret(await readJson(response)),
      notFound: () => null,
    });
  }
}

/** The authenticated user's push devices. */
export class Devices {
  readonly #client: NotifyKit;

  constructor(client: NotifyKit) {
    this.#client = client;
  }

  /**
   * Registers a device for push (`fcm` or `apns`) for this user, moving it
   * from whoever had it. Call it whenever the platform hands you a token.
   */
  async register(platform: string, token: string, options: RequestOptions = {}): Promise<void> {
    await this.#client.call({
      ...options,
      method: "PUT",
      path: "/v1/devices",
      body: { platform, token },
      idempotent: true,
      parse: async () => undefined,
    });
  }

  /** `false` if this user had no such device. */
  unregister(platform: string, token: string, options: RequestOptions = {}): Promise<boolean> {
    return this.#client.call({
      ...options,
      method: "DELETE",
      path: `/v1/devices/${encodeURIComponent(platform)}/${encodeURIComponent(token)}`,
      idempotent: true,
      parse: async () => true,
      notFound: () => false,
    });
  }

  /** Oldest first. */
  list(options: RequestOptions = {}): Promise<Device[]> {
    return this.#client.call({
      ...options,
      method: "GET",
      path: "/v1/devices",
      idempotent: true,
      parse: async (response) => decodeDevices(await readJson(response)),
    });
  }
}

/** The authenticated user's inbox: durable notifications, newest first, with read state. */
export class Inbox {
  readonly #client: NotifyKit;

  constructor(client: NotifyKit) {
    this.#client = client;
  }

  list<P = unknown>(options: ListOptions = {}): Promise<InboxPage<P>> {
    const query: Record<string, string> = {};
    if (options.before !== undefined) query.before = options.before;
    if (options.limit !== undefined) query.limit = String(options.limit);
    if (options.unread) query.unread = "true";
    return this.#client.call({
      ...options,
      method: "GET",
      path: "/v1/inbox",
      query,
      idempotent: true,
      parse: async (response) => decodeInboxPage<P>(await readJson(response)),
    });
  }

  async unreadCount(options: RequestOptions = {}): Promise<number> {
    return this.#client.call({
      ...options,
      method: "GET",
      path: "/v1/inbox/unread-count",
      idempotent: true,
      parse: async (response) => {
        const body: unknown = await readJson(response);
        const unread = (body as { unread?: unknown } | null)?.unread;
        if (typeof unread !== "number") throw new NotifyKitError(`unexpected unread count: ${JSON.stringify(body)}`);
        return unread;
      },
    });
  }

  /** Marks one notification read. Throws `ApiError` 404 if it isn't in this inbox. */
  async markRead(id: string, options: RequestOptions = {}): Promise<void> {
    await this.#client.call({
      ...options,
      method: "POST",
      path: `/v1/inbox/${encodeURIComponent(id)}/read`,
      idempotent: true,
      parse: async () => undefined,
    });
  }

  /**
   * Marks everything read, or everything up to and including `through`.
   * Returns the cursor it marked through.
   */
  async markAllRead(options: RequestOptions & { through?: string } = {}): Promise<string> {
    return this.#client.call({
      ...options,
      method: "POST",
      path: "/v1/inbox/read-all",
      body: options.through === undefined ? {} : { through: options.through },
      idempotent: true,
      parse: async (response) => {
        const body: unknown = await readJson(response);
        const through = (body as { read_through?: unknown } | null)?.read_through;
        if (typeof through !== "string") throw new NotifyKitError(`unexpected answer: ${JSON.stringify(body)}`);
        return through;
      },
    });
  }
}

/**
 * The body as JSON. A body that can't be read is a connection problem
 * (retried); one that isn't JSON is a malformed answer (final).
 */
async function readJson(response: Response): Promise<unknown> {
  const text = await response.text();
  try {
    return JSON.parse(text);
  } catch {
    throw new NotifyKitError(`expected JSON from the server, got: ${text.slice(0, 200)}`);
  }
}

/** Exponential, from 500 ms to 8 s, with "equal jitter" (half fixed, half random). */
function backoff(attempt: number): number {
  const ceiling = Math.min(RETRY_MAX_MS, RETRY_BASE_MS * 2 ** attempt);
  return ceiling / 2 + Math.random() * (ceiling / 2);
}

function parseRetryAfter(value: string | null): number | undefined {
  if (value === null) return undefined;
  const seconds = Number(value);
  const ms = Number.isFinite(seconds) ? seconds * 1000 : Date.parse(value) - Date.now();
  return Number.isFinite(ms) && ms >= 0 ? Math.min(ms, RETRY_AFTER_MAX_MS) : undefined;
}
