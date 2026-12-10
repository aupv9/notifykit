import { NotifyKitError, isRecord } from "./errors.ts";

/** Who inside the tenant receives a notification. */
export type Target =
  | { type: "user"; id: string }
  | { type: "users"; ids: string[] }
  | { type: "broadcast" };

export const Target = {
  /** One user. */
  user: (id: string): Target => ({ type: "user", id }),
  /** Up to 1,000 users. */
  users: (ids: Iterable<string>): Target => ({ type: "users", ids: [...ids] }),
  /** Every user of the tenant. */
  broadcast: (): Target => ({ type: "broadcast" }),
};

/**
 * `ephemeral` (the default): delivered to whoever is connected, never stored.
 * `durable`: stored before `publish` returns, replayed to clients that
 * reconnect, and kept in each recipient's inbox.
 */
export type DeliveryMode = "ephemeral" | "durable";

export interface PublishRequest {
  tenantId: string;
  target: Target;
  /** `ORDER_COMPLETED`: also the SSE event name. */
  eventType: string;
  /** Default `ephemeral`. */
  deliveryMode?: DeliveryMode;
  /**
   * Deduplicates durable notifications within the tenant: a repeat returns
   * the first receipt with `duplicate: true` and is not delivered again.
   * Durable notifications without one get a random key, so the client can
   * retry them safely.
   */
  idempotencyKey?: string;
  /** Any JSON value. */
  payload?: unknown;
  /** External delivery besides streams and the inbox. Durable only. */
  channels?: Channels;
}

/** What a durable notification asks of external channels. */
export interface Channels {
  /** To every registered device of every recipient. */
  push?: PushMessage;
  /** To the listed addresses, one message each. */
  email?: EmailMessage;
}

export interface PushMessage {
  title: string;
  body: string;
  /** Extra key/value pairs for the app (FCM data, APNs custom keys). */
  data?: Record<string, string>;
}

export interface EmailMessage {
  to: string[];
  subject: string;
  /** At least one of `text` and `html`. */
  text?: string;
  html?: string;
  replyTo?: string;
}

/** A registered push device. */
export interface Device {
  platform: "fcm" | "apns" | (string & {});
  token: string;
  registeredAt: Date;
}

/** What became of a durable notification's external deliveries. */
export interface DeliveryReport {
  /** Still waiting to be dispatched: its deliveries aren't known yet. */
  dispatching: boolean;
  deliveries: DeliveryStatus[];
}

export interface DeliveryStatus {
  /** `webhook`, `email`, `push`. */
  channel: string;
  /** Webhook endpoint name, email address, or masked device (`fcm:…a1b2c3`). */
  destination: string;
  /** For devices: whose it is. */
  recipient?: string;
  state: "pending" | "delivered" | "failed";
  attempts: number;
  lastError?: string;
  nextAttemptAt?: Date;
  deliveredAt?: Date;
}

export interface Receipt {
  id: string;
  /** Durable notifications only: their position in the tenant's stream. */
  cursor?: string;
  /** `true` when the idempotency key was already used: nothing new was sent. */
  duplicate: boolean;
}

/** A notification as recipients see it. */
export interface Notification<P = unknown> {
  id: string;
  /** Durable notifications only. Opaque: compare cursors only for equality. */
  cursor?: string;
  /** The event type it was published with. */
  type: string;
  createdAt: Date;
  payload: P;
}

export interface InboxItem<P = unknown> extends Notification<P> {
  /** Read state is per user, shared by all of their devices. */
  read: boolean;
}

export interface InboxPage<P = unknown> {
  /** Newest first. */
  items: InboxItem<P>[];
  /** Pass as `before` for the next page; absent on the last one. */
  nextBefore?: string;
}

function fail(what: string, value: unknown): never {
  throw new NotifyKitError(`unexpected ${what} from the server: ${JSON.stringify(value)?.slice(0, 200)}`);
}

export function decodeReceipt(value: unknown): Receipt {
  if (!isRecord(value) || typeof value.id !== "string" || typeof value.duplicate !== "boolean") {
    fail("receipt", value);
  }
  const receipt: Receipt = { id: value.id, duplicate: value.duplicate };
  if (typeof value.cursor === "string") receipt.cursor = value.cursor;
  return receipt;
}

export function decodeNotification<P>(value: unknown): Notification<P> {
  if (
    !isRecord(value) ||
    typeof value.id !== "string" ||
    typeof value.type !== "string" ||
    typeof value.created_at !== "string"
  ) {
    fail("notification", value);
  }
  const createdAt = new Date(value.created_at);
  if (Number.isNaN(createdAt.getTime())) fail("notification", value);
  const notification: Notification<P> = {
    id: value.id,
    type: value.type,
    createdAt,
    payload: (value.payload ?? null) as P,
  };
  if (typeof value.cursor === "string") notification.cursor = value.cursor;
  return notification;
}

export function decodeInboxPage<P>(value: unknown): InboxPage<P> {
  if (!isRecord(value) || !Array.isArray(value.items)) fail("inbox page", value);
  const items = value.items.map((item: unknown): InboxItem<P> => {
    if (!isRecord(item) || typeof item.read !== "boolean") fail("inbox item", item);
    return { ...decodeNotification<P>(item), read: item.read };
  });
  const page: InboxPage<P> = { items };
  if (typeof value.next_before === "string") page.nextBefore = value.next_before;
  return page;
}

export function encodePublishRequest(request: PublishRequest, idempotencyKey: string | undefined) {
  return {
    tenant_id: request.tenantId,
    target: request.target,
    event_type: request.eventType,
    delivery_mode: request.deliveryMode ?? "ephemeral",
    ...(idempotencyKey === undefined ? {} : { idempotency_key: idempotencyKey }),
    payload: request.payload ?? null,
    ...(request.channels === undefined ? {} : { channels: encodeChannels(request.channels) }),
  };
}

function encodeChannels({ push, email }: Channels) {
  return {
    ...(push === undefined ? {} : { push: { title: push.title, body: push.body, ...(push.data ? { data: push.data } : {}) } }),
    ...(email === undefined
      ? {}
      : {
          email: {
            to: email.to,
            subject: email.subject,
            ...(email.text === undefined ? {} : { text: email.text }),
            ...(email.html === undefined ? {} : { html: email.html }),
            ...(email.replyTo === undefined ? {} : { reply_to: email.replyTo }),
          },
        }),
  };
}

function date(value: unknown, what: string): Date {
  const parsed = typeof value === "string" ? new Date(value) : new Date(Number.NaN);
  if (Number.isNaN(parsed.getTime())) fail(what, value);
  return parsed;
}

export function decodeDevices(value: unknown): Device[] {
  if (!isRecord(value) || !Array.isArray(value.devices)) fail("device list", value);
  return value.devices.map((device: unknown): Device => {
    if (!isRecord(device) || typeof device.platform !== "string" || typeof device.token !== "string") {
      fail("device", device);
    }
    return { platform: device.platform, token: device.token, registeredAt: date(device.registered_at, "device") };
  });
}

export function decodeDeliveryReport(value: unknown): DeliveryReport {
  if (!isRecord(value) || typeof value.dispatching !== "boolean" || !Array.isArray(value.deliveries)) {
    fail("delivery report", value);
  }
  const deliveries = value.deliveries.map((item: unknown): DeliveryStatus => {
    if (
      !isRecord(item) ||
      typeof item.channel !== "string" ||
      typeof item.destination !== "string" ||
      typeof item.attempts !== "number" ||
      (item.state !== "pending" && item.state !== "delivered" && item.state !== "failed")
    ) {
      fail("delivery", item);
    }
    const status: DeliveryStatus = {
      channel: item.channel,
      destination: item.destination,
      state: item.state,
      attempts: item.attempts,
    };
    if (typeof item.recipient === "string") status.recipient = item.recipient;
    if (typeof item.last_error === "string") status.lastError = item.last_error;
    if (item.next_attempt_at !== undefined) status.nextAttemptAt = date(item.next_attempt_at, "delivery");
    if (item.delivered_at !== undefined) status.deliveredAt = date(item.delivered_at, "delivery");
    return status;
  });
  return { dispatching: value.dispatching, deliveries };
}

/** A tenant's webhook endpoint. */
export interface WebhookEndpoint {
  /** `wh_…`; also the `destination` of its deliveries. */
  id: string;
  url: string;
  description: string;
  /** Event types it receives; `ORDER_*` matches a prefix; empty: all. */
  eventTypes: string[];
  enabled: boolean;
  createdAt: Date;
  updatedAt: Date;
  /** Until then, a rotated-out secret signs too. */
  previousSecretExpiresAt?: Date;
}

/** An endpoint with its signing secret: only from `create` and `rotateSecret`. */
export interface WebhookEndpointWithSecret extends WebhookEndpoint {
  /** `whsec_…`: verify `webhook-signature` with it (any Standard Webhooks library). */
  secret: string;
}

export interface NewWebhookEndpoint {
  url: string;
  description?: string;
  eventTypes?: string[];
  /** Default `true`. */
  enabled?: boolean;
}

export interface WebhookEndpointUpdate {
  url?: string;
  description?: string;
  eventTypes?: string[];
  enabled?: boolean;
}

export function decodeWebhookEndpoint(value: unknown): WebhookEndpoint {
  if (
    !isRecord(value) ||
    typeof value.id !== "string" ||
    typeof value.url !== "string" ||
    typeof value.description !== "string" ||
    !Array.isArray(value.event_types) ||
    typeof value.enabled !== "boolean"
  ) {
    fail("webhook endpoint", value);
  }
  const endpoint: WebhookEndpoint = {
    id: value.id,
    url: value.url,
    description: value.description,
    eventTypes: value.event_types.map(String),
    enabled: value.enabled,
    createdAt: date(value.created_at, "webhook endpoint"),
    updatedAt: date(value.updated_at, "webhook endpoint"),
  };
  if (value.previous_secret_expires_at !== undefined) {
    endpoint.previousSecretExpiresAt = date(value.previous_secret_expires_at, "webhook endpoint");
  }
  return endpoint;
}

export function decodeWebhookEndpointWithSecret(value: unknown): WebhookEndpointWithSecret {
  const endpoint = decodeWebhookEndpoint(value);
  const secret = isRecord(value) ? value.secret : undefined;
  if (typeof secret !== "string") fail("webhook endpoint secret", value);
  return { ...endpoint, secret };
}

export function decodeWebhookEndpoints(value: unknown): WebhookEndpoint[] {
  if (!isRecord(value) || !Array.isArray(value.endpoints)) fail("webhook endpoint list", value);
  return value.endpoints.map(decodeWebhookEndpoint);
}

export function encodeWebhookEndpoint(endpoint: NewWebhookEndpoint | WebhookEndpointUpdate) {
  return {
    ...(endpoint.url === undefined ? {} : { url: endpoint.url }),
    ...(endpoint.description === undefined ? {} : { description: endpoint.description }),
    ...(endpoint.eventTypes === undefined ? {} : { event_types: endpoint.eventTypes }),
    ...(endpoint.enabled === undefined ? {} : { enabled: endpoint.enabled }),
  };
}
