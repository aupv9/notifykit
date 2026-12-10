import type { NotifyKit } from "./client.ts";
import { ApiError, ConnectionError, NotifyKitError } from "./errors.ts";
import { SseParser } from "./sse.ts";
import { type Notification, decodeNotification } from "./types.ts";
import { describe } from "./util.ts";

export interface SubscribeOptions<P = unknown> {
  /**
   * Resume after this cursor (a previous subscription's `cursor`): durable
   * notifications published since are delivered first. Without it, the
   * stream starts now.
   */
  cursor?: string;
  /** Called in order, once per notification. */
  onNotification: (notification: Notification<P>) => void;
  /** A connection opened; everything after `position` will arrive. */
  onOpen?: (info: OpenInfo) => void;
  /** The connection ended or failed; the next attempt starts in `delayMs`. */
  onReconnecting?: (info: ReconnectInfo) => void;
  /**
   * The subscription stopped: after `close()` (no error), or on an error
   * reconnecting can't fix (401 after a fresh token, 403, 404, …).
   */
  onClose?: (error?: NotifyKitError) => void;
  /**
   * Reconnect when nothing arrives, not even a heartbeat, for this long.
   * Default 45 000: three of the server's heartbeats.
   */
  idleTimeoutMs?: number;
  /** First reconnect delay when the server didn't suggest one. Default 1 000. */
  initialDelayMs?: number;
  /** Longest reconnect delay. Default 30 000. */
  maxDelayMs?: number;
}

export interface OpenInfo {
  /** The stream's position: everything after it will be delivered. */
  position: string;
  /**
   * The cursor this connection resumed after. Absent on a fresh start, and
   * after the server rejected the cursor: notifications may have been
   * missed then, so reload the inbox.
   */
  resumedFrom?: string;
}

export interface ReconnectInfo {
  /** Consecutive attempts since the last connection opened (1, 2, …). */
  attempt: number;
  delayMs: number;
  /** Why the previous connection ended or failed. */
  error: NotifyKitError;
}

type Outcome =
  /** Try again after a backoff; `opened` if the connection had worked. */
  | { kind: "retry"; error: NotifyKitError; opened: boolean }
  | { kind: "reauthenticate" }
  | { kind: "unauthorized"; error: ApiError }
  | { kind: "cursorRejected"; error: ApiError }
  | { kind: "fatal"; error: NotifyKitError }
  | { kind: "closed" };

const REAUTHENTICATE = "notifykit.reauthenticate";

/**
 * A live stream of the authenticated user's notifications over Server-Sent
 * Events. Reconnects on its own (honouring the server's `retry`, then
 * backing off exponentially) and resumes after the last cursor, so durable
 * notifications are neither lost nor repeated; ephemeral ones sent while
 * disconnected are lost. When the token expires, it fetches a fresh one and
 * reconnects at once.
 */
export class Subscription<P = unknown> {
  readonly #client: NotifyKit;
  readonly #options: SubscribeOptions<P>;
  readonly #idleTimeoutMs: number;
  readonly #initialDelayMs: number;
  readonly #maxDelayMs: number;
  #cursor: string | undefined;
  #retryHint: number | undefined;
  #closed = false;
  #controller: AbortController | undefined;
  #wake: (() => void) | undefined;
  /** Consecutive attempts that never opened: drives the backoff. */
  #failures = 0;
  /** Reconnects since the last open, for `ReconnectInfo.attempt`. */
  #attempts = 0;

  constructor(client: NotifyKit, options: SubscribeOptions<P>) {
    this.#client = client;
    this.#options = options;
    this.#cursor = options.cursor || undefined;
    this.#idleTimeoutMs = options.idleTimeoutMs ?? 45_000;
    this.#initialDelayMs = options.initialDelayMs ?? 1_000;
    this.#maxDelayMs = options.maxDelayMs ?? 30_000;
    this.#run().catch((err: unknown) => {
      this.#finish(new NotifyKitError(`subscription failed: ${describe(err)}`, { cause: err }));
    });
  }

  /**
   * The last position received: the cursor of the last durable
   * notification delivered, or the stream's starting position. Save it to
   * resume later with `subscribe({ cursor })`.
   */
  get cursor(): string | undefined {
    return this.#cursor;
  }

  get closed(): boolean {
    return this.#closed;
  }

  /** Stops for good. `onClose` is called without an error. */
  close(): void {
    this.#finish(undefined);
  }

  #finish(error: NotifyKitError | undefined): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#controller?.abort();
    this.#wake?.();
    this.#safely(() => this.#options.onClose?.(error));
  }

  async #run(): Promise<void> {
    let forceRefresh = false;
    let rejectedOnce = false;
    while (!this.#closed) {
      const outcome = await this.#connect(forceRefresh);
      if (this.#closed || outcome.kind === "closed") return;
      forceRefresh = false;
      let delayMs = 0;
      let error: NotifyKitError;
      switch (outcome.kind) {
        case "fatal":
          this.#finish(outcome.error);
          return;
        case "unauthorized":
          // Once with a fresh token; twice in a row means it won't work.
          if (rejectedOnce || !this.#client.refreshableToken) {
            this.#finish(outcome.error);
            return;
          }
          forceRefresh = true;
          error = outcome.error;
          break;
        case "reauthenticate":
          forceRefresh = true;
          error = new NotifyKitError("credentials expired; reconnecting with a fresh token");
          break;
        case "cursorRejected":
          this.#cursor = undefined;
          error = outcome.error;
          break;
        case "retry":
          if (outcome.opened) this.#failures = 0;
          delayMs = this.#backoff(this.#failures++);
          error = outcome.error;
          break;
      }
      rejectedOnce = outcome.kind === "unauthorized";
      this.#attempts++;
      this.#safely(() => this.#options.onReconnecting?.({ attempt: this.#attempts, delayMs, error }));
      if (delayMs > 0) await this.#pause(delayMs);
    }
  }

  /** One connection, from opening to its end. */
  async #connect(forceRefresh: boolean): Promise<Outcome> {
    const controller = new AbortController();
    this.#controller = controller;
    let idle = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const arm = () => {
      clearTimeout(timer);
      timer = setTimeout(() => {
        idle = true;
        controller.abort();
      }, this.#idleTimeoutMs);
    };
    const resumedFrom = this.#cursor;
    let opened = false;
    const failed = (err: unknown): Outcome => {
      if (this.#closed) return { kind: "closed" };
      const error = idle
        ? new ConnectionError(`no data for ${this.#idleTimeoutMs} ms`, { cause: err })
        : new ConnectionError(`stream failed: ${describe(err)}`, { cause: err });
      return { kind: "retry", error, opened };
    };
    try {
      let headers: Record<string, string>;
      try {
        headers = await this.#client.headers(forceRefresh, {
          accept: "text/event-stream",
          "cache-control": "no-cache",
        });
      } catch (err) {
        const error = new NotifyKitError(`token provider failed: ${describe(err)}`, { cause: err });
        return { kind: "retry", error, opened: false };
      }
      if (this.#closed) return { kind: "closed" };
      if (resumedFrom !== undefined) headers["last-event-id"] = resumedFrom;

      arm();
      let response: Response;
      try {
        // No `cache` option: some runtimes (Cloudflare Workers) reject it, and
        // the server marks the stream `Cache-Control: no-cache` anyway.
        response = await this.#client.fetch(this.#client.url("/v1/stream"), {
          headers,
          signal: controller.signal,
        });
      } catch (err) {
        return failed(err);
      }
      if (!response.ok) {
        const error = await ApiError.from(response);
        if (error.status === 401) return { kind: "unauthorized", error };
        if (error.status === 400 && error.code === "invalid_last_event_id") return { kind: "cursorRejected", error };
        if (error.retryable) return { kind: "retry", error, opened: false };
        return { kind: "fatal", error };
      }
      const type = response.headers.get("content-type") ?? "";
      if (!type.includes("text/event-stream") || !response.body) {
        const error = new ConnectionError(`expected an event stream, got ${type || "no body"}`);
        return { kind: "retry", error, opened: false };
      }

      let reauthenticate = false;
      let failure: NotifyKitError | undefined;
      const parser = new SseParser((frame) => {
        if (this.#closed || reauthenticate || failure) return;
        if (frame.retry !== undefined) this.#retryHint = frame.retry;
        let notification: Notification<P> | undefined;
        if (frame.data !== undefined && frame.event !== REAUTHENTICATE) {
          try {
            notification = decodeNotification<P>(JSON.parse(frame.data));
          } catch (err) {
            failure = new NotifyKitError(`undecodable notification: ${describe(err)}`, { cause: err });
            return;
          }
        }
        if (frame.id) this.#cursor = frame.id;
        if (!opened) {
          opened = true;
          this.#failures = 0;
          this.#attempts = 0;
          const info: OpenInfo = { position: this.#cursor ?? "" };
          if (resumedFrom !== undefined) info.resumedFrom = resumedFrom;
          this.#safely(() => this.#options.onOpen?.(info));
        }
        if (frame.event === REAUTHENTICATE && frame.data !== undefined) {
          reauthenticate = true;
        } else if (notification) {
          const delivered = notification;
          this.#safely(() => this.#options.onNotification(delivered));
        }
      });

      const reader = response.body.getReader();
      const decoder = new TextDecoder();
      for (;;) {
        let chunk: ReadableStreamReadResult<Uint8Array>;
        try {
          chunk = await reader.read();
        } catch (err) {
          return failed(err);
        }
        if (this.#closed) return { kind: "closed" };
        if (chunk.done) {
          return { kind: "retry", error: new ConnectionError("the server ended the stream"), opened };
        }
        arm();
        parser.push(decoder.decode(chunk.value, { stream: true }));
        if (this.#closed) return { kind: "closed" };
        if (reauthenticate) return { kind: "reauthenticate" };
        if (failure) return { kind: "retry", error: failure, opened };
      }
    } finally {
      clearTimeout(timer);
      controller.abort(); // releases the connection
    }
  }

  /** Equal jitter around an exponential ceiling, from the server's `retry` hint. */
  #backoff(failures: number): number {
    const base = this.#retryHint ?? this.#initialDelayMs;
    const ceiling = Math.min(this.#maxDelayMs, base * 2 ** Math.min(failures, 20));
    return Math.round(ceiling / 2 + Math.random() * (ceiling / 2));
  }

  #pause(ms: number): Promise<void> {
    return new Promise((resolve) => {
      const done = () => {
        clearTimeout(timer);
        this.#wake = undefined;
        resolve();
      };
      const timer = setTimeout(done, ms);
      this.#wake = done;
    });
  }

  /** A throwing callback must not break the stream; report it like an unhandled error. */
  #safely(callback: () => void): void {
    try {
      callback();
    } catch (err) {
      queueMicrotask(() => {
        throw err;
      });
    }
  }
}
