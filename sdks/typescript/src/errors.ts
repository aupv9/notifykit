/** Base class of every error the client throws or reports. */
export class NotifyKitError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = "NotifyKitError";
  }
}

/** Statuses worth trying again: the server or something in front of it is busy or restarting. */
const RETRYABLE = new Set([408, 429, 500, 502, 503, 504]);

/**
 * The server answered with an error status. `code` is the machine-readable
 * `error` field of the body (`invalid_notification`, `forbidden_tenant`,
 * `unauthorized`, …), or `http_<status>` when the body isn't NotifyKit's.
 */
export class ApiError extends NotifyKitError {
  readonly status: number;
  readonly code: string;

  constructor(status: number, code: string, message: string) {
    super(`${status} ${code}: ${message}`);
    this.name = "ApiError";
    this.status = status;
    this.code = code;
  }

  /** 408, 429 and 5xx: the same request may succeed later. */
  get retryable(): boolean {
    return RETRYABLE.has(this.status);
  }

  /** Reads `{"error", "message"}` from an error response. */
  static async from(response: Response): Promise<ApiError> {
    let text = "";
    try {
      text = await response.text();
    } catch {
      // The body is gone; the status still says what happened.
    }
    try {
      const body: unknown = JSON.parse(text);
      if (isRecord(body) && typeof body.error === "string") {
        const message = typeof body.message === "string" ? body.message : body.error;
        return new ApiError(response.status, body.error, message);
      }
    } catch {
      // Not JSON: a proxy or load balancer answered.
    }
    const message = text.trim().slice(0, 200) || response.statusText || "request failed";
    return new ApiError(response.status, `http_${response.status}`, message);
  }
}

/** No answer: the connection failed, or the request timed out. */
export class ConnectionError extends NotifyKitError {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = "ConnectionError";
  }
}

export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}
