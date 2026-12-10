/**
 * Incremental Server-Sent Events parser (WHATWG HTML, "event stream
 * interpretation"), fed text as it arrives in arbitrary chunks.
 *
 * Unlike `EventSource` it reports every frame, including those without
 * `data`: NotifyKit's first frame carries only `retry` and `id`, the
 * stream's starting position.
 */

export interface SseFrame {
  /** `event:`; absent means "message". */
  event?: string;
  /** `data:` lines joined by "\n"; absent when the frame had none. */
  data?: string;
  /** `id:`, when the frame set one. */
  id?: string;
  /** `retry:` in milliseconds, when valid. */
  retry?: number;
}

export class SseParser {
  readonly #onFrame: (frame: SseFrame) => void;
  #pending = "";
  #atStart = true;
  #afterCR = false;
  #frame: SseFrame = {};
  #data: string[] | undefined;
  #fields = 0;

  constructor(onFrame: (frame: SseFrame) => void) {
    this.#onFrame = onFrame;
  }

  push(chunk: string): void {
    let text = this.#pending + chunk;
    this.#pending = "";
    if (text.length === 0) return;
    if (this.#atStart) {
      this.#atStart = false;
      if (text.charCodeAt(0) === 0xfeff) text = text.slice(1);
    }
    let start = 0;
    // A CR ending the previous chunk may be the first half of CRLF.
    if (this.#afterCR) {
      this.#afterCR = false;
      if (text.charCodeAt(0) === 10) start = 1;
    }
    for (let i = start; i < text.length; i++) {
      const c = text.charCodeAt(i);
      if (c !== 10 && c !== 13) continue;
      this.#line(text.slice(start, i));
      if (c === 13) {
        if (i + 1 === text.length) this.#afterCR = true;
        else if (text.charCodeAt(i + 1) === 10) i++;
      }
      start = i + 1;
    }
    this.#pending = text.slice(start);
  }

  #line(line: string): void {
    if (line.length === 0) {
      this.#dispatch();
      return;
    }
    if (line.charCodeAt(0) === 58) return; // ":" comment (heartbeats)
    const colon = line.indexOf(":");
    const field = colon === -1 ? line : line.slice(0, colon);
    let value = colon === -1 ? "" : line.slice(colon + 1);
    if (value.charCodeAt(0) === 32) value = value.slice(1);
    switch (field) {
      case "data":
        (this.#data ??= []).push(value);
        break;
      case "event":
        this.#frame.event = value;
        break;
      case "id":
        if (value.includes("\0")) return;
        this.#frame.id = value;
        break;
      case "retry":
        if (!/^\d+$/.test(value)) return;
        this.#frame.retry = Number(value);
        break;
      default:
        return;
    }
    this.#fields++;
  }

  #dispatch(): void {
    if (this.#fields > 0) {
      const frame = this.#frame;
      if (this.#data !== undefined) frame.data = this.#data.join("\n");
      this.#frame = {};
      this.#data = undefined;
      this.#fields = 0;
      this.#onFrame(frame);
    }
  }
}
