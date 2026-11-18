import { api } from "./api";
import { STREAM_EVENT_TYPES, TERMINAL_EVENT_TYPES, type StreamEvent } from "./types";

export interface RunStreamHandlers {
  onEvent: (event: StreamEvent, id: string) => void;
  onConnectionChange?: (connected: boolean) => void;
}

/**
 * run の SSE を購読する。
 * - 受信した最後の id を保持し、切断時は last_event_id を付けて再接続（続きから再開）する
 * - 終端イベント（messageDone / messageCancelled / error）または resync を受けたら閉じる
 *   （EventSource の自動再接続には任せず、自前で再接続する）
 */
export class RunStream {
  private es: EventSource | null = null;
  private closed = false;
  private retryCount = 0;
  private retryTimer: number | null = null;
  lastEventId: string | null = null;

  constructor(
    readonly runId: string,
    private readonly handlers: RunStreamHandlers,
  ) {}

  start(): void {
    this.closed = false;
    this.connect();
  }

  close(): void {
    this.closed = true;
    if (this.retryTimer !== null) window.clearTimeout(this.retryTimer);
    this.es?.close();
    this.es = null;
  }

  private connect(): void {
    if (this.closed) return;
    const es = new EventSource(api.streamUrl(this.runId, this.lastEventId));
    this.es = es;
    es.onopen = () => {
      this.retryCount = 0;
      this.handlers.onConnectionChange?.(true);
    };
    for (const type of STREAM_EVENT_TYPES) {
      es.addEventListener(type, (e) => {
        const message = e as MessageEvent<string>;
        if (message.lastEventId) this.lastEventId = message.lastEventId;
        const event = JSON.parse(message.data) as StreamEvent;
        this.handlers.onEvent(event, message.lastEventId);
        if (TERMINAL_EVENT_TYPES.has(event.type) || event.type === "resync") this.close();
      });
    }
    es.onerror = () => {
      es.close();
      if (this.es === es) this.es = null;
      this.handlers.onConnectionChange?.(false);
      if (this.closed) return;
      const delay = Math.min(1000 * 2 ** this.retryCount, 10_000);
      this.retryCount += 1;
      this.retryTimer = window.setTimeout(() => this.connect(), delay);
    };
  }
}

/**
 * イベント列からアシスタント本文を組み立てる（backend の StreamTextAssembler と同じ規則）。
 * modelCallStart(attempt>1) は同じモデル呼び出しの再試行なので、そのセグメントを捨てて描き直す。
 */
export class TextAssembler {
  text = "";
  private segmentStart = 0;
  private needSeparator = false;

  feed(event: StreamEvent): void {
    switch (event.type) {
      case "modelCallStart":
        if (event.attempt > 1) this.text = this.text.slice(0, this.segmentStart);
        else this.segmentStart = this.text.length;
        this.needSeparator = this.text.length > 0;
        break;
      case "delta":
        if (event.delta.type === "textDelta") {
          if (this.needSeparator) {
            this.text += "\n\n";
            this.needSeparator = false;
          }
          this.text += event.delta.text;
        }
        break;
      default:
        break;
    }
  }
}
