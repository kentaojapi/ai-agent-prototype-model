export type RunStatus = "running" | "completed" | "cancelled" | "failed";
export type MessageKind = "normal" | "steering" | "partial";

export interface Session {
  id: string;
  title: string;
  created_at: string;
  updated_at: string;
}

export interface FileRef {
  file_id: string;
  file_name: string;
}

export interface Message {
  id: string;
  session_id: string;
  role: "user" | "assistant" | "system";
  content: string;
  run_id: string | null;
  kind: MessageKind;
  file: FileRef | null;
  created_at: string;
}

export interface MessagePage {
  items: Message[];
  next_cursor: string | null;
  active_run_id: string | null;
}

export interface MessageAccepted {
  run_id: string;
  message_id: string;
  steering: boolean;
}

export interface RunInfo {
  run_id: string;
  session_id: string;
  status: RunStatus;
  output: string | null;
  error: string | null;
  started_at: string;
  finished_at: string | null;
}

// ---- SSE events (.prompts/sse-interface.md + 基盤拡張) ----
export type Delta =
  | { type: "textDelta"; text: string }
  | { type: "reasoningDelta"; reasoning: string }
  | { type: "toolUseStart"; toolName: string; toolUseId: string; message: string }
  | { type: "toolUseResult"; toolName: string; toolUseId: string; result: unknown; message: string | null }
  | {
      type: "toolUseError";
      toolName: string;
      toolUseId: string;
      errorDescription: { message?: string; retryable?: boolean } | null;
      message: string | null;
    };

export type StreamEvent =
  | { type: "messageStart"; messageVersion: string; metadata: Record<string, unknown> | null }
  | { type: "delta"; delta: Delta }
  | { type: "modelCallStart"; attempt: number }
  | { type: "steeringInjected"; messages: { messageId: string; content: string }[] }
  | { type: "result"; llmServiceUsages: unknown[]; metadata: unknown }
  | { type: "messageDone" }
  | { type: "messageCancelled"; partialOutput: string }
  | { type: "error"; errorDescription: { errorCode: string; message: string; retryable: boolean } }
  | { type: "resync"; reason: string };

export const STREAM_EVENT_TYPES: StreamEvent["type"][] = [
  "messageStart",
  "delta",
  "modelCallStart",
  "steeringInjected",
  "result",
  "messageDone",
  "messageCancelled",
  "error",
  "resync",
];

export const TERMINAL_EVENT_TYPES = new Set<StreamEvent["type"]>(["messageDone", "messageCancelled", "error"]);
