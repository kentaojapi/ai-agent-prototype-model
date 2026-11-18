import { useCallback, useEffect, useRef, useState } from "react";
import { api } from "./api";
import { RunStream, TextAssembler } from "./streaming";
import type { StreamEvent } from "./types";

export interface ToolActivity {
  toolUseId: string;
  toolName: string;
  message: string;
  state: "running" | "done" | "error";
}

export type LiveStatus = "streaming" | "completed" | "cancelled" | "failed";

export interface LiveRun {
  runId: string;
  text: string;
  reasoning: string;
  tools: ToolActivity[];
  status: LiveStatus;
  connected: boolean;
  error: string | null;
  injectedMessageIds: string[];
}

/** 実行中 run の SSE 購読状態。終了したら onFinished を呼ぶ（履歴の取り直しに使う）。 */
export function useLiveRun(onFinished: (status: LiveStatus, error: string | null) => void) {
  const [live, setLive] = useState<LiveRun | null>(null);
  const streamRef = useRef<RunStream | null>(null);
  const onFinishedRef = useRef(onFinished);
  onFinishedRef.current = onFinished;

  const detach = useCallback(() => {
    streamRef.current?.close();
    streamRef.current = null;
    setLive(null);
  }, []);

  const attach = useCallback((runId: string) => {
    streamRef.current?.close();
    const assembler = new TextAssembler();
    setLive({
      runId,
      text: "",
      reasoning: "",
      tools: [],
      status: "streaming",
      connected: false,
      error: null,
      injectedMessageIds: [],
    });

    const update = (fn: (prev: LiveRun) => LiveRun) =>
      setLive((prev) => (prev && prev.runId === runId ? fn(prev) : prev));

    const finish = (status: LiveStatus, error: string | null = null) => {
      update((prev) => ({ ...prev, status, error }));
      onFinishedRef.current(status, error);
    };

    const onEvent = (event: StreamEvent) => {
      assembler.feed(event);
      switch (event.type) {
        case "modelCallStart":
        case "messageStart":
          update((prev) => ({ ...prev, text: assembler.text }));
          break;
        case "delta": {
          const d = event.delta;
          switch (d.type) {
            case "textDelta":
              update((prev) => ({ ...prev, text: assembler.text }));
              break;
            case "reasoningDelta":
              update((prev) => ({ ...prev, reasoning: prev.reasoning + d.reasoning }));
              break;
            case "toolUseStart":
              update((prev) => ({
                ...prev,
                tools: [
                  ...prev.tools.filter((t) => t.toolUseId !== d.toolUseId),
                  { toolUseId: d.toolUseId, toolName: d.toolName, message: d.message, state: "running" },
                ],
              }));
              break;
            case "toolUseResult":
            case "toolUseError":
              update((prev) => ({
                ...prev,
                tools: prev.tools.map((t) =>
                  t.toolUseId === d.toolUseId
                    ? {
                        ...t,
                        state: d.type === "toolUseResult" ? "done" : "error",
                        message: d.message ?? t.message,
                      }
                    : t,
                ),
              }));
              break;
          }
          break;
        }
        case "steeringInjected":
          update((prev) => ({
            ...prev,
            injectedMessageIds: [...prev.injectedMessageIds, ...event.messages.map((m) => m.messageId)],
          }));
          break;
        case "messageDone":
          finish("completed");
          break;
        case "messageCancelled":
          finish("cancelled");
          break;
        case "error":
          finish("failed", event.errorDescription.errorCode);
          break;
        case "resync":
          // 保持切れ: 現在状態を GET /v1/runs/{id} で取り直す
          void api.getRun(runId).then((run) => {
            update((prev) => ({ ...prev, text: run.output ?? prev.text }));
            switch (run.status) {
              case "running":
                // まだ実行中なら最初から読み直す（Stream が無い場合は完了まで待って履歴で表示）
                window.setTimeout(() => onFinishedRef.current("streaming", null), 2000);
                break;
              case "completed":
                finish("completed");
                break;
              case "cancelled":
                finish("cancelled");
                break;
              case "failed":
                finish("failed", run.error);
                break;
            }
          });
          break;
        case "result":
          break;
      }
    };

    const stream = new RunStream(runId, {
      onEvent,
      onConnectionChange: (connected) => update((prev) => ({ ...prev, connected })),
    });
    streamRef.current = stream;
    stream.start();
  }, []);

  useEffect(() => () => streamRef.current?.close(), []);

  return { live, attach, detach };
}
