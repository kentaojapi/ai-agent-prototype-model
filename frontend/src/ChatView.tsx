import { useCallback, useEffect, useRef, useState } from "react";
import ReactMarkdown from "react-markdown";
import remarkGfm from "remark-gfm";
import { api } from "./api";
import type { FileRef, Message } from "./types";
import { useLiveRun, type LiveRun, type LiveStatus } from "./useLiveRun";
import { MOOSE_AVATAR_ENABLED, MooseAvatar } from "./moose/MooseAvatar";

interface Props {
  sessionId: string;
  onSessionsChanged: () => void;
}

export function ChatView({ sessionId, onSessionsChanged }: Props) {
  const [messages, setMessages] = useState<Message[]>([]);
  const [notice, setNotice] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const liveRef = useRef<LiveRun | null>(null);
  const bottomRef = useRef<HTMLDivElement>(null);

  const reloadRef = useRef<() => Promise<void>>(async () => {});
  const onFinished = useCallback((status: LiveStatus, error: string | null) => {
    switch (status) {
      case "failed":
        setNotice(`エラーが発生しました（${error ?? "unknown"}）`);
        break;
      case "cancelled":
        setNotice("生成を停止しました。");
        break;
      default:
        break;
    }
    void reloadRef.current();
  }, []);
  const { live, attach, detach } = useLiveRun(onFinished);
  liveRef.current = live;

  const reload = useCallback(async () => {
    const { items, activeRunId } = await api.listAllMessages(sessionId);
    setMessages(items);
    setLoading(false);
    const current = liveRef.current;
    if (activeRunId) {
      if (!current || current.runId !== activeRunId || current.status !== "streaming") attach(activeRunId);
    } else {
      detach();
    }
    onSessionsChanged();
  }, [sessionId, attach, detach, onSessionsChanged]);
  reloadRef.current = reload;

  useEffect(() => {
    setLoading(true);
    setMessages([]);
    setNotice(null);
    detach();
    void reload();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [sessionId]);

  useEffect(() => {
    bottomRef.current?.scrollIntoView({ behavior: "smooth" });
  }, [messages.length, live?.text, live?.tools.length]);

  const running = live?.status === "streaming";

  const send = async (content: string, file: FileRef | null) => {
    setNotice(null);
    const res = await api.postMessage(sessionId, content, file?.file_id);
    const optimistic: Message = {
      id: res.message_id,
      session_id: sessionId,
      role: "user",
      content,
      run_id: res.run_id,
      kind: res.steering ? "steering" : "normal",
      file,
      created_at: new Date().toISOString(),
    };
    setMessages((prev) => [...prev, optimistic]);
    if (!res.steering) attach(res.run_id);
    onSessionsChanged();
  };

  // 停止: キャンセルを要求し、終了は SSE の messageCancelled（→ onFinished）で待機状態に戻す。
  // run が既に終わっていた・要求に失敗した場合は履歴を取り直して表示を実態に合わせる。
  const stop = async () => {
    const current = liveRef.current;
    if (!current || current.status !== "streaming") return;
    try {
      const res = await api.cancelRun(current.runId);
      if (!res.cancel_requested) await reloadRef.current();
    } catch (e) {
      void reloadRef.current();
      throw e;
    }
  };

  return (
    <div className={`chat${MOOSE_AVATAR_ENABLED ? " with-moose" : ""}`}>
      {MOOSE_AVATAR_ENABLED && <MooseAvatar live={live} />}
      <div className="messages">
        <div className="thread">
          {loading && <div className="hint loading">読み込み中…</div>}
          {!loading && messages.length === 0 && !live && (
            <div className="hint">mooseに話しかけよう！</div>
          )}
          {messages.map((m) => (
            <MessageBubble key={m.id} message={m} />
          ))}
          {live && live.status === "streaming" && (
            <LiveBubble live={live} />
          )}
          {notice && <div className="notice">{notice}</div>}
          <div ref={bottomRef} />
        </div>
      </div>
      <Composer sessionId={sessionId} running={running} onSend={send} onStop={stop} />
    </div>
  );
}

function MessageBubble({ message }: { message: Message }) {
  const isUser = message.role === "user";
  return (
    <div className={`bubble ${isUser ? "user" : "assistant"}`}>
      {message.file && <div className="file-chip">📎 {message.file.file_name}</div>}
      {isUser ? <div className="plain">{message.content}</div> : <ReactMarkdown remarkPlugins={[remarkGfm]}>{message.content}</ReactMarkdown>}
    </div>
  );
}

function LiveBubble({ live }: { live: LiveRun }) {
  return (
    <div className="bubble assistant live">
      <div className="live-toolbar">
        <span className={`dot ${live.connected ? "on" : "off"}`} title={live.connected ? "接続中" : "再接続中"} />
        <span className="muted">{live.connected ? "生成中…" : "再接続中…"}</span>
      </div>
      {live.tools.length > 0 && (
        <ul className="tools">
          {live.tools.map((t) => (
            <li key={t.toolUseId} className={t.state}>
              {t.state === "running" ? "◌" : t.state === "done" ? "✓" : "!"} {t.message}
              <span className="muted"> ({t.toolName})</span>
            </li>
          ))}
        </ul>
      )}
      {live.text ? <ReactMarkdown remarkPlugins={[remarkGfm]}>{live.text}</ReactMarkdown> : <div className="thinking">考えています…</div>}
    </div>
  );
}

/** 入力欄右のボタンの役割。応答中かつ未入力（送信できない入力）のときだけ停止になる。 */
export function composerAction(running: boolean, text: string): "send" | "stop" {
  return running && !text.trim() ? "stop" : "send";
}

export function Composer({
  sessionId,
  running,
  onSend,
  onStop,
}: {
  sessionId: string;
  running: boolean;
  onSend: (content: string, file: FileRef | null) => Promise<void>;
  onStop: () => Promise<void>;
}) {
  const [text, setText] = useState("");
  const [file, setFile] = useState<FileRef | null>(null);
  const [busy, setBusy] = useState(false);
  // キャンセル要求が受理されてから run が終わるまで true（停止の二重押しを防ぐ）
  const [stopping, setStopping] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const fileInput = useRef<HTMLInputElement>(null);
  const textareaRef = useRef<HTMLTextAreaElement>(null);
  const action = composerAction(running, text);

  useEffect(() => {
    if (!running) setStopping(false);
  }, [running]);

  const submit = async () => {
    const content = text.trim();
    if (!content || busy || stopping) return;
    setBusy(true);
    setError(null);
    try {
      await onSend(content, file);
      setText("");
      if (textareaRef.current) textareaRef.current.style.height = "auto";
      setFile(null);
    } catch (e) {
      setError(String(e));
    } finally {
      setBusy(false);
    }
  };

  const stop = async () => {
    if (stopping) return;
    setStopping(true);
    setError(null);
    try {
      await onStop();
    } catch (e) {
      setStopping(false);
      setError(`停止できませんでした（${String(e)}）`);
    }
  };

  const upload = async (f: File) => {
    setBusy(true);
    setError(null);
    try {
      setFile(await api.uploadFile(sessionId, f));
    } catch (e) {
      setError(String(e));
    } finally {
      setBusy(false);
      if (fileInput.current) fileInput.current.value = "";
    }
  };

  return (
    <div className="composer-wrap">
      <div className="composer">
        {file && (
          <div className="file-chip">
            📎 {file.file_name}
            <button className="ghost" onClick={() => setFile(null)}>
              ×
            </button>
          </div>
        )}
        {error && <div className="error">{error}</div>}
        <div className="box">
          <div className="row">
            <input
              ref={fileInput}
              type="file"
              accept=".pdf,.docx"
              hidden
              onChange={(e) => e.target.files?.[0] && void upload(e.target.files[0])}
            />
            <button
              className="attach icon-btn"
              onClick={() => fileInput.current?.click()}
              disabled={busy}
              title="PDF / docx を添付"
            >
              +
            </button>
            <textarea
              ref={textareaRef}
              value={text}
              placeholder={running ? "追加の指示を送る（実行中に追加）" : "何か書いてみよう！"}
              onChange={(e) => {
                setText(e.target.value);
                e.target.style.height = "auto";
                e.target.style.height = `${e.target.scrollHeight}px`;
              }}
              onKeyDown={(e) => {
                if (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing) {
                  e.preventDefault();
                  void submit();
                }
              }}
              rows={1}
            />
            {action === "stop" ? (
              <button
                className="send stop icon-btn"
                onClick={() => void stop()}
                disabled={stopping}
                aria-label="停止"
                title={stopping ? "停止しています…" : "停止"}
              >
                <span className="stop-mark" aria-hidden="true" />
              </button>
            ) : (
              <button
                className="send icon-btn"
                onClick={() => void submit()}
                disabled={busy || stopping || !text.trim()}
                aria-label="送信"
                title={running ? "追加の指示を送る" : "送信"}
              >
                ↑
              </button>
            )}
          </div>
        </div>
      </div>
    </div>
  );
}
