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

  const stop = async () => {
    if (live) await api.cancelRun(live.runId);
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
            <LiveBubble live={live} onStop={stop} />
          )}
          {notice && <div className="notice">{notice}</div>}
          <div ref={bottomRef} />
        </div>
      </div>
      <Composer sessionId={sessionId} running={running} onSend={send} />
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

function LiveBubble({ live, onStop }: { live: LiveRun; onStop: () => void }) {
  return (
    <div className="bubble assistant live">
      <div className="live-toolbar">
        <span className={`dot ${live.connected ? "on" : "off"}`} title={live.connected ? "接続中" : "再接続中"} />
        <span className="muted">{live.connected ? "生成中…" : "再接続中…"}</span>
        <button className="stop" onClick={onStop}>
          ■ 停止
        </button>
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

function Composer({
  sessionId,
  running,
  onSend,
}: {
  sessionId: string;
  running: boolean;
  onSend: (content: string, file: FileRef | null) => Promise<void>;
}) {
  const [text, setText] = useState("");
  const [file, setFile] = useState<FileRef | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const fileInput = useRef<HTMLInputElement>(null);
  const textareaRef = useRef<HTMLTextAreaElement>(null);

  const submit = async () => {
    const content = text.trim();
    if (!content || busy) return;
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
            <button
              className="send icon-btn"
              onClick={() => void submit()}
              disabled={busy || !text.trim()}
              title={running ? "差し込む" : "送信"}
            >
              ↑
            </button>
          </div>
        </div>
      </div>
    </div>
  );
}
