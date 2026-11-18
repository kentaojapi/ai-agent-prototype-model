import { useCallback, useEffect, useState } from "react";
import { api } from "./api";
import { ChatView } from "./ChatView";
import type { Session } from "./types";

const SESSION_KEY = "agent-chat:selected-session";

export function App() {
  const [sessions, setSessions] = useState<Session[]>([]);
  const [selected, setSelected] = useState<string | null>(() => localStorage.getItem(SESSION_KEY));
  const [error, setError] = useState<string | null>(null);

  const refresh = useCallback(async () => {
    try {
      setSessions(await api.listSessions());
      setError(null);
    } catch (e) {
      setError(String(e));
    }
  }, []);

  useEffect(() => {
    void refresh();
  }, [refresh]);

  useEffect(() => {
    if (selected) localStorage.setItem(SESSION_KEY, selected);
  }, [selected]);

  const create = async () => {
    const session = await api.createSession();
    await refresh();
    setSelected(session.id);
  };

  const exists = sessions.some((s) => s.id === selected);

  return (
    <div className="app">
      <aside className="sidebar">
        <div className="brand">Moose Agent Chat</div>
        <button className="new" onClick={() => void create()}>
          <span className="icon">✎</span> 新しいチャット
        </button>
        {error && <div className="error">{error}</div>}
        {sessions.length > 0 && <div className="section-label">チャット履歴</div>}
        <ul>
          {sessions.map((s) => (
            <li key={s.id} className={s.id === selected ? "active" : ""} onClick={() => setSelected(s.id)}>
              <div className="title">{s.title || "新しいチャット"}</div>
            </li>
          ))}
        </ul>
      </aside>
      <main className="main">
        {selected && exists ? (
          <ChatView sessionId={selected} onSessionsChanged={refresh} />
        ) : (
          <div className="empty">左の「新しいチャット」からセッションを作成してください。</div>
        )}
      </main>
    </div>
  );
}
