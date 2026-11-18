import type { Message, MessageAccepted, MessagePage, RunInfo, Session, FileRef } from "./types";

const BASE = "/api/v1";

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${BASE}${path}`, init);
  if (!res.ok) {
    const body = await res.text();
    throw new Error(`${res.status} ${res.statusText}: ${body}`);
  }
  return (await res.json()) as T;
}

const json = (body: unknown): RequestInit => ({
  method: "POST",
  headers: { "Content-Type": "application/json" },
  body: JSON.stringify(body),
});

export const api = {
  listSessions: () => request<{ items: Session[] }>("/sample-app/sessions").then((r) => r.items),

  createSession: (title = "") => request<Session>("/sample-app/sessions", json({ title })),

  /** 過去の履歴を古い順に全ページ取得する */
  async listAllMessages(sessionId: string): Promise<{ items: Message[]; activeRunId: string | null }> {
    const items: Message[] = [];
    let cursor: string | null = null;
    let activeRunId: string | null = null;
    do {
      const query: string = cursor ? `?limit=200&cursor=${encodeURIComponent(cursor)}` : "?limit=200";
      const page: MessagePage = await request<MessagePage>(`/sample-app/sessions/${sessionId}/messages${query}`);
      items.push(...page.items);
      cursor = page.next_cursor;
      activeRunId = page.active_run_id;
    } while (cursor);
    return { items, activeRunId };
  },

  postMessage: (sessionId: string, content: string, fileId?: string) =>
    request<MessageAccepted>(
      `/sample-app/sessions/${sessionId}/messages`,
      json({ content, file_id: fileId ?? null }),
    ),

  uploadFile(sessionId: string, file: File): Promise<FileRef> {
    const form = new FormData();
    form.append("file", file);
    return request<FileRef>(`/sample-app/sessions/${sessionId}/files`, { method: "POST", body: form });
  },

  getRun: (runId: string) => request<RunInfo>(`/runs/${runId}`),

  cancelRun: (runId: string) => request<{ cancel_requested: boolean }>(`/runs/${runId}/cancel`, { method: "POST" }),

  streamUrl(runId: string, lastEventId: string | null): string {
    const base = `${BASE}/runs/${runId}/stream`;
    return lastEventId ? `${base}?last_event_id=${encodeURIComponent(lastEventId)}` : base;
  },
};
