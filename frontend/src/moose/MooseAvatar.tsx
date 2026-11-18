import type { LiveRun } from "../useLiveRun";
import "./moose.css";

/**
 * AI キャラクターのアバター（チャット上部に浮かぶ丸アイコン + 名前 + 現在の動作）。
 *
 * 切り戻し: frontend/.env.local に `VITE_MOOSE_AVATAR=off` を書く（ChatView から何も描画されなくなる）。
 * 完全に削除する場合は、このディレクトリと ChatView.tsx の `MooseAvatar` 関連 2 行を消す。
 */
export const MOOSE_AVATAR_ENABLED = import.meta.env.VITE_MOOSE_AVATAR !== "off";

const NAME = "moose";

/** SSE の data.delta.message（ツールの開始/結果メッセージ）を優先して、いま何をしているかを返す。 */
function activityOf(live: LiveRun | null): { label: string; tool: boolean } | null {
  if (!live || live.status !== "streaming") return null;
  const running = [...live.tools].reverse().find((t) => t.state === "running");
  if (running) return { label: running.message, tool: true };
  if (!live.connected) return { label: "再接続中…", tool: false };
  const last = live.tools[live.tools.length - 1];
  if (!live.text) {
    // ツール完了直後は結果メッセージ（例: 「検索しました。」）を出す
    if (last?.message) return { label: last.message, tool: true };
    return { label: "考え中…", tool: false };
  }
  return { label: "回答中…", tool: false };
}

export function MooseAvatar({ live }: { live: LiveRun | null }) {
  const activity = activityOf(live);
  return (
    <div className={`moose-avatar ${activity ? "working" : "idle"}`} aria-live="polite">
      <div className="moose-circle">
        <MooseFace />
      </div>
      <div className="moose-tag">
        <div className="moose-name">{NAME}</div>
        {activity && (
          <div className="moose-status" key={activity.label}>
            {activity.tool ? <ToolIcon /> : <span className="moose-dots" aria-hidden />}
            <span className="moose-label">{activity.label}</span>
          </div>
        )}
      </div>
    </div>
  );
}

function ToolIcon() {
  return (
    <svg className="moose-tool-icon" viewBox="0 0 24 24" width="14" height="14" aria-hidden>
      <path
        d="M14.7 6.3a4 4 0 0 0-5.4 5.4L3 18v3h3l6.3-6.3a4 4 0 0 0 5.4-5.4l-2.5 2.5-2.4-.6-.6-2.4 2.5-2.5Z"
        fill="none"
        stroke="currentColor"
        strokeWidth="1.8"
        strokeLinejoin="round"
      />
    </svg>
  );
}

/** moose/moose-face.html の SVG をそのまま移植（丸枠に合わせて viewBox だけ切り出し）。 */
function MooseFace() {
  return (
    <svg className="moose-face" viewBox="20 20 360 380" role="img" aria-label="moose">
      <defs>
        <linearGradient id="mf-fade" x1="0" y1="0" x2="0" y2="1">
          <stop offset="0.6" stopColor="#4a3220" />
          <stop offset="1" stopColor="#4a3220" stopOpacity="0" />
        </linearGradient>
        <g id="mf-antler">
          <path
            d="M182 128 C168 118 148 112 126 108 C100 104 76 92 60 70 L50 42 L70 58 L72 30 L88 52 L96 22 L108 50 L122 20 L130 52 L146 34 L148 66 C156 80 170 92 188 112 Z"
            fill="#dcc48f"
            stroke="#b39558"
            strokeWidth="3"
            strokeLinejoin="round"
          />
        </g>
      </defs>

      <path
        className="anim shoulders"
        d="M60 420 C70 330 120 285 165 270 L235 270 C280 285 330 330 340 420 Z"
        fill="url(#mf-fade)"
      />

      <g className="anim head">
        <path
          className="anim bell"
          d="M200 350 C188 360 186 392 194 404 Q200 410 206 404 C214 392 212 360 200 350 Z"
          fill="#3e2a1a"
        />
        <use href="#mf-antler" />
        <use href="#mf-antler" transform="translate(400 0) scale(-1 1)" />

        <g className="anim ear-l">
          <path d="M152 168 C130 150 100 146 86 156 C98 172 126 184 152 184 Z" fill="#5a3d27" />
          <path d="M146 172 C128 162 108 158 98 162 C108 172 128 178 146 178 Z" fill="#a8806a" />
        </g>
        <g className="anim ear-r">
          <path d="M248 168 C270 150 300 146 314 156 C302 172 274 184 248 184 Z" fill="#5a3d27" />
          <path d="M254 172 C272 162 292 158 302 162 C292 172 272 178 254 178 Z" fill="#a8806a" />
        </g>

        <path
          d="M200 116 C238 116 256 148 254 196 C252 244 272 284 276 320 C280 356 248 376 200 376 C152 376 120 356 124 320 C128 284 148 244 146 196 C144 148 162 116 200 116 Z"
          fill="#6b4a2f"
        />
        <path
          d="M200 128 C220 130 232 156 230 196 C228 236 236 268 240 296 L160 296 C164 268 172 236 170 196 C168 156 180 130 200 128 Z"
          fill="#7a5638"
          opacity=".55"
        />

        <g className="anim eye">
          <ellipse cx="164" cy="210" rx="8" ry="9" fill="#1a110a" />
          <circle cx="161" cy="206" r="2.5" fill="#fff" />
        </g>
        <g className="anim eye">
          <ellipse cx="236" cy="210" rx="8" ry="9" fill="#1a110a" />
          <circle cx="233" cy="206" r="2.5" fill="#fff" />
        </g>

        <ellipse cx="200" cy="334" rx="62" ry="40" fill="#8f6a48" />
        <ellipse className="anim nostril" cx="178" cy="330" rx="8" ry="12" fill="#2a1b10" />
        <ellipse className="anim nostril" cx="222" cy="330" rx="8" ry="12" fill="#2a1b10" />
        <path
          className="anim mouth"
          d="M178 360 Q200 368 222 360"
          fill="none"
          stroke="#2a1b10"
          strokeWidth="3"
          strokeLinecap="round"
        />
      </g>
    </svg>
  );
}
