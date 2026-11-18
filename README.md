# AI Agent Prototype Model（Temporal × Strands Agents）

再利用可能な AI Agent のベースアーキテクチャと、その上で動くサンプルアプリケーション（対話型 Agent Chat）。
ビジネスロジック（システムプロンプト・ツール・画面）を差し替えるだけで新しい Agent サービスのプロトタイプを作れることを目的とする。

```
Browser ──HTTP/SSE──▶ FastAPI ──(start / signal / cancel)──▶ Temporal Server
   ▲                    │                                         │ task queues
   │ SSE                │ XREAD                                   ├─ agent   : worker_agent   (AgentRunWorkflow, モデル呼び出し, 履歴/状態 Activity)
   └──────────── Redis Streams ◀── XADD (Activity のみ) ──────────┤─ extract : worker_extract (extract_text, read_document)
                        PostgreSQL ◀── 会話履歴・run 状態の正本 ───┘─ search  : worker_search  (web_search / Tavily)
```

| プロセス | 役割 | 持つ秘密情報 |
|---|---|---|
| FastAPI | Temporal クライアントのみ（Workflow の開始・Signal・キャンセル・状態取得）。エージェントループは実行しない | なし |
| worker_agent | `AgentRunWorkflow`、StrandsPlugin のモデル呼び出し Activity、履歴・run 状態・イベント発行の Activity | LLM 接続情報（Bedrock の AWS 認証 or `ANTHROPIC_API_KEY`） |
| worker_extract | PDF / docx のテキスト抽出 | なし |
| worker_search | Tavily 検索 | `TAVILY_API_KEY` |
| PostgreSQL（Docker） | セッション・メッセージ・run 状態・抽出テキスト（named volume `postgres_data`） | |
| Redis（Docker） | ストリーミングイベントの配送専用（正本ではない） | |

## 起動方法

### 前提

- Docker（PostgreSQL / Redis はどちらの起動方法でもコンテナ）
- process-compose 版: `uv`、Node.js 20+、[process-compose](https://github.com/F1bonacc1/process-compose)、Temporal CLI（`brew install temporal`）
- LLM（どちらか一方）: Bedrock（`us-east-1` で Claude Sonnet 5.5 が有効な AWS 認証情報）、または Anthropic API キー
- Tavily の API キー

```bash
cp .env.example .env   # TAVILY_API_KEY などを設定。AWS の認証情報は書かない（AWS_PROFILE 等で渡す）
```

### LLM の切り替え（Bedrock / Anthropic API）

`.env` の `LLM_PROVIDER` で呼び出し先を選ぶ（`worker_agent` の起動時に選択されたプロバイダの設定だけを検証する）。

| `LLM_PROVIDER` | 必須の環境変数 | 備考 |
|---|---|---|
| `bedrock`（既定） | `BEDROCK_MODEL_ID`（`global.` で始まる Global inference profile ID）、`AWS_REGION=us-east-1` | 認証は AWS プロファイル / IAM。リージョナル ID は起動時に拒否 |
| `anthropic` | `ANTHROPIC_API_KEY`、`ANTHROPIC_MODEL_ID`（例: `claude-sonnet-5-5`） | Anthropic API 直接。法人の AWS アカウントが無くても使える |

どちらも、モデル ID はコードに書かず環境変数で渡す。切り替えたら `worker_agent` だけ再起動すればよい。
SSE のイベント形式や履歴の保存は、プロバイダに依存しない。

### A. process-compose 版

```bash
process-compose up
```

`infra`（`docker compose -f docker-compose.infra.yml up`）→ `temporal`（`temporal server start-dev --db-filename ./data/temporal.db`）
→ `migrate`（`alembic upgrade head`）→ 各ワーカー・`fastapi`・`frontend` の順に、healthy を待って起動する。
TUI から個別プロセスの stop / restart ができる（ワーカー停止→再開の検証に使う）。

### B. docker compose 版

```bash
docker compose up --build
```

`worker_agent` コンテナにはホストの `~/.aws` を読み取り専用でマウントし、`AWS_PROFILE` を引き継ぐ。

### URL

- フロントエンド: http://localhost:5173
- FastAPI: http://localhost:8000/docs
- Temporal Web UI: http://localhost:8233

### テスト

```bash
cd backend
uv run pytest            # 単体テスト＋Workflow 結合テスト（Temporal のローカルテストサーバーを自動起動。Docker 不要）
uv run ruff check . && uv run ruff format --check .
```

Workflow の結合テスト（`tests/platform/test_workflows.py`）は、本物の `AgentRunWorkflow`、StrandsPlugin、Workflow サンドボックスを動かし、
Bedrock だけを台本どおりに応答するフェイクモデルに、DB / Redis を触る Activity だけを同名のフェイクに差し替えている。
ツール呼び出し、steering（ターン境界での取り込み、および完了処理と競合した場合）、キャンセル（モデル呼び出し中・ツール実行中）、
履歴からの決定的な再生（ワーカー再起動時の再開に相当）を検証する。

## API

基盤 API（`/v1/...`）

| Method | Path | 説明 |
|---|---|---|
| GET | `/v1/runs/{run_id}/stream` | SSE。`Last-Event-ID` ヘッダ or `?last_event_id=` で途中再開 |
| GET | `/v1/runs/{run_id}` | `{status, output, error, started_at, finished_at}`（PostgreSQL から） |
| POST | `/v1/runs/{run_id}/cancel` | Temporal の協調的キャンセル（Terminate は使わない） |

サンプルアプリ API（`/v1/sample-app/...`）

| Method | Path | 説明 |
|---|---|---|
| POST | `/v1/sample-app/sessions` | セッション作成 |
| GET | `/v1/sample-app/sessions` | セッション一覧（更新日時降順） |
| GET | `/v1/sample-app/sessions/{id}/messages` | 履歴（古い順、`cursor` でページング。`active_run_id` も返す） |
| POST | `/v1/sample-app/sessions/{id}/messages` | 送信。実行中 run があれば steering として Signal、なければ新しい run を開始。`{run_id, message_id, steering}` |
| POST | `/v1/sample-app/sessions/{id}/files` | pdf / docx をアップロードして `file_id` を返す |

## 実行モデル

- **1 run = 1 Workflow 実行**。Workflow ID = run ID（= `runs.id` = `runs.workflow_id`）。
- Workflow 内で Strands の `TemporalAgent` を組み立て `invoke_async` でループを回す。モデル呼び出しとツール呼び出しはプラグインにより Activity 化される。
- Workflow は I/O をしない。履歴の読み込み（`load_history`）、イベント発行（`publish_stream_event`）、steering の記録、終了処理（`finalize_run`）はすべて Activity。
- 大きなデータは参照で運ぶ（claim-check）: アップロードは `file_id`、抽出結果は `{document_id, char_count}` だけを返し、本文は `read_document` で範囲指定して読む。
- **ストリーミング**: `worker_agent` のモデル Activity の中で動く `RedisStreamingModel` が、受け取ったチャンクを `run:{run_id}:events` に `XADD` する。
  ツールの開始／終了は Strands のフックから `publish_stream_event` Activity で発行する。保持は `STREAM_MAXLEN`（近似トリム）と `STREAM_RETENTION_SECONDS`（書き込みのたびに TTL を延長）で管理する。
- **途中再開**: SSE の各イベントは `id`（Redis のエントリ ID）／`event`／`data` を持つ。`Last-Event-ID` の直後から読み直す。
  ID がトリム済み・Stream が期限切れなら `resync` を 1 件返して閉じる。クライアントは `GET /v1/runs/{id}` で取り直す。
- **キャンセル**: `handle.cancel()`（協調的）。Workflow は部分応答を `messages.kind=partial` として保存し、`runs.status=cancelled` にしてから終了する。
  部分応答は、配信済みのイベント（Redis）から本文を復元して保存する（実行中だったモデル呼び出しの途中までの出力は Workflow 側にないため）。
- **Steering**: 実行中 run があるセッションへの投稿は、API が `messages.kind=steering` で保存し、Signal で Workflow に届ける。
  Workflow は次のモデル呼び出しの直前（ターン境界）に直前の user メッセージ（ツール結果）へ追記して取り込み、`steeringInjected` を発行する。
  ループ終了後に届いたものは追加の user ターンとして続きを回す。完了処理（`finalize_run`）は runs 行をロックし、未取り込みの steering が DB にあれば完了せず Signal を待つ（Signal と完了の競合対策）。
- **再試行**: モデル Activity の再試行時は `modelCallStart(attempt>1)` が発行され、クライアントはそのモデル呼び出し分の表示を巻き戻して描き直す。

### SSE イベント

`.prompts/sse-interface.md` の形式（`event` = `data.type`、`data` のキーは camelCase）に準拠し、基盤固有のイベントを追加している。

| event | 内容 |
|---|---|
| `messageStart` | run の処理開始（`metadata.runId`, `metadata.sessionId`） |
| `delta` | `textDelta` / `reasoningDelta` / `toolUseStart` / `toolUseResult` / `toolUseError` |
| `result` | 利用量（`llmServiceUsages`） |
| `messageDone` | 正常終了（履歴保存の完了後に送る） |
| `error` | 失敗（`errorDescription.errorCode`） |
| `modelCallStart`  | モデル呼び出しの開始。`attempt>1` は再試行 |
| `steeringInjected`  | steering を取り込んだ（`messages[].messageId`） |
| `messageCancelled`  | キャンセルで終了（`partialOutput`） |
| `resync`  | 保持切れで続きを返せない。Redis には書かず SSE エンドポイントだけが返す |

## リポジトリ構成

```
backend/
  app/
    main.py              FastAPI（Temporal クライアントのみ）。INSTALLED_APPS の routes を登録
    constants.py         キュー名・Workflow 名・Signal 名・Activity 名（文字列リテラルはここだけ）
    config.py            設定（LLM_PROVIDER ごとの設定を worker_agent 起動時に検証）
    platform/            基盤（アプリに依存しない）
      db.py / models.py  エンジン・セッション / runs・documents
      streaming.py       Redis Streams の発行・読み出し・イベント定義・本文復元
      workflows.py       AgentRunWorkflow（汎用ランタイム）
      model.py           LLM（Bedrock / Anthropic API）＋Redis へのチャンク発行
      registry.py        AgentSpec / HistoryStore（アプリとの境界）
      routes.py          /v1/runs/...
      runs.py storage.py temporal_client.py schemas.py
      capabilities/      汎用ツール・ライフサイクルの Activity
        extract.py       extract_text / read_document
        search.py        web_search
        history.py       load_history / publish_stream_event / record_steering_injected / finalize_run
    apps/
      __init__.py        INSTALLED_APPS
      sample_app/
        agent.py         Agent 定義（システムプロンプト＋ツール配線）
        history.py       HistoryStore 実装
        routes.py        /v1/sample-app/...
        models.py        sessions / messages
        schemas.py
    workers/             worker_agent.py / worker_extract.py / worker_search.py
  alembic/               env.py は platform と全アプリの models を import
  tests/
frontend/                Vite + React + TypeScript（/api を localhost:8000 にプロキシ）
docker-compose.yml       フルコンテナ版
docker-compose.infra.yml postgres + redis のみ
process-compose.yaml
```

## 拡張ポイント

### 新しいツールを追加する

1. Activity を書く。汎用ツールは `app/platform/capabilities/<name>.py`、アプリ固有ツールは `app/apps/<app>/tools.py`。
   - `@activity.defn(name=constants.XXX_ACTIVITY)` を付ける（名前は `constants.py` に追加。これがそのまま LLM に見えるツール名になる）
   - 関数の引数（型ヒント付き）と docstring（`Args:`）がツール定義になる
   - 大きなデータは返さず参照（ID）を返す。長い処理は `activity.heartbeat()` を呼び、キャンセルに即応できるようにする
2. 実行するワーカーに登録する（既存の `worker_*.py` の `activities=[...]` に追加、または新しいキュー＋ワーカーを作る。キュー名も `constants.py` へ）
3. Agent 定義（`app/apps/<app>/agent.py`）で `activity_as_tool(fn, task_queue=..., start_to_close_timeout=..., heartbeat_timeout=..., retry_policy=...)` として `tools` に追加する
4. 必要なら `TOOL_MESSAGES` に表示文言（「〜中…」）を追加する

### 新しいアプリ / Agent を追加する

1. `app/apps/<app_name>/` を作り、以下を置く
   - `__init__.py`: `APP_NAME = "<app_name>"`
   - `agent.py`: `AGENT_SPEC = AgentSpec(app=..., build=..., tool_messages=...)`。`build(ctx)` は `TemporalAgent(..., messages=ctx.messages, hooks=list(ctx.hooks))` を返す（Workflow 内で呼ばれるので I/O 禁止）
   - `history.py`: `HISTORY_STORE`（`platform/registry.py` の `HistoryStore` を実装。履歴テーブルはアプリ所有）
   - `routes.py`: `router = APIRouter(prefix="/v1/<app-name>")`。run の開始は `client.start_workflow(AGENT_RUN_WORKFLOW, RunInput(app=APP_NAME, ...), id=str(run_id), task_queue=AGENT_TASK_QUEUE)`
   - `models.py`: アプリのテーブル（`app.platform.db.Base` を継承）、`schemas.py`
2. `app/apps/__init__.py` の `INSTALLED_APPS` に追加（FastAPI の routes、ワーカーの AgentSpec / HistoryStore、Alembic の対象に自動で入る）
3. `cd backend && uv run alembic revision --autogenerate -m "<app_name> tables"` でマイグレーションを作る

`platform/` には手を入れないのが原則。

### ストリーミングイベント種別を追加する

1. `app/platform/streaming.py` の `EventType`（または `DeltaType`）に種別を、`StreamEvents` にファクトリメソッドを追加する（キーは snake_case で書けば camelCase に変換される）
2. Activity から `RunEventPublisher().publish(run_id, StreamEvents.xxx(...))` で発行する（Workflow からは `publish_stream_event` Activity 経由で）
3. 終端イベントなら `EventType.TERMINAL` に追加する
4. フロントエンドの `src/types.ts`（`StreamEvent` 型と `STREAM_EVENT_TYPES`）と `useLiveRun.ts` の処理を追加する
