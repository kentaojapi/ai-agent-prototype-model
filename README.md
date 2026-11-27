# AI Agent Prototype Model（Temporal × Strands Agents）

いい感じな Chat形式の AI Agent のプロトタイプを作るためのベースコード。  
ビジネスロジック（システムプロンプト・ツール・画面）を差し替えるだけで新しい Agent サービスのプロトタイプを作れることを目的とする。

| プロセス | 役割 |
|---|---|
| FastAPI | リクエスト受付。ストリーミング結果取得など。 |
| worker_agent | AI Agent実行のWorkflowなど |
| worker_extract | PDF / docx のテキスト抽出 |
| worker_search | Web 検索 |
| PostgreSQL（Docker） | セッション・メッセージ・run 状態・抽出テキスト（named volume `postgres_data`） |
| Redis（Docker） | Redis Streamsによるストリーミングイベントの配送専用 |

## 起動方法

### 前提

- Docker
- process-compose実行の場合:  [process-compose](https://github.com/F1bonacc1/process-compose)  / uv / Node.js 20+ / Temporal CLI
- LLM: Bedrock or Anthropic API Key
- Tavily API Key

```bash
cp .env.example .env
```

### LLM の切り替え（Bedrock / Anthropic API）

`.env` の `LLM_PROVIDER` で呼び出し先を選ぶ（`worker_agent` の起動時に選択されたプロバイダの設定だけを検証する）。

| `LLM_PROVIDER` | 必須の環境変数 |
|---|---|
| `bedrock` | `BEDROCK_MODEL_ID`、`AWS_REGION` |
| `anthropic` | `ANTHROPIC_API_KEY`、`ANTHROPIC_MODEL_ID` |

### A. process-compose 版

```bash
process-compose up
```

### B. docker compose 版

```bash
docker compose up --build
```

### URL

| サービス | URL |
|---|---|
| フロントエンド | http://localhost:5173 |
| FastAPI | http://localhost:8000/docs |
| Temporal Web UI | http://localhost:8233 |

### テスト

```bash
cd backend
uv run pytest
uv run ruff check . && uv run ruff format --check .
```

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

## 拡張ポイント

この節は、「〇〇のような AI Agent アプリを作って」と依頼されたコーディングエージェントが読む作業手順書として書いている。人が拡張するときも同じ手順でよい。

### 基本方針

このリポジトリは `platform/`（基盤）と `apps/<app_name>/`（アプリ）に分かれている。
新しい Agent アプリを作るときに書くのはアプリ層だけで、次の機能は `platform/` がすでに持っている。自前で作り直さないこと。

| 機能 | 実装場所 |
|---|---|
| エージェントループの耐久実行（ワーカー停止後の再開、モデル呼び出しとツールのリトライ） | `platform/workflows.py`（`AgentRunWorkflow`） |
| SSE によるストリーミング配信と、切断後の途中再開 | `platform/streaming.py`、`platform/routes.py` |
| 実行中 run のキャンセルと、途中までの応答の保存 | `platform/workflows.py`、`/v1/runs/{run_id}/cancel` |
| 実行中に届いた追加メッセージの取り込み（steering） | `platform/workflows.py`（`STEER_SIGNAL`） |
| 長い会話の要約（compaction）と、モデルに渡すメッセージの保存・復元 | `platform/transcript.py`、`agent_messages` テーブル |
| run 状態の管理 | `platform/runs.py`、`runs` テーブル |
| Bedrock / Anthropic API の切り替え | `platform/model.py`、`.env` の `LLM_PROVIDER` |
| Web 検索、PDF / docx のテキスト抽出 | `platform/capabilities/search.py`、`platform/capabilities/extract.py` |

作業のルールは次のとおり。

- **`sample_app` をコピーして新しいアプリを作り、コピー後に `sample_app` は削除する。** `sample_app` は動作確認済みの参照実装で、新しいアプリの雛形として使う。削除した後も git の履歴から参照できる。
- **`platform/` は変更しない。** 依頼を満たすために `platform/` の変更が必要だと判断したら、作業を進める前に、理由と変更内容をユーザーに確認する。
- **新しいツールの前に、既存のツールを使えないか検討する。** 調査系の Agent なら `web_search`、文書を読む Agent なら `extract_text` / `read_document` で足りることが多い。

### 依頼内容をどこに書くか

依頼文を次の表で分解し、それぞれの書き場所を決めてから実装に入る。

| 依頼に含まれる要素 | 書く場所 |
|---|---|
| Agent の役割、口調、作業手順、出力形式 | `apps/<app>/agent.py` の `system_prompt()` |
| 外部 API の呼び出し、社内データの参照、計算など、LLM 単体ではできない処理 | ツール（Activity）。手順は「新しいツールを追加する」 |
| 最新情報の調査 | 既存の `web_search` を `tools` に入れる |
| ユーザーがアップロードした PDF / docx の読み込み | 既存の `extract_text` / `read_document` と、`sample_app` からコピーしたアップロード API（`routes.py`）と `AttachmentNote`（`history.py`）をそのまま使う |
| チャット欄以外の入力（フォーム、選択肢、対象データの指定など） | `apps/<app>/schemas.py` と `routes.py`。入力をテキストに整形して `RunInput.prompt` に渡す |
| アプリ固有のデータ（案件、顧客、レポートなど） | `apps/<app>/models.py` のテーブル |
| ツール実行中に画面に出す進捗文言 | `agent.py` の `TOOL_MESSAGES` |
| 画面 | `frontend/src/` |

システムプロンプトには、各ツールを「どんなときに」「どの順で」使うかを具体的に書く。`sample_app` のプロンプトが `extract_text` → `read_document` の順序と `has_more` の扱いまで書いているのはこのためで、ここを省くとモデルがツールを使わなかったり、誤った順序で呼んだりする。

### 新しいアプリ / Agent を追加する

1. `backend/app/apps/sample_app/` を `backend/app/apps/<app_name>/` にコピーし、各ファイルを書き換える。

   | ファイル | 書き換える内容 |
   |---|---|
   | `__init__.py` | `APP_NAME = "<app_name>"` |
   | `agent.py` | システムプロンプト、`tools`、`TOOL_MESSAGES`。末尾で `AGENT_SPEC = AgentSpec(app=APP_NAME, build=..., tool_messages=...)` を定義する |
   | `models.py` | セッションとメッセージのテーブル（`sessions` / `messages`）。テーブル名と列はそのまま使ってよい。アプリ固有のテーブルはここに足す |
   | `history.py` | `HISTORY_STORE`（`platform/registry.py` の `HistoryStore` プロトコルの実装）。`models.py` のクラス名に合わせて書き換える |
   | `routes.py` | `router = APIRouter(prefix="/v1/<app-name>")` に変える。run の開始と steering の処理（`ChatService`）はそのまま使う |
   | `schemas.py` | API の入出力。フォーム入力などを足すならここ |

2. `backend/app/apps/__init__.py` の `INSTALLED_APPS` の `"sample_app"` を `"<app_name>"` に置き換える。これで FastAPI のルーティング、ワーカーの `AgentSpec` / `HistoryStore`、Alembic の対象に自動で入る。
3. `sample_app` を削除し、残った参照を新しいアプリ名に置き換える。

   ```bash
   git rm -r backend/app/apps/sample_app
   grep -rn "sample_app\|sample-app" backend frontend/src
   ```

   置き換えが必要な箇所は次のとおり。
   - `backend/tests/platform/test_workflows.py` と `backend/tests/platform/capabilities/test_history.py` の `app="sample_app"`
   - `frontend/src/api.ts` の `/sample-app/`（「画面を作る」を参照）
   - `backend/alembic/versions/0001_initial.py` の docstring にある `sample_app` は履歴なので、変えなくてよい
4. `models.py` を変更した場合（テーブルを足した、列を変えた、など）は、マイグレーションを作る。生成されたファイルを読み、意図した変更だけが入っていることを確認する。`sessions` / `messages` を使わなくなった場合は、その削除も生成されるので、消してよいかを確認する。

   ```bash
   cd backend
   uv run alembic revision --autogenerate -m "<app_name> tables"
   uv run alembic upgrade head
   ```

`agent.py` の `build(ctx)` は Workflow の中で呼ばれる。次の制約を守らないと、リプレイ時に Workflow が失敗する。

- I/O（DB、ファイル、HTTP、環境変数の読み込み）をしない。外部データが必要ならツールにする。
- 毎回同じ結果を返す。現在時刻や乱数をシステムプロンプトに埋め込まない。
- `messages=ctx.messages`、`hooks=list(ctx.hooks)`、`conversation_manager=NullConversationManager()`、`callback_handler=None` を必ず渡す。履歴の削減は `platform` が要約で行う。strands 既定の `SlidingWindowConversationManager` は古いメッセージを黙って削るので使わない。
- モデルは `model=LLM_MODEL_NAME` で指定する。モデル ID をコードに書かない。

`history.py` は、`sample_app` の実装にある次の性質を引き継ぐ。

- `save_assistant_message` は冪等にする（Activity は再試行されるので、同じ run の応答を二重に保存しない）。
- `load_history` は、同じ role が連続したら 1 つにまとめ、先頭を `user` にする（Bedrock Converse API の制約）。

### 新しいツールを追加する

1. Activity を書く。汎用ツールは `app/platform/capabilities/<name>.py`、アプリ固有のツールは `app/apps/<app>/tools.py` に置く。
   - `@activity.defn(name=constants.XXX_ACTIVITY)` を付ける。名前は `constants.py` に定数として追加する。この名前がそのまま LLM に見えるツール名になる。
   - 関数の引数（型ヒント付き）と docstring（説明文と `Args:`）が、LLM に渡るツール定義になる。docstring は、LLM がいつこのツールを呼ぶべきか判断できるように書く。
   - 戻り値は pydantic モデルにする（例: `platform/schemas.py` の `SearchResult`）。
   - 大きなデータは返さず、DB に保存して ID を返す。`extract_text` が本文ではなく `document_id` を返し、本文を `read_document` で分割して読ませているのと同じ方式にする。
   - 時間のかかる処理では `activity.heartbeat()` を定期的に呼ぶ。キャンセルはハートビートを通じて届く。
   - 入力の誤りや設定の不足のように再試行しても直らないエラーは、`ApplicationError(..., non_retryable=True)` で返す。
2. Activity を実行するワーカーに登録する。
   - 既存のワーカーで実行するなら、`app/workers/worker_*.py` の `activities=[...]` に追加する。
   - 外部サービスの API キーが必要なツールは、新しいキューとワーカーに分ける（`worker_search` だけが `TAVILY_API_KEY` を持つのと同じ方式）。キュー名を `constants.py` に追加し、`app/workers/worker_<name>.py` を作り、`process-compose.yaml` と `docker-compose.yml` の両方にプロセスを追加する。新しい環境変数は `app/config.py` と `.env.example` に追加する。
3. `app/apps/<app>/agent.py` の `tools` に、`activity_as_tool(fn, task_queue=..., start_to_close_timeout=..., heartbeat_timeout=..., retry_policy=...)` として追加する。キュー名は `constants.py` から import する。キュー名を間違えると、どのワーカーもタスクを拾わず、エラーも出ずに止まる。
4. `TOOL_MESSAGES` に、画面に出す文言（`start` / `success` / `error`）を追加する。未定義のツールは「`<tool_name>` を実行しています...」と表示される。
5. システムプロンプトに、そのツールを使う場面と手順を書き足す。

### 画面を作る

`frontend/` はセッション一覧とチャット画面だけの React アプリで、SSE の受信・再接続・キャンセルの処理は汎用に書いてある。

| ファイル | 扱い |
|---|---|
| `api.ts` | `/sample-app/` を新しいアプリのパス（`/<app-name>/`）に置き換える |
| `useLiveRun.ts`、`streaming.ts`、`types.ts` | SSE の受信と再接続。そのまま使う |
| `ChatView.tsx` | チャット画面。メッセージ表示、ファイル添付、キャンセルボタンを持つ。アプリに合わせて見た目や入力欄を変える |
| `App.tsx`、`moose/`、`styles.css` | `sample_app` 固有のブランド（「Moose Agent Chat」とヘラジカのアバター）。新しいアプリに合わせて書き換えるか削除する |

チャット以外の画面（フォームで入力して結果を表示する、など）にする場合も、run の開始は自前のアプリ API、進捗と結果の受信は `useLiveRun` を使う。

### 完了の確認

実装を終えたら、次をすべて確認してからユーザーに報告する。

```bash
cd backend
uv run pytest
uv run ruff check . && uv run ruff format --check .
cd ../frontend
npm run typecheck
```

そのうえで `process-compose up`（または `docker compose up --build`）で起動し、画面から次を確認する。

- メッセージを送ると応答がストリーミングで表示される
- 追加したツールが呼ばれ、進捗文言が表示される（呼び出しの詳細は Temporal Web UI の Workflow 履歴で確認できる）
- 実行中にキャンセルボタンで止められる
- ページをリロードしても、実行中の応答の続きが表示される

### ストリーミングイベント種別を追加する

既存のイベント（テキスト、推論、ツールの開始・結果・エラー、完了、キャンセル、エラー）で足りない場合だけ追加する。`platform/` の変更になるので、事前にユーザーに確認する。


1. `app/platform/streaming.py` の `EventType`（または `DeltaType`）に種別を、`StreamEvents` にファクトリメソッドを追加する（キーは snake_case で書けば camelCase に変換される）
2. Activity から `RunEventPublisher().publish(run_id, StreamEvents.xxx(...))` で発行する（Workflow からは `publish_stream_event` Activity 経由で）
3. 終端イベントなら `EventType.TERMINAL` に追加する
4. フロントエンドの `src/types.ts`（`StreamEvent` 型と `STREAM_EVENT_TYPES`）と `useLiveRun.ts` の処理を追加する
