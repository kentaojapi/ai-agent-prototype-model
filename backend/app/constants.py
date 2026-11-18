"""Temporal のキュー名・ワークフロー名・Signal 名・Activity 名を一元管理する。

参照側は必ずここから import すること（文字列リテラルを散在させない）。
タイポしたキュー名にタスクを投げると、どのワーカーにも拾われず無音で詰まるため。
"""

# --- Task queues -------------------------------------------------------------
AGENT_TASK_QUEUE = "agent"
EXTRACT_TASK_QUEUE = "extract"
SEARCH_TASK_QUEUE = "search"

# --- Workflows / signals -----------------------------------------------------
AGENT_RUN_WORKFLOW = "AgentRunWorkflow"
STEER_SIGNAL = "steer"

# --- Activities: run lifecycle (queue: agent) --------------------------------
LOAD_HISTORY_ACTIVITY = "load_history"
PUBLISH_EVENT_ACTIVITY = "publish_stream_event"
RECORD_STEERING_ACTIVITY = "record_steering_injected"
FINALIZE_RUN_ACTIVITY = "finalize_run"
SAVE_TRANSCRIPT_ACTIVITY = "save_transcript"
SUMMARIZE_MESSAGES_ACTIVITY = "summarize_messages"

# --- Workflow の変更点（workflow.patched の ID） -----------------------------------
# agent_messages への保存・復元と要約。これより前に開始した Workflow はリプレイで旧経路を通る。
TRANSCRIPT_PATCH = "agent-transcript-v1"

# --- Activities: tools -------------------------------------------------------
# Activity 名はそのまま LLM に見えるツール名になる。
EXTRACT_TEXT_ACTIVITY = "extract_text"  # queue: extract
READ_DOCUMENT_ACTIVITY = "read_document"  # queue: extract
WEB_SEARCH_ACTIVITY = "web_search"  # queue: search

# --- Model registry name (StrandsPlugin(models=...) のキー。プロバイダに依存しない) ---
LLM_MODEL_NAME = "llm"
