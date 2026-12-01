/**
 * t4 fork: the thread tools every t4 agent uses. Claude gets them in its prompt up front instead
 * of deferred behind tool search (McpHttpServer marks them `anthropic/alwaysLoad`) - agents
 * fetched them by name 214 times in 57 threads in a day (2026-10-30), each a round trip. Codex
 * ignores that mark, so its adapter registers them as direct tools (AI-163).
 */
export const T4_ALWAYS_LOAD: ReadonlySet<string> = new Set([
  "t3_handoff",
  "t3_owed",
  "t3_decisions",
  "link_issue",
  "t3_thread_list",
  "t3_thread_read",
  "t3_thread_send",
  "t3_thread_organize",
  "t3_thread_update",
  "schedule_task",
  "watch_workflow_run",
  "wait_for_reply",
  "release_queue",
  "request_secret",
  "link_pull_request",
  "watch_pull_request",
  "unwatch_pull_request",
  "list_scheduled_tasks",
  "delete_scheduled_task",
  "t3_background_wait",
  "t3_thread_launch",
  // Upstream loads this one up front itself (Tool.Meta).
  "send_to_user",
]);
