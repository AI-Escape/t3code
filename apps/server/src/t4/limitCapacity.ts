/**
 * t4 fork (AI-556): unified provider-capacity check for limit-stopped threads.
 * Shared across `POST /api/t4/resume-limited` (initial selection and mid-batch recheck)
 * and `T4ReleaseGuard` (suppressing follow-ups while a release manager is limit-stopped).
 */
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts";

import {
  CLAUDE_INSTANCE_ID,
  everyClaudeAccountUsedUp,
  hasClaudeAccounts,
} from "./claudeAccounts.ts";
import { CODEX_INSTANCE_ID, everyCodexAccountUsedUp, hasCodexAccounts } from "./codexAccounts.ts";

export type LimitCapacityThread = Pick<
  OrchestrationV2ThreadShell,
  "providerInstanceId" | "modelSelection" | "usageLimitResetAt"
>;

/** Whether the thread's own reported usage-limit reset is still in the future (AI-539). */
export const limitStillOn = (
  thread: Pick<OrchestrationV2ThreadShell, "usageLimitResetAt">,
  nowMs: number,
): boolean => {
  const resetMs = thread.usageLimitResetAt == null ? NaN : Date.parse(thread.usageLimitResetAt);
  return Number.isFinite(resetMs) && resetMs > nowMs;
};

/**
 * Whether `thread`'s provider/model currently has no usable quota at `nowMs`.
 * Checks multi-account pools when configured, otherwise falls back to `usageLimitResetAt`.
 */
export const isThreadProviderBlocked = (
  thread: LimitCapacityThread,
  nowMs: number,
  env: NodeJS.ProcessEnv = process.env,
): boolean => {
  if (thread.providerInstanceId === CLAUDE_INSTANCE_ID) {
    return hasClaudeAccounts(env)
      ? everyClaudeAccountUsedUp(nowMs, env, thread.modelSelection.model)
      : limitStillOn(thread, nowMs);
  }
  if (thread.providerInstanceId === CODEX_INSTANCE_ID) {
    return hasCodexAccounts(env)
      ? everyCodexAccountUsedUp(nowMs, env)
      : limitStillOn(thread, nowMs);
  }
  return limitStillOn(thread, nowMs);
};
