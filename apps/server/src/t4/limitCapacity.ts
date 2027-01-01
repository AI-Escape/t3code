/**
 * t4 fork (AI-556): unified provider-capacity check for limit-stopped threads.
 * Shared across `POST /api/t4/resume-limited` (initial selection and mid-batch recheck), the pace
 * of resumes (limitResumePace.ts), `T4ReleaseGuard` (suppressing follow-ups while a release manager is limit-stopped) and
 * `DelegateLaunches` (one used-up account does not hold delegated starts, AI-832).
 */
import type { OrchestrationV2ThreadShell, ProviderInstanceId } from "@t3tools/contracts";

import {
  CLAUDE_INSTANCE_ID,
  claudeAccountsBlockedUntil,
  claudeLogins,
  hasClaudeAccounts,
} from "./claudeAccounts.ts";
import {
  CODEX_INSTANCE_ID,
  codexAccountsBlockedUntil,
  codexLogins,
  hasCodexAccounts,
} from "./codexAccounts.ts";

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
 * When the account pool behind `instanceId` can next run `model` (zero or a past time: now; any
 * model when null), or undefined for an instance without a pool.
 */
export const accountPoolBlockedUntil = (
  instanceId: ProviderInstanceId,
  model: string | null | undefined,
  env: NodeJS.ProcessEnv = process.env,
): number | undefined => {
  if (instanceId === CLAUDE_INSTANCE_ID && hasClaudeAccounts(env))
    return claudeAccountsBlockedUntil(env, model);
  if (instanceId === CODEX_INSTANCE_ID && hasCodexAccounts(env))
    return codexAccountsBlockedUntil(env);
  return undefined;
};

/**
 * The logins behind `instanceId` that can open a session, in the order it tries them, each with the
 * time until which it is used up for `model`. Undefined for an instance without a pool.
 */
export const accountPoolLogins = (
  instanceId: string,
  model: string | null | undefined,
  env: NodeJS.ProcessEnv = process.env,
): ReadonlyArray<{ readonly key: string; readonly until: number }> | undefined => {
  if (instanceId === CLAUDE_INSTANCE_ID && hasClaudeAccounts(env)) return claudeLogins(env, model);
  if (instanceId === CODEX_INSTANCE_ID && hasCodexAccounts(env)) return codexLogins(env);
  return undefined;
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
  const poolBlockedUntil = accountPoolBlockedUntil(
    thread.providerInstanceId,
    thread.modelSelection.model,
    env,
  );
  return poolBlockedUntil === undefined ? limitStillOn(thread, nowMs) : poolBlockedUntil > nowMs;
};
