/**
 * t4 fork (AI-167, AI-232): bounded retries for cancelled or usage-limited scheduled runs.
 * One-shots retry at +2, +10, +30 min; recurring crons retry at +2, +5, +10 min before next tick.
 */
import * as DateTime from "effect/DateTime";

const ONCE_RETRY_MINUTES = [2, 10, 30] as const;
const CRON_RETRY_MINUTES = [2, 5, 10] as const;

/** When a one-time task runs again, given its run count with the missed run counted; null when spent. */
export const onceRetryAt = (
  task: { readonly enabled: boolean; readonly schedule: { readonly type: string } },
  runsSoFar: number,
  nowMs: number,
): string | null => {
  const minutes = ONCE_RETRY_MINUTES[runsSoFar - 1];
  if (!task.enabled || task.schedule.type !== "once" || minutes === undefined) return null;
  return DateTime.formatIso(DateTime.makeUnsafe(nowMs + minutes * 60_000));
};

/**
 * When a recurring cron task retries after a cancelled or rate-limited run, given `priorAttempts`
 * already scheduled for its current `nextRunAt` slot; null when disabled, spent, or at/past the
 * next regular cron occurrence.
 */
export const cronRetryAt = (
  task: {
    readonly enabled: boolean;
    readonly schedule: { readonly type: string };
    readonly nextRunAt: string | null;
  },
  priorAttempts: number,
  nowMs: number,
): string | null => {
  const minutes = CRON_RETRY_MINUTES[priorAttempts];
  if (!task.enabled || task.schedule.type !== "cron" || minutes === undefined) return null;
  if (task.nextRunAt === null) return null;
  const regularNextMs = Date.parse(task.nextRunAt);
  if (!Number.isFinite(regularNextMs)) return null;
  const candidateMs = nowMs + minutes * 60_000;
  if (candidateMs >= regularNextMs) return null;
  return DateTime.formatIso(DateTime.makeUnsafe(candidateMs));
};

/**
 * t4 fork (AI-539): whether a usage limit is still on when a retry would run. Such a retry can only
 * be refused again, and for a task bound to no thread each one opens another thread beside the one
 * the limit stopped - which T3 already resumes at the reset or hands to a free Claude account.
 * real-time's daily Sentry triage opened four threads in 17 minutes on Antigravity's 54-hour quota.
 */
export const limitOutlastsRetry = (
  resetAt: string | null | undefined,
  retryAt: string | null,
): boolean => {
  if (retryAt === null || resetAt == null) return false;
  const resetMs = Date.parse(resetAt);
  return Number.isFinite(resetMs) && resetMs > Date.parse(retryAt);
};
