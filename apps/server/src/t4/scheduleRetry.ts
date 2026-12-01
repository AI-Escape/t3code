/**
 * t4 fork (AI-167): a one-time wake whose launch was cut short - its send failed, a restart caught
 * it mid-send, or its run was cancelled before it ran - stays due: 2, 10 and 30 minutes later.
 * After the third retry it stays failed. Repeating tasks have their next occurrence.
 */
import * as DateTime from "effect/DateTime";

const RETRY_MINUTES = [2, 10, 30] as const;

/** When the task runs again, given its run count with the missed run counted; null when spent. */
export const onceRetryAt = (
  task: { readonly enabled: boolean; readonly schedule: { readonly type: string } },
  runsSoFar: number,
  nowMs: number,
): string | null => {
  const minutes = RETRY_MINUTES[runsSoFar - 1];
  if (!task.enabled || task.schedule.type !== "once" || minutes === undefined) return null;
  return DateTime.formatIso(DateTime.makeUnsafe(nowMs + minutes * 60_000));
};

/** The message ids a scheduled or manual fire at `lastRunAt` was sent as (ScheduledTaskService's fire key). */
export const scheduledFireMessageIds = (
  taskId: string,
  lastRunAt: string,
): ReadonlyArray<string> => {
  const ms = Date.parse(lastRunAt);
  return Number.isFinite(ms)
    ? (["scheduled", "manual"] as const).map(
        (trigger) => `scheduled-task-message:${taskId}:${ms}:${trigger}`,
      )
    : [];
};
