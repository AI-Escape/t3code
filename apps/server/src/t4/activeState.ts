/**
 * t4 fork (AI-939): what `GET /api/t4/state?scope=active` sends of the long lists. The dashboard asks
 * for it at every overview build and reads no more than this; other callers get the lists in full.
 * Each list keeps its order, because the first entry wins a tie there.
 */
import type { PendingWake } from "../scheduledTasks/ScheduledTaskService.ts";
import type { T4ReleaseRow } from "./T4Store.ts";

const WAKE_HEADER = /^WAKE \([^)]*\):\n\n/;
const WAKE_NOTE_CHARS = 280;
export const HANDOFF_SUMMARY_CHARS = 200;

function wakeNote(prompt: string): string {
  const header = WAKE_HEADER.exec(prompt)?.[0].length ?? 0;
  const note = prompt.slice(header, header + WAKE_NOTE_CHARS);
  // The overview removes one header too. A note that begins with one of its own keeps both.
  return WAKE_HEADER.test(note) ? prompt.slice(0, header + WAKE_NOTE_CHARS) : note;
}

const dueMs = (wake: PendingWake) => Date.parse(wake.nextRunAt) || 0;

/** The next wake of each thread in scope, with the start of its note. */
export function nextWakes(
  pending: ReadonlyArray<PendingWake>,
  scope: ReadonlySet<string>,
): ReadonlyArray<Omit<PendingWake, "title">> {
  const next = new Map<string, PendingWake>();
  for (const wake of pending) {
    if (!scope.has(wake.threadId)) continue;
    const first = next.get(wake.threadId);
    if (first === undefined || dueMs(wake) < dueMs(first)) next.set(wake.threadId, wake);
  }
  return Array.from(next.values(), ({ threadId, prompt, schedule, nextRunAt }) => ({
    threadId,
    prompt: wakeNote(prompt),
    schedule,
    nextRunAt,
  }));
}

type ShippedRelease = Pick<T4ReleaseRow, "pr" | "state" | "ownerThreadId" | "updatedAt">;

/** An open row stays whoever owns it: a PM outside the thread list can own its team's release. */
export const activeReleases = (
  rows: ReadonlyArray<T4ReleaseRow>,
  scope: ReadonlySet<string>,
): ReadonlyArray<T4ReleaseRow | ShippedRelease> =>
  rows.flatMap((row): ReadonlyArray<T4ReleaseRow | ShippedRelease> => {
    if (row.state !== "shipped") return [row];
    const { pr, state, ownerThreadId, updatedAt } = row;
    return ownerThreadId !== null && scope.has(ownerThreadId)
      ? [{ pr, state, ownerThreadId, updatedAt }]
      : [];
  });
