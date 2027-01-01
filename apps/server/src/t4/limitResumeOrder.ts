/**
 * t4 fork (AI-868): which stopped threads go on first when the pace lets only a few out at a time.
 * Release managers, then threads with a word from the user (newest first), then the rest; inside
 * each, oldest stop first.
 */
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

import type { T4LedgerShape, T4World } from "./T4Ledger.ts";

type StoppedThread = Pick<OrchestrationV2ThreadShell, "id" | "latestRunCompletedAt" | "updatedAt">;
export type LimitResumeOrder = (left: StoppedThread, right: StoppedThread) => number;

// Counted back from the stop, not from now: a weekly limit can hold threads for days.
const WORD_BEFORE_STOP_MS = 24 * 60 * 60_000;

export const stoppedAtMs = (
  thread: Pick<StoppedThread, "latestRunCompletedAt" | "updatedAt">,
): number => DateTime.toEpochMillis(thread.latestRunCompletedAt ?? thread.updatedAt);

export const oldestStopFirst: LimitResumeOrder = (left, right) =>
  stoppedAtMs(left) - stoppedAtMs(right);

/**
 * The thread a helper works for, up through its parents, as far as the world holds them. Not
 * `rootThreadId`: a fork keeps its source's root.
 */
const leadOf = (world: T4World, threadId: string) => {
  const seen = new Set<string>();
  let lead = world.byId.get(threadId);
  while (lead?.lineage.relationshipToParent === "subagent" && !seen.has(lead.id)) {
    seen.add(lead.id);
    const parent = world.byId.get(lead.lineage.parentThreadId ?? "");
    if (parent === undefined) break;
    lead = parent;
  }
  return lead;
};

export const limitResumeOrder = (
  world: T4World,
  isReleaseManager: T4LedgerShape["isReleaseManager"],
): LimitResumeOrder => {
  const placeOf = (thread: StoppedThread) => {
    const lead = leadOf(world, thread.id);
    if (lead !== undefined && isReleaseManager(world, lead)) return { group: 1, wordMs: 0 };
    const word = lead?.latestUserAuthoredMessageAt;
    const wordMs = word == null ? -Infinity : DateTime.toEpochMillis(word);
    return wordMs >= stoppedAtMs(thread) - WORD_BEFORE_STOP_MS
      ? { group: 2, wordMs }
      : { group: 3, wordMs: 0 };
  };
  return (left, right) => {
    const [a, b] = [placeOf(left), placeOf(right)];
    return a.group - b.group || b.wordMs - a.wordMs || oldestStopFirst(left, right);
  };
};
