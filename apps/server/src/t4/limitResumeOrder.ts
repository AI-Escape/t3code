/**
 * t4 fork (AI-868): which stopped threads go on first when the pace lets only a few out at a time.
 * Release managers, then threads with a word from the user (newest first), then the rest; inside
 * each, oldest stop first. An idle thread that a timer or message woke stands in the same line from
 * the moment that message came (AI-885).
 */
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

import type { T4LedgerShape, T4World } from "./T4Ledger.ts";

export type WaitingThread = Pick<
  OrchestrationV2ThreadShell,
  "id" | "latestRunCompletedAt" | "updatedAt"
>;

/** Where a thread stands: the lowest group first, then the newest word, then the longest wait. */
export interface LinePlace {
  readonly group: number;
  readonly wordMs: number;
  readonly sinceMs: number;
}

// Counted back from the stop, not from now: a weekly limit can hold threads for days.
const WORD_BEFORE_STOP_MS = 24 * 60 * 60_000;

export const stoppedAtMs = (
  thread: Pick<WaitingThread, "latestRunCompletedAt" | "updatedAt">,
): number => DateTime.toEpochMillis(thread.latestRunCompletedAt ?? thread.updatedAt);

export const comparePlaces = (left: LinePlace, right: LinePlace): number =>
  left.group - right.group || right.wordMs - left.wordMs || left.sinceMs - right.sinceMs;

/** The place of a thread nothing else is known about. */
export const placeBySince = (thread: WaitingThread): LinePlace => ({
  group: 3,
  wordMs: 0,
  sinceMs: stoppedAtMs(thread),
});

/** What a person resumes by hand goes ahead of the last group, behind the two before it. */
export const CLICKED_PLACE: LinePlace = { group: 2.5, wordMs: 0, sinceMs: 0 };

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

export const limitResumePlaces =
  (world: T4World, isReleaseManager: T4LedgerShape["isReleaseManager"]) =>
  (thread: WaitingThread): LinePlace => {
    const last = placeBySince(thread);
    const lead = leadOf(world, thread.id);
    if (lead !== undefined && isReleaseManager(world, lead)) return { ...last, group: 1 };
    const word = lead?.latestUserAuthoredMessageAt;
    const wordMs = word == null ? -Infinity : DateTime.toEpochMillis(word);
    return wordMs >= last.sinceMs - WORD_BEFORE_STOP_MS ? { ...last, group: 2, wordMs } : last;
  };
