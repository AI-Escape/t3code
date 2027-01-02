/**
 * t4 fork: the queue line a release manager reads on top of what it gets, so that it starts a turn
 * without reading its queue or its debts.
 */
import { type OrchestrationV2ThreadShell, ThreadId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";

import type { ShellSnapshotOptions } from "../orchestration-v2/ProjectionStore.ts";
import * as T4Store from "./T4Store.ts";
import { ago, liveEntries } from "./T4Threads.ts";

type Row = T4Store.T4ReleaseRow;

const LISTED = 8;
const BRIEF_START = "(t4: ";
const BRIEF_END =
  "Gate: green PR checks + user holds/named deps only; never review diffs, audit Shows, or demand skipped CI jobs.)";

export const dueAt = (d: NonNullable<Row["dependency"]>) =>
  Math.max(
    Date.parse(d.resolvedAt ?? d.since),
    "notBefore" in d.blockedBy && d.blockedBy.notBefore ? Date.parse(d.blockedBy.notBefore) : 0,
  );

export const describeHold = (row: Row) => {
  const d = row.dependency;
  if (!d) return "";
  const b = d.blockedBy;
  const blocker =
    "pr" in b ? `${b.project === row.projectId ? "" : b.project + " "}#${b.pr}` : b.event;
  return `${blocker} ${d.outcome ?? "pending"} → ${d.nextAction}`;
};

const priority = (row: Row, now: number) => {
  if (row.dependency) return dueAt(row.dependency) > now ? 4 : row.dependency.outcome ? 0 : 2;
  if (row.state === "held") return row.userPause ? 5 : 2;
  return row.state === "failed" || row.state === "queued" ? 1 : 3;
};

/** When the row reached its current state. */
export const stateSinceOf = (row: Row): string => {
  switch (row.state) {
    case "queued":
      return row.queuedAt;
    case "merged":
      return row.mergedAt ?? row.updatedAt;
    case "staging":
      return row.stagedAt ?? row.updatedAt;
    case "shipped":
      return row.shippedAt ?? row.updatedAt;
    default:
      return row.updatedAt;
  }
};

/**
 * The one-paragraph header a release manager gets with every handoff and run-watch wake: what is
 * open in its queue and how many threads it owes an answer, so it starts a turn without reading
 * either.
 */
const releaseManagerBrief = (
  rows: ReadonlyArray<Row>,
  owed: ReadonlyArray<{ readonly fromTitle: string }>,
  nowMs: number,
): string => {
  const open = rows
    .filter((row) => row.state !== "shipped")
    .toSorted(
      (a, b) => priority(a, nowMs) - priority(b, nowMs) || b.updatedAt.localeCompare(a.updatedAt),
    );
  const listed = open
    .slice(0, LISTED)
    .map(
      (row) =>
        `#${row.pr} ${row.state} ${ago(Date.parse(stateSinceOf(row)), nowMs)}${row.dependency ? ` (${describeHold(row).slice(0, 160)})` : row.note ? ` (${row.note.slice(0, 60)})` : ""}`,
    );
  const more = open.length > LISTED ? `, +${open.length - LISTED} more` : "";
  const queue =
    open.length === 0
      ? "Your queue is empty."
      : `Your queue: ${open.length} open - ${listed.join(", ")}${more}.`;
  const owes =
    owed.length === 0
      ? "You owe no thread an answer."
      : `You owe ${owed.length} thread${owed.length === 1 ? "" : "s"} an answer: ${owed
          .slice(0, LISTED)
          .map((entry) => `"${entry.fromTitle.slice(0, 50)}"`)
          .join(", ")}${owed.length > LISTED ? ", …" : ""}.`;
  return `${BRIEF_START}${queue} ${owes} This is current - read \`release_queue\` or \`t3_owed\` only for detail. ${BRIEF_END}\n\n`;
};

/** The release manager's brief, read fresh. Empty when the store can't be read. */
export const releaseManagerBriefFor = Effect.fn("t4.releaseManagerBriefFor")(function* (
  rm: { readonly id: string; readonly projectId: string },
  world: { readonly live: ReadonlyArray<T4Store.T4Handoff> },
  /** The thread whose request this brief rides on, counted even before it is recorded. */
  asking?: { readonly id: string; readonly title: string },
) {
  const store = yield* T4Store.T4Store;
  const now = yield* Clock.currentTimeMillis;
  const rows = yield* store
    .releaseQueue({ projectId: rm.projectId })
    .pipe(Effect.orElseSucceed(() => null));
  if (rows === null) return "";
  const owed: Array<{ readonly fromTitle: string }> = world.live.filter(
    (entry) => entry.toThreadId === rm.id,
  );
  if (
    asking !== undefined &&
    !world.live.some((entry) => entry.toThreadId === rm.id && entry.fromThreadId === asking.id)
  ) {
    owed.push({ fromTitle: asking.title });
  }
  return releaseManagerBrief(rows, owed, now);
});

/** What can stand in front of the queue line: that Stop dropped it unread, and how to answer. */
const DELIVERY_NOTES =
  /^(?:You were stopped before you read this message[^\n]*\n\n)*(?:\(Thread tools: [^]*\)\n\n)?$/;

/**
 * A message without the queue line it was sent with. Only the line in front of it, behind the
 * delivery notes: one that a message quotes stays.
 */
export const withoutBrief = (text: string): string => {
  const start = text.indexOf(`${BRIEF_START}Your queue`);
  const end = text.indexOf(BRIEF_END, start);
  const notes = text.slice(0, Math.max(0, start));
  return start === -1 || end === -1 || !DELIVERY_NOTES.test(notes)
    ? text
    : notes + text.slice(end + BRIEF_END.length).trimStart();
};

/** The queue line as it is now, for a turn that starts with waiting messages (AI-901). */
export const currentBriefFor = Effect.fn("t4.currentBriefFor")(function* <E>(
  rm: { readonly id: ThreadId; readonly projectId: string },
  getShells: (
    options: ShellSnapshotOptions,
  ) => Effect.Effect<{ readonly threads: ReadonlyArray<OrchestrationV2ThreadShell> }, E>,
) {
  const store = yield* T4Store.T4Store;
  const asked = (yield* store.openHandoffs([rm.id])).filter((entry) => entry.toThreadId === rm.id);
  const shells =
    asked.length === 0
      ? []
      : (yield* getShells({
          location: "active",
          threadIds: [rm.id, ...new Set(asked.map((entry) => ThreadId.make(entry.fromThreadId)))],
        })).threads;
  return yield* releaseManagerBriefFor(rm, {
    live: liveEntries(asked, new Map(shells.map((shell) => [shell.id as string, shell]))),
  });
});
