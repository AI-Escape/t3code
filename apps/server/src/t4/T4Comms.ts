/**
 * t4 fork (AI-177): the comms role's daily waiting-on-people card is a debt until `resolve_wait`
 * closes it; the guard nudges an idle comms thread whose answered card is still open, or that
 * missed a weekday card while waits are overdue. docs/t4/DESIGN.md has the why.
 */
import { ThreadId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import * as T4Delivery from "./T4Delivery.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4ReplyWatch from "./T4ReplyWatch.ts";
import * as T4Store from "./T4Store.ts";
import { pacific } from "./pacificTime.ts";
import { isRetired, isRunning, lastActivityMs, shortId } from "./T4Threads.ts";

const COMMS_KIND = "comms";
const META_KEY = "comms-digests";
const QUIET_MS = 10 * 60_000;
const NUDGE_EVERY_MS = 60 * 60_000;
const MISSED_AFTER_MS = 30 * 60 * 60_000;
const MISSED_NUDGE_EVERY_MS = 6 * 60 * 60_000;

const Digest = Schema.Struct({
  id: Schema.String,
  at: Schema.Number,
  waitIds: Schema.Array(Schema.String),
  closedAt: Schema.NullOr(Schema.Number),
  nudgedAt: Schema.NullOr(Schema.Number),
  missedNudgedAt: Schema.optional(Schema.NullOr(Schema.Number)),
});
export type Digest = typeof Digest.Type;
const Digests = Schema.fromJsonString(Schema.Record(Schema.String, Digest));
const decode = Schema.decodeUnknownEffect(Digests);
const encode = Schema.encodeEffect(Digests);

// All comms threads share one stored record. Held from load to save, never while a message is sent.
const digestsLock = Semaphore.makeUnsafe(1);

const load = Effect.gen(function* () {
  const store = yield* T4Store.T4Store;
  const text = yield* store.meta(META_KEY).pipe(Effect.orElseSucceed(() => undefined));
  if (text === undefined) return {} as Record<string, Digest>;
  return yield* decode(text).pipe(Effect.orElseSucceed(() => ({}) as Record<string, Digest>));
});
const save = Effect.fn("t4.T4Comms.save")(function* (all: Record<string, Digest>) {
  const store = yield* T4Store.T4Store;
  const text = yield* encode(all);
  yield* store.setMeta(META_KEY, text);
}, Effect.ignore);

export const isComms = (world: T4Ledger.T4World, threadId: string) =>
  T4Ledger.standingRoleOf(world, threadId)?.kind === COMMS_KIND;

/** Opens (or replaces) this thread's digest: it now owes the answer to the card it posts. */
export const openDigest = Effect.fn("t4.T4Comms.openDigest")(function* (
  threadId: string,
  waitIds: ReadonlyArray<string>,
) {
  const now = yield* Clock.currentTimeMillis;
  const all = yield* load;
  const digest: Digest = {
    id: `d${now.toString(36)}`,
    at: now,
    waitIds: [...waitIds],
    closedAt: null,
    nudgedAt: null,
    missedNudgedAt: all[threadId]?.missedNudgedAt ?? null,
  };
  yield* save({ ...all, [threadId]: digest });
  return digest;
}, digestsLock.withPermit);

/** Closes this thread's open digest; the open one it was, if any. */
export const closeDigest = Effect.fn("t4.T4Comms.closeDigest")(function* (threadId: string) {
  const now = yield* Clock.currentTimeMillis;
  const all = yield* load;
  const open = all[threadId];
  if (open === undefined || open.closedAt !== null) return undefined;
  yield* save({ ...all, [threadId]: { ...open, closedAt: now } });
  return open;
}, digestsLock.withPermit);

/** Notes a nudge on the digest as it is now: the thread may have closed it since the sweep read it. */
const noteNudge = Effect.fn("t4.T4Comms.noteNudge")(function* (
  threadId: string,
  nudge: Pick<Digest, "nudgedAt"> | Pick<Digest, "missedNudgedAt">,
) {
  const all = yield* load;
  const digest = all[threadId] ?? { id: "none", at: 0, waitIds: [], closedAt: 0, nudgedAt: null };
  yield* save({ ...all, [threadId]: { ...digest, ...nudge } });
}, digestsLock.withPermit);

export const digestOf = (threadId: string) =>
  load.pipe(Effect.map((all) => all[threadId] as Digest | undefined));

const PACIFIC_PARTS = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/Los_Angeles",
  weekday: "short",
  hour: "numeric",
  hourCycle: "h23",
});
/** Weekday working hours in Pacific (9-17), when a missed card is worth a nudge. */
export const pacificWorkHours = (ms: number) => {
  const parts = PACIFIC_PARTS.formatToParts(ms);
  const day = parts.find((p) => p.type === "weekday")?.value ?? "";
  const hour = Number(parts.find((p) => p.type === "hour")?.value ?? "0");
  return day !== "Sat" && day !== "Sun" && hour >= 9 && hour < 17;
};

const answeredNote = (digest: Digest) =>
  `t4: the daily waiting-on-people card you posted at ${pacific(digest.at)} has been answered, and its digest is still open. Read the user's answer, then call \`resolve_wait\` once with a decision for every wait it names (bump, bundled, go_ahead, info or drop; nothing for waits they left alone) and \`done: true\`. If you never posted the card, close it with \`resolve_wait\` and \`done: true\` alone. Then end your turn.`;

const missedNote = (overdue: number) =>
  `t4: ${overdue} wait${overdue === 1 ? " is" : "s are"} overdue and you have not posted a waiting-on-people card in over 30 hours. Run your daily check-in now: \`waits\` with \`digest: true\`, then the one card. Then end your turn.`;

export const sweep = Effect.gen(function* () {
  const store = yield* T4Store.T4Store;
  const ledger = yield* T4Ledger.T4Ledger;
  const delivery = yield* T4Delivery.T4Delivery;
  const replyWatch = yield* T4ReplyWatch.T4ReplyWatch;
  const roles = yield* store.roles();
  const commsIds = roles.flatMap((role) =>
    role.enabled && role.kind === COMMS_KIND && role.threadId !== null
      ? [ThreadId.make(role.threadId)]
      : [],
  );
  if (commsIds.length === 0) return;
  const watches = yield* replyWatch.watches;
  const threadIds = [
    ...new Set([...commsIds, ...watches.map((watch) => ThreadId.make(watch.threadId))]),
  ];
  const world = yield* ledger.world({ location: "active", threadIds });
  const comms = world.threads.filter((thread) => isComms(world, thread.id) && !isRetired(thread));
  if (comms.length === 0) return;
  const now = yield* Clock.currentTimeMillis;
  const all = yield* load;
  const overdue = watches.filter((w) => {
    const thread = world.byId.get(w.threadId);
    return thread !== undefined && !isRetired(thread) && T4ReplyWatch.isOverdue(w, now);
  }).length;
  for (const thread of comms) {
    if (isRunning(thread) || thread.pendingRuntimeRequest !== null) continue;
    if (now - lastActivityMs(thread) < QUIET_MS) continue;
    const digest = all[thread.id];
    let text: string;
    let nudge: Parameters<typeof noteNudge>[1];
    if (digest !== undefined && digest.closedAt === null) {
      if (now - digest.at < QUIET_MS) continue;
      if (digest.nudgedAt !== null && now - digest.nudgedAt < NUDGE_EVERY_MS) continue;
      text = answeredNote(digest);
      nudge = { nudgedAt: now };
    } else if (
      overdue > 0 &&
      pacificWorkHours(now) &&
      (digest === undefined || now - digest.at >= MISSED_AFTER_MS) &&
      (digest?.missedNudgedAt == null || now - digest.missedNudgedAt >= MISSED_NUDGE_EVERY_MS)
    ) {
      text = missedNote(overdue);
      nudge = { missedNudgedAt: now };
    } else continue;
    // Before it goes out: a digest opened meanwhile starts with no nudge.
    yield* noteNudge(thread.id, nudge);
    yield* delivery
      .deliver({
        target: thread,
        text,
        force: true,
        createdBy: "system",
        creationSource: "server",
      })
      .pipe(Effect.ignore);
    yield* Effect.logInfo("t4: comms role nudged", { threadId: shortId(thread.id) });
  }
}).pipe(Effect.ignoreCause({ log: true }));
