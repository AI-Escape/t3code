/**
 * t4 fork: a pure fyi handoff (no `done`, no `ask`) that follows the sender's last fyi to the same
 * thread within ten minutes is queued, and a job delivers each queue as one message once the
 * window has passed. Anything that answers or asks is delivered at once.
 */
import { ThreadId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Store from "./T4Store.ts";
import { shortId } from "./T4Threads.ts";

const FYI_WINDOW_MS = 10 * 60_000;
const INDEX_KEY = "fyi-digest-pairs";
const lastKey = (from: string, to: string) => `fyi-last:${from}:${to}`;
const queueKey = (from: string, to: string) => `fyi-queue:${from}:${to}`;

// Every pair shares one stored list. Never held while a message is delivered: each fyi needs it.
const pairsLock = Semaphore.makeUnsafe(1);

const Pair = Schema.Struct({ from: Schema.String, to: Schema.String, fromTitle: Schema.String });
const Item = Schema.Struct({
  at: Schema.Number,
  body: Schema.String,
  /** The bundle it goes out in, set before the first try: a retry must send the same messages. */
  batch: Schema.optional(Schema.Number),
});
const Pairs = Schema.fromJsonString(Schema.Array(Pair));
const Items = Schema.fromJsonString(Schema.Array(Item));
const decodePairs = Schema.decodeEffect(Pairs);
const decodeItems = Schema.decodeEffect(Items);
const encodePairs = Schema.encodeEffect(Pairs);
const encodeItems = Schema.encodeEffect(Items);

// Only for stored text nobody can read any more. A failed read stays an error: taken for an
// empty queue, the next write would wipe what is in it.
const unreadable = Effect.catch((cause: unknown) =>
  Effect.logError("t4.fyi-digest-unreadable", { cause }).pipe(Effect.as([])),
);
const readPairs = (store: T4Store.T4StoreShape) =>
  store
    .meta(INDEX_KEY)
    .pipe(
      Effect.flatMap((text) =>
        text === undefined ? Effect.succeed([]) : decodePairs(text).pipe(unreadable),
      ),
    );
const readItems = (store: T4Store.T4StoreShape, key: string) =>
  store
    .meta(key)
    .pipe(
      Effect.flatMap((text) =>
        text === undefined ? Effect.succeed([]) : decodeItems(text).pipe(unreadable),
      ),
    );
const writePairs = (store: T4Store.T4StoreShape, pairs: ReadonlyArray<typeof Pair.Type>) =>
  encodePairs(pairs).pipe(Effect.flatMap((text) => store.setMeta(INDEX_KEY, text)));
const writeItems = (
  store: T4Store.T4StoreShape,
  key: string,
  items: ReadonlyArray<typeof Item.Type>,
) => encodeItems(items).pipe(Effect.flatMap((text) => store.setMeta(key, text)));

/** When the sender's last fyi to this thread went out, or undefined if never. */
const lastSent = (store: T4Store.T4StoreShape, from: string, to: string) =>
  store.meta(lastKey(from, to)).pipe(
    Effect.map((text) => (text === undefined ? undefined : Number(text))),
    Effect.orElseSucceed(() => undefined),
  );

/**
 * Queues this fyi when the sender's last one to `to` went out within the
 * window; returns whether it was queued (else the caller delivers it and
 * calls `noteDelivered`).
 */
export const queueIfRecent = Effect.fn("t4.fyiDigest.queueIfRecent")(
  function* (input: {
    readonly from: string;
    readonly fromTitle: string;
    readonly to: string;
    readonly body: string;
  }) {
    const store = yield* T4Store.T4Store;
    const now = yield* Clock.currentTimeMillis;
    const last = yield* lastSent(store, input.from, input.to);
    if (last === undefined || now - last >= FYI_WINDOW_MS) return false;
    const key = queueKey(input.from, input.to);
    yield* writeItems(store, key, [
      ...(yield* readItems(store, key)),
      { at: now, body: input.body },
    ]);
    const pairs = yield* readPairs(store);
    if (!pairs.some((p) => p.from === input.from && p.to === input.to)) {
      yield* writePairs(store, [
        ...pairs,
        { from: input.from, to: input.to, fromTitle: input.fromTitle },
      ]);
    }
    return true;
  },
  pairsLock.withPermit,
  Effect.orElseSucceed(() => false),
);

export const noteDelivered = Effect.fn("t4.fyiDigest.noteDelivered")(
  function* (from: string, to: string) {
    const store = yield* T4Store.T4Store;
    yield* store.setMeta(lastKey(from, to), String(yield* Clock.currentTimeMillis));
  },
  pairsLock.withPermit,
  (effect) => Effect.ignore(effect),
);

/** A pair's next bundle once its window has passed; undefined while it still runs. */
const readDue = Effect.fn("t4.fyiDigest.readDue")(function* (
  store: T4Store.T4StoreShape,
  pair: typeof Pair.Type,
  now: number,
) {
  const last = yield* lastSent(store, pair.from, pair.to);
  if (last !== undefined && now - last < FYI_WINDOW_MS) return undefined;
  const key = queueKey(pair.from, pair.to);
  const items = yield* readItems(store, key);
  const batch = items[0]?.batch;
  if (batch !== undefined) return items.filter((item) => item.batch === batch);
  const bundle = items.map((item) => ({ ...item, batch: now }));
  yield* writeItems(store, key, bundle);
  return bundle;
}, pairsLock.withPermit);

/** Takes the first `count` messages off a pair's queue, and an emptied pair off the list. */
const drop = Effect.fn("t4.fyiDigest.drop")(function* (
  store: T4Store.T4StoreShape,
  pair: typeof Pair.Type,
  count: number,
) {
  const key = queueKey(pair.from, pair.to);
  const left = (yield* readItems(store, key)).slice(count);
  yield* writeItems(store, key, left);
  if (left.length > 0) return;
  yield* writePairs(
    store,
    (yield* readPairs(store)).filter((p) => p.from !== pair.from || p.to !== pair.to),
  );
}, pairsLock.withPermit);

/** The bundled message: the same HANDOFF header, every queued update in order. */
const digestText = (
  fromTitle: string,
  from: string,
  items: ReadonlyArray<{ readonly body: string }>,
) =>
  `HANDOFF from "${fromTitle}" (${shortId(from)}), no reply needed · ${items.length} updates, bundled:\n\n` +
  items.map((item) => item.body.trim()).join("\n\n---\n\n");

/** Delivers each queue whose window has passed. */
export const sweep = Effect.gen(function* () {
  const store = yield* T4Store.T4Store;
  const delivery = yield* T4Delivery.T4Delivery;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const now = yield* Clock.currentTimeMillis;
  for (const pair of yield* readPairs(store)) {
    // AI-837: a queue is emptied only once its messages are in the thread (or it is closed).
    yield* Effect.gen(function* () {
      const items = yield* readDue(store, pair, now);
      if (items === undefined) return;
      const target =
        items.length === 0 ? null : yield* threads.getThreadShell(ThreadId.make(pair.to));
      if (target !== null && target.deletedAt === null && target.archivedAt === null) {
        yield* T4Delivery.deliverOnce(delivery, {
          target,
          text: digestText(pair.fromTitle, pair.from, items),
          senderThreadId: ThreadId.make(pair.from),
          notice: true,
          patient: true,
          idempotencyKey: `fyi-digest:${pair.from}:${items[0]!.batch}`,
        });
        yield* noteDelivered(pair.from, pair.to);
      }
      yield* drop(store, pair, items.length);
    }).pipe(
      Effect.catch((cause) =>
        Effect.logWarning("t4.fyi-digest-not-delivered", { to: pair.to, cause }),
      ),
    );
  }
}).pipe(Effect.ignoreCause({ log: true }));
