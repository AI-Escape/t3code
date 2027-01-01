/**
 * t4 fork (AI-232): when a thread is archived or deleted while holding or owing open handoffs,
 * settle/void those dead rows immediately (never reopening the archived thread) and notify active
 * senders whose target closed before answering.
 */
import { type OrchestrationV2DomainEvent, ThreadId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Result from "effect/Result";
import * as Stream from "effect/Stream";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import { forkParked } from "../serverActivation.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4Store from "./T4Store.ts";
import { isRetired, shortId } from "./T4Threads.ts";

/** Only sweep-notify targets closed within this window so old pre-upgrade rows settle silently. */
const MAX_SWEEP_NOTIFY_AGE_MS = 14 * 24 * 3600_000;
/** A sender that could not be told (its Session Box may be asleep) is tried again after this. */
const RETRY_AFTER_MS = 5 * 60_000;
const retryAt = new Map<string, number>();

interface ClosedThreadHint {
  readonly id: string;
  readonly title?: string;
  readonly state: "archived" | "deleted";
}

const archivedHandoffNotice = (input: {
  readonly kind: T4Store.T4HandoffKind;
  readonly targetId: string;
  readonly targetTitle: string | undefined;
  readonly state: "archived" | "deleted";
  readonly summary: string;
}): string => {
  const noun = input.kind === "spawn" ? "spawned thread" : "thread";
  const label =
    input.targetTitle === undefined
      ? shortId(input.targetId)
      : `"${input.targetTitle}" (${shortId(input.targetId)})`;
  const summary = input.summary.trim();
  const detail = summary.length === 0 ? "" : ` ("${summary.slice(0, 120)}")`;
  return (
    `(From t4, not the user) Open handoff voided: ${noun} ${label} was ${input.state} ` +
    `before answering your ${input.kind}${detail}. The debt has been cleared automatically. ` +
    `Do not reopen the ${input.state} thread; start a new thread if the work is still needed.`
  );
};

const reconcile = Effect.fn("t4.T4ArchivedHandoffs.reconcile")(function* (
  closedThread?: ClosedThreadHint,
) {
  const ledger = yield* T4Ledger.T4Ledger;
  const store = yield* T4Store.T4Store;
  const delivery = yield* T4Delivery.T4Delivery;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const open = yield* store.openHandoffs(
    closedThread === undefined ? undefined : [closedThread.id],
  );
  if (open.length === 0) return;
  let world: T4Ledger.T4World;
  if (closedThread !== undefined) {
    const idSet = new Set<ThreadId>([ThreadId.make(closedThread.id)]);
    for (const entry of open) {
      idSet.add(ThreadId.make(entry.fromThreadId));
      idSet.add(ThreadId.make(entry.toThreadId));
    }
    world = yield* ledger.world({ includeArchived: true, threadIds: [...idSet] });
  } else {
    world = yield* ledger.worldForOpenHandoffs({ includeArchived: true });
  }
  const now = yield* Clock.currentTimeMillis;

  const candidates =
    closedThread === undefined
      ? world.open
      : world.open.filter(
          (entry) => entry.toThreadId === closedThread.id || entry.fromThreadId === closedThread.id,
        );

  // One settle closes every entry between two threads, and the sender hears of it once.
  const handled = new Set<string>();
  for (const entry of candidates) {
    const pair = `${entry.fromThreadId}:${entry.toThreadId}`;
    if (handled.has(pair)) continue;
    const to = world.byId.get(entry.toThreadId);
    const toHint = closedThread?.id === entry.toThreadId ? closedThread : undefined;
    const toArchived =
      toHint?.state === "archived" ||
      (to !== undefined && to.deletedAt === null && to.archivedAt !== null);
    const toDeleted =
      toHint?.state === "deleted" ||
      (toHint === undefined && (to === undefined || to.deletedAt !== null));

    if (toArchived || toDeleted) {
      handled.add(pair);
      if ((retryAt.get(entry.id) ?? 0) > now) continue;
      const state = toArchived ? "archived" : "deleted";
      const closedAtMs =
        toArchived && to?.archivedAt != null
          ? DateTime.toEpochMillis(to.archivedAt)
          : Date.parse(entry.updatedAt ?? entry.createdAt);
      const shouldNotify =
        toHint !== undefined ||
        (Number.isFinite(closedAtMs) && now - closedAtMs <= MAX_SWEEP_NOTIFY_AGE_MS);

      let notified = false;
      if (shouldNotify && entry.fromThreadId !== entry.toThreadId) {
        const from = world.byId.get(entry.fromThreadId);
        if (from !== undefined && from.deletedAt === null && !isRetired(from)) {
          // AI-837: told first, then settled: a settled debt is never looked at again.
          const told = yield* threads.getThreadShell(from.id).pipe(
            Effect.flatMap((fresh) =>
              fresh === null || fresh.deletedAt !== null || isRetired(fresh)
                ? Effect.succeed(false)
                : T4Delivery.deliverOnce(delivery, {
                    target: fresh,
                    text: archivedHandoffNotice({
                      kind: entry.kind,
                      targetId: entry.toThreadId,
                      targetTitle: to?.title ?? toHint?.title,
                      state,
                      summary: entry.summary,
                    }),
                    force: true,
                    patient: true,
                    notice: true,
                    createdBy: "system",
                    creationSource: "server",
                    idempotencyKey: `archived-handoff:${entry.id}`,
                  }).pipe(Effect.as(true)),
            ),
            Effect.result,
          );
          if (Result.isFailure(told)) {
            retryAt.set(entry.id, now + RETRY_AFTER_MS);
            yield* Effect.logWarning("t4: could not tell a sender its handoff is void", {
              fromThreadId: shortId(entry.fromThreadId),
              toThreadId: shortId(entry.toThreadId),
              cause: told.failure,
            });
            continue;
          }
          notified = told.success;
        }
      }
      retryAt.delete(entry.id);
      const settled = yield* store.settleHandoffs({
        fromThreadId: entry.fromThreadId,
        toThreadId: entry.toThreadId,
      });

      yield* Effect.logInfo("t4: voided open handoff to closed thread", {
        fromThreadId: shortId(entry.fromThreadId),
        toThreadId: shortId(entry.toThreadId),
        state,
        settled,
        notified,
      });
      continue;
    }

    const from = world.byId.get(entry.fromThreadId);
    const fromClosed =
      closedThread?.id === entry.fromThreadId ||
      from === undefined ||
      from.deletedAt !== null ||
      from.archivedAt !== null;
    if (!fromClosed) continue;

    const settled = yield* store.settleHandoffs({
      fromThreadId: entry.fromThreadId,
      toThreadId: entry.toThreadId,
    });
    if (settled > 0) {
      yield* Effect.logInfo("t4: voided open handoff from closed thread", {
        fromThreadId: shortId(entry.fromThreadId),
        toThreadId: shortId(entry.toThreadId),
        settled,
      });
    }
  }
});

/** Reacts immediately when a thread is archived or deleted. */
export const handleEvent = Effect.fnUntraced(
  function* (event: OrchestrationV2DomainEvent) {
    if (event.type !== "thread.archived" && event.type !== "thread.deleted") return;
    yield* reconcile({
      id: event.threadId,
      title: event.payload.title,
      state: event.type === "thread.deleted" ? "deleted" : "archived",
    });
  },
  (effect, event) =>
    effect.pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("t4: archived handoff reconciliation failed", {
          threadId: event.threadId,
          cause,
        }),
      ),
    ),
);

export const sweep = reconcile().pipe(Effect.ignoreCause({ log: true }));

export const start = Effect.fn("t4.T4ArchivedHandoffs.start")(function* () {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  yield* forkParked(
    Stream.runForEach(threads.streamDomainEvents, handleEvent).pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("t4: archived handoffs event stream failed", { cause }),
      ),
    ),
  );
});
