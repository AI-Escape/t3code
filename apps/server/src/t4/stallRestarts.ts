/**
 * t4 fork (AI-902, AI-908): the turns the stall guard is cutting whose restart note is still to come.
 * Not every cut is followed by a note, so its record does not say that one is coming. Kept in memory:
 * a note this server has not sent yet is lost with it.
 */
import type { OrchestrationV2Run, RunId, ThreadId } from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";

type CutRun = Pick<OrchestrationV2Run, "id" | "threadId">;

const coming = new Map<
  ThreadId,
  { readonly cutRunId: RunId; readonly decided: Deferred.Deferred<void> }
>();

/** The guard's work from its cut until the note is sent, refused or given up. */
export const during = <A, E, R>(
  threadId: ThreadId,
  cutRunId: RunId,
  recovery: Effect.Effect<A, E, R>,
) =>
  Effect.acquireUseRelease(
    Effect.sync(() => {
      const decided = Deferred.makeUnsafe<void>();
      coming.set(threadId, { cutRunId, decided });
      return decided;
    }),
    () => recovery,
    (decided) =>
      Effect.suspend(() => {
        coming.delete(threadId);
        return Deferred.succeed(decided, undefined);
      }),
  );

/** The cut turn of this thread whose note is still to come. */
export const comingIn = (threadId: ThreadId): RunId | undefined => coming.get(threadId)?.cutRunId;

export const isComing = (cut: CutRun): boolean => comingIn(cut.threadId) === cut.id;

/** Waits until that is decided, and not at all when no note is coming. */
export const decided = (cut: CutRun): Effect.Effect<void> =>
  Effect.suspend(() => {
    const waiting = coming.get(cut.threadId);
    return waiting?.cutRunId === cut.id ? Deferred.await(waiting.decided) : Effect.void;
  });
