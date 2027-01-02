/**
 * t4 fork (AI-831): Codex and OpenCode threads share live connections, found by name. A connection
 * runs on one machine, so the name a thread on a Session Box uses ends in `:box:<boxId>`.
 */
import { ProjectId, ProviderSessionId, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import type * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import type * as ProjectStore from "../../orchestration-v2/ProjectStore.ts";
import { waitAtMost } from "../waitAtMost.ts";
import type * as T4SessionBoxManager from "./T4SessionBoxManager.ts";
import type { T4SessionBoxRow } from "./T4SessionBoxStore.ts";

// Names end in it, and box ids always start with `box-`, so a provider instance called "box" is no match.
const BOX_PART = /:box:(box-[^:]+)$/;

/** The box a connection name belongs to, or null for this machine. */
export const connectionBoxId = (name: string | null | undefined): string | null =>
  name?.match(BOX_PART)?.[1] ?? null;

/** The same connection on `boxId`, or on this machine for null. */
export const connectionOnBox = (name: string, boxId: string | null): ProviderSessionId =>
  ProviderSessionId.make(`${name.replace(BOX_PART, "")}${boxId === null ? "" : `:box:${boxId}`}`);

/** The box a thread runs on: its own unless terminated, else its folder's unless terminated. */
export const sessionBoxForThread = Effect.fn("sessionBoxForThread")(function* (
  boxes: Pick<
    T4SessionBoxManager.T4SessionBoxManager["Service"],
    "getBoxForThread" | "getBoxForPath"
  >,
  input: { readonly threadId: string; readonly folder: string | null | undefined },
) {
  const own = yield* boxes.getBoxForThread(input.threadId);
  if (own !== null && own.state !== "terminated") return own;
  if (!input.folder) return null;
  const byFolder = yield* boxes.getBoxForPath(input.folder);
  return byFolder !== null && byFolder.state !== "terminated" ? byFolder : null;
});

/** t4 fork (AI-895): the folder is on a Session Box, whose disk or saved copy still has the work. */
export class SessionBoxNotStartedError extends Schema.TaggedError<SessionBoxNotStartedError>()(
  "SessionBoxNotStartedError",
  { boxId: Schema.String, cause: Schema.Defect() },
) {
  override get message(): string {
    const reason = this.cause instanceof Error ? ` ${this.cause.message}` : "";
    return `This session's work is saved, but its machine did not start.${reason}`;
  }
}

/** The thread's own box that ended last, of those with a saved copy of this folder. */
const lastEndedBox = (
  boxes: ReadonlyArray<T4SessionBoxRow>,
  input: { readonly threadId: string; readonly folder: string },
) => {
  const folder = input.folder.replace(/(?<=.)\/+$/, "");
  let last: (T4SessionBoxRow & { readonly terminatedAt: string }) | null = null;
  for (const box of boxes) {
    const { terminatedAt } = box;
    if (
      box.state === "terminated" &&
      terminatedAt !== null &&
      box.threadId === input.threadId &&
      box.worktreePath === folder &&
      box.snapshotPath !== null &&
      (last === null || terminatedAt > last.terminatedAt)
    ) {
      last = { ...box, terminatedAt };
    }
  }
  return last;
};

/**
 * t4 fork (AI-956): the box for a thread that is about to work. As `sessionBoxForThread`, and else
 * the thread's own last box, opened again from its saved copy. That only changes the box's record.
 *
 * Null when a run in the folder started after that box ended: the newest work is on this machine.
 */
export const sessionBoxToWorkOn = Effect.fn("sessionBoxToWorkOn")(function* (
  services: {
    readonly boxes: Pick<
      T4SessionBoxManager.T4SessionBoxManager["Service"],
      "getBoxForThread" | "getBoxForPath" | "listBoxes" | "isProjectOptedIn" | "reopenBox"
    >;
    readonly projections: Pick<
      ProjectionStore.ProjectionStoreV2["Service"],
      "findThread" | "hasRunStartedInWorktree"
    >;
    readonly projects: Pick<ProjectStore.ProjectStoreV2["Service"], "get">;
  },
  input: { readonly threadId: string; readonly folder: string | null | undefined },
) {
  const { boxes, projections, projects } = services;
  const box = yield* sessionBoxForThread(boxes, input);
  if (box !== null || !input.folder) return box;
  const ended = lastEndedBox(yield* boxes.listBoxes({ includeTerminated: true }), {
    threadId: input.threadId,
    folder: input.folder,
  });
  if (ended === null) return null;
  return yield* Effect.gen(function* () {
    const project = yield* projects.get(ProjectId.make(ended.projectId));
    if (
      Option.isNone(project) ||
      !boxes.isProjectOptedIn({ ...project.value, id: project.value.projectId })
    ) {
      return null;
    }
    const thread = yield* projections.findThread(ThreadId.make(input.threadId));
    if (thread === null || thread.deletedAt !== null) return null;
    const isNewerHere = yield* projections.hasRunStartedInWorktree({
      worktreePath: ended.worktreePath,
      after: ended.terminatedAt,
    });
    return isNewerHere ? null : yield* boxes.reopenBox(ended.boxId);
  }).pipe(
    Effect.mapError((cause) => new SessionBoxNotStartedError({ boxId: ended.boxId, cause })),
  );
});

/**
 * Detaches a thread from a connection that can be on a deleted box. Such a box never answers, and a
 * detach asks it about every subagent in turn, so after the wait the rest goes on in the background.
 */
export const detachFromBox = Effect.fn("detachFromBox")(function* <E, R>(
  detach: Effect.Effect<void, E, R>,
) {
  yield* waitAtMost(detach, "25 seconds");
});
