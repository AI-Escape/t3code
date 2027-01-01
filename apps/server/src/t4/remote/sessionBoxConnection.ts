/**
 * t4 fork (AI-831): Codex and OpenCode threads share live connections, found by name. A connection
 * runs on one machine, so the name a thread on a Session Box uses ends in `:box:<boxId>`.
 */
import { ProviderSessionId } from "@t3tools/contracts";
import { Quiescence } from "@t3tools/shared/Quiescence";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";

import type * as T4SessionBoxManager from "./T4SessionBoxManager.ts";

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

/**
 * Detaches a thread from a connection that can be on a deleted box. Such a box never answers, and a
 * detach asks it about every subagent in turn, so after the wait the rest goes on in the background.
 */
export const detachFromBox = Effect.fn("detachFromBox")(function* <E, R>(
  detach: Effect.Effect<void, E, R>,
) {
  const quiescence = yield* Quiescence;
  const detaching = yield* quiescence
    .busy(detach)
    .pipe(Effect.forkDetach({ startImmediately: true }));
  yield* quiescence.waiting(Fiber.join(detaching)).pipe(Effect.timeoutOption("25 seconds"));
});
