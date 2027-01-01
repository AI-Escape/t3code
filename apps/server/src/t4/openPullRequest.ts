/**
 * t4 fork (AI-865): opens a pull request for a tool call that has to answer while git or the forge
 * hangs. What the agent needs is whether the pull request is open and its number, so the answer
 * comes from the moment the host gives it, and a create request nobody answered is looked up.
 */
import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import type * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";

import type * as GitManager from "../git/GitManager.ts";
import * as ToolWork from "./toolWork.ts";

const LOOKUP_LIMIT = "20 seconds";
const LOOKUP_INTERVAL = "3 seconds";

type Result = GitManager.GitCreatePullRequestResult;
type Progress = GitManager.GitCreatePullRequestProgress;

export type PullRequestOpening<E> =
  | {
      readonly _tag: "opened";
      readonly result: Result;
      /** What `createPullRequest` still does to it, or none when its request was given up. */
      readonly rest: ToolWork.ToolWork<Result, E> | undefined;
    }
  /** No pull request was opened, and this call will not open one. */
  | { readonly _tag: "stopped"; readonly during: "reading" | "pushing" | "pushed" }
  /** The host was asked, and neither answered nor lists it. */
  | { readonly _tag: "unknown" };

export const openPullRequest = Effect.fn("t4.openPullRequest")(function* <E, R>(input: {
  readonly create: (
    onProgress: (progress: Progress) => Effect.Effect<void>,
  ) => Effect.Effect<Result, E, R>;
  readonly limit: Duration.Input;
  /** A checkout of the repository for the lookup, as the one it opens from may be what hangs. */
  readonly lookupCwd: string;
}): Effect.fn.Return<PullRequestOpening<E>, E, R> {
  const opened = yield* Deferred.make<Result>();
  let during: "reading" | "pushing" | "pushed" = "reading";
  let asked: Extract<Progress, { readonly _tag: "asking" }> | undefined;
  let isOpen = false;
  let gaveUp = false;
  const work = yield* ToolWork.start(
    input.create((progress) =>
      Effect.suspend(() => {
        if (progress._tag === "opened") {
          isOpen = true;
          return Effect.asVoid(Deferred.succeed(opened, progress.result));
        }
        if (progress._tag !== "asking") {
          during = progress._tag;
          return Effect.void;
        }
        // The answer already said that none was opened.
        if (gaveUp) return Effect.interrupt;
        asked = progress;
        return Effect.void;
      }),
    ),
  );

  const outcome = (limit: Duration.Input) =>
    Effect.raceFirst(
      Deferred.await(opened).pipe(Effect.map((result) => ({ _tag: "opened" as const, result }))),
      work.ended(limit).pipe(
        Effect.map(
          Option.match({
            onNone: () => ({ _tag: "late" as const }),
            onSome: Exit.match({
              onSuccess: (result) => ({ _tag: "opened" as const, result }),
              onFailure: (cause) => ({ _tag: "failed" as const, cause }),
            }),
          }),
        ),
      ),
    );
  const mayBeOpen = (cause: Cause.Cause<E>) => ToolWork.isUnanswered(Cause.squash(cause));

  return yield* Effect.gen(function* () {
    const first = yield* outcome(input.limit);
    if (first._tag === "opened") return { ...first, rest: work };
    if (first._tag === "failed" && (asked === undefined || !mayBeOpen(first.cause))) {
      return yield* Effect.failCause(first.cause);
    }
    if (asked === undefined) {
      gaveUp = true;
      return { _tag: "stopped" as const, during };
    }

    const { findOpen } = asked;
    const lookup = yield* ToolWork.start(
      Effect.gen(function* () {
        for (;;) {
          const found = yield* findOpen(input.lookupCwd).pipe(Effect.orElseSucceed(() => null));
          if (found !== null) return found;
          yield* Effect.sleep(LOOKUP_INTERVAL);
        }
      }),
    );
    const second = yield* Effect.raceFirst(
      lookup.ended(LOOKUP_LIMIT).pipe(
        Effect.map(
          Option.match({
            onNone: () => ({ _tag: "unknown" as const }),
            onSome: Exit.match({
              onSuccess: (result) => ({ _tag: "opened" as const, result, rest: undefined }),
              onFailure: () => ({ _tag: "unknown" as const }),
            }),
          }),
        ),
      ),
      outcome(LOOKUP_LIMIT).pipe(
        Effect.flatMap((late) =>
          late._tag === "opened"
            ? Effect.succeed({ ...late, rest: work })
            : late._tag === "failed" && !mayBeOpen(late.cause)
              ? Effect.failCause(late.cause)
              : Effect.never,
        ),
      ),
    ).pipe(Effect.ensuring(lookup.stop));
    return second;
  }).pipe(
    // Once it is open, what is left of the work goes on, whoever still waits for the answer.
    Effect.ensuring(Effect.suspend(() => (isOpen ? Effect.void : work.stop))),
  );
});
