/**
 * t4 fork (AI-865): work a tool call does beside its answer. Ending an Effect timeout waits for the
 * cleanup of what it stopped, and that hangs with the box or the host it talks to, so the work runs
 * in a fiber of its own and nobody waits for it past the limit.
 */
import { Quiescence } from "@t3tools/shared/Quiescence";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as HttpClientError from "effect/http/HttpClientError";
import * as Option from "effect/Option";

/** Git and the forge together. With what follows it, an answer comes within two minutes. */
export const TOOL_WORK_LIMIT = Duration.seconds(90);

export interface ToolWork<A, E> {
  /** How it ended, or none once `limit` passed. The work goes on either way. */
  readonly ended: (limit: Duration.Input) => Effect.Effect<Option.Option<Exit.Exit<A, E>>>;
  /** Ends it, without waiting for its cleanup. */
  readonly stop: Effect.Effect<void>;
}

export const start = Effect.fnUntraced(function* <A, E, R>(work: Effect.Effect<A, E, R>) {
  const quiescence = yield* Quiescence;
  const fiber = yield* quiescence.busy(work).pipe(Effect.forkDetach({ startImmediately: true }));
  return {
    ended: (limit) => quiescence.waiting(Fiber.await(fiber)).pipe(Effect.timeoutOption(limit)),
    stop: Effect.sync(() => fiber.interruptUnsafe()),
  } satisfies ToolWork<A, E>;
});

/** How far the work had come when its time was up. */
export interface ToolWorkProgress {
  readonly done: ReadonlyArray<string>;
  /** Sent, and not answered: nobody knows whether it happened. */
  readonly unanswered: string | undefined;
}

/** Runs one change outside T3 under a name the late answer can use, such as "the comment". */
export type NamedChange = <A, E, R>(
  name: string,
  change: Effect.Effect<A, E, R>,
) => Effect.Effect<A, E, R>;

/** The work's own end, or `late` once `limit` passed. Late work is stopped, not finished later. */
export const answerWithin = Effect.fnUntraced(function* <A, E, R, E2>(input: {
  readonly limit?: Duration.Input;
  readonly work: (change: NamedChange) => Effect.Effect<A, E, R>;
  readonly late: (progress: ToolWorkProgress) => E2;
}) {
  const done: Array<string> = [];
  let unanswered: string | undefined;
  const work = yield* start(
    input.work((name, change) =>
      Effect.suspend(() => {
        unanswered = name;
        return change;
      }).pipe(
        Effect.tap(() => Effect.sync(() => done.push(name))),
        Effect.onExit(() => Effect.sync(() => (unanswered = undefined))),
      ),
    ),
  );
  const ended = yield* work
    .ended(input.limit ?? TOOL_WORK_LIMIT)
    .pipe(Effect.onInterrupt(() => work.stop));
  if (Option.isSome(ended)) return yield* ended.value;
  const progress = { done: [...done], unanswered };
  yield* work.stop;
  return yield* Effect.fail(input.late(progress));
});

const UNANSWERED_TAGS = new Set([
  "GitHubApiRequestError",
  "TimeoutError",
  "VcsProcessTimeoutError",
]);

/** Whether a failed request may have reached the host and done its work there all the same. */
export const isUnanswered = (error: unknown): boolean => {
  for (let at = error, depth = 0; depth < 10; depth += 1) {
    if (typeof at !== "object" || at === null) return false;
    if (HttpClientError.isHttpClientError(at)) {
      const status = at.response?.status;
      return status === undefined || status < 400 || status >= 500;
    }
    // A gateway answers 502 or 504 for work it passed on and heard nothing back about.
    if ("status" in at && typeof at.status === "number") return at.status >= 500;
    if ("_tag" in at && typeof at._tag === "string" && UNANSWERED_TAGS.has(at._tag)) return true;
    at = "cause" in at ? at.cause : undefined;
  }
  return false;
};
