import { Quiescence } from "@t3tools/shared/Quiescence";
import type * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";

/**
 * t4 fork: waits for `effect` at most `limit`, then lets it go on in the background and answers
 * none. A plain timeout waits for what it stops, so work that cannot be stopped holds it up too.
 */
export const waitAtMost = Effect.fn("waitAtMost")(function* <A, E, R>(
  effect: Effect.Effect<A, E, R>,
  limit: Duration.Input,
) {
  const quiescence = yield* Quiescence;
  const running = yield* quiescence
    .busy(effect)
    .pipe(Effect.forkDetach({ startImmediately: true }));
  return yield* quiescence.waiting(Fiber.join(running)).pipe(Effect.timeoutOption(limit));
});
