import type * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import * as ToolWork from "./toolWork.ts";

/** t4 fork: waits for `effect` at most `limit`, then lets it go on in the background and answers none. */
export const waitAtMost = Effect.fn("waitAtMost")(function* <A, E, R>(
  effect: Effect.Effect<A, E, R>,
  limit: Duration.Input,
) {
  const work = yield* ToolWork.start(effect);
  const ended = yield* work.ended(limit);
  return Option.isNone(ended) ? Option.none<A>() : Option.some(yield* ended.value);
});
