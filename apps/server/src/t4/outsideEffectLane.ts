import * as Context from "effect/Context";
import type * as Effect from "effect/Effect";

/**
 * t4 fork (AI-844): runs a wait for a Session Box without one of the effect worker's places. A turn
 * start, a rewind or a save that only waits would otherwise keep work that could run from starting.
 */
export const OutsideEffectLane = Context.Reference<
  <A, E, R>(wait: Effect.Effect<A, E, R>) => Effect.Effect<A, E, R>
>("t4/OutsideEffectLane", { defaultValue: () => (wait) => wait });
