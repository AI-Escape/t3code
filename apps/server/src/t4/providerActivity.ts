/**
 * t4 fork (AI-165): when a thread's provider events last reached each handoff - `received` from
 * the process, `pumped` to the run's subscribers, `read` by the run - so the stall guard can tell
 * a quiet agent from a record that stopped updating, and log where events were held.
 */
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";

export type ProviderActivityStage = "received" | "pumped" | "read";

export interface ProviderActivity {
  /** Epoch milliseconds of the latest stamp per stage. */
  readonly received?: number;
  readonly pumped?: number;
  readonly read?: number;
  /** The type of the last frame received, e.g. Claude's `assistant`, `system` or `result`. */
  readonly lastFrameType?: string;
}

const activity = new Map<string, ProviderActivity>();

/** Stamps a stage for the thread; `frameType` goes with `received`. */
export const touch = (threadId: string, stage: ProviderActivityStage, frameType?: string) =>
  Clock.currentTimeMillis.pipe(
    Effect.map((at) => {
      const current = activity.get(threadId) ?? {};
      activity.set(threadId, {
        ...current,
        [stage]: at,
        ...(frameType === undefined ? {} : { lastFrameType: frameType }),
      });
    }),
  );

/** What reached each stage for the thread since this server started, if anything. */
export const of = (threadId: string): ProviderActivity | undefined => activity.get(threadId);
