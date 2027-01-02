import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as UsageLimitRecoveryWorker from "../../src/orchestration-v2/UsageLimitRecoveryWorker.ts";
import * as Scheduler from "../../src/scheduling/Scheduler.ts";
import * as ServerSettings from "../../src/serverSettings.ts";
import * as T4LedgerTestkit from "../../src/t4/T4Ledger.testkit.ts";
import { Story } from "./Story.ts";

/** One sweep of the usage-limit recovery against the story's server, as the scheduler runs it. */
export const limitSweep = (settings: ServerSettings.ServerSettingsService["Service"]) =>
  Story.server(
    "usage-limit recovery sweep",
    Effect.gen(function* () {
      let run: Effect.Effect<void> = Effect.void;
      yield* Layer.build(
        UsageLimitRecoveryWorker.layer.pipe(
          Layer.provide(
            Layer.succeed(Scheduler.Scheduler, {
              register: Effect.fnUntraced(function* <E, R>(
                _name: string,
                work: Effect.Effect<void, E, R>,
              ) {
                const context = yield* Effect.context<R>();
                run = work.pipe(Effect.provideContext(context), Effect.orDie);
              }),
            }),
          ),
          Layer.provide(Layer.succeed(ServerSettings.ServerSettingsService, settings)),
          Layer.provide(T4LedgerTestkit.layerMemory),
        ),
      );
      yield* run;
    }).pipe(Effect.scoped),
  );
