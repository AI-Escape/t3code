/**
 * t4 fork: every t4 service, for the server to provide once.
 */
import * as Layer from "effect/Layer";

import * as AntigravityDatabases from "./antigravityDatabases.ts";
import * as AntigravityUsageThread from "./antigravityUsageThread.ts";
import * as LaunchProcess from "./launchProcess.ts";
import * as T4PlanBriefGate from "./planBriefGate.ts";
import * as T4Config from "./T4Config.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4ReplyStreams from "./T4ReplyStreams.ts";
import * as T4ReplyWatch from "./T4ReplyWatch.ts";
import * as T4RunWatch from "./T4RunWatch.ts";
import * as T4Settle from "./T4Settle.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Store from "./T4Store.ts";
import * as T4SessionBoxManager from "./remote/T4SessionBoxManager.ts";
import * as T4SessionBoxStore from "./remote/T4SessionBoxStore.ts";

// T4Store and T4SessionBoxStore share t4's own database; nothing else sees that SqlClient.
export const layerStore = T4Store.layer.pipe(Layer.provide(T4Sql.layer));

/** For the server alone: everything below it uses `T4PlanBriefGate.layer`, which is then this one. */
export const layerPlanBriefHold = T4PlanBriefGate.layer.pipe(Layer.provide(layerStore));

// t4 fork (AI-770): memoized Session Box persistence + manager sharing t4.sqlite.
const layerSessionBoxStore = T4SessionBoxStore.layer.pipe(Layer.provide(T4Sql.layer));
export const layerSessionBoxes = T4SessionBoxManager.layer.pipe(
  Layer.provideMerge(layerSessionBoxStore),
  Layer.provideMerge(LaunchProcess.layer),
);

export const layer = Layer.mergeAll(T4Settle.layer, T4RunWatch.layer, T4ReplyWatch.layer).pipe(
  Layer.provideMerge(T4ReplyStreams.layer),
  Layer.provideMerge(T4Delivery.layer),
  Layer.provideMerge(T4Ledger.layer),
  Layer.provideMerge(layerStore),
  Layer.provideMerge(layerSessionBoxes),
  Layer.provideMerge(T4Config.layer),
  Layer.provideMerge(AntigravityDatabases.layer),
  Layer.provideMerge(AntigravityUsageThread.layer),
);
