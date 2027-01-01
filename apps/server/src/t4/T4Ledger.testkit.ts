import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Layer from "effect/Layer";

import * as T4Config from "./T4Config.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Store from "./T4Store.ts";

/** The real ledger on an empty in-memory t4 database, over the test's own threads. */
export const layerMemory = T4Ledger.layer.pipe(
  Layer.provide(T4Store.layer.pipe(Layer.provide(T4Sql.layerMemory))),
  Layer.provide(Layer.succeed(T4Config.T4ServerConfig, T4Config.defaultT4ServerConfig)),
  Layer.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
);
