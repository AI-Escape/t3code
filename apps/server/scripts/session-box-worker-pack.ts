// oxlint-disable effecttsgo/node-builtin-import -- bundler script, run on its own.
/**
 * t4 fork (AI-823): packs T3 code that runs on a Session Box, one file per worker. A box has no
 * node_modules and no sibling chunks, so this cannot share the server's own pack.
 * `node scripts/session-box-worker-pack.ts <outDir> <worker>...`, by the build and by a server run
 * from source.
 */
import * as NodePath from "node:path";

import { build } from "vite-plus/pack";

const [outDir, ...workers] = process.argv.slice(2);

await Promise.all(
  workers.map((worker) =>
    build({
      config: false,
      cwd: NodePath.join(import.meta.dirname, ".."),
      entry: [`src/t4/remote/session-box-${worker}-worker.ts`],
      outDir: NodePath.resolve(outDir!),
      // The server's own files are in there too.
      clean: false,
      platform: "node",
      // The Node of the boxes.
      target: "node22",
      minify: true,
      dts: false,
      outputOptions: { codeSplitting: false },
      deps: { alwaysBundle: (id: string) => !id.startsWith("node:"), onlyBundle: false },
      logLevel: "error",
    }),
  ),
);
