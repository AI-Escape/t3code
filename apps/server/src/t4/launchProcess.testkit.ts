// oxlint-disable effecttsgo/node-builtin-import -- Node reports the processes a thread starts on a diagnostics channel.
import type * as NodeChildProcess from "node:child_process";
import * as NodeDiagnosticsChannel from "node:diagnostics_channel";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { afterAll, beforeAll } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";

import * as ProcessLauncher from "../process/ProcessLauncher.ts";
import * as LaunchProcess from "./launchProcess.ts";

/** Gives this test file the launcher the server has, and tells what the test's own thread started. */
export const useLauncher = () => {
  const runtime = ManagedRuntime.make(
    LaunchProcess.layer.pipe(
      Layer.provideMerge(ProcessLauncher.layerServer),
      Layer.provide(NodeServices.layer),
    ),
  );
  const started: Array<NodeChildProcess.ChildProcess> = [];
  const onStart = (message: unknown) => {
    started.push((message as { readonly process: NodeChildProcess.ChildProcess }).process);
  };
  beforeAll(async () => {
    await runtime.context();
    NodeDiagnosticsChannel.subscribe("child_process", onStart);
  });
  afterAll(async () => {
    NodeDiagnosticsChannel.unsubscribe("child_process", onStart);
    await runtime.dispose();
  });
  return {
    /** Commands with `text` in an argument that this thread started, as T3's main thread would. */
    startedHere: (text: string) =>
      started.map((child) => child.spawnargs).filter((args) => args.some((a) => a.includes(text))),
    launcherPid: () =>
      runtime.runPromise(
        Effect.flatMap(ProcessLauncher.ProcessLauncher, (launcher) => launcher.currentPid),
      ),
  };
};
