// oxlint-disable effecttsgo/node-builtin-import -- plain promise code reads the streams of the process it starts.
// oxlint-disable effecttsgo/global-timers -- the command's own time limit, inside a plain Promise.
/**
 * t4 fork (AI-827): process starts from t4's promise code. The kernel copies and locks T3's whole
 * memory map for a start from any of its threads, a worker's too, so these go through T3's process
 * launcher, a small process of its own.
 */
import type * as NodeStream from "node:stream";

import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as LaunchedChild from "../process/launchedChild.ts";

let launch: LaunchedChild.Spawn = LaunchedChild.spawnNative;

/** `LaunchedChild` stops at "exit"; "close" follows once all output was read, so read every pipe. */
const withClose = (child: ReturnType<LaunchedChild.Spawn>, detached: boolean | undefined) => {
  const outputs = [child.stdout, child.stderr].filter((stream) => stream !== null);
  let open = outputs.length + 1;
  const closed = () => {
    if (--open === 0) child.emit("close", child.exitCode, child.signalCode);
  };
  for (const output of outputs) output.once("close", closed);
  child.once("exit", () => {
    // Also what a launcher that died reports for commands it left running, so make it true.
    if (child.signalCode === "SIGKILL" && child.pid !== undefined) {
      try {
        process.kill(detached ? -child.pid : child.pid, "SIGKILL");
      } catch {
        // It had ended.
      }
    }
    closed();
  });
  child.once("error", closed);
  return child;
};

/** Sends every later `spawn` through the server's launcher. */
export const layer = Layer.effectDiscard(
  Effect.acquireRelease(
    Effect.map(ChildProcessSpawner.ChildProcessSpawner, (spawner) => {
      const viaLauncher = LaunchedChild.makeLaunch(
        // Unreferenced, or T3's shutdown would wait for these processes to end.
        ChildProcessSpawner.make((command) =>
          Effect.tap(spawner.spawn(command), (child) => child.unref),
        ),
      );
      launch = (command, args, options) =>
        withClose(viaLauncher(command, args, options), options.detached);
    }),
    () =>
      Effect.sync(() => {
        launch = LaunchedChild.spawnNative;
      }),
  ),
);

type Stdio = "pipe" | "ignore";

/** `child_process.spawn`; `pid` is set once "spawn" fires. */
export const spawn = <const Fds extends readonly [Stdio, Stdio, Stdio]>(
  command: string,
  args: ReadonlyArray<string>,
  options: Omit<LaunchedChild.LaunchOptions, "stdio"> & { readonly stdio: Fds },
) =>
  launch(command, args, options) as ReturnType<LaunchedChild.Spawn> & {
    readonly stdin: Fds[0] extends "pipe" ? NodeStream.Writable : null;
    readonly stdout: Fds[1] extends "pipe" ? NodeStream.Readable : null;
    readonly stderr: Fds[2] extends "pipe" ? NodeStream.Readable : null;
  };

/**
 * `child_process.execFile`. Rejects when the command could not start or wrote more than `maxBytes`;
 * every other end resolves, with a null code when a signal ended it.
 */
export const execFile = (
  command: string,
  args: ReadonlyArray<string>,
  options: {
    readonly timeoutMs: number;
    readonly maxBytes: number;
    readonly env?: NodeJS.ProcessEnv | undefined;
  },
) =>
  new Promise<{
    readonly code: number | null;
    readonly signal: NodeJS.Signals | null;
    readonly stdout: Buffer;
    readonly stderr: Buffer;
  }>((resolve, reject) => {
    const child = spawn(command, args, { env: options.env, stdio: ["pipe", "pipe", "pipe"] });
    let tooLarge: Error | undefined;
    const stop = () => {
      child.stdout.destroy();
      child.stderr.destroy();
      child.kill();
    };
    const timer = setTimeout(stop, options.timeoutMs);
    const collect = (name: "stdout" | "stderr") => {
      const chunks: Array<Buffer> = [];
      let bytes = 0;
      child[name].on("data", (chunk: Buffer) => {
        bytes += chunk.byteLength;
        if (bytes <= options.maxBytes) {
          chunks.push(chunk);
          return;
        }
        tooLarge ??= new Error(`${command} wrote more than ${options.maxBytes} bytes to ${name}`);
        stop();
      });
      return chunks;
    };
    const stdout = collect("stdout");
    const stderr = collect("stderr");
    child.on("error", (error: Error) => {
      clearTimeout(timer);
      reject(error);
    });
    child.on("close", (code: number | null, signal: NodeJS.Signals | null) => {
      clearTimeout(timer);
      if (tooLarge !== undefined) reject(tooLarge);
      else {
        resolve({ code, signal, stdout: Buffer.concat(stdout), stderr: Buffer.concat(stderr) });
      }
    });
  });
