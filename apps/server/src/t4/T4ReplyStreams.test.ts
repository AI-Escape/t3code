// oxlint-disable effecttsgo/node-builtin-import -- tests write temporary config and sentinel files in temp folders.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";

import { useLauncher } from "./launchProcess.testkit.ts";
import * as T4ReplyStreams from "./T4ReplyStreams.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Store from "./T4Store.ts";

interface FakeProcess {
  readonly command: string;
  readonly env: NodeJS.ProcessEnv;
  readonly pid: number;
  readonly kills: Array<NodeJS.Signals>;
  readonly emitStdout: (chunk: string) => void;
  readonly emitStderr: (chunk: string) => void;
  readonly emitExit: (code: number | null, signal?: NodeJS.Signals | null) => void;
}

const makeFakeSpawner = (options?: { readonly autoExitOnSigterm?: boolean }) => {
  const autoExit = options?.autoExitOnSigterm ?? true;
  const spawned: Array<FakeProcess> = [];
  let nextPid = 41_000;

  const spawner: T4ReplyStreams.StreamSpawner = {
    spawn: (command, env) => {
      const pid = nextPid++;
      const kills: Array<NodeJS.Signals> = [];
      const stdoutListeners: Array<(chunk: string) => void> = [];
      const stderrListeners: Array<(chunk: string) => void> = [];
      const exitListeners: Array<(code: number | null, signal: NodeJS.Signals | null) => void> = [];
      const errorListeners: Array<(err: Error) => void> = [];
      let exited = false;

      const emitExit = (code: number | null, signal: NodeJS.Signals | null = null) => {
        if (exited) return;
        exited = true;
        for (const fn of exitListeners) fn(code, signal);
      };

      const record: FakeProcess = {
        command,
        env,
        pid,
        kills,
        emitStdout: (chunk) => {
          for (const fn of stdoutListeners) fn(chunk);
        },
        emitStderr: (chunk) => {
          for (const fn of stderrListeners) fn(chunk);
        },
        emitExit,
      };
      spawned.push(record);

      return {
        pid,
        onStdout: (fn) => stdoutListeners.push(fn),
        onStderr: (fn) => stderrListeners.push(fn),
        onExit: (fn) => exitListeners.push(fn),
        onError: (fn) => errorListeners.push(fn),
        kill: (signal) => {
          kills.push(signal);
          if (signal === "SIGKILL" || (autoExit && signal === "SIGTERM")) {
            emitExit(null, signal);
          }
        },
      };
    },
  };

  return { spawner, spawned };
};

const makeTempDir = () =>
  Effect.acquireRelease(
    Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-reply-streams-"))),
    (dir) =>
      Effect.sync(() => {
        NodeFS.rmSync(dir, { recursive: true, force: true });
      }),
  );

const writeJson = (filePath: string, value: unknown) => {
  NodeFS.writeFileSync(filePath, JSON.stringify(value, null, 2), "utf8");
};

const oneSubscribedWatch = [{ events: [{ kind: "chat", key: "USA-3097" }] }] as const;

const makeStoreLayer = () =>
  T4Store.layer.pipe(
    Layer.provide(T4Sql.layerMemory),
    Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  );

const isPidAlive = (pid: number): boolean => {
  try {
    process.kill(pid, 0);
  } catch {
    return false;
  }
  // In Linux containers, a terminated child reparented under PID 1 may linger briefly as a zombie (Z).
  try {
    const stat = NodeFS.readFileSync(`/proc/${pid}/stat`, "utf8");
    const state = stat.slice(stat.lastIndexOf(")") + 2, stat.lastIndexOf(")") + 3);
    if (state === "Z") return false;
  } catch {
    return false;
  }
  return true;
};

describe("T4ReplyStreams (AI-655)", () => {
  const { startedHere } = useLauncher();

  it.effect(
    "filters streams strictly by active client (T4_CLIENT and T4_LABEL) and merges config files by name",
    () =>
      Effect.gen(function* () {
        const dir = yield* makeTempDir();
        const defaultsFile = NodePath.join(dir, "defaults.json");
        const clientFile = NodePath.join(dir, "client.json");
        writeJson(defaultsFile, {
          streams: [
            {
              name: "usars-events",
              clients: ["usa-rs"],
              command: "usars events --default",
            },
          ],
        });
        writeJson(clientFile, {
          streams: [
            {
              name: "usars-events",
              clients: ["usa-rs"],
              command: "usars events --override",
              fallbackAfterSeconds: 90,
            },
          ],
        });

        for (const env of [
          { T4_CLIENT: "real-time" },
          { T4_CLIENT: "zappy" },
          { T4_LABEL: "t4-ai-escape" },
          {},
        ]) {
          const fake = makeFakeSpawner();
          const layer = T4ReplyStreams.layerWithOptions({
            configPaths: [defaultsFile, clientFile],
            env,
            spawner: fake.spawner,
            secretsDir: dir,
          }).pipe(Layer.provide(makeStoreLayer()));
          yield* T4ReplyStreams.T4ReplyStreams.pipe(
            Effect.flatMap((s) =>
              Effect.gen(function* () {
                yield* s.sync(oneSubscribedWatch);
                expect(yield* s.status).toEqual([]);
                expect(fake.spawned).toHaveLength(0);
              }),
            ),
            Effect.provide(layer),
          );
        }

        // Matches via T4_LABEL="t4-usa-rs" and takes client override by name.
        const fake = makeFakeSpawner();
        const layer = T4ReplyStreams.layerWithOptions({
          configPaths: [defaultsFile, clientFile],
          env: { T4_LABEL: "t4-usa-rs" },
          spawner: fake.spawner,
          secretsDir: dir,
        }).pipe(Layer.provide(makeStoreLayer()));
        yield* T4ReplyStreams.T4ReplyStreams.pipe(
          Effect.flatMap((s) =>
            Effect.gen(function* () {
              // Lazy: not started until a subscribed watch exists.
              expect(fake.spawned).toHaveLength(0);
              yield* s.sync([]);
              expect(fake.spawned).toHaveLength(0);

              yield* s.sync(oneSubscribedWatch);
              expect(fake.spawned).toHaveLength(1);
              expect(fake.spawned[0]!.command).toBe("exec usars events --override");
              const [st] = yield* s.status;
              expect(st).toMatchObject({
                name: "usars-events",
                command: "usars events --override",
                running: true,
                subscribedWatchCount: 1,
              });
            }),
          ),
          Effect.provide(layer),
        );
      }),
  );

  it.effect(
    "never persists id 0, advances numeric lastEventId monotonically, dedupes overlap replays, and dispatches unseen lower IDs",
    () =>
      Effect.gen(function* () {
        const dir = yield* makeTempDir();
        const cfgFile = NodePath.join(dir, "streams.json");
        writeJson(cfgFile, {
          streams: [{ name: "usars-events", clients: ["usa-rs"], command: "usars events" }],
        });
        const fake = makeFakeSpawner();
        const received: Array<{ kind: string; key: string; id: string | null }> = [];
        const resets: Array<string> = [];

        const storeLayer = makeStoreLayer();
        const layer = T4ReplyStreams.layerWithOptions({
          configPaths: [cfgFile],
          env: { T4_CLIENT: "usa-rs" },
          spawner: fake.spawner,
          secretsDir: dir,
        }).pipe(Layer.provideMerge(storeLayer));

        yield* TestClock.setTime(Date.parse("2026-12-23T20:00:00Z"));
        yield* Effect.gen(function* () {
          const s = yield* T4ReplyStreams.T4ReplyStreams;
          const store = yield* T4Store.T4Store;
          yield* s.setHandlers({
            onEvent: (ev) => Effect.sync(() => void received.push(ev)),
            onReset: (reason) => Effect.sync(() => void resets.push(reason)),
          });
          yield* s.sync(oneSubscribedWatch);
          const proc = fake.spawned[0]!;

          // ready with id: 0 must NOT persist "0", and cold start triggers cold_ready catch-up.
          proc.emitStdout('{"id":0,"kind":"ready"}\n');
          yield* s.drain;
          expect(yield* store.meta("reply-event-stream-state")).toBeUndefined();
          expect(resets).toEqual(["cold_ready"]);
          expect((yield* s.status)[0]!.connected).toBe(true);

          // Malformed JSON and oversized lines are ignored without crashing.
          proc.emitStdout("not-json\n");
          proc.emitStdout(`{"kind":"chat","key":"${"x".repeat(70_000)}"}\n`);
          proc.emitStdout('{"id":"bad;rm -rf /","kind":"chat","key":"USA-1"}\n');
          yield* s.drain;
          // Event with invalid id still dispatches with id=null, never persists bad id.
          expect(received).toEqual([{ kind: "chat", key: "USA-1", id: null }]);
          expect(yield* store.meta("reply-event-stream-state")).toBeUndefined();

          // Normal monotonic events.
          proc.emitStdout('{"id":8123,"kind":"chat","key":"USA-3097"}\n');
          proc.emitStdout('{"id":8125,"kind":"chat","key":"USA-3098"}\n');
          // Duplicate ID (e.g. 10-min reconnect OVERLAP replay) is ignored.
          proc.emitStdout('{"id":8123,"kind":"chat","key":"USA-3097"}\n');
          // Unseen out-of-order lower ID STILL dispatches, while cursor stays at 8125.
          proc.emitStdout('{"id":8124,"kind":"chat","key":"USA-3099"}\n');
          yield* s.drain;

          expect(received.map((r) => `${r.id}:${r.key}`)).toEqual([
            "null:USA-1",
            "8123:USA-3097",
            "8125:USA-3098",
            "8124:USA-3099",
          ]);
          const [st] = yield* s.status;
          expect(st!.lastEventId).toBe("8125");
          expect(st!.eventsReceived).toBe(4);
          const persisted = JSON.parse((yield* store.meta("reply-event-stream-state"))!);
          expect(persisted["usars-events"].lastEventId).toBe("8125");

          // Restart passes --after 8125.
          const restarted = yield* s.restart;
          expect(restarted.restarted).toBe(true);
          expect(fake.spawned).toHaveLength(2);
          expect(fake.spawned[1]!.command).toBe("exec usars events --after 8125");
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "applies crash backoff (2s->5s->15s->30s->60s), resets after 60s healthy uptime, and backs off unsupported exits to 10m",
    () =>
      Effect.gen(function* () {
        const dir = yield* makeTempDir();
        const cfgFile = NodePath.join(dir, "streams.json");
        const sentinel = NodePath.join(dir, ".current");
        NodeFS.writeFileSync(sentinel, "v1", "utf8");
        writeJson(cfgFile, {
          streams: [
            {
              name: "usars-events",
              clients: ["usa-rs"],
              command: "usars events",
              restartOnChange: [sentinel],
            },
          ],
        });
        const fake = makeFakeSpawner();
        const layer = T4ReplyStreams.layerWithOptions({
          configPaths: [cfgFile],
          env: { T4_CLIENT: "usa-rs" },
          spawner: fake.spawner,
          secretsDir: dir,
        }).pipe(Layer.provide(makeStoreLayer()));

        yield* TestClock.setTime(Date.parse("2026-12-23T20:00:00Z"));
        yield* T4ReplyStreams.T4ReplyStreams.pipe(
          Effect.flatMap((s) =>
            Effect.gen(function* () {
              yield* s.sync(oneSubscribedWatch);
              expect(fake.spawned).toHaveLength(1);

              // Crash backoff sequence: 2s -> 5s -> 15s -> 30s -> 60s.
              const expectedDelays = [2, 5, 15, 30, 60];
              for (const sec of expectedDelays) {
                const countBefore = fake.spawned.length;
                fake.spawned.at(-1)!.emitExit(1);
                yield* s.drain;
                yield* TestClock.adjust(`${sec - 1} seconds`);
                yield* s.drain;
                expect(fake.spawned).toHaveLength(countBefore);
                yield* TestClock.adjust("1 seconds");
                yield* s.drain;
                expect(fake.spawned).toHaveLength(countBefore + 1);
              }

              // Connect cleanly and stay healthy for 60s -> backoff resets to 2s.
              fake.spawned.at(-1)!.emitStdout('{"type":"ready"}\n');
              yield* s.drain;
              yield* TestClock.adjust("60 seconds");
              const countBeforeHealthyCrash = fake.spawned.length;
              fake.spawned.at(-1)!.emitExit(1);
              yield* s.drain;
              yield* TestClock.adjust("2 seconds");
              yield* s.drain;
              expect(fake.spawned).toHaveLength(countBeforeHealthyCrash + 1);

              // Exit code 2 before ready/event -> 10m unsupported backoff.
              const countBeforeUnsupported = fake.spawned.length;
              fake.spawned.at(-1)!.emitExit(2);
              yield* s.drain;
              expect(
                s.isHealthyForFallback(yield* Effect.clockWith((c) => c.currentTimeMillis)),
              ).toBe(false);
              yield* TestClock.adjust("9 minutes");
              yield* s.drain;
              expect(fake.spawned).toHaveLength(countBeforeUnsupported);

              // Updating restartOnChange sentinel resets unsupported backoff immediately on next sync.
              NodeFS.writeFileSync(sentinel, "v2", "utf8");
              yield* s.sync(oneSubscribedWatch);
              expect(fake.spawned).toHaveLength(countBeforeUnsupported + 1);

              // Control line `unsupported` also triggers 10m backoff and kills child.
              const unsupportedProc = fake.spawned.at(-1)!;
              unsupportedProc.emitStdout('{"kind":"unsupported","reason":"not enabled"}\n');
              yield* s.drain;
              expect(unsupportedProc.kills).toContain("SIGTERM");
              yield* TestClock.adjust("9 minutes");
              yield* s.drain;
              expect(fake.spawned).toHaveLength(countBeforeUnsupported + 1);
              yield* TestClock.adjust("1 minute");
              yield* s.drain;
              expect(fake.spawned).toHaveLength(countBeforeUnsupported + 2);

              // Recovering from unsupported backoff via `reset` clears unsupportedBackoff and fallbackActive.
              fake.spawned.at(-1)!.emitStdout('{"id":9500,"kind":"reset"}\n');
              yield* s.drain;
              expect(
                s.isHealthyForFallback(yield* Effect.clockWith((c) => c.currentTimeMillis)),
              ).toBe(true);
              expect((yield* s.status)[0]!.fallbackActive).toBe(false);

              // Trigger unsupported again, respawn after 10m, and recover via `status` { connected: true }.
              fake.spawned.at(-1)!.emitStdout('{"kind":"unsupported"}\n');
              yield* s.drain;
              yield* TestClock.adjust("10 minutes");
              yield* s.drain;
              fake.spawned.at(-1)!.emitStdout('{"type":"status","connected":true}\n');
              yield* s.drain;
              expect(
                s.isHealthyForFallback(yield* Effect.clockWith((c) => c.currentTimeMillis)),
              ).toBe(true);
              expect((yield* s.status)[0]!.fallbackActive).toBe(false);
              // Because status connected:true marked seenReadyOrEvent, a subsequent exit(2) uses normal 2s backoff.
              const countAfterStatus = fake.spawned.length;
              fake.spawned.at(-1)!.emitExit(2);
              yield* s.drain;
              yield* TestClock.adjust("2 seconds");
              yield* s.drain;
              expect(fake.spawned).toHaveLength(countAfterStatus + 1);
            }),
          ),
          Effect.provide(layer),
        );
      }),
  );

  it.effect(
    "restarts on heartbeat timeout (with 5s SIGKILL fallback), secrets gen rotation, config edits, stops after 60s idle, and kills on shutdown",
    () =>
      Effect.gen(function* () {
        const dir = yield* makeTempDir();
        const cfgFile = NodePath.join(dir, "streams.json");
        const secretsDir = NodePath.join(dir, "secrets");
        NodeFS.mkdirSync(secretsDir);
        const genFile = NodePath.join(secretsDir, "gen");
        NodeFS.writeFileSync(genFile, "1", "utf8");
        writeJson(cfgFile, {
          streams: [
            {
              name: "usars-events",
              clients: ["usa-rs"],
              command: "usars events",
              heartbeatTimeoutSeconds: 180,
            },
          ],
        });
        // Simulate a stubborn child that ignores SIGTERM so SIGKILL fallback is exercised.
        const fake = makeFakeSpawner({ autoExitOnSigterm: false });
        const layer = T4ReplyStreams.layerWithOptions({
          configPaths: [cfgFile],
          env: { T4_CLIENT: "usa-rs" },
          spawner: fake.spawner,
          secretsDir,
        }).pipe(Layer.provide(makeStoreLayer()));

        yield* TestClock.setTime(Date.parse("2026-12-23T20:00:00Z"));
        const scope = yield* Scope.make();
        const ctx = yield* Layer.buildWithScope(layer, scope);
        const s = Context.get(ctx, T4ReplyStreams.T4ReplyStreams);

        yield* s.sync(oneSubscribedWatch);
        expect(fake.spawned).toHaveLength(1);
        fake.spawned[0]!.emitStdout('{"kind":"ready"}\n');
        yield* s.drain;

        // Heartbeat keeps stream alive past 180s.
        yield* TestClock.adjust("100 seconds");
        fake.spawned[0]!.emitStdout('{"type":"heartbeat"}\n');
        yield* s.drain;
        yield* TestClock.adjust("100 seconds");
        yield* s.sync(oneSubscribedWatch);
        expect(fake.spawned).toHaveLength(1);

        // No stdout for 180s -> heartbeat timeout kills & respawns, and stubborn child gets SIGKILL after 5s.
        yield* TestClock.adjust("80 seconds");
        yield* s.sync(oneSubscribedWatch);
        expect(fake.spawned).toHaveLength(2);
        expect(fake.spawned[0]!.kills).toEqual(["SIGTERM"]);
        yield* TestClock.adjust("5 seconds");
        expect(fake.spawned[0]!.kills).toEqual(["SIGTERM", "SIGKILL"]);

        // Secrets gen rotation restarts stream cleanly.
        NodeFS.writeFileSync(genFile, "2", "utf8");
        yield* s.sync(oneSubscribedWatch);
        expect(fake.spawned).toHaveLength(3);
        expect(fake.spawned[1]!.kills).toEqual(["SIGTERM"]);

        // Config file edit restarts stream cleanly with new command.
        writeJson(cfgFile, {
          streams: [
            {
              name: "usars-events",
              clients: ["usa-rs"],
              command: "usars events --v2",
              heartbeatTimeoutSeconds: 180,
            },
          ],
        });
        // Ensure distinct mtime in case filesystem timestamp granularity matches the prior write.
        const futureSec = (NodeFS.statSync(cfgFile).mtimeMs + 5_000) / 1_000;
        NodeFS.utimesSync(cfgFile, futureSec, futureSec);
        yield* s.sync(oneSubscribedWatch);
        expect(fake.spawned).toHaveLength(4);
        expect(fake.spawned[3]!.command).toBe("exec usars events --v2");

        // 0 subscribed watches for <= 60s keeps stream alive; > 60s stops cleanly.
        yield* s.sync([]);
        yield* TestClock.adjust("60 seconds");
        yield* s.sync([]);
        expect(fake.spawned[3]!.kills).toEqual([]);
        yield* TestClock.adjust("1 second");
        yield* s.sync([]);
        expect(fake.spawned[3]!.kills).toEqual(["SIGTERM"]);

        // Spawn again and close scope (server shutdown) -> SIGTERM sent cleanly.
        yield* s.sync(oneSubscribedWatch);
        expect(fake.spawned).toHaveLength(5);
        yield* Scope.close(scope, Exit.void);
        expect(fake.spawned[4]!.kills).toEqual(["SIGTERM"]);
      }),
  );

  it.effect(
    "supports T4_REPLY_STREAMS_FILE env override, status connected false/true control lines, and symlink restartOnChange",
    () =>
      Effect.gen(function* () {
        const dir = yield* makeTempDir();
        const cfgFile = NodePath.join(dir, "custom.json");
        const v1 = NodePath.join(dir, "v1");
        const v2 = NodePath.join(dir, "v2");
        const currentLink = NodePath.join(dir, ".current");
        NodeFS.mkdirSync(v1);
        NodeFS.mkdirSync(v2);
        NodeFS.symlinkSync(v1, currentLink);
        writeJson(cfgFile, {
          streams: [
            {
              name: "usars-events",
              clients: ["usa-rs"],
              command: "usars events",
              restartOnChange: [currentLink],
            },
          ],
        });
        const fake = makeFakeSpawner();
        const layer = T4ReplyStreams.layerWithOptions({
          env: { T4_CLIENT: "usa-rs", T4_REPLY_STREAMS_FILE: cfgFile },
          spawner: fake.spawner,
          secretsDir: dir,
        }).pipe(Layer.provide(makeStoreLayer()));

        yield* TestClock.setTime(Date.parse("2026-12-23T20:00:00Z"));
        yield* T4ReplyStreams.T4ReplyStreams.pipe(
          Effect.flatMap((s) =>
            Effect.gen(function* () {
              yield* s.sync(oneSubscribedWatch);
              expect(fake.spawned).toHaveLength(1);
              fake.spawned[0]!.emitStdout('{"type":"status","connected":true}\n');
              yield* s.drain;
              expect((yield* s.status)[0]!.connected).toBe(true);

              // Explicit disconnect is NOT cleared by a plain heartbeat until status connected:true or event.
              fake.spawned[0]!.emitStdout('{"type":"status","connected":false}\n');
              fake.spawned[0]!.emitStdout('{"kind":"heartbeat"}\n');
              yield* s.drain;
              expect((yield* s.status)[0]!.connected).toBe(false);

              fake.spawned[0]!.emitStdout('{"type":"status","connected":true}\n');
              yield* s.drain;
              expect((yield* s.status)[0]!.connected).toBe(true);

              // Swapping symlink target triggers clean restart.
              NodeFS.unlinkSync(currentLink);
              NodeFS.symlinkSync(v2, currentLink);
              yield* s.sync(oneSubscribedWatch);
              expect(fake.spawned).toHaveLength(2);
              expect(fake.spawned[0]!.kills).toEqual(["SIGTERM"]);
            }),
          ),
          Effect.provide(layer),
        );
      }),
  );

  it.live("kills the entire detached process group on scope shutdown", () =>
    Effect.gen(function* () {
      const dir = yield* makeTempDir();
      const cfgFile = NodePath.join(dir, "streams.json");
      const childPidFile = NodePath.join(dir, "grandchild.pid");
      // Spawn a background sleep inside the stream's process group and print ready once its pid is written.
      writeJson(cfgFile, {
        streams: [
          {
            name: "pg-test",
            clients: ["usa-rs"],
            command: `bash -c 'sleep 30 & echo $! > "${childPidFile}"; echo "{\\"kind\\":\\"ready\\"}"; wait'`,
            afterFlag: "",
          },
        ],
      });
      const layer = T4ReplyStreams.layerWithOptions({
        configPaths: [cfgFile],
        env: { T4_CLIENT: "usa-rs" },
        secretsDir: dir,
      }).pipe(Layer.provide(makeStoreLayer()));

      const readyDeferred = yield* Deferred.make<void>();

      const scope = yield* Scope.make();
      const ctx = yield* Layer.buildWithScope(layer, scope);
      const s = Context.get(ctx, T4ReplyStreams.T4ReplyStreams);
      yield* s.setHandlers({
        onEvent: () => Effect.void,
        onReset: () => Deferred.succeed(readyDeferred, undefined).pipe(Effect.asVoid),
      });
      yield* s.sync(oneSubscribedWatch);
      yield* Deferred.await(readyDeferred);

      const grandchildPid = Number(NodeFS.readFileSync(childPidFile, "utf8").trim());
      expect(Number.isInteger(grandchildPid) && grandchildPid > 0).toBe(true);
      expect(startedHere(childPidFile)).toEqual([]);

      // Closing the scope sends SIGTERM to -child.pid, killing both bash and its grandchild sleep.
      yield* Scope.close(scope, Exit.void);

      yield* Effect.promise(() => expect.poll(() => isPidAlive(grandchildPid)).toBe(false));
    }),
  );
});
