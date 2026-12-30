import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as TestClock from "effect/testing/TestClock";

import { T4SessionBoxError, T4SessionBoxManager } from "../../t4/remote/T4SessionBoxManager.ts";
import type { T4SessionBoxRow } from "../../t4/remote/T4SessionBoxStore.ts";
import { claudeTaskOutputRoot, tailClaudeTaskOutput } from "./ClaudeTaskOutputTail.ts";

const SESSION_ID = "0c91bb28-9e89-4889-bd22-3de9880233d3";
const TASK_ID = "bk6xreeye";

const makeTaskFile = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const root = yield* fileSystem.makeTempDirectoryScoped({ prefix: "claude-task-output-" });
  const tasks = path.join(root, "-private-tmp-project", SESSION_ID, "tasks");
  return { root, tasks, file: path.join(tasks, `${TASK_ID}.output`) };
});

const makeSessionBoxRow = (
  boxId: string,
  threadId: string,
  state: T4SessionBoxRow["state"],
): T4SessionBoxRow => ({
  boxId,
  threadId,
  projectId: "project-1",
  worktreePath: "/work/project",
  branch: "main",
  instanceId: "i-1234",
  privateIp: "10.0.0.10",
  directEndpoint: null,
  az: "us-east-1a",
  instanceType: "r8i.large",
  pricingMode: "spot-first",
  state,
  lastActiveAt: "2026-12-30T00:00:00.000Z",
  stoppedAt: null,
  hibernatedAt: null,
  terminatedAt: null,
  snapshotPath: null,
  snapshotSha256: null,
  snapshotCreatedAt: null,
  cachedGitStatusJson: null,
  preferredPortLo: null,
  error: null,
  createdAt: "2026-12-30T00:00:00.000Z",
  updatedAt: "2026-12-30T00:00:00.000Z",
});

// TestClock cannot interleave with real filesystem I/O; tests that wait on a poll use the live clock.
describe("tailClaudeTaskOutput", () => {
  it.live("follows a file that appears after the task starts, across split characters", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const { root, tasks, file } = yield* makeTaskFile;
        const chunks = yield* Queue.unbounded<string>();
        yield* tailClaudeTaskOutput({
          root,
          sessionId: SESSION_ID,
          taskId: TASK_ID,
          stop: yield* Deferred.make<void>(),
          onChunk: (chunk) => Queue.offer(chunks, chunk),
        }).pipe(Effect.forkScoped);

        yield* fileSystem.makeDirectory(tasks, { recursive: true });
        // Split the two-byte é across writes.
        const encoded = new TextEncoder().encode("café 1\n");
        yield* fileSystem.writeFile(file, encoded.subarray(0, 4));
        assert.equal(yield* Queue.take(chunks), "caf");

        yield* fileSystem.writeFile(file, encoded);
        assert.equal(yield* Queue.take(chunks), "é 1\n");
      }),
    ).pipe(Effect.provide(NodeServices.layer)),
  );

  it.live("skips ahead when the command writes faster than it is read", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const { root, tasks, file } = yield* makeTaskFile;
        yield* fileSystem.makeDirectory(tasks, { recursive: true });
        yield* fileSystem.writeFileString(file, "start\n");
        const chunks = yield* Queue.unbounded<string>();
        yield* tailClaudeTaskOutput({
          root,
          sessionId: SESSION_ID,
          taskId: TASK_ID,
          stop: yield* Deferred.make<void>(),
          onChunk: (chunk) => Queue.offer(chunks, chunk),
        }).pipe(Effect.forkScoped);
        assert.equal(yield* Queue.take(chunks), "start\n");

        // The skip lands on the second byte of a two-byte é.
        yield* fileSystem.writeFileString(file, `start\n${"é\n".repeat(1_000_000)}end.\n`);
        const flooded = yield* Queue.take(chunks);
        assert.isAtMost(flooded.length, 256 * 1024 + 1);
        assert.equal(flooded.slice(0, 3), "\n\né");
        assert.isTrue(flooded.endsWith("é\nend.\n"));
      }),
    ).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "throttles remote Session Box polling with adaptive backoff, streams chunks, and flushes on stop",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const root = "/tmp/claude-1000";
          const expectedPath = `${root}/-work-project/${SESSION_ID}/tasks/${TASK_ID}.output`;
          let fileExists = false;
          let fileContent = "";
          let fsListCalls = 0;
          let fsStatCalls = 0;
          const makeBox = () => makeSessionBoxRow("box-tail-1", "thread-tail-1", "running");

          const managerStub: Pick<
            T4SessionBoxManager["Service"],
            "getBoxById" | "getBoxForThread" | "getBoxForPath" | "fsList" | "fsStat" | "fsRead"
          > = {
            getBoxById: () => Effect.sync(() => makeBox()),
            getBoxForThread: () => Effect.sync(() => makeBox()),
            getBoxForPath: () => Effect.sync(() => makeBox()),
            fsList: (_box, _absPath) =>
              Effect.sync(() => {
                fsListCalls += 1;
                return fileExists
                  ? [{ name: "-work-project", type: "dir" as const, size: 0, mtimeMs: 0 }]
                  : [];
              }),
            fsStat: (_box, absPath) =>
              Effect.sync(() => {
                fsStatCalls += 1;
                if (!fileExists || absPath !== expectedPath) {
                  return { exists: false };
                }
                return {
                  exists: true,
                  type: "file" as const,
                  size: Buffer.byteLength(fileContent, "utf8"),
                  mtimeMs: 1,
                };
              }),
            fsRead: (_box, input) =>
              Effect.sync(() => {
                const buf = Buffer.from(fileContent, "utf8");
                const start = input.offset ?? 0;
                const end = input.maxBytes === undefined ? buf.byteLength : start + input.maxBytes;
                const slice = buf.subarray(start, end);
                return {
                  bytes: slice,
                  size: buf.byteLength,
                  mtimeMs: 1,
                  realPath: input.path,
                  truncated: end < buf.byteLength,
                };
              }),
          };
          const manager = managerStub as unknown as T4SessionBoxManager["Service"];

          const stop = yield* Deferred.make<void>();
          const chunks: Array<string> = [];
          const fiber = yield* tailClaudeTaskOutput({
            root,
            sessionId: SESSION_ID,
            taskId: TASK_ID,
            threadId: "thread-tail-1",
            stop,
            onChunk: (chunk) =>
              Effect.sync(() => {
                chunks.push(chunk);
              }),
          }).pipe(
            Effect.provide(
              Layer.mergeAll(NodeServices.layer, Layer.succeed(T4SessionBoxManager, manager)),
            ),
            Effect.forkScoped({ startImmediately: true }),
          );

          // Initial locate misses (dir empty); remote locate waits 1000 ms (not 250 ms).
          assert.equal(fsListCalls, 1);
          assert.equal(fsStatCalls, 0);
          yield* TestClock.adjust(Duration.millis(999));
          assert.equal(fsListCalls, 1);

          // File appears; at 1000 ms locate finds it and reads the initial chunk.
          fileExists = true;
          fileContent = "chunk-1\n";
          yield* TestClock.adjust(Duration.millis(1));
          assert.equal(fsListCalls, 2);
          // 1 fsStat during locate + 1 fsStat on initial tail read.
          assert.equal(fsStatCalls, 2);
          assert.deepEqual(chunks, ["chunk-1\n"]);

          // Active output streaming: next poll waits 1000 ms (not 250 ms).
          yield* TestClock.adjust(Duration.millis(999));
          assert.equal(fsStatCalls, 2);
          yield* TestClock.adjust(Duration.millis(1));
          assert.equal(fsStatCalls, 3);

          // 1st unchanged poll -> base remote interval (2000 ms).
          yield* TestClock.adjust(Duration.millis(1_999));
          assert.equal(fsStatCalls, 3);
          yield* TestClock.adjust(Duration.millis(1));
          assert.equal(fsStatCalls, 4);

          // 2nd unchanged poll -> still 2000 ms.
          yield* TestClock.adjust(Duration.millis(1_999));
          assert.equal(fsStatCalls, 4);
          yield* TestClock.adjust(Duration.millis(1));
          assert.equal(fsStatCalls, 5);

          // 3rd consecutive unchanged poll -> backs off to 4000 ms.
          yield* TestClock.adjust(Duration.millis(3_999));
          assert.equal(fsStatCalls, 5);
          fileContent = "chunk-1\nchunk-2\n";
          yield* TestClock.adjust(Duration.millis(1));
          assert.equal(fsStatCalls, 6);
          assert.deepEqual(chunks, ["chunk-1\n", "chunk-2\n"]);

          // Fresh bytes reset backoff back to 1000 ms active polling.
          yield* TestClock.adjust(Duration.millis(999));
          assert.equal(fsStatCalls, 6);
          yield* TestClock.adjust(Duration.millis(1));
          assert.equal(fsStatCalls, 7);

          // Completing stop wakes immediately and performs a final read before exiting.
          fileContent = "chunk-1\nchunk-2\nfinal-chunk\n";
          yield* Deferred.succeed(stop, undefined);
          yield* Fiber.join(fiber);
          assert.equal(fsStatCalls, 8);
          assert.deepEqual(chunks, ["chunk-1\n", "chunk-2\n", "final-chunk\n"]);
        }),
      ),
  );

  it.effect(
    "retries transient remote fsStat/fsRead failures with backoff and stops only after consecutive failures",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const root = "/tmp/claude-1000";
          const expectedPath = `${root}/-work-project/${SESSION_ID}/tasks/${TASK_ID}.output`;
          let fileContent = "a\n";
          let failStatCount = 0;
          let failReadCount = 0;
          let fsStatCalls = 0;
          const makeBox = () => makeSessionBoxRow("box-retry-1", "thread-retry-1", "running");
          const managerStub: Pick<
            T4SessionBoxManager["Service"],
            "getBoxById" | "getBoxForThread" | "getBoxForPath" | "fsList" | "fsStat" | "fsRead"
          > = {
            getBoxById: () => Effect.sync(() => makeBox()),
            getBoxForThread: () => Effect.sync(() => makeBox()),
            getBoxForPath: () => Effect.sync(() => makeBox()),
            fsList: () =>
              Effect.succeed([
                { name: "-work-project", type: "dir" as const, size: 0, mtimeMs: 0 },
              ]),
            fsStat: (_box, absPath) =>
              Effect.suspend(() => {
                fsStatCalls += 1;
                if (failStatCount > 0) {
                  failStatCount -= 1;
                  return Effect.fail(
                    new T4SessionBoxError({
                      operation: "fs-stat",
                      boxId: "box-retry-1",
                      reason: "temporary timeout",
                    }),
                  );
                }
                return Effect.succeed(
                  absPath === expectedPath
                    ? {
                        exists: true,
                        type: "file" as const,
                        size: Buffer.byteLength(fileContent, "utf8"),
                        mtimeMs: 1,
                      }
                    : { exists: false },
                );
              }),
            fsRead: (_box, input) =>
              Effect.suspend(() => {
                if (failReadCount > 0) {
                  failReadCount -= 1;
                  return Effect.fail(
                    new T4SessionBoxError({
                      operation: "fs-read",
                      boxId: "box-retry-1",
                      reason: "temporary read timeout",
                    }),
                  );
                }
                const buf = Buffer.from(fileContent, "utf8");
                const start = input.offset ?? 0;
                const end = input.maxBytes === undefined ? buf.byteLength : start + input.maxBytes;
                const slice = buf.subarray(start, end);
                return Effect.succeed({
                  bytes: slice,
                  size: buf.byteLength,
                  mtimeMs: 1,
                  realPath: input.path,
                  truncated: end < buf.byteLength,
                });
              }),
          };
          const manager = managerStub as unknown as T4SessionBoxManager["Service"];
          const chunks: Array<string> = [];
          const stop = yield* Deferred.make<void>();
          const fiber = yield* tailClaudeTaskOutput({
            root,
            sessionId: SESSION_ID,
            taskId: TASK_ID,
            threadId: "thread-retry-1",
            stop,
            onChunk: (chunk) =>
              Effect.sync(() => {
                chunks.push(chunk);
              }),
          }).pipe(
            Effect.provide(
              Layer.mergeAll(NodeServices.layer, Layer.succeed(T4SessionBoxManager, manager)),
            ),
            Effect.forkScoped({ startImmediately: true }),
          );

          assert.deepEqual(chunks, ["a\n"]);
          assert.equal(fsStatCalls, 2);

          // Single transient fsStat error backs off (2000 ms) and recovers on the next poll.
          failStatCount = 1;
          yield* TestClock.adjust(Duration.millis(1_000));
          assert.equal(fsStatCalls, 3);
          fileContent = "a\nb\n";
          yield* TestClock.adjust(Duration.millis(2_000));
          assert.equal(fsStatCalls, 4);
          assert.deepEqual(chunks, ["a\n", "b\n"]);

          // Single transient fsRead error preserves offset and retries cleanly on the next poll.
          fileContent = "a\nb\nc\n";
          failReadCount = 1;
          yield* TestClock.adjust(Duration.millis(1_000));
          assert.equal(fsStatCalls, 5);
          assert.deepEqual(chunks, ["a\n", "b\n"]);
          yield* TestClock.adjust(Duration.millis(2_000));
          assert.equal(fsStatCalls, 6);
          assert.deepEqual(chunks, ["a\n", "b\n", "c\n"]);

          // 3 consecutive fsStat failures stop tailing cleanly without further hammering.
          failStatCount = 10;
          yield* TestClock.adjust(Duration.millis(1_000)); // error 1 -> backs off 2000 ms
          yield* TestClock.adjust(Duration.millis(2_000)); // error 2 -> backs off 2000 ms
          yield* TestClock.adjust(Duration.millis(2_000)); // error 3 -> exits
          yield* Fiber.join(fiber);
          const callsAtExit = fsStatCalls;
          assert.equal(callsAtExit, 9);
          yield* TestClock.adjust(Duration.seconds(30));
          assert.equal(fsStatCalls, callsAtExit);
        }),
      ),
  );

  it.effect.each(["stopped-box", "null-stat"] as const)(
    "stops remote Session Box tailing immediately on %s without hammering fsStat",
    (mode) =>
      Effect.scoped(
        Effect.gen(function* () {
          const root = "/tmp/claude-1000";
          const expectedPath = `${root}/-work-project/${SESSION_ID}/tasks/${TASK_ID}.output`;
          let boxState: T4SessionBoxRow["state"] = "running";
          let returnNullStat = false;
          let fsStatCalls = 0;
          const makeBox = () => makeSessionBoxRow("box-stop-1", "thread-stop-1", boxState);

          const managerStub: Pick<
            T4SessionBoxManager["Service"],
            "getBoxById" | "getBoxForThread" | "getBoxForPath" | "fsList" | "fsStat" | "fsRead"
          > = {
            getBoxById: () => Effect.sync(() => makeBox()),
            getBoxForThread: () => Effect.sync(() => makeBox()),
            getBoxForPath: () => Effect.sync(() => makeBox()),
            fsList: () =>
              Effect.succeed([
                { name: "-work-project", type: "dir" as const, size: 0, mtimeMs: 0 },
              ]),
            fsStat: (_box, absPath) =>
              Effect.suspend(() => {
                fsStatCalls += 1;
                if (returnNullStat) {
                  return Effect.succeed(null);
                }
                return Effect.succeed(
                  absPath === expectedPath
                    ? { exists: true, type: "file" as const, size: 0, mtimeMs: 1 }
                    : { exists: false },
                );
              }),
            fsRead: () => Effect.succeed(null),
          };
          const manager = managerStub as unknown as T4SessionBoxManager["Service"];

          const fiber = yield* tailClaudeTaskOutput({
            root,
            sessionId: SESSION_ID,
            taskId: TASK_ID,
            threadId: "thread-stop-1",
            stop: yield* Deferred.make<void>(),
            onChunk: () => Effect.void,
          }).pipe(
            Effect.provide(
              Layer.mergeAll(NodeServices.layer, Layer.succeed(T4SessionBoxManager, manager)),
            ),
            Effect.forkScoped({ startImmediately: true }),
          );

          // 1 fsStat for locate + 1 initial tail poll.
          assert.equal(fsStatCalls, 2);
          if (mode === "stopped-box") {
            boxState = "stopped";
          } else {
            returnNullStat = true;
          }

          // Advance past the 2000 ms base poll; tailing must exit immediately.
          yield* TestClock.adjust(Duration.millis(2_000));
          yield* Fiber.join(fiber);
          const callsAtExit = fsStatCalls;
          assert.equal(callsAtExit, mode === "stopped-box" ? 2 : 3);
          yield* TestClock.adjust(Duration.seconds(30));
          assert.equal(fsStatCalls, callsAtExit);
        }),
      ),
  );
});

describe("claudeTaskOutputRoot", () => {
  it.effect.skipIf(process.getuid === undefined)(
    "uses the temp dir Claude Code resolves from its environment on each platform",
    () =>
      Effect.gen(function* () {
        const path = yield* Path.Path;
        const user = `claude-${process.getuid?.()}`;
        const root = (
          environment: Record<string, string>,
          platform: NodeJS.Platform,
          cwd: string | null = null,
        ) => claudeTaskOutputRoot(environment, path, cwd, platform);
        assert.equal(root({ TMPDIR: "/var/folders/x/T/" }, "linux"), `/var/folders/x/T/${user}`);
        assert.equal(root({ TMP: "/tmp/user/1000" }, "linux"), `/tmp/user/1000/${user}`);
        assert.equal(root({}, "linux"), `/tmp/${user}`);
        assert.equal(root({ TMPDIR: "/var/folders/x/T/" }, "darwin"), `/tmp/${user}`);
        assert.equal(
          root({ CLAUDE_CODE_TMPDIR: "/srv/claude", TMPDIR: "/var/folders/x/T/" }, "linux"),
          `/srv/claude/${user}`,
        );
        assert.equal(
          root({ CLAUDE_CODE_TMPDIR: "/srv/claude", TMPDIR: "/var/folders/x/T/" }, "darwin"),
          `/srv/claude/${user}`,
        );
        assert.equal(
          root({ TMPDIR: "tmp" }, "linux", "/work/project"),
          `/work/project/tmp/${user}`,
        );
        assert.equal(
          root({ CLAUDE_CODE_TMPDIR: "../claude" }, "darwin", "/work/project"),
          `/work/claude/${user}`,
        );
      }).pipe(Effect.provide(NodeServices.layer)),
  );
});
