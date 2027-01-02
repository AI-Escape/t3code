// oxlint-disable effecttsgo/node-builtin-import -- a mock box's own disk.
/** t4 fork (AI-844): sessions that wait for one of the `maxRunning` Session Boxes. */
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { assert, describe, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import * as ProviderSessionManager from "../../orchestration-v2/ProviderSessionManager.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as ServerSettings from "../../serverSettings.ts";
import { useLauncher } from "../launchProcess.testkit.ts";
import * as T4Jobs from "../T4Jobs.ts";
import * as T4Sql from "../T4Sql.ts";
import {
  startMockSessionAgent,
  type StartedMockSessionAgent,
} from "./SessionBoxMockAgent.testkit.ts";
import { ensureSessionBoxKeyPair, type SessionBoxConfig } from "./sessionBoxConfig.ts";
import * as T4SessionBoxManager from "./T4SessionBoxManager.ts";
import * as T4SessionBoxStore from "./T4SessionBoxStore.ts";

const NOW_MS = Date.parse("2027-01-01T17:00:00.000Z");
const minutesAgo = (minutes: number) =>
  DateTime.formatIso(DateTime.makeUnsafe(NOW_MS - minutes * 60_000));

/** Repeats `check` until it is true, for work the manager does in the background with real I/O. */
const until = (check: () => boolean) =>
  Effect.sync(check).pipe(
    // oxlint-disable-next-line t3code/no-real-time-wait-in-tests -- gives real HTTP I/O a turn; nothing is timed.
    Effect.tap(() => Effect.promise(() => new Promise((resolve) => setImmediate(resolve)))),
    Effect.repeat({ until: (done) => done }),
  );
/** "Within seconds" is the promise, and these waits run in real time. */
const within5s = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(Effect.timeout("5 seconds"), TestClock.withLive);

interface World {
  readonly mgr: T4SessionBoxManager.T4SessionBoxManager["Service"];
  readonly agents: Map<string, StartedMockSessionAgent>;
  /** What t4 asked of AWS, as `<call> <box>`. */
  readonly aws: Array<string>;
  readonly addBox: (
    boxId: string,
    row: Partial<T4SessionBoxStore.T4SessionBoxRow>,
  ) => Effect.Effect<void>;
  readonly stateOf: (boxId: string) => Effect.Effect<string | undefined>;
  /** A session that starts on a new box, and what it was told meanwhile. */
  readonly session: (
    boxId: string,
  ) => Effect.Effect<
    Fiber.Fiber<T4SessionBoxManager.ReadySessionBox, T4SessionBoxManager.T4SessionBoxError>
  >;
}

const withWorld = <A, E>(
  options: {
    readonly maxRunning: number;
    readonly boxes: ReadonlyArray<string>;
    readonly slotWaitTimeoutMs?: number;
    readonly driver?: (aws: Array<string>) => Partial<T4SessionBoxManager.SessionBoxAwsDriver>;
  },
  body: (world: World) => Effect.Effect<A, E>,
) =>
  Effect.gen(function* () {
    yield* TestClock.setTime(NOW_MS);
    const tmp = yield* Effect.acquireRelease(
      Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-slots-"))),
      (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
    );
    const homeDir = NodePath.join(tmp, "home");
    const pair = ensureSessionBoxKeyPair(
      NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem"),
    );
    const agents = new Map<string, StartedMockSessionAgent>();
    for (const boxId of options.boxes) {
      const agent = yield* Effect.acquireRelease(
        Effect.promise(() =>
          startMockSessionAgent({
            boxId,
            client: "usa-rs",
            publicKey: pair.publicKey,
            fsRoot: NodePath.join(tmp, boxId),
            trackLiveProcs: true,
          }),
        ),
        (started) => Effect.promise(() => started.close()),
      );
      agents.set(boxId, agent);
    }
    const aws: Array<string> = [];
    const config: SessionBoxConfig = {
      enabled: true,
      client: "usa-rs",
      projects: ["usa-rs"],
      relayProxyUrl: null,
      previewProxyUrl: null,
      relayIp: null,
      idleMinutes: 10,
      deleteStoppedAfterHours: 4,
      snapshotRetentionDays: 30,
      maxRunning: options.maxRunning,
      maxSnapshotBytes: 524_288_000,
      instanceType: "r8i.large",
      pricingMode: "on-demand",
      ed25519KeyPath: pair.privateKeyPath,
      snapshotDir: NodePath.join(tmp, "snaps"),
      activeIndexPath: NodePath.join(tmp, "session-boxes.active"),
      mockEndpoint: null,
      devboxBin: "/defaults/bin/devbox",
      devPortRange: { lo: 10400, hi: 10800 },
      mopePublicHost: null,
      worktreesDir: "/t3/worktrees",
    };
    const machine = (boxId: string) => ({
      instanceId: `i-${boxId}`,
      privateIp: "127.0.0.1",
      directEndpoint: agents.get(boxId)?.url ?? null,
    });
    const layerStore = T4SessionBoxStore.layerWithOptions({
      activeIndexPath: config.activeIndexPath,
    }).pipe(Layer.provide(T4Sql.layerMemory));
    const layer = T4SessionBoxManager.layerWithOptions({
      config: () => config,
      env: {
        T4_SECRETS_DIR: NodePath.join(tmp, "none"),
        T4_CLIENT_DIR: NodePath.join(tmp, "none"),
        T4_DEFAULTS_DIR: NodePath.join(tmp, "none"),
      },
      awsDriver: {
        launch: async ({ boxId }) => {
          aws.push(`launch ${boxId}`);
          return machine(boxId);
        },
        start: async ({ boxId }) => {
          aws.push(`start ${boxId}`);
          return machine(boxId);
        },
        stop: async ({ boxId }) => {
          aws.push(`stop ${boxId}`);
        },
        terminate: async ({ boxId }) => {
          aws.push(`terminate ${boxId}`);
        },
        describe: async ({ boxId }) => {
          aws.push(`describe ${boxId}`);
          return { state: "stopped", privateIp: null };
        },
        ...options.driver?.(aws),
      },
      homeDir,
      healthPollIntervalMs: 20,
      healthTimeoutMs: 5_000,
      slotPollIntervalMs: 20,
      slotWaitTimeoutMs: options.slotWaitTimeoutMs ?? 100,
    }).pipe(Layer.provideMerge(layerStore));

    return yield* Effect.gen(function* () {
      const store = yield* T4SessionBoxStore.T4SessionBoxStore;
      const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
      mgr.setThreadActivityChecker(() => Effect.succeed(false));
      const addBox: World["addBox"] = (boxId, row) =>
        store
          .upsertBox({
            boxId,
            threadId: `t-${boxId}`,
            projectId: "p-1",
            worktreePath: `/t3/worktrees/${boxId}`,
            branch: "main",
            instanceId: null,
            privateIp: null,
            directEndpoint: agents.get(boxId)?.url ?? null,
            az: null,
            instanceType: null,
            pricingMode: "on-demand",
            state: "provisioning",
            lastActiveAt: minutesAgo(0),
            stoppedAt: null,
            hibernatedAt: null,
            terminatedAt: null,
            snapshotPath: null,
            snapshotSha256: null,
            snapshotCreatedAt: null,
            cachedGitStatusJson: null,
            preferredPortLo: null,
            sessionMetadataJson: null,
            attachedThreadsJson: null,
            error: null,
            createdAt: minutesAgo(60),
            updatedAt: minutesAgo(0),
            ...row,
          })
          .pipe(Effect.orDie);
      return yield* body({
        mgr,
        agents,
        aws,
        addBox,
        stateOf: (boxId) =>
          store.getByBoxId(boxId).pipe(
            Effect.orDie,
            Effect.map((row) => row?.state),
          ),
        session: Effect.fnUntraced(function* (boxId) {
          yield* addBox(boxId, {});
          let waits = false;
          const fiber = yield* mgr
            .ensureBoxReady(boxId, {
              waitUntilFree: true,
              onStatus: (status) =>
                Effect.sync(() => {
                  if (status.startsWith("Waiting for a free session box slot")) waits = true;
                }),
            })
            .pipe(Effect.forkChild);
          yield* until(() => waits || fiber.pollUnsafe() !== undefined);
          return fiber;
        }),
      });
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.scoped);

const running = (boxId: string, idleMinutes = 0) =>
  ({
    state: "running",
    instanceId: `i-${boxId}`,
    privateIp: "127.0.0.1",
    lastActiveAt: minutesAgo(idleMinutes),
  }) as const;

const names = (prefix: string, count: number) =>
  Array.from({ length: count }, (_, index) => `${prefix}-${String(index).padStart(2, "0")}`);

describe("the queue for a Session Box (AI-844)", () => {
  useLauncher();

  it.effect(
    "25 sessions wait at the limit: a freed place is taken in order, and none gives up",
    () => {
      const busy = names("box-busy", 3);
      const waiting = names("box-wait", 25);
      return withWorld({ maxRunning: 3, boxes: [...busy, ...waiting] }, (world) =>
        Effect.gen(function* () {
          for (const boxId of busy) yield* world.addBox(boxId, running(boxId));
          const sessions = yield* Effect.forEach(waiting, world.session);
          assert.deepEqual(world.aws, []);

          for (const [turn, boxId] of busy.entries()) {
            world.aws.length = 0;
            assert.isTrue((yield* world.mgr.stopBox(boxId, { force: true })).ok);
            const ready = yield* within5s(Fiber.join(sessions[turn]!));
            assert.equal(ready.box.boxId, waiting[turn]);
            // The one that waited longest, and nothing else was asked of AWS for it.
            assert.deepEqual(world.aws, [
              `describe ${boxId}`,
              `stop ${boxId}`,
              `launch ${waiting[turn]}`,
            ]);
          }
          // All of them waited far longer than `slotWaitTimeoutMs`.
          assert.isTrue(sessions.slice(3).every((session) => session.pollUnsafe() === undefined));

          // A session that is stopped leaves the queue, and the next one moves up.
          yield* Fiber.interrupt(sessions[3]!);
          world.aws.length = 0;
          yield* world.mgr.stopBox(waiting[0]!, { force: true });
          assert.equal((yield* Fiber.join(sessions[4]!)).box.boxId, waiting[4]);
          assert.deepEqual(world.aws.slice(1), [`stop ${waiting[0]}`, `launch ${waiting[4]}`]);
        }),
      );
    },
  );

  it.effect("a session that gave up holds no place", () => {
    const lost = names("box-lost", 5);
    return withWorld({ maxRunning: 1, boxes: ["box-new"] }, (world) =>
      Effect.gen(function* () {
        for (const boxId of lost) yield* world.addBox(boxId, { state: "provisioning" });
        const ready = yield* Fiber.join(yield* world.session("box-new"));
        assert.equal(ready.box.state, "running");
      }),
    );
  });

  it.effect("only a session waits without end: a git view gives up after its own limit", () =>
    withWorld(
      { maxRunning: 1, boxes: ["box-busy", "box-a", "box-b"], slotWaitTimeoutMs: 300 },
      (world) =>
        Effect.gen(function* () {
          yield* world.addBox("box-busy", running("box-busy"));
          // First in line, but only a git view wants it.
          yield* world.addBox("box-b", {});
          const viewB = yield* world.mgr
            .ensureBoxReady("box-b")
            .pipe(Effect.exit, Effect.forkChild);
          const session = yield* world.session("box-a");

          const view = yield* within5s(world.mgr.ensureBoxReady("box-a")).pipe(Effect.flip);
          assert.match(String(view), /maxRunning cap \(1\) reached and no idle box freed in time/);
          assert.isTrue(Exit.isFailure(yield* Fiber.join(viewB)));

          assert.isUndefined(session.pollUnsafe());
          yield* world.mgr.stopBox("box-busy", { force: true });
          assert.equal((yield* Fiber.join(session)).box.state, "running");
          assert.deepEqual(world.aws, ["describe box-busy", "stop box-busy", "launch box-a"]);
        }),
    ),
  );

  it.effect(
    "stops the box that was idle longest, and never one with a turn, a job or a terminal",
    () => {
      const boxes = ["turn", "job", "terminal", "recent", "agent", "quiet"].map((n) => `box-${n}`);
      return withWorld({ maxRunning: 6, boxes: [...boxes, "box-w1", "box-w2"] }, (world) =>
        Effect.gen(function* () {
          const { mgr, agents } = world;
          mgr.setThreadActivityChecker((threadId) => Effect.succeed(threadId === "t-box-turn"));
          for (const boxId of boxes) yield* world.addBox(boxId, running(boxId));
          const readyBox = (boxId: string) => mgr.ensureBoxReady(boxId);
          yield* mgr.spawnPtyProcess(yield* readyBox("box-terminal"), {
            shell: "/bin/sh",
            args: ["-c", "read -r line"],
            cwd: "/t3/worktrees/box-terminal",
            cols: 80,
            rows: 24,
            env: {},
          });
          agents.get("box-job")!.state.work = { containers: [{ name: "usa6316" }] };
          // The agent of a finished turn is still open on three of them.
          const openAgents = new Map(
            yield* Effect.forEach(["box-turn", "box-job", "box-agent"], (boxId) =>
              readyBox(boxId).pipe(
                Effect.map(
                  (ready) =>
                    [
                      boxId,
                      mgr.spawnNodeChildProcess(ready, {
                        command: "sleep",
                        args: ["600"],
                        cwd: "/",
                        cgroup: "ai-cli",
                      }),
                    ] as const,
                ),
              ),
            ),
          );
          const closed: Array<string> = [];
          mgr.setIdleAgentCloser((boxId) =>
            Effect.sync(() => {
              closed.push(boxId);
              openAgents.get(boxId)?.kill("SIGKILL");
            }),
          );
          yield* until(() =>
            ["box-turn", "box-job", "box-agent"].every(
              (boxId) => agents.get(boxId)!.state.spawns.length > 0,
            ),
          );
          // Written last: a use of a box marks it active.
          for (const [boxId, idle] of [
            ["box-turn", 9],
            ["box-job", 8],
            ["box-terminal", 7],
            ["box-agent", 6],
            ["box-quiet", 5],
            ["box-recent", 2],
          ] as const) {
            yield* world.addBox(boxId, running(boxId, idle));
          }
          world.aws.length = 0;

          const first = yield* world.session("box-w1");
          assert.equal((yield* Fiber.join(first)).box.state, "running");
          const moves = () => world.aws.filter((call) => !call.startsWith("describe"));
          assert.deepEqual(moves(), ["stop box-agent", "launch box-w1"]);
          assert.deepEqual(closed, ["box-agent"]);

          const second = yield* world.session("box-w2");
          assert.equal((yield* Fiber.join(second)).box.state, "running");
          assert.deepEqual(moves().slice(2), ["stop box-quiet", "launch box-w2"]);
          for (const boxId of ["box-turn", "box-job", "box-terminal", "box-recent"]) {
            assert.equal(yield* world.stateOf(boxId), "running");
          }
          for (const child of openAgents.values()) child.kill("SIGKILL");
        }),
      );
    },
  );

  it.effect("T4Jobs connects it: a queued save keeps its box, and an idle agent's box stops", () =>
    withWorld({ maxRunning: 2, boxes: ["box-save", "box-agent", "box-new"] }, (world) =>
      Effect.gen(function* () {
        const { mgr, agents } = world;
        const closed: Array<string> = [];
        const idleThread = {
          deletedAt: null,
          activeRunId: null,
          status: "idle",
          pendingRuntimeRequest: null,
          pendingBackgroundTasks: [],
          runningSubagentCount: 0,
          activeProviderThreadId: null,
        };
        yield* world.addBox("box-agent", running("box-agent"));
        const agent = mgr.spawnNodeChildProcess(yield* mgr.ensureBoxReady("box-agent"), {
          command: "sleep",
          args: ["600"],
          cwd: "/",
          cgroup: "ai-cli",
        });
        yield* T4Jobs.connectSessionBoxes(mgr).pipe(
          Effect.provideService(ThreadManagementService.ThreadManagementService, {
            getThreadShell: () => Effect.succeed(idleThread),
            hasUnsettledCheckpointCapture: (threadId: string) =>
              Effect.succeed(threadId === "t-box-save"),
          } as unknown as ThreadManagementService.ThreadManagementService["Service"]),
          Effect.provideService(ProviderSessionManager.ProviderSessionManagerV2, {
            releaseIdleOnBox: (boxId: string) =>
              Effect.sync(() => {
                closed.push(boxId);
                agent.kill("SIGKILL");
              }),
          } as unknown as ProviderSessionManager.ProviderSessionManagerV2["Service"]),
          Effect.provideService(
            ProjectionStore.ProjectionStoreV2,
            {} as unknown as ProjectionStore.ProjectionStoreV2["Service"],
          ),
          Effect.provideService(
            ProjectService.ProjectService,
            {} as unknown as ProjectService.ProjectService["Service"],
          ),
          Effect.provide(ServerSettings.layerTest()),
        );
        yield* until(() => agents.get("box-agent")!.state.spawns.length > 0);
        yield* world.addBox("box-save", running("box-save", 9));
        yield* world.addBox("box-agent", running("box-agent", 6));
        world.aws.length = 0;

        assert.equal((yield* Fiber.join(yield* world.session("box-new"))).box.state, "running");
        assert.deepEqual(
          world.aws.filter((call) => !call.startsWith("describe")),
          ["stop box-agent", "launch box-new"],
        );
        assert.deepEqual(closed, ["box-agent"]);
        assert.equal(yield* world.stateOf("box-save"), "running");
      }),
    ),
  );

  it.effect.each([
    { call: "launch", row: {} },
    {
      call: "start",
      row: { state: "stopped", instanceId: "i-box-new", stoppedAt: minutesAgo(1) },
    },
  ] as const)("waits for a place when AWS refuses to $call a machine", ({ call, row }) => {
    let refuse = true;
    return withWorld(
      {
        maxRunning: 10,
        boxes: ["box-busy", "box-new"],
        driver: (aws) => ({
          [call]: async ({ boxId }: { readonly boxId: string }) => {
            aws.push(`${call} ${boxId}`);
            if (refuse) {
              throw new Error(
                `devbox session-box-aws ${call} exited 1: You have requested more vCPU capacity than your current vCPU limit of 512 allows`,
              );
            }
            return {
              instanceId: `i-${boxId}`,
              privateIp: "127.0.0.1",
              directEndpoint: null,
            };
          },
        }),
      },
      (world) =>
        Effect.gen(function* () {
          const changes = () => world.aws.filter((line) => !line.startsWith("describe "));
          yield* world.addBox("box-busy", running("box-busy"));
          yield* world.addBox("box-new", row);
          let waits = false;
          const session = yield* world.mgr
            .ensureBoxReady("box-new", {
              waitUntilFree: true,
              onStatus: (status) =>
                Effect.sync(() => {
                  if (status.startsWith("Waiting for a free")) waits = true;
                }),
            })
            .pipe(Effect.forkChild);
          yield* until(() => waits);
          assert.deepEqual(changes(), [`${call} box-new`]);
          refuse = false;
          // A minute has not passed, so only a stopped box makes room.
          yield* world.mgr.stopBox("box-busy", { force: true });
          yield* until(() => changes().length >= 3);
          assert.deepEqual(changes(), [`${call} box-new`, "stop box-busy", `${call} box-new`]);
          yield* Fiber.interrupt(session);
        }),
    );
  });

  it.effect(
    "asks AWS once for all stopped boxes, and leaves a box that changed meanwhile alone",
    () => {
      const stopped = names("box-off", 30);
      const machines = new Map<string, T4SessionBoxManager.AwsDescribeResult>();
      let beforeAnswer: Promise<void> | undefined;
      let fail = false;
      return withWorld(
        {
          maxRunning: 50,
          boxes: [...stopped],
          driver: (aws) => ({
            describeAll: async () => {
              aws.push("describe all");
              if (fail) throw new Error("RequestLimitExceeded");
              const answer = new Map(machines);
              await beforeAnswer;
              return answer;
            },
          }),
        },
        (world) =>
          Effect.gen(function* () {
            for (const boxId of stopped) {
              machines.set(`i-${boxId}`, { state: "stopped", privateIp: null });
              yield* world.addBox(boxId, {
                state: "stopped",
                instanceId: `i-${boxId}`,
                stoppedAt: minutesAgo(1),
              });
            }
            const pass = Effect.fnUntraced(function* (minute: number) {
              world.aws.length = 0;
              yield* world.mgr.reap({ nowMs: NOW_MS + minute * 60_000 });
              return [...world.aws];
            });
            // No answer says nothing about a machine: every box is asked about again.
            fail = true;
            assert.deepEqual(yield* pass(0), ["describe all"]);
            fail = false;
            // One runs although t4 stopped it, and one is missing from the answer.
            machines.set("i-box-off-07", { state: "running", privateIp: "127.0.0.1" });
            machines.delete("i-box-off-08");
            assert.deepEqual(yield* pass(1), ["describe all", "stop box-off-07"]);
            assert.equal(yield* world.stateOf("box-off-08"), "stopped");

            // While AWS answers that it runs, t4 wakes and stops it itself.
            machines.set("i-box-off-07", { state: "running", privateIp: "127.0.0.1" });
            let answer!: () => void;
            beforeAnswer = new Promise((resolve) => {
              answer = resolve;
            });
            const second = yield* pass(2).pipe(Effect.forkChild);
            yield* until(() => world.aws.length > 0);
            yield* world.mgr.ensureBoxReady("box-off-07");
            yield* world.mgr.stopBox("box-off-07", { force: true });
            answer();
            assert.deepEqual(yield* Fiber.join(second), [
              "describe all",
              "describe box-off-07",
              "start box-off-07",
              "describe box-off-07",
              "stop box-off-07",
            ]);
          }),
      );
    },
  );

  it.effect.each([
    { stoppedBy: "t4", lookup: "describeAll" },
    { stoppedBy: "the box itself", lookup: "describe" },
  ] as const)(
    "a box just stopped by $stoppedBy is no ghost while AWS still says running ($lookup)",
    ({ stoppedBy, lookup }) => {
      const machine = { state: "running", privateIp: "127.0.0.1" };
      return withWorld(
        {
          maxRunning: 10,
          boxes: ["box-off"],
          driver: (aws) => ({
            describe: async () => {
              aws.push("ask");
              return machine;
            },
            ...(lookup === "describeAll"
              ? {
                  describeAll: async () => {
                    aws.push("ask");
                    return new Map([["i-box-off", machine]]);
                  },
                }
              : {}),
          }),
        },
        (world) =>
          Effect.gen(function* () {
            yield* world.addBox("box-off", running("box-off"));
            yield* stoppedBy === "t4"
              ? world.mgr.stopBox("box-off", { force: true })
              : world.mgr.recordBoxEvent({ boxId: "box-off", event: "idle_poweroff" });
            const pass = Effect.fnUntraced(function* (msAfterStop: number) {
              world.aws.length = 0;
              const result = yield* world.mgr.reap({ nowMs: NOW_MS + msAfterStop });
              return { caught: [...result.stopped, ...result.hibernated], aws: [...world.aws] };
            });

            for (const msAfterStop of [-1_000, 2_000, 119_999]) {
              assert.deepEqual(yield* pass(msAfterStop), { caught: [], aws: ["ask"] });
              assert.equal(yield* world.stateOf("box-off"), "stopped");
            }
            // t4's own stop saved everything, so that disk can go. The other may hold unsaved work.
            assert.deepEqual(yield* pass(120_000), {
              caught: ["box-off"],
              aws: ["ask", stoppedBy === "t4" ? "terminate box-off" : "stop box-off"],
            });
          }),
      );
    },
  );
});
