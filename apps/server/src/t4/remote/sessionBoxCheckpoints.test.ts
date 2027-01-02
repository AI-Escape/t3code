// oxlint-disable effecttsgo/node-builtin-import -- a mock box's own disk, made with real git.
/**
 * t4 fork (AI-823): checkpoints of a worktree on a Session Box. The mock box keeps its files under
 * another root than the server's, so a step that runs on the wrong side fails as in production.
 */
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, beforeAll, it } from "@effect/vitest";
import {
  CheckpointRef,
  NodeId,
  ProviderThreadId,
  RunId,
  ThreadId,
  type VcsError,
  VcsProcessTimeoutError,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import { workspaceFoldersTestLayer } from "../../../testkit/CheckpointFixtures.ts";
import * as CheckpointStore from "../../checkpointing/CheckpointStore.ts";
import * as ServerConfig from "../../config.ts";
import * as CheckpointService from "../../orchestration-v2/CheckpointService.ts";
import * as GitVcsDriver from "../../vcs/GitVcsDriver.ts";
import { CHECKPOINT_REFS_PREFIX } from "../../vcs/VcsDriver.ts";
import * as VcsDriverRegistry from "../../vcs/VcsDriverRegistry.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import * as T4Sql from "../T4Sql.ts";
import { startMockSessionAgent } from "./SessionBoxMockAgent.testkit.ts";
import { ensureSessionBoxKeyPair, type SessionBoxConfig } from "./sessionBoxConfig.ts";
import { loadSessionBoxWorker } from "./sessionBoxWorker.ts";
import * as T4SessionBoxManager from "./T4SessionBoxManager.ts";
import * as T4SessionBoxStore from "./T4SessionBoxStore.ts";

// A built server reads a finished file; packing it from source would use up a baseline's budget.
beforeAll(async () => {
  await loadSessionBoxWorker("checkpoint");
});

const BOX_ID = "box-ckpt";
const NOW = "2026-12-31T10:00:00.000Z";

const ref = (name: string | number) =>
  CheckpointRef.make(`${CHECKPOINT_REFS_PREFIX}/c2NvcGU/ordinal/${name}`);

/**
 * `srvr/Code/repo` is the server's clone and `boxx/Code/repo` the box's, with the session's
 * worktree and another one beside it only on the box, as on mserv and an EC2 box.
 */
const makeBox = Effect.fn("makeBox")(function* () {
  const tmp = yield* Effect.acquireRelease(
    Effect.sync(() =>
      NodeFS.realpathSync(NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-ckpt-"))),
    ),
    (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
  );
  // Equal lengths, so git output keeps its shape when the mock renames one to the other.
  const server = NodePath.join(tmp, "srvr");
  const box = NodePath.join(tmp, "boxx");
  const git = (cwd: string, ...args: ReadonlyArray<string>) =>
    NodeChildProcess.execFileSync("git", ["-C", cwd, ...args], { encoding: "utf8" }).trim();
  const write = (file: string, contents: string) => {
    NodeFS.mkdirSync(NodePath.dirname(file), { recursive: true });
    NodeFS.writeFileSync(file, contents);
  };
  const origin = NodePath.join(tmp, "origin");
  write(NodePath.join(origin, "a.txt"), "one\n");
  write(NodePath.join(origin, "gone.txt"), "to be deleted\n");
  write(NodePath.join(origin, ".gitignore"), "ignored/\n");
  git(origin, "init", "-q", "-b", "main");
  git(origin, "config", "user.email", "box@example.test");
  git(origin, "config", "user.name", "Box");
  git(origin, "add", ".");
  git(origin, "commit", "-q", "-m", "initial");
  for (const side of [server, box]) {
    NodeFS.mkdirSync(NodePath.join(side, "Code"), { recursive: true });
    NodeFS.mkdirSync(NodePath.join(side, "worktrees"), { recursive: true });
    git(tmp, "clone", "-q", origin, NodePath.join(side, "Code", "repo"));
    const clone = NodePath.join(side, "Code", "repo");
    git(clone, "config", "user.email", "box@example.test");
    git(clone, "config", "user.name", "Box");
  }
  const onBox = NodePath.join(box, "worktrees", "wt");
  const sibling = NodePath.join(box, "worktrees", "other");
  git(NodePath.join(box, "Code", "repo"), "worktree", "add", "-q", "-b", "feat", onBox);
  git(NodePath.join(box, "Code", "repo"), "worktree", "add", "-q", "-b", "other", sibling);

  const homeDir = NodePath.join(tmp, "home");
  const pair = ensureSessionBoxKeyPair(
    NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem"),
  );
  const agent = yield* Effect.acquireRelease(
    Effect.promise(() =>
      startMockSessionAgent({
        boxId: BOX_ID,
        client: "usa-rs",
        publicKey: pair.publicKey,
        fsRoot: box,
        initialBootstrapped: true,
        pathView: [
          [server, box],
          ["/tmp/t3-checkpoint-worker", `${box}/tmp/t3-checkpoint-worker`],
        ],
      }),
    ),
    (started) => Effect.promise(() => started.close()),
  );
  const starts: Array<string> = [];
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
    maxRunning: 10,
    maxSnapshotBytes: 524_288_000,
    instanceType: "r8i.large",
    pricingMode: "spot-first",
    ed25519KeyPath: pair.privateKeyPath,
    snapshotDir: NodePath.join(tmp, "snaps"),
    activeIndexPath: NodePath.join(tmp, "session-boxes.active"),
    mockEndpoint: agent.url,
    devboxBin: "/defaults/bin/devbox",
    devPortRange: { lo: 10400, hi: 10410 },
    mopePublicHost: null,
    worktreesDir: NodePath.join(server, "worktrees"),
  };
  const layerStore = T4SessionBoxStore.layerWithOptions({
    activeIndexPath: config.activeIndexPath,
  }).pipe(Layer.provide(T4Sql.layerMemory));
  const layer = T4SessionBoxManager.layerWithOptions({
    config: () => config,
    awsDriver: {
      launch: async (input) => ({
        instanceId: `i-${input.boxId}`,
        privateIp: "127.0.0.1",
        directEndpoint: agent.url,
      }),
      start: async (input) => {
        starts.push(input.boxId);
        return { instanceId: input.instanceId, privateIp: "127.0.0.1", directEndpoint: agent.url };
      },
      stop: async () => {},
      terminate: async () => {},
      describe: async () => ({ state: "running", privateIp: "127.0.0.1" }),
    },
    homeDir,
    healthPollIntervalMs: 20,
    healthTimeoutMs: 5_000,
  }).pipe(Layer.provideMerge(layerStore));
  /** The session's worktree as T3 knows it; nothing is there on the server. */
  const cwd = NodePath.join(server, "worktrees", "wt");
  const register = Effect.fn("registerBox")(function* (
    state: T4SessionBoxStore.SessionBoxState = "running",
  ) {
    const store = yield* T4SessionBoxStore.T4SessionBoxStore;
    yield* store.upsertBox({
      boxId: BOX_ID,
      threadId: "thread-owner",
      projectId: "p-1",
      worktreePath: cwd,
      branch: "feat",
      instanceId: `i-${BOX_ID}`,
      privateIp: "127.0.0.1",
      directEndpoint: agent.url,
      az: null,
      instanceType: null,
      pricingMode: "spot-first",
      state,
      lastActiveAt: NOW,
      stoppedAt: null,
      hibernatedAt: null,
      terminatedAt: null,
      snapshotPath: null,
      snapshotSha256: null,
      snapshotCreatedAt: null,
      cachedGitStatusJson: null,
      preferredPortLo: null,
      error: null,
      createdAt: NOW,
      updatedAt: NOW,
    });
  });
  /** Scratch files a checkpoint operation left in the box's clone. */
  const leftovers = () =>
    NodeFS.readdirSync(NodePath.join(box, "Code", "repo", ".git"), { recursive: true })
      .map(String)
      .filter((name) => /t3-(?!checkpoint-index)|\.lock$|tmp_/.test(name));
  return {
    tmp,
    server,
    box,
    cwd,
    onBox,
    sibling,
    agent,
    starts,
    layer,
    register,
    git,
    write,
    leftovers,
  };
});

const layerHost = VcsProcess.layer.pipe(
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);
const layerGitDriver = GitVcsDriver.layer.pipe(
  Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-box-git-test-" })),
  Layer.provideMerge(layerHost),
);
const layerCheckpoints = CheckpointService.layer.pipe(
  Layer.provide(
    CheckpointStore.layer.pipe(
      Layer.provide(VcsDriverRegistry.layer.pipe(Layer.provide(layerHost))),
      Layer.provide(NodeServices.layer),
    ),
  ),
  Layer.provide(Layer.mergeAll(IdAllocator.layer, NodeServices.layer, workspaceFoldersTestLayer())),
  Layer.provide(NodeCrypto.layer),
);

/** Checkpoints as a run takes them, for any thread working in the folder. */
const turns = Effect.fn("turns")(function* (cwd: string, name: string) {
  const checkpoints = yield* CheckpointService.CheckpointServiceV2;
  const runId = RunId.make(`run:${name}`);
  const nodeId = NodeId.make(`node:${name}`);
  const scope = yield* checkpoints.prepareRootRunScope({
    threadId: ThreadId.make(name),
    runId,
    rootNodeId: nodeId,
    providerThreadId: ProviderThreadId.make(`provider:${name}`),
    cwd,
    createdAt: DateTime.makeUnsafe(NOW),
  });
  const start = (ordinal: number) =>
    checkpoints.captureBaseline({ scope, ordinalWithinScope: ordinal });
  const end = (ordinal: number) =>
    checkpoints
      .capture({
        scope,
        runId,
        nodeId,
        ordinalWithinScope: ordinal,
        appRunOrdinal: ordinal,
        capturedAt: DateTime.makeUnsafe(NOW),
      })
      .pipe(Effect.provideService(VcsProcess.RunningSessionBoxOnly, true));
  const rewind = (checkpoint: Effect.Success<ReturnType<typeof end>>) =>
    checkpoints.restore({ targets: [{ scope, checkpoint }], scopes: [scope] });
  return { start, end, rewind };
});

const waitFor = (file: string) =>
  Effect.callback<void>((resume) => {
    const watcher = NodeFS.watch(NodePath.dirname(file), () => check());
    const check = () => {
      if (!NodeFS.existsSync(file)) return;
      watcher.close();
      resume(Effect.void);
    };
    check();
    return Effect.sync(() => watcher.close());
  });
/** A container without an init keeps ended processes as defunct ones (`Z`). */
const isAlive = (pid: number) => {
  const { stdout } = NodeChildProcess.spawnSync("ps", ["-o", "stat=", "-p", String(pid)], {
    encoding: "utf8",
  });
  return stdout.trim() !== "" && !stdout.trim().startsWith("Z");
};

const withBox = <A, E>(
  test: (
    box: Effect.Success<ReturnType<typeof makeBox>>,
  ) => Effect.Effect<
    A,
    E,
    | Layer.Success<typeof layerHost>
    | Layer.Success<typeof layerCheckpoints>
    | T4SessionBoxManager.T4SessionBoxManager
    | T4SessionBoxStore.T4SessionBoxStore
  >,
) =>
  Effect.gen(function* () {
    const box = yield* makeBox();
    return yield* box.register().pipe(Effect.andThen(test(box)), Effect.provide(box.layer));
  }).pipe(Effect.scoped, Effect.provide(Layer.merge(layerHost, Layer.fresh(layerCheckpoints))));

it.live("a turn on a box is recorded, and going back restores that worktree alone", () =>
  withBox(({ tmp, server, cwd, onBox, sibling, agent, git, write, leftovers }) =>
    Effect.gen(function* () {
      // Like git-lfs: the content goes to the clone's own storage, the pointer to the checkpoint.
      const filter = NodePath.join(tmp, "lfs-clean.sh");
      write(
        filter,
        'store="$(git rev-parse --git-common-dir)/lfs/objects/aa/bb"\nmkdir -p "$store"\ncat > "$store/$$"\necho pointer\n',
      );
      git(onBox, "config", "filter.standin.clean", `sh ${filter}`);
      write(NodePath.join(onBox, ".gitattributes"), "*.npz filter=standin\n");
      write(NodePath.join(sibling, "a.txt"), "sibling's own edit\n");

      const owner = yield* turns(cwd, "thread-owner");
      yield* owner.start(0);
      write(NodePath.join(onBox, "a.txt"), "two\n");
      write(NodePath.join(onBox, "new/b.txt"), "new\n");
      write(NodePath.join(onBox, "weights.npz"), "large\n");
      write(NodePath.join(onBox, "ignored/c.txt"), "never recorded\n");
      NodeFS.rmSync(NodePath.join(onBox, "gone.txt"));
      const first = yield* owner.end(1);
      assert.strictEqual(first.status, "ready");
      assert.deepEqual(
        first.files.map((file) => file.path),
        ["a.txt", "gone.txt", "new/b.txt", "weights.npz"],
      );
      assert.strictEqual(
        git(onBox, "diff", "--name-status", first.ref.replace(/1$/, "0"), first.ref),
        "M\ta.txt\nD\tgone.txt\nA\tnew/b.txt\nA\tweights.npz",
      );
      assert.strictEqual(git(onBox, "show", `${first.ref}:weights.npz`), "pointer");

      // A delegated child works in the same folder under its own thread, which has no box row.
      git(onBox, "checkout", "-q", "-b", "elsewhere");
      const child = yield* turns(cwd, "thread-child");
      yield* child.start(0);
      write(NodePath.join(onBox, "child.txt"), "child\n");
      const childTurn = yield* child.end(1);
      assert.strictEqual(childTurn.status, "ready");
      assert.deepEqual(
        childTurn.files.map((file) => file.path),
        ["child.txt"],
      );

      write(NodePath.join(onBox, "a.txt"), "three\n");
      yield* owner.rewind(first);

      assert.strictEqual(NodeFS.readFileSync(NodePath.join(onBox, "a.txt"), "utf8"), "two\n");
      assert.isFalse(NodeFS.existsSync(NodePath.join(onBox, "child.txt")));
      assert.isFalse(NodeFS.existsSync(NodePath.join(onBox, "gone.txt")));
      assert.isTrue(NodeFS.existsSync(NodePath.join(onBox, "ignored/c.txt")));
      assert.strictEqual(
        NodeFS.readFileSync(NodePath.join(sibling, "a.txt"), "utf8"),
        "sibling's own edit\n",
      );
      assert.deepEqual(leftovers(), []);
      // This machine has the clone but never the worktree or a checkpoint of it.
      assert.isFalse(NodeFS.existsSync(cwd));
      assert.strictEqual(git(NodePath.join(server, "Code", "repo"), "for-each-ref", "refs/t3"), "");
      assert.lengthOf(agent.state.fsWriteCalls, 1);
    }),
  ),
);

it.live("a box that lost the worker file gets it again", () =>
  withBox(({ box, cwd, onBox, agent, git }) =>
    Effect.gen(function* () {
      const { checkpoints } = yield* GitVcsDriver.makeVcsDriverShape();
      yield* checkpoints.captureCheckpoint({ cwd, checkpointRef: ref(0) });
      NodeFS.rmSync(NodePath.join(box, "tmp"), { recursive: true });
      yield* checkpoints.captureCheckpoint({ cwd, checkpointRef: ref(1) });
      assert.strictEqual(
        git(onBox, "rev-parse", `${ref(1)}^{tree}`),
        git(onBox, "rev-parse", `${ref(0)}^{tree}`),
      );
      assert.lengthOf(agent.state.fsWriteCalls, 2);
    }),
  ),
);

it.live("a folder of this machine is captured here", () =>
  withBox(({ server, agent, git, write }) =>
    Effect.gen(function* () {
      const repo = NodePath.join(server, "Code", "repo");
      const local = NodePath.join(server, "worktrees", "local");
      git(repo, "worktree", "add", "-q", "-b", "local", local);
      const thread = yield* turns(local, "thread-local");
      yield* thread.start(0);
      write(NodePath.join(local, "a.txt"), "two\n");
      const turn = yield* thread.end(1);
      assert.deepEqual(
        turn.files.map((file) => file.path),
        ["a.txt"],
      );
      write(NodePath.join(local, "a.txt"), "three\n");
      yield* thread.rewind(turn);
      assert.strictEqual(NodeFS.readFileSync(NodePath.join(local, "a.txt"), "utf8"), "two\n");
      assert.lengthOf(agent.state.spawns, 0);
    }),
  ),
);

it.live("a turn end leaves a box that is not running alone and records the failure", () =>
  withBox(({ cwd, register, starts, agent }) =>
    Effect.gen(function* () {
      const thread = yield* turns(cwd, "thread-owner");
      for (const state of ["stopped", "hibernated", "provisioning", "error"] as const) {
        yield* register(state);
        const turn = yield* thread.end(1).pipe(
          Effect.map(({ status }) => status),
          Effect.orElseSucceed(() => "error"),
        );
        assert.strictEqual(turn, "error", state);
      }
      assert.lengthOf(starts, 0);
      assert.lengthOf(agent.state.spawns, 0);
    }),
  ),
);

// The box can begin to stop after the capture saw it running; a background caller changes nothing.
it.live.each([VcsProcess.RunningSessionBoxOnly, VcsProcess.Background])(
  "no answer from a stopping box passes for a checkpoint",
  (caller) =>
    Effect.gen(function* () {
      const boxes = {
        getBoxForPath: () => Effect.succeed({ boxId: BOX_ID, state: "running" }),
        runCommand: () => Effect.succeed(null),
      } as unknown as T4SessionBoxManager.T4SessionBoxManager["Service"];
      const { checkpoints } = yield* GitVcsDriver.makeVcsDriverShape();
      const cwd = "/t3/worktrees/wt";
      const tags = yield* Effect.all([
        Effect.flip(checkpoints.captureCheckpoint({ cwd, checkpointRef: ref(0) })),
        Effect.flip(checkpoints.resolveCleanHead(cwd)),
        Effect.flip(checkpoints.hasCheckpointRef({ cwd, checkpointRef: ref(0) })),
        Effect.flip(checkpoints.restoreCheckpoint({ cwd, checkpointRef: ref(0) })),
      ]).pipe(
        Effect.map((errors) => errors.map((error) => error._tag)),
        Effect.provideService(caller, true),
        Effect.provideService(T4SessionBoxManager.T4SessionBoxManager, boxes),
      );
      assert.deepEqual(
        tags,
        Array.from(tags, () => "VcsProcessSpawnError"),
      );
    }).pipe(Effect.provide(layerHost)),
);

it.live("an error on the box keeps its kind, and a slow staging can be prepared there", () =>
  Effect.gen(function* () {
    const requests: Array<{ readonly stdin: string; readonly wakeIfStopped?: boolean }> = [];
    const timeout = new VcsProcessTimeoutError({
      operation: VcsProcess.CHECKPOINT_CAPTURE_OPERATION,
      command: "git",
      cwd: "/t3/worktrees/wt",
      timeoutMs: 30_000,
    });
    const boxes = {
      getBoxForPath: () => Effect.succeed({ boxId: BOX_ID, state: "running" }),
      runCommand: (_box: string, input: (typeof requests)[number]) =>
        Effect.sync(() => {
          requests.push(input);
          const error = { ...timeout, _tag: timeout._tag };
          return {
            code: 0,
            signal: null,
            stdout: JSON.stringify(
              requests.length === 1
                ? { ok: false, error, prepareObjectsIn: "/srv/Code/repo/.git" }
                : { ok: true, value: null },
            ),
            stderr: "",
            stdoutTruncated: false,
            stderrTruncated: false,
            timedOut: false,
          };
        }),
    } as unknown as T4SessionBoxManager.T4SessionBoxManager["Service"];
    const { checkpoints } = yield* GitVcsDriver.makeVcsDriverShape();
    let prepare: Effect.Effect<void, VcsError> = Effect.die("staging did not time out");
    yield* Effect.gen(function* () {
      const error = yield* checkpoints
        .captureCheckpoint({
          cwd: "/t3/worktrees/wt",
          checkpointRef: ref(1),
          previousCheckpointRef: ref(0),
          onStagingTimeout: (job) => {
            prepare = job;
          },
        })
        .pipe(Effect.flip);
      assert.deepEqual(error, timeout);
      yield* prepare;
    }).pipe(Effect.provideService(T4SessionBoxManager.T4SessionBoxManager, boxes));
    assert.deepEqual(JSON.parse(requests[1]!.stdin), {
      op: "prepareObjects",
      input: {
        cwd: "/t3/worktrees/wt",
        checkpointRef: ref(1),
        prepareObjectsIn: "/srv/Code/repo/.git",
      },
    });
    assert.deepEqual(
      requests.map(({ wakeIfStopped }) => wakeIfStopped),
      [true, false],
    );
  }).pipe(Effect.provide(layerHost)),
);

/** A content filter that hangs the first time Git runs it for a `.slow` file. */
const hangOnce = (
  { tmp, onBox, git, write }: Effect.Success<ReturnType<typeof makeBox>>,
  direction: "clean" | "smudge",
) => {
  const script = NodePath.join(tmp, "hang.sh");
  const started = NodePath.join(tmp, "started");
  write(
    script,
    `if [ -e "${started}.armed" ]; then mv "${started}.armed" "${started}.tmp"; echo $$ > "${started}.tmp"; mv "${started}.tmp" "${started}"; sleep 60; fi\ncat\n`,
  );
  git(onBox, "config", `filter.hang.${direction}`, `sh ${script}`);
  write(NodePath.join(onBox, ".gitattributes"), "*.slow filter=hang\n");
  return {
    arm: () => write(`${started}.armed`, ""),
    started: waitFor(started),
    pid: () => Number(NodeFS.readFileSync(started, "utf8")),
  };
};

it.live("an interrupted capture ends on the box before its caller goes on", () =>
  withBox((fixture) =>
    Effect.gen(function* () {
      const { cwd, onBox, git, write, leftovers } = fixture;
      const hang = hangOnce(fixture, "clean");
      write(NodePath.join(onBox, "big.slow"), "slow\n");
      const { checkpoints } = yield* GitVcsDriver.makeVcsDriverShape();
      hang.arm();
      const capture = yield* checkpoints
        .captureCheckpoint({ cwd, checkpointRef: ref(0) })
        .pipe(Effect.forkChild);
      yield* hang.started;
      yield* Fiber.interrupt(capture);

      assert.isFalse(isAlive(hang.pid()));
      assert.deepEqual(leftovers(), []);
      assert.strictEqual(git(onBox, "for-each-ref", "refs/t3"), "");
      yield* checkpoints.captureCheckpoint({ cwd, checkpointRef: ref(0) });
      assert.strictEqual(git(onBox, "show", `${ref(0)}:big.slow`), "slow");
    }),
  ),
);

it.live("an interrupted going back puts the folder back after the restore on the box ended", () =>
  withBox((fixture) =>
    Effect.gen(function* () {
      const { cwd, onBox, git, write, leftovers } = fixture;
      const hang = hangOnce(fixture, "smudge");
      const thread = yield* turns(cwd, "thread-owner");
      write(NodePath.join(onBox, "big.slow"), "one\n");
      yield* thread.start(0);
      write(NodePath.join(onBox, "a.txt"), "two\n");
      const turn = yield* thread.end(1);
      write(NodePath.join(onBox, "big.slow"), "now\n");
      write(NodePath.join(onBox, "a.txt"), "now\n");
      hang.arm();
      const rewind = yield* thread.rewind(turn).pipe(Effect.forkChild);
      yield* hang.started;
      yield* Fiber.interrupt(rewind);

      assert.isFalse(isAlive(hang.pid()));
      assert.strictEqual(NodeFS.readFileSync(NodePath.join(onBox, "big.slow"), "utf8"), "now\n");
      assert.strictEqual(NodeFS.readFileSync(NodePath.join(onBox, "a.txt"), "utf8"), "now\n");
      assert.deepEqual(leftovers(), []);
      assert.notInclude(git(onBox, "for-each-ref", "refs/t3"), "pre-rewind");
    }),
  ),
);

it.live.each(["VcsProcess", "GitVcsDriver"] as const)(
  "%s: git on a running box goes on while 10 git calls wait for other boxes (AI-844)",
  (runner) =>
    withBox(({ cwd }) =>
      Effect.gen(function* () {
        const real = yield* T4SessionBoxManager.T4SessionBoxManager;
        const running = (yield* real.getBoxForPath(cwd))!;
        const waiting: Array<string> = [];
        const isOff = (boxId: string) => boxId.startsWith("box-off");
        const wait = (boxId: string) =>
          Effect.suspend(() => {
            waiting.push(boxId);
            return Effect.never;
          });
        // Every place among the running boxes is taken, so the others never get ready.
        const boxes: T4SessionBoxManager.T4SessionBoxManager["Service"] = {
          ...real,
          getBoxForPath: (path) =>
            path.startsWith("/off/")
              ? Effect.succeed({ ...running, boxId: `box-off-${path.slice(5)}`, state: "stopped" })
              : real.getBoxForPath(path),
          ensureBoxReady: (boxId, options) =>
            isOff(boxId) ? wait(boxId) : real.ensureBoxReady(boxId, options),
          runCommand: (boxId, input) =>
            isOff(boxId) ? wait(boxId) : real.runCommand(boxId, input),
        };
        const commands = yield* VcsProcess.VcsProcess;
        const driver = yield* GitVcsDriver.GitVcsDriver;
        const head = (folder: string) => {
          const input = { operation: "test.head", cwd: folder, args: ["rev-parse", "HEAD"] };
          const output =
            runner === "VcsProcess"
              ? commands.run({ ...input, command: "git" }).pipe(
                  Effect.map(({ stdout }) => stdout.trim()),
                  Effect.orDie,
                )
              : driver.execute(input).pipe(
                  Effect.map(({ stdout }) => stdout.trim()),
                  Effect.orDie,
                );
          return output.pipe(Effect.provideService(T4SessionBoxManager.T4SessionBoxManager, boxes));
        };
        yield* Effect.forEach(Array.from({ length: 10 }), (_, index) =>
          head(`/off/${index}`).pipe(Effect.ignore, Effect.forkChild({ startImmediately: true })),
        );
        const commit = yield* head(cwd).pipe(Effect.timeoutOption("10 seconds"));
        assert.match(
          Option.getOrElse(commit, () => "git waited"),
          /^[0-9a-f]{40}$/,
        );
        assert.lengthOf(waiting, 10);
      }).pipe(Effect.provide(layerGitDriver)),
    ),
);
