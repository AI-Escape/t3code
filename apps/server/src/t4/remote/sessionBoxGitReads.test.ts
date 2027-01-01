// oxlint-disable effecttsgo/node-builtin-import -- mock boxes with disks of their own, made with real git.
/**
 * t4 fork (AI-854): git reads of Session Boxes. Each mock box keeps its files under a root of its
 * own, so a step that looks on the server's disk fails as in production.
 */
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { SourceControlProviderKind } from "@t3tools/contracts";
import * as SourceControlProvider from "@t3tools/source-control-core/server/SourceControlProvider";
import { assert, expect, it } from "@effect/vitest";
import type * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as TestClock from "effect/testing/TestClock";

import {
  backgroundPolicyTestLayer,
  pullRequestServiceTestLayer,
} from "../../../testkit/PullRequestFixtures.ts";
import * as ServerConfig from "../../config.ts";
import * as GitManager from "../../git/GitManager.ts";
import * as GitWorkflowService from "../../git/GitWorkflowService.ts";
import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../../orchestration-v2/ProjectStore.ts";
import * as SqlitePersistence from "../../persistence/Sqlite.ts";
import * as ProjectSetupScriptRunner from "../../project/ProjectSetupScriptRunner.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as SourceControlProviderRegistry from "../../sourceControl/SourceControlProviderRegistry.ts";
import * as TextGeneration from "../../textGeneration/TextGeneration.ts";
import * as GitVcsDriver from "../../vcs/GitVcsDriver.ts";
import * as VcsDriverRegistry from "../../vcs/VcsDriverRegistry.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import * as VcsProjectConfig from "../../vcs/VcsProjectConfig.ts";
import * as VcsStatusBroadcaster from "../../vcs/VcsStatusBroadcaster.ts";
import * as T4Sql from "../T4Sql.ts";
import { startMockSessionAgent } from "./SessionBoxMockAgent.testkit.ts";
import { ensureSessionBoxKeyPair, type SessionBoxConfig } from "./sessionBoxConfig.ts";
import * as SessionBoxGitReads from "./sessionBoxGitReads.ts";
import * as T4SessionBoxManager from "./T4SessionBoxManager.ts";
import * as T4SessionBoxStore from "./T4SessionBoxStore.ts";

const NOW = "2027-01-01T10:00:00.000Z";

/** A program on a box that wins over the real one. */
const writeProgram = (bin: string, name: string, script: string) =>
  NodeFS.writeFileSync(NodePath.join(bin, name), `#!/bin/sh\n${script}\n`, { mode: 0o755 });

/**
 * `srvr/Code/repo` is the server's clone; box `n` has its own clone and worktree under `bx0n`. The
 * names are equally long, so the mock can turn one path into the other inside counted output.
 */
const makeBoxes = Effect.fn("makeBoxes")(function* (boxes: ReadonlyArray<"healthy" | "gitHangs">) {
  const tmp = yield* Effect.acquireRelease(
    Effect.sync(() =>
      NodeFS.realpathSync(NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-reads-"))),
    ),
    (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
  );
  const git = (cwd: string, ...args: ReadonlyArray<string>) =>
    NodeChildProcess.execFileSync("git", ["-C", cwd, ...args], { encoding: "utf8" }).trim();
  const server = NodePath.join(tmp, "srvr");
  const origin = NodePath.join(tmp, "origin");
  NodeFS.mkdirSync(origin, { recursive: true });
  NodeFS.writeFileSync(NodePath.join(origin, "a.txt"), "one\n");
  git(origin, "init", "-q", "-b", "main");
  git(origin, "config", "user.email", "box@example.test");
  git(origin, "config", "user.name", "Box");
  git(origin, "add", ".");
  git(origin, "commit", "-q", "-m", "initial");
  const clone = (side: string) => {
    const repo = NodePath.join(side, "Code", "repo");
    NodeFS.mkdirSync(NodePath.join(side, "worktrees"), { recursive: true });
    git(tmp, "clone", "-q", origin, repo);
    git(repo, "config", "user.email", "box@example.test");
    git(repo, "config", "user.name", "Box");
    return repo;
  };
  const serverRepo = clone(server);
  const homeDir = NodePath.join(tmp, "home");
  const pair = ensureSessionBoxKeyPair(
    NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem"),
  );
  const made = yield* Effect.forEach(boxes, (kind, index) =>
    Effect.gen(function* () {
      const name = `bx${String(index).padStart(2, "0")}`;
      const root = NodePath.join(tmp, name);
      const onBox = NodePath.join(root, "worktrees", name);
      git(clone(root), "worktree", "add", "-q", "-b", `feat/${name}`, onBox);
      const bin = NodePath.join(tmp, `bin-${name}`);
      NodeFS.mkdirSync(bin);
      if (kind === "gitHangs") writeProgram(bin, "git", "exec sleep 600");
      const agent = yield* Effect.acquireRelease(
        Effect.promise(() =>
          startMockSessionAgent({
            boxId: `box-${name}`,
            client: "usa-rs",
            publicKey: pair.publicKey,
            fsRoot: root,
            initialBootstrapped: true,
            pathView: [[server, root]],
            binDir: bin,
          }),
        ),
        (started) => Effect.promise(() => started.close()),
      );
      /** The worktree as T3 knows it; nothing is there on the server. */
      const cwd = NodePath.join(server, "worktrees", name);
      return { boxId: `box-${name}`, branch: `feat/${name}`, cwd, onBox, bin, agent };
    }),
  );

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
    maxRunning: 50,
    maxSnapshotBytes: 524_288_000,
    instanceType: "r8i.large",
    pricingMode: "spot-first",
    ed25519KeyPath: pair.privateKeyPath,
    snapshotDir: NodePath.join(tmp, "snaps"),
    activeIndexPath: NodePath.join(tmp, "session-boxes.active"),
    mockEndpoint: null,
    devboxBin: "/defaults/bin/devbox",
    devPortRange: { lo: 10400, hi: 10410 },
    mopePublicHost: null,
    worktreesDir: NodePath.join(server, "worktrees"),
  };
  const starts: Array<string> = [];
  /** What the cloud says about the machines. */
  const machines: { state: "running" | "stopped" } = { state: "running" };
  const layerBoxes = T4SessionBoxManager.layerWithOptions({
    config: () => config,
    awsDriver: {
      launch: async (input) => {
        starts.push(input.boxId);
        return { instanceId: `i-${input.boxId}`, privateIp: "127.0.0.1" };
      },
      start: async (input) => {
        starts.push(input.boxId);
        return { instanceId: input.instanceId, privateIp: "127.0.0.1" };
      },
      stop: async () => {},
      terminate: async () => {},
      describe: async () => ({ state: machines.state, privateIp: "127.0.0.1" }),
    },
    homeDir,
    healthPollIntervalMs: 20,
    healthTimeoutMs: 5_000,
  }).pipe(
    Layer.provideMerge(
      T4SessionBoxStore.layerWithOptions({ activeIndexPath: config.activeIndexPath }).pipe(
        Layer.provide(T4Sql.layerMemory),
      ),
    ),
  );
  const register = Effect.forEach(
    made,
    (box) =>
      Effect.flatMap(T4SessionBoxStore.T4SessionBoxStore, (store) =>
        store.upsertBox({
          boxId: box.boxId,
          threadId: `thread-${box.boxId}`,
          projectId: "p-1",
          worktreePath: box.cwd,
          branch: box.branch,
          instanceId: `i-${box.boxId}`,
          privateIp: "127.0.0.1",
          directEndpoint: box.agent.url,
          az: null,
          instanceType: null,
          pricingMode: "spot-first",
          state: "running",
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
        }),
      ),
    { discard: true },
  );
  const layer = Layer.mergeAll(
    VcsProcess.layer.pipe(Layer.provide(NodeServices.layer)),
    GitVcsDriver.layer.pipe(
      Layer.provide(ServerConfig.layerTest(tmp, { prefix: "t4-reads-config-" })),
      Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
    ),
    NodeServices.layer,
  ).pipe(Layer.provideMerge(layerBoxes));
  return { tmp, git, serverRepo, boxes: made, machines, starts, register, layer };
});

const unused = () => Effect.die(new Error("A status refresh does not need this"));

/** One open pull request for whichever branch is asked about. */
// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- GitHub is outside this server; a refresh only lists its pull requests.
const forge = SourceControlProvider.SourceControlProvider.of({
  kind: SourceControlProviderKind.make("github"),
  createsDraftChangeRequests: true,
  getDefaultBranch: () => Effect.succeed("main"),
  listChangeRequests: (input) =>
    Effect.succeed([
      {
        provider: SourceControlProviderKind.make("github"),
        number: 7,
        title: "Work",
        url: "https://github.com/acme/repo/pull/7",
        baseRefName: "main",
        headRefName: input.headSelector,
        state: "open",
        updatedAt: Option.none(),
      },
    ]),
  getChangeRequest: unused,
  createChangeRequest: unused,
  getRepositoryCloneUrls: unused,
  createRepository: unused,
  checkoutChangeRequest: unused,
});
const layerForge = Layer.succeed(SourceControlProviderRegistry.SourceControlProviderRegistry, {
  resolveLink: () => Effect.undefined,
  get: () => Effect.succeed(forge),
  resolveHandle: () => Effect.succeed({ provider: forge, context: null }),
  resolve: () => Effect.succeed(forge),
  discover: Effect.succeed([]),
});
// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- The text model is outside this server; a refresh never asks it.
const layerTextGeneration = Layer.succeed(TextGeneration.TextGeneration, {
  generateCommitMessage: unused,
  generatePrContent: unused,
  generateBranchName: unused,
  generateThreadTitle: unused,
  generateReviewGuide: unused,
  generateTranscriptionPostProcessing: unused,
});

/** What refreshes a session's status after a turn, above the layer of `makeBoxes`. */
const makeStatusLayer = (tmp: string) => {
  const layerNode = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer);
  const layerStores = Layer.merge(ProjectionStore.layer, ProjectStore.layer).pipe(
    Layer.provide(SqlitePersistence.layerMemory),
  );
  const layerRegistry = VcsDriverRegistry.layer.pipe(Layer.provide(VcsProjectConfig.layer));
  const layerGitManager = GitManager.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        layerTextGeneration,
        Layer.succeed(ProjectSetupScriptRunner.ProjectSetupScriptRunner, { runForThread: unused }),
        pullRequestServiceTestLayer(),
        ProviderRegistry.layerEmpty,
        ServerSettings.ServerSettingsService.layerTest(),
        layerForge,
        layerStores,
      ),
    ),
  );
  return VcsStatusBroadcaster.layer.pipe(
    Layer.provide(backgroundPolicyTestLayer()),
    Layer.provideMerge(
      GitWorkflowService.layer.pipe(
        Layer.provide(layerGitManager),
        Layer.provideMerge(layerRegistry),
      ),
    ),
    Layer.provide(ServerConfig.layerTest(tmp, { prefix: "t4-reads-status-" })),
    Layer.provide(layerNode),
  );
};

const background = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(Effect.provideService(GitVcsDriver.BackgroundGitWork, true));

it.live("boxes whose git hangs delay neither another box nor the server", () =>
  Effect.gen(function* () {
    const world = yield* makeBoxes([
      ...Array.from({ length: 12 }, () => "gitHangs" as const),
      "healthy",
    ]);
    yield* Effect.gen(function* () {
      yield* world.register;
      const driver = yield* GitVcsDriver.GitVcsDriver;
      const process = yield* VcsProcess.VcsProcess;
      const headOf = (cwd: string) =>
        driver
          .execute({ operation: "test.head", cwd, args: ["symbolic-ref", "--short", "HEAD"] })
          .pipe(
            Effect.map((result) => result.stdout.trim()),
            Effect.orDie,
          );
      const headByProcess = (cwd: string) =>
        process
          .run({
            operation: "test.head",
            command: "git",
            args: ["symbolic-ref", "--short", "HEAD"],
            cwd,
          })
          .pipe(
            Effect.map((result) => result.stdout.trim()),
            Effect.orDie,
          );
      const hanging = world.boxes.slice(0, 12);
      const healthy = world.boxes[12]!;
      for (const { cwd } of hanging) {
        for (const read of [headOf(cwd), headByProcess(cwd)]) {
          yield* Effect.forkScoped(Effect.ignore(background(read)));
          yield* Effect.forkScoped(Effect.ignore(read));
        }
      }
      yield* Effect.promise(() =>
        expect.poll(() => hanging.every(({ agent }) => agent.state.spawns.length > 0)).toBe(true),
      );
      for (const read of [headOf, headByProcess]) {
        for (const lane of [background, <A, E, R>(effect: Effect.Effect<A, E, R>) => effect]) {
          assert.equal(
            yield* lane(read(healthy.cwd)).pipe(Effect.timeout("5 seconds")),
            healthy.branch,
          );
          assert.equal(
            yield* lane(read(world.serverRepo)).pipe(Effect.timeout("5 seconds")),
            "main",
          );
        }
      }
    }).pipe(Effect.scoped, Effect.provide(world.layer));
  }).pipe(Effect.scoped),
);

it.live("the refresh after a turn reads a box in few trips and shows what its folder holds", () =>
  Effect.gen(function* () {
    const world = yield* makeBoxes(["healthy"]);
    const box = world.boxes[0]!;
    const root = NodePath.join(world.tmp, "bx00");
    const git = (...args: ReadonlyArray<string>) => world.git(box.onBox, ...args);
    const write = (name: string | Buffer, text: string) =>
      NodeFS.writeFileSync(Buffer.concat([Buffer.from(`${box.onBox}/`), Buffer.from(name)]), text);
    git("push", "-q", "-u", "origin", box.branch);
    yield* Effect.gen(function* () {
      yield* world.register;
      const store = yield* T4SessionBoxStore.T4SessionBoxStore;
      const status = yield* VcsStatusBroadcaster.VcsStatusBroadcaster;
      const afterTurn = Effect.fn("afterTurn")(function* (cwd: string) {
        const before = box.agent.state.spawns.length;
        yield* status.refreshLocalStatus(cwd);
        yield* status.refreshPullRequestStatus(cwd);
        return {
          calls: box.agent.state.spawns.slice(before),
          seen: JSON.stringify(yield* background(status.getStatus({ cwd }))).replaceAll(
            root,
            NodePath.join(world.tmp, "srvr"),
          ),
        };
      });
      yield* background(status.getStatus({ cwd: box.cwd }));
      yield* status.getStatus({ cwd: box.onBox });
      /** The status of the box equals that of the same folder read right on its own disk. */
      const check = Effect.fn("check")(function* (step: string, most: number) {
        const { calls, seen } = yield* afterTurn(box.cwd);
        const direct = yield* afterTurn(box.onBox);
        assert.deepEqual(JSON.parse(seen), JSON.parse(direct.seen), step);
        assert.isAtMost(
          calls.length,
          most,
          `${step}: ${calls.map((call) => [call.command, ...call.args].join(" ").slice(0, 400)).join("\n")}`,
        );
        return seen;
      });
      yield* check("the first time", 20);
      yield* check("nothing changed", 4);

      write("b.txt", "two\n");
      write("a.txt", "changed\n");
      write("new dir.txt", "three\n");
      // New files are first learned here, then counted with one more call.
      assert.include(yield* check("new files", 6), "b.txt");
      yield* check("the same new files again", 4);

      git("add", ".");
      git("commit", "-q", "-m", "second");
      const committed = yield* check("a commit", 4);
      assert.notInclude(committed, '"b.txt"');
      assert.include(committed, '"aheadCount":1');

      git("switch", "-q", "-c", "feat/other");
      assert.include(yield* check("another branch", 25), '"refName":"feat/other"');
      yield* check("the other branch again", 4);

      write(Buffer.from([0x66, 0xff, 0xfe, 0x67]), "no UTF-8 name\n");
      write('it\'s "quoted" $HOME.txt', "odd name\n");
      git("add", ".");
      yield* check("odd file names", 4);

      for (let index = 0; index < 6_000; index += 1) {
        write(`${String(index).padStart(5, "0")}-${"n".repeat(190)}.txt`, "");
      }
      yield* check("a list too long to share", 6);
      git("clean", "-fdq");
      git("reset", "-q", "--hard");

      writeProgram(box.bin, "mktemp", "exit 1");
      yield* check("trips fail", 40);
      NodeFS.rmSync(NodePath.join(box.bin, "mktemp"));
      yield* check("trips work again", 4);

      assert.equal((yield* store.getByBoxId(box.boxId))?.lastActiveAt, NOW);
      assert.deepEqual(world.starts, []);
    }).pipe(
      Effect.scoped,
      Effect.provide(makeStatusLayer(world.tmp).pipe(Layer.provideMerge(world.layer))),
    );
  }).pipe(Effect.scoped),
);

it.live("no status read starts a box, also when it has just stopped", () =>
  Effect.gen(function* () {
    const world = yield* makeBoxes(["healthy", "healthy"]);
    const [box, stopsNow] = [world.boxes[0]!, world.boxes[1]!];
    yield* Effect.gen(function* () {
      yield* world.register;
      const store = yield* T4SessionBoxStore.T4SessionBoxStore;
      const driver = yield* GitVcsDriver.GitVcsDriver;
      const status = yield* VcsStatusBroadcaster.VcsStatusBroadcaster;
      /** Every way in, as a browser tab, a finished turn and T3's own tools use them. */
      const readAll = (cwd: string) =>
        Effect.all(
          [
            Effect.ignore(status.getStatus({ cwd })),
            Effect.ignore(status.refreshStatus(cwd)),
            Effect.ignore(status.refreshStatus(cwd, { localOnly: true })),
            Effect.ignore(status.refreshBranchStatus({ cwd })),
            Effect.ignore(status.refreshLocalStatus(cwd)),
            Effect.ignore(status.refreshPullRequestStatus(cwd)),
            Effect.ignore(status.refreshAfterCheckout(cwd)),
            Effect.ignore(background(driver.statusDetails(cwd))),
          ],
          { discard: true },
        );
      yield* readAll(box.cwd);
      yield* readAll(stopsNow.cwd);
      assert.isAbove(stopsNow.agent.state.spawns.length, 0);

      yield* store.updateBox(box.boxId, { state: "stopped", updatedAt: NOW });
      const before = box.agent.state.spawns.length;
      yield* readAll(box.cwd);
      assert.equal(box.agent.state.spawns.length, before);
      assert.equal((yield* status.refreshStatus(box.cwd)).refName, box.branch);

      // Its record still says that it runs, as in the moments before T3 notices.
      world.machines.state = "stopped";
      yield* Effect.promise(() => stopsNow.agent.close());
      yield* readAll(stopsNow.cwd);

      for (const { boxId } of world.boxes) {
        assert.equal((yield* store.getByBoxId(boxId))?.lastActiveAt, NOW);
      }
      assert.deepEqual(world.starts, []);
    }).pipe(
      Effect.scoped,
      Effect.provide(makeStatusLayer(world.tmp).pipe(Layer.provideMerge(world.layer))),
    );
  }).pipe(Effect.scoped),
);

it.live("the repository of a box folder is looked up once", () =>
  Effect.gen(function* () {
    const world = yield* makeBoxes(["healthy"]);
    const box = world.boxes[0]!;
    yield* Effect.gen(function* () {
      yield* world.register;
      const registry = yield* VcsDriverRegistry.VcsDriverRegistry;
      const first = yield* registry.detect({ cwd: box.cwd });
      assert.equal(first?.kind, "git");
      const before = box.agent.state.spawns.length;
      yield* registry.detect({ cwd: box.cwd });
      assert.equal(box.agent.state.spawns.length, before);
    }).pipe(
      Effect.scoped,
      Effect.provide(makeStatusLayer(world.tmp).pipe(Layer.provideMerge(world.layer))),
    );
  }).pipe(Effect.scoped),
);

it.live("a branch that came meanwhile counts at once for whoever asks in the foreground", () =>
  Effect.gen(function* () {
    const world = yield* makeBoxes(["healthy"]);
    const box = world.boxes[0]!;
    yield* Effect.gen(function* () {
      yield* world.register;
      const driver = yield* GitVcsDriver.GitVcsDriver;
      world.git(box.onBox, "config", `branch.${box.branch}.gh-merge-base`, "parent");
      world.git(box.onBox, "commit", "-q", "--allow-empty", "-m", "work");
      const ahead = Effect.map(driver.statusDetailsLocal(box.cwd), (status) => status.aheadCount);
      assert.equal(yield* background(ahead), 1);
      world.git(box.onBox, "branch", "parent");
      assert.equal(yield* ahead, 0);
    }).pipe(Effect.scoped, Effect.provide(world.layer));
  }).pipe(Effect.scoped),
);

it.live("new files of a box count and show in its changes before they are added", () =>
  Effect.gen(function* () {
    const world = yield* makeBoxes(["healthy"]);
    const box = world.boxes[0]!;
    const git = (...args: ReadonlyArray<string>) => world.git(box.onBox, ...args);
    const write = (name: string, text: string) => {
      NodeFS.mkdirSync(NodePath.dirname(NodePath.join(box.onBox, name)), { recursive: true });
      NodeFS.writeFileSync(NodePath.join(box.onBox, name), text);
    };
    yield* Effect.gen(function* () {
      yield* world.register;
      const driver = yield* GitVcsDriver.GitVcsDriver;
      const totals = (cwd: string) =>
        Effect.map(
          driver.statusDetailsLocal(cwd, { includeBranchChanges: true }),
          (status) => status.branchChanges,
        );
      const newFile = 'new dir/it\'s "new" $HOME.txt';
      const changes = (cwd: string, path?: string) =>
        Effect.map(
          driver.getReviewDiffPreview({
            cwd,
            ...(path === undefined
              ? {}
              : { file: { path, previousPath: null, sourceKind: "working-tree" as const } }),
          }),
          ({ sources }) =>
            sources.map(({ kind, diff, files, truncated }) => ({
              kind,
              diff,
              truncated,
              files: files?.map((file) => [file.path, file.additions, file.deletions]),
            })),
        );
      /** The same as the folder read right on its own disk. */
      const check = Effect.fn("check")(function* (step: string) {
        const seen = yield* changes(box.cwd);
        assert.deepEqual(seen, yield* changes(box.onBox), step);
        assert.deepEqual(yield* background(totals(box.cwd)), yield* totals(box.onBox), step);
        return seen;
      });

      write("a.txt", "changed\n");
      write(newFile, "one\ntwo\n");
      write("-dash.txt", "three\n");
      const seen = yield* check("new files");
      assert.include(JSON.stringify(seen), "-dash.txt");
      assert.deepEqual(yield* changes(box.cwd, newFile), yield* changes(box.onBox, newFile));
      assert.equal((yield* changes(box.cwd, newFile))[0]?.files?.length, 1);

      git("rm", "-q", "--cached", "a.txt");
      git("init", "-q", "empty nested");
      yield* check("a file deleted from git only, and a nested repository without a commit");

      NodeFS.writeFileSync(NodePath.join(box.onBox, "huge.bin"), "");
      NodeFS.truncateSync(NodePath.join(box.onBox, "huge.bin"), 300 * 1024 * 1024);
      assert.isUndefined((yield* check("more than git may read"))[0]?.files);
      NodeFS.rmSync(NodePath.join(box.onBox, "huge.bin"));

      git("checkout", "-q", "--orphan", "fresh");
      yield* check("no commit yet");

      // Folders of earlier runs go, and one that may be in use stays.
      const temp = (name: string, ageMinutes: number) => {
        const folder = NodeFS.mkdtempSync(
          NodePath.join(NodeOS.tmpdir(), `t3code-review-index-${name}-`),
        );
        const at = Date.parse(NOW) / 1_000;
        if (ageMinutes > 0) NodeFS.utimesSync(folder, at, at);
        return folder;
      };
      const [old, recent] = [temp("old", 20), temp("recent", 0)];
      yield* changes(box.cwd);
      assert.deepEqual([NodeFS.existsSync(old), NodeFS.existsSync(recent)], [false, true]);
      NodeFS.rmSync(recent, { recursive: true });

      // A box that cannot do it says so. "No new files" would hide them again.
      writeProgram(box.bin, "mktemp", "exit 1");
      assert.include((yield* Effect.flip(changes(box.cwd))).detail, "new files");
      assert.isUndefined(yield* background(totals(box.cwd)));
    }).pipe(Effect.scoped, Effect.provide(world.layer));
  }).pipe(Effect.scoped),
);

it.live("the unchanged lines around an edit on a box can be shown", () =>
  Effect.gen(function* () {
    const world = yield* makeBoxes(["healthy"]);
    const box = world.boxes[0]!;
    yield* Effect.gen(function* () {
      yield* world.register;
      const driver = yield* GitVcsDriver.GitVcsDriver;
      NodeFS.writeFileSync(NodePath.join(box.onBox, "a.txt"), "one\nmore\n");
      NodeFS.writeFileSync(NodePath.join(world.tmp, "outside.txt"), "private\n");
      NodeFS.symlinkSync(
        NodePath.join(world.tmp, "outside.txt"),
        NodePath.join(box.onBox, "link.txt"),
      );
      const contents = (path: string, changeType: "change" | "new") =>
        driver.getReviewDiffFileContents({
          cwd: box.cwd,
          sourceKind: "working-tree",
          changeType,
          baseRef: "HEAD",
          headRef: null,
          oldPath: path,
          newPath: path,
        });
      assert.deepEqual(yield* contents("a.txt", "change"), {
        oldContents: "one\n",
        newContents: "one\nmore\n",
      });
      assert.include((yield* Effect.flip(contents("link.txt", "new"))).detail, "outside");
      assert.include((yield* Effect.flip(contents("gone.txt", "new"))).detail, "resolve");
    }).pipe(Effect.scoped, Effect.provide(world.layer));
  }).pipe(Effect.scoped),
);

it.live("only background reads of the refreshed folder take its answers", () =>
  Effect.gen(function* () {
    const world = yield* makeBoxes(["healthy", "healthy"]);
    const [box, other] = [world.boxes[0]!, world.boxes[1]!];
    yield* Effect.gen(function* () {
      yield* world.register;
      const driver = yield* GitVcsDriver.GitVcsDriver;
      let forgotten = 0;
      const inRefresh = Effect.provideService(SessionBoxGitReads.CurrentSessionBoxGitRefresh, {
        cwd: box.cwd,
        answer: () =>
          Effect.succeed({
            exitCode: 0,
            stdout: Buffer.from("shared\n"),
            stderr: new Uint8Array(),
          }),
        forget: () => {
          forgotten += 1;
        },
      });
      const head = (cwd: string) =>
        driver
          .execute({ operation: "test.head", cwd, args: ["symbolic-ref", "--short", "HEAD"] })
          .pipe(Effect.map((result) => result.stdout.trim()));
      assert.equal(yield* inRefresh(background(head(box.cwd))), "shared");
      assert.equal(yield* inRefresh(head(box.cwd)), box.branch);
      assert.equal(yield* inRefresh(background(head(other.cwd))), other.branch);
      assert.equal(yield* inRefresh(background(head(world.serverRepo))), "main");
      assert.equal(forgotten, 0);
      yield* inRefresh(
        background(
          driver.execute({
            operation: "test.write",
            cwd: box.cwd,
            args: ["update-ref", "refs/heads/kept", "HEAD"],
          }),
        ),
      );
      assert.equal(forgotten, 1);
    }).pipe(Effect.scoped, Effect.provide(world.layer));
  }).pipe(Effect.scoped),
);

it.live("one trip keeps every command's bytes, exit code and environment apart", () =>
  Effect.gen(function* () {
    const world = yield* makeBoxes(["healthy"]);
    const box = world.boxes[0]!;
    yield* Effect.gen(function* () {
      yield* world.register;
      const boxes = yield* T4SessionBoxManager.T4SessionBoxManager;
      const common = { GIT_OPTIONAL_LOCKS: "0" };
      const answers = yield* SessionBoxGitReads.readFromSessionBox(boxes, {
        boxId: box.boxId,
        cwd: box.cwd,
        reads: [
          { args: ["rev-parse", "--verify", "refs/heads/it's $missing"], env: common },
          { args: ["symbolic-ref", "--short", "HEAD"], env: common },
          {
            args: ["config", "--get", "t4.probe"],
            env: {
              ...common,
              GIT_CONFIG_COUNT: "1",
              GIT_CONFIG_KEY_0: "t4.probe",
              GIT_CONFIG_VALUE_0: "it's\nset",
            },
          },
          { args: ["config", "--get", "t4.probe"], env: common },
          { args: ["rev-parse", "--is-inside-work-tree"], env: common },
        ],
      });
      const text = (answers ?? []).map((answer) => [
        answer?.exitCode,
        Buffer.from(answer?.stdout ?? []).toString(),
      ]);
      assert.deepEqual(text, [
        [128, ""],
        [0, `${box.branch}\n`],
        [0, "it's\nset\n"],
        [1, ""],
        [0, "true\n"],
      ]);
      assert.include(Buffer.from(answers?.[0]?.stderr ?? []).toString(), "fatal:");
      assert.equal(box.agent.state.spawns.length, 1);
    }).pipe(Effect.scoped, Effect.provide(world.layer));
  }).pipe(Effect.scoped),
);

/** A box that answers each read with a count, so an old answer shows. */
const makeCountingBox = (tripTime: Duration.Input = 0) => {
  const trips: Array<ReadonlyArray<string>> = [];
  let asked = 0;
  const ask = (reads: ReadonlyArray<SessionBoxGitReads.SessionBoxGitRead>) =>
    Effect.sync(() => {
      trips.push(reads.map((read) => read.args.join(" ")));
      asked += 1;
      return reads.map(() => ({
        exitCode: asked,
        stdout: new Uint8Array(),
        stderr: new Uint8Array(),
      }));
    }).pipe(Effect.delay(tripTime));
  const read = Effect.fnUntraced(function* (...args: ReadonlyArray<string>) {
    const refresh = yield* SessionBoxGitReads.CurrentSessionBoxGitRefresh;
    return (yield* refresh!.answer({ args, env: {} }, ask))?.exitCode ?? null;
  });
  return { trips, read };
};

const folder = (cwd: string, branch: string, projectId = "p-1") => ({
  cwd,
  kind: "local",
  projectId,
  branch: () => branch,
});

it.effect("a refresh asks once for the reads its last run used, and never reuses an answer", () =>
  Effect.gen(function* () {
    const { trips, read } = makeCountingBox();
    const inRefresh = SessionBoxGitReads.makeSessionBoxGitRefreshes();
    const refresh = inRefresh(
      folder("/w/a", "feat/a"),
      Effect.all([read("head"), read("status"), read("refs"), read("head")]),
    );
    assert.deepEqual(yield* refresh, [null, null, null, null]);
    assert.deepEqual(trips, []);
    // The second look at the branch runs by itself: it asks whether the branch moved meanwhile.
    assert.deepEqual(yield* refresh, [1, 1, 1, null]);
    // A second later a commit may be in, so the next refresh asks the box again.
    yield* TestClock.adjust("1 second");
    assert.deepEqual(yield* refresh, [2, 2, 2, null]);
    assert.deepEqual(trips, [
      ["head", "status", "refs"],
      ["head", "status", "refs"],
    ]);
  }),
);

it.effect("answers end when something may have changed, when they age and with their refresh", () =>
  Effect.gen(function* () {
    const { trips, read } = makeCountingBox();
    const inRefresh = SessionBoxGitReads.makeSessionBoxGitRefreshes();
    const changing = inRefresh(
      folder("/w/a", "feat/a"),
      Effect.gen(function* () {
        const before = [yield* read("head"), yield* read("status")];
        (yield* SessionBoxGitReads.CurrentSessionBoxGitRefresh)!.forget();
        return [...before, yield* read("refs"), yield* read("upstream")];
      }),
    );
    yield* changing;
    assert.deepEqual(yield* changing, [1, 1, 2, 2]);
    assert.deepEqual(trips, [
      ["head", "status"],
      ["refs", "upstream"],
    ]);

    const slow = inRefresh(
      folder("/w/b", "feat/b", "p-2"),
      Effect.gen(function* () {
        const first = yield* read("head");
        yield* Effect.sleep("6 seconds");
        return [first, yield* read("status"), yield* read("refs")];
      }),
    );
    for (const expected of [
      [null, null, null],
      [3, 4, 4],
    ]) {
      const fiber = yield* Effect.forkChild(slow);
      yield* TestClock.adjust("6 seconds");
      assert.deepEqual(yield* Fiber.join(fiber), expected);
    }

    const left = yield* inRefresh(
      folder("/w/a", "feat/a"),
      Effect.gen(function* () {
        yield* read("head");
        return yield* read("status").pipe(Effect.delay("1 second"), Effect.forkDetach);
      }),
    );
    yield* TestClock.adjust("1 second");
    assert.equal(yield* Fiber.join(left), null);
  }),
);

it.effect("a slow box is still asked once", () =>
  Effect.gen(function* () {
    const { trips, read } = makeCountingBox("20 seconds");
    const refresh = SessionBoxGitReads.makeSessionBoxGitRefreshes()(
      folder("/w/a", "feat/a"),
      Effect.all([read("head"), read("status"), read("refs")]),
    );
    yield* refresh;
    const fiber = yield* Effect.forkChild(refresh);
    yield* TestClock.adjust("20 seconds");
    assert.deepEqual(yield* Fiber.join(fiber), [1, 1, 1]);
    assert.equal(trips.length, 1);
  }),
);

it.effect("a new folder starts from another one of its project, under its own branch", () =>
  Effect.gen(function* () {
    const { trips, read } = makeCountingBox();
    const inRefresh = SessionBoxGitReads.makeSessionBoxGitRefreshes();
    const refresh = (cwd: string, branch: string, projectId: string) =>
      inRefresh(
        folder(cwd, branch, projectId),
        Effect.all([
          read("rev-parse", `refs/heads/${branch}`),
          read("config", `branch.${branch}.remote`),
          read("rev-list", `origin/${branch}...${branch}`),
          read("rev-parse", `refs/heads/x${branch}x`),
        ]),
      );
    yield* refresh("/w/a", "a", "p-1");
    assert.deepEqual(yield* refresh("/w/b", "feat/b", "p-1"), [1, 1, 1, null]);
    assert.deepEqual(yield* refresh("/w/c", "c", "p-2"), [null, null, null, null]);
    assert.deepEqual(trips, [
      [
        "rev-parse refs/heads/feat/b",
        "config branch.feat/b.remote",
        "rev-list origin/feat/b...feat/b",
        "rev-parse refs/heads/xax",
      ],
    ]);
  }),
);

it.effect("a folder whose situation changed asks as another folder of its project did", () =>
  Effect.gen(function* () {
    const { trips, read } = makeCountingBox();
    const inRefresh = SessionBoxGitReads.makeSessionBoxGitRefreshes();
    const commit = "0123456789abcdef0123456789abcdef01234567";
    const refresh = (cwd: string, branch: string, ...reads: ReadonlyArray<string>) =>
      inRefresh(
        folder(cwd, branch),
        Effect.forEach(reads, (args) => read(...args.split(" "))),
      );
    yield* refresh("/w/a", "a", "head", `diff ${commit}`, "config a", "base");
    yield* refresh("/w/b", "b", "head", "upstream");
    trips.length = 0;
    yield* refresh("/w/b", "b", "head", "config b", "base");
    assert.deepEqual(trips, [
      ["head", "upstream"],
      ["config b", "base"],
    ]);
    trips.length = 0;
    yield* refresh("/w/c", "c", "head", "upstream");
    assert.deepEqual(trips, [["head", "config c", "base", "upstream"]]);
  }),
);

it("only plain reads share a trip", () => {
  const shares = (...args: ReadonlyArray<string>) =>
    SessionBoxGitReads.isSharedSessionBoxRead({ args, env: {} });
  for (const args of [
    ["status", "--porcelain=2"],
    ["-c", "core.quotePath=false", "rev-parse", "HEAD"],
    ["config", "--get", "branch.a.remote"],
    ["symbolic-ref", "--quiet", "--short", "HEAD"],
    ["remote"],
    ["remote", "get-url", "origin"],
  ]) {
    assert.isTrue(shares(...args), args.join(" "));
  }
  for (const args of [
    ["fetch", "origin"],
    ["config", "branch.a.remote", "origin"],
    ["symbolic-ref", "HEAD", "refs/heads/a"],
    ["remote", "set-head", "origin", "main"],
    ["update-ref", "refs/heads/a", "HEAD"],
    ["rev-parse", "x".repeat(3_000)],
    [],
  ]) {
    assert.isFalse(shares(...args), args.join(" "));
  }
});
