// oxlint-disable effecttsgo/node-builtin-import -- mock boxes with disks of their own, made with real git.
/**
 * t4 fork (AI-854): a server with Session Boxes, for tests of git on them. Each mock box keeps its
 * files under a root of its own, so a step that looks on the server's disk fails as in production.
 */
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { SourceControlProviderKind } from "@t3tools/contracts";
import * as SourceControlProvider from "@t3tools/source-control-core/server/SourceControlProvider";
import { it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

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
import * as T4SessionBoxManager from "./T4SessionBoxManager.ts";
import * as T4SessionBoxStore from "./T4SessionBoxStore.ts";

export const NOW = "2027-01-01T10:00:00.000Z";

/** A program on a box that wins over the real one. */
export const writeProgram = (bin: string, name: string, script: string) =>
  NodeFS.writeFileSync(NodePath.join(bin, name), `#!/bin/sh\n${script}\n`, { mode: 0o755 });

/**
 * `srvr/Code/repo` is the server's clone; box `n` has its own clone and worktree under `bx0n`. The
 * names are equally long, so the mock can turn one path into the other inside counted output.
 */
export const makeBoxes = Effect.fn("makeBoxes")(function* (
  boxes: ReadonlyArray<"healthy" | "gitHangs">,
) {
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

export const background = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(Effect.provideService(GitVcsDriver.BackgroundGitWork, true));

const unused = () => Effect.die(new Error("A status refresh does not need this"));

interface PullRequest {
  readonly title: string;
  readonly body: string;
}

/** With `created`, the pull requests that T3 opened; without, one for whichever branch is asked about. */
// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- GitHub is outside this server; T3 lists its pull requests and opens one.
const makeForge = (created?: Array<PullRequest>) =>
  SourceControlProvider.SourceControlProvider.of({
    kind: SourceControlProviderKind.make("github"),
    createsDraftChangeRequests: true,
    getDefaultBranch: () => Effect.succeed("main"),
    listChangeRequests: (input) =>
      Effect.succeed(
        created?.length === 0
          ? []
          : [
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
            ],
      ),
    getChangeRequest: unused,
    createChangeRequest: ({ title, bodyFile }) =>
      Effect.sync(() => {
        created?.push({ title, body: NodeFS.readFileSync(bodyFile, "utf8") });
      }),
    getRepositoryCloneUrls: unused,
    createRepository: unused,
    checkoutChangeRequest: unused,
  });
export const makeForgeLayer = (created?: Array<PullRequest>) => {
  const forge = makeForge(created);
  return Layer.succeed(SourceControlProviderRegistry.SourceControlProviderRegistry, {
    resolveLink: () => Effect.undefined,
    get: () => Effect.succeed(forge),
    resolveHandle: () => Effect.succeed({ provider: forge, context: null }),
    resolve: () => Effect.succeed(forge),
    discover: Effect.succeed([]),
  });
};
// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- The text model is outside this server; a refresh never asks it.
const layerNoTextGeneration = Layer.succeed(TextGeneration.TextGeneration, {
  generateCommitMessage: unused,
  generatePrContent: unused,
  generateBranchName: unused,
  generateThreadTitle: unused,
  generateReviewGuide: unused,
  generateTranscriptionPostProcessing: unused,
});

/** T3's own git actions and the status of a session, above the layer of `makeBoxes`. */
export const makeStatusLayer = (
  tmp: string,
  options?: {
    readonly layerTextGeneration: Layer.Layer<TextGeneration.TextGeneration>;
    readonly created: Array<PullRequest>;
  },
) => {
  const layerNode = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer);
  const layerStores = Layer.merge(ProjectionStore.layer, ProjectStore.layer).pipe(
    Layer.provide(SqlitePersistence.layerMemory),
  );
  const layerRegistry = VcsDriverRegistry.layer.pipe(Layer.provide(VcsProjectConfig.layer));
  const layerGitManager = GitManager.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        options?.layerTextGeneration ?? layerNoTextGeneration,
        Layer.succeed(ProjectSetupScriptRunner.ProjectSetupScriptRunner, { runForThread: unused }),
        pullRequestServiceTestLayer(),
        ProviderRegistry.layerEmpty,
        ServerSettings.ServerSettingsService.layerTest(),
        makeForgeLayer(options?.created),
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
