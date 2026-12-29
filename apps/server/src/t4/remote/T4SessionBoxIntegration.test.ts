// oxlint-disable effecttsgo/node-builtin-import -- temp dirs & files for Session Box integration tests.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  ProjectId,
  ProviderSessionId,
} from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as HttpRouter from "effect/http/HttpRouter";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as TestClock from "effect/testing/TestClock";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeCryptoLayer from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as ServerSecretStore from "../../auth/ServerSecretStore.ts";
import * as ServerConfig from "../../config.ts";
import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import { liveThreadShell } from "../../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../../persistence/Sqlite.ts";
import * as ManagedPolicy from "../../policy/ManagedPolicy.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as McpToolkitSupport from "../../../testkit/McpToolkitSupport.ts";
import {
  codexAccountFromSessionId,
  codexAccountSessionBoxId,
  codexBoxIdFromSessionId,
  resetCodexAccountState,
  resolveCodexReusableSessionId,
} from "../codexAccounts.ts";
import { codexAskGuard } from "../codexAskGuard.ts";
import { handoffGuard } from "../handoffGuard.ts";
import { planBriefGuard } from "../planBriefGate.ts";
import * as T4Delivery from "../T4Delivery.ts";
import * as T4Http from "../T4Http.ts";
import * as T4ReplyStreams from "../T4ReplyStreams.ts";
import * as T4ReplyWatch from "../T4ReplyWatch.ts";
import * as T4Store from "../T4Store.ts";
import * as ProcessRunner from "../../processRunner.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import * as GitVcsDriver from "../../vcs/GitVcsDriver.ts";
import * as T4Sql from "../T4Sql.ts";
import { readAntigravityClientTextFile } from "../../provider/acp/AntigravityClientFiles.ts";
import {
  probeAntigravityExecutedModel,
  probeAntigravityPendingReply,
} from "./antigravityRemoteProbe.ts";
import { ensureSessionBoxKeyPair, type SessionBoxConfig } from "./sessionBoxConfig.ts";
import * as T4SessionBoxManager from "./T4SessionBoxManager.ts";
import * as T4SessionBoxStore from "./T4SessionBoxStore.ts";
import { startMockSessionAgent } from "./SessionBoxMockAgent.testkit.ts";

const BASE_TIME_MS = Date.parse("2026-12-29T12:00:00.000Z");

function setHookGuardEnv(hookPath: string): {
  readonly prevAsk: string | undefined;
  readonly prevHandoff: string | undefined;
} {
  const prevAsk = process.env.T4_CODEX_ASK_GUARD;
  const prevHandoff = process.env.T4_HANDOFF_GUARD;
  process.env.T4_CODEX_ASK_GUARD = hookPath;
  process.env.T4_HANDOFF_GUARD = hookPath;
  return { prevAsk, prevHandoff };
}

function restoreHookGuardEnv(prev: {
  readonly prevAsk: string | undefined;
  readonly prevHandoff: string | undefined;
}): void {
  if (prev.prevAsk === undefined) delete process.env.T4_CODEX_ASK_GUARD;
  else process.env.T4_CODEX_ASK_GUARD = prev.prevAsk;
  if (prev.prevHandoff === undefined) delete process.env.T4_HANDOFF_GUARD;
  else process.env.T4_HANDOFF_GUARD = prev.prevHandoff;
}

describe("t4 Session Box cross-seam integrations", () => {
  it("parses Codex per-box providerSessionId cleanly for account and box routing", () => {
    resetCodexAccountState();
    const id = codexAccountSessionBoxId("fleet-2", "box-99a");
    expect(id).toBe("provider-session:codex:t4-acct:fleet-2:box:box-99a");
    expect(codexAccountFromSessionId(id)).toBe("fleet-2");
    expect(codexBoxIdFromSessionId(id)).toBe("box-99a");

    // Backwards compatibility for local non-box account session IDs.
    expect(codexAccountFromSessionId("provider-session:codex:t4-acct:fleet-2")).toBe("fleet-2");
    expect(codexBoxIdFromSessionId("provider-session:codex:t4-acct:fleet-2")).toBeNull();

    // Without accounts file configured, remote Session Box still gets a dedicated per-box id.
    const resolved = resolveCodexReusableSessionId(
      ProviderSessionId.make("provider-session:codex"),
      1_000,
      {},
      "box-99a",
    );
    expect(resolved).toBe("provider-session:codex:t4-acct:main:box:box-99a");
    // Reuses same box id when already pinned to it.
    expect(resolveCodexReusableSessionId(resolved, 2_000, {}, "box-99a")).toBe(resolved);
  });

  it.effect(
    "executes all 3 server-side hooks remotely (waking stopped box first) and keeps background VCS non-waking",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-int-"))),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const homeDir = NodePath.join(tmp, "home");
        const pair = ensureSessionBoxKeyPair(
          NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem"),
        );
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-int",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: NodePath.join(tmp, "box-root"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );

        const awsStarts: Array<string> = [];
        const cfg: SessionBoxConfig = {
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
          worktreesDir: "/t3/worktrees",
        };

        const awsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          launch: async (i) => ({
            instanceId: `i-${i.boxId}`,
            privateIp: "127.0.0.1",
            directEndpoint: agent.url,
          }),
          start: async (i) => {
            awsStarts.push(i.boxId);
            return { instanceId: i.instanceId, privateIp: "127.0.0.1", directEndpoint: agent.url };
          },
          stop: async () => {},
          terminate: async () => {},
          describe: async () => ({ state: "running", privateIp: "127.0.0.1" }),
        };

        // Place a hook script on the mock box filesystem.
        const hookPath = NodePath.join(agent.state.fsRoot, "usr", "local", "bin", "deny-hook.sh");
        NodeFS.mkdirSync(NodePath.dirname(hookPath), { recursive: true });
        NodeFS.writeFileSync(
          hookPath,
          `#!/bin/sh
payload=$(cat)
echo "$payload" | grep -q "DENY_ME" && printf '{"hookSpecificOutput":{"permissionDecision":"deny","permissionDecisionReason":"remote-hook-denied:%s"}}' "$T3CODE_THREAD_ID"
exit 0
`,
          { mode: 0o755 },
        );

        const storeLayer = T4SessionBoxStore.layerWithOptions({
          activeIndexPath: cfg.activeIndexPath,
        }).pipe(Layer.provide(T4Sql.layerMemory));
        const managerLayer = T4SessionBoxManager.layerWithOptions({
          config: () => cfg,
          awsDriver,
          homeDir,
          healthPollIntervalMs: 20,
          healthTimeoutMs: 5_000,
        }).pipe(Layer.provideMerge(storeLayer));

        yield* Effect.acquireRelease(
          Effect.sync(() => setHookGuardEnv(hookPath)),
          (prev) => Effect.sync(() => restoreHookGuardEnv(prev)),
        );

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const now = "2026-12-29T10:00:00.000Z";
          // Start box in STOPPED state!
          yield* store.upsertBox({
            boxId: "box-int",
            threadId: "thread-int",
            projectId: "p-1",
            worktreePath: "/t3/worktrees/int-1",
            branch: "feat/int-1",
            instanceId: "i-box-int",
            privateIp: "127.0.0.1",
            directEndpoint: agent.url,
            az: null,
            instanceType: null,
            pricingMode: "spot-first",
            state: "stopped",
            lastActiveAt: now,
            stoppedAt: now,
            hibernatedAt: null,
            terminatedAt: null,
            snapshotPath: null,
            snapshotSha256: null,
            snapshotCreatedAt: null,
            cachedGitStatusJson: null,
            preferredPortLo: null,
            error: null,
            createdAt: now,
            updatedAt: now,
          });

          // 1. Background VCS poll on STOPPED box MUST NOT wake the box!
          const vcs = yield* VcsProcess.VcsProcess;
          const bgRes = yield* vcs
            .run({
              operation: "test.bgStatus",
              command: "git",
              args: ["status", "--porcelain"],
              cwd: "/t3/worktrees/int-1",
            })
            .pipe(Effect.provideService(VcsProcess.BackgroundGitWork, true));
          expect(bgRes.exitCode).toBe(0);
          expect(bgRes.stdout).toBe("");
          expect(awsStarts).toEqual([]);
          expect((yield* store.getByBoxId("box-int"))?.state).toBe("stopped");

          // 2. Remote codexAskGuard wakes the stopped box BEFORE running hook and returns refusal.
          const askRefused = yield* codexAskGuard(
            "thread-int",
            [{ id: "q1", header: "Plan", question: "DENY_ME please" }],
            { cwd: "/t3/worktrees/int-1" },
          );
          expect(askRefused).toBe("remote-hook-denied:thread-int");
          expect(awsStarts).toEqual(["box-int"]);
          expect((yield* store.getByBoxId("box-int"))?.state).toBe("running");

          // 3. Remote handoffGuard runs on the Session Box.
          const handoffRefused = yield* handoffGuard({
            threadId: "thread-int",
            cwd: "/t3/worktrees/int-1",
            message: "PR #50 DENY_ME",
            toReleaseManager: true,
            done: false,
            ask: true,
          });
          expect(handoffRefused).toBe("remote-hook-denied:thread-int");

          // 4. Remote planBriefGuard runs on the Session Box (both deny & allow).
          const planDenied = yield* planBriefGuard({
            threadId: "thread-int",
            cwd: "/t3/worktrees/int-1",
            questions: [{ id: "q1", header: "Plan", question: "Approve?" }],
            brief: "Brief with DENY_ME marker",
            env: { T4_PLAN_BRIEF_GUARD: hookPath },
          });
          expect(planDenied).toEqual({
            decision: "deny",
            kind: "refusal",
            reason: "remote-hook-denied:thread-int",
          });
          const planAllowed = yield* planBriefGuard({
            threadId: "thread-int",
            cwd: "/t3/worktrees/int-1",
            questions: [{ id: "q1", header: "Plan", question: "Approve?" }],
            brief: "Clean valid brief",
            env: { T4_PLAN_BRIEF_GUARD: hookPath },
          });
          expect(planAllowed).toEqual({ decision: "allow" });

          // 5. Foreground VCS command runs remotely on the now-running box.
          const fgRes = yield* vcs.run({
            operation: "test.fgCmd",
            command: "echo",
            args: ["remote-vcs-ok"],
            cwd: "/t3/worktrees/int-1",
          });
          expect(fgRes.stdout.trim()).toBe("remote-vcs-ok");

          // 6. Remote Antigravity client readTextFile & batched `/antigravity/probe`.
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const runningBox = (yield* store.getByBoxId("box-int"))!;
          yield* mgr.fsWrite(runningBox, {
            path: "/t3/worktrees/int-1/README.md",
            content: "line1\nline2\nline3\n",
          });
          const fs = yield* FileSystem.FileSystem;
          const pathSvc = yield* Path.Path;
          const agyRead = yield* readAntigravityClientTextFile({
            fileSystem: fs,
            path: pathSvc,
            cwd: "/t3/worktrees/int-1",
            allowedRoots: ["/t3/worktrees/int-1"],
            request: { sessionId: "s1", path: "README.md", line: 2, limit: 1 },
          });
          expect(agyRead.content).toBe("line2");

          const profileDir = "/home/max/agy-profile";
          const transcriptPath = NodePath.join(
            agent.state.fsRoot,
            "home",
            "max",
            "agy-profile",
            "antigravity-acp",
            "brain",
            "conv-1",
            ".system_generated",
            "logs",
            "transcript.jsonl",
          );
          NodeFS.mkdirSync(NodePath.dirname(transcriptPath), { recursive: true });
          NodeFS.writeFileSync(
            transcriptPath,
            `${JSON.stringify({ type: "PLANNER_RESPONSE", status: "RUNNING", model: "gemini-4-neon" })}\n`,
          );
          expect(yield* probeAntigravityPendingReply(mgr, runningBox, profileDir, "conv-1")).toBe(
            true,
          );
          expect(yield* probeAntigravityExecutedModel(mgr, runningBox, profileDir, "conv-1")).toBe(
            "gemini-4-neon",
          );
          expect(agent.state.probes.length).toBeGreaterThanOrEqual(2);
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              managerLayer,
              VcsProcess.layer.pipe(
                Layer.provide(ProcessRunner.layer),
                Layer.provide(NodeServices.layer),
              ),
              NodeServices.layer,
            ),
          ),
        );
      }),
  );

  it.effect(
    "runs T4ReplyWatch checks in project.workspaceRoot on mserv without waking stopped Session Boxes",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-watch-"))),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const homeDir = NodePath.join(tmp, "home");
        const pair = ensureSessionBoxKeyPair(
          NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem"),
        );
        const awsStarts: Array<string> = [];
        const ranCwds: Array<string | undefined> = [];
        const cfg: SessionBoxConfig = {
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
          mockEndpoint: null,
          devboxBin: "/defaults/bin/devbox",
          devPortRange: { lo: 10400, hi: 10410 },
          mopePublicHost: null,
          worktreesDir: "/t3/worktrees",
        };

        const awsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          launch: async () => ({ instanceId: "i-1", privateIp: "127.0.0.1" }),
          start: async (i) => {
            awsStarts.push(i.boxId);
            return { instanceId: i.instanceId, privateIp: "127.0.0.1" };
          },
          stop: async () => {},
          terminate: async () => {},
          describe: async () => ({ state: "stopped" }),
        };

        const layerNode = Layer.mergeAll(NodeServices.layer, NodeCryptoLayer.layer);
        const t4SqlLayer = T4Sql.layerMemory;
        const storeLayer = T4SessionBoxStore.layerWithOptions({
          activeIndexPath: cfg.activeIndexPath,
        }).pipe(Layer.provide(t4SqlLayer));
        const managerLayer = T4SessionBoxManager.layerWithOptions({
          config: () => cfg,
          awsDriver,
          homeDir,
        }).pipe(Layer.provideMerge(storeLayer));

        const t4StoreLayer = T4Store.layer.pipe(
          Layer.provide(t4SqlLayer),
          Layer.provide(layerNode),
        );
        const replyStreamsLayer = T4ReplyStreams.layerWithOptions({ configPaths: [] }).pipe(
          Layer.provide(t4StoreLayer),
        );
        const mcpBaseLayer = McpToolkitSupport.makeMcpTestBaseLayer({
          baseDir: tmp,
          prefix: "t4-sb-watch-base-",
          name: "t4-sb-watch",
        });
        const threadLayer = Layer.effect(
          ThreadManagementService.ThreadManagementService,
          Effect.map(ThreadManagementService.ThreadManagementService, (real) =>
            ThreadManagementService.ThreadManagementService.of({
              ...real,
              getThreadShell: (id) => Effect.succeed(liveThreadShell(id)),
            }),
          ),
        ).pipe(Layer.provide(mcpBaseLayer));
        const deliveryLayer = T4Delivery.layer.pipe(
          Layer.provide(Layer.mergeAll(threadLayer, t4StoreLayer, layerNode)),
        );
        const processRunnerLayer = Layer.succeed(
          ProcessRunner.ProcessRunner,
          ProcessRunner.ProcessRunner.of({
            run: (input) =>
              Effect.sync(() => {
                ranCwds.push(input.cwd);
                return {
                  code: ChildProcessSpawner.ExitCode(0),
                  stdout: "",
                  stderr: "",
                  timedOut: false,
                  stdoutTruncated: false,
                  stderrTruncated: false,
                  stdoutInvalidUtf8: false,
                  stderrInvalidUtf8: false,
                };
              }),
          }),
        );
        const replyWatchLayer = T4ReplyWatch.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              t4StoreLayer,
              deliveryLayer,
              threadLayer,
              processRunnerLayer,
              replyStreamsLayer,
            ),
          ),
        );
        const projectLayer = Layer.effect(
          ProjectService.ProjectService,
          Effect.map(ProjectService.ProjectService, (real) =>
            ProjectService.ProjectService.of({
              ...real,
              getById: (id, options) =>
                id === ProjectId.make("proj-usars")
                  ? Effect.succeedSome({
                      id,
                      title: "usa-rs",
                      workspaceRoot: "/srv/Code/usa-rs",
                      defaultModelSelection: null,
                      scripts: [],
                      createdAt: "2026-12-29T10:00:00.000Z",
                      updatedAt: "2026-12-29T10:00:00.000Z",
                      deletedAt: null,
                    })
                  : real.getById(id, options),
            }),
          ),
        ).pipe(Layer.provide(mcpBaseLayer));

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const now = "2026-12-29T10:00:00.000Z";
          yield* store.upsertBox({
            boxId: "box-stopped-watch",
            threadId: "t-watch-sb",
            projectId: "proj-usars",
            worktreePath: "/t3/worktrees/usa-9999",
            branch: "feat/usa-9999",
            instanceId: "i-w",
            privateIp: "172.31.1.50",
            directEndpoint: null,
            az: null,
            instanceType: null,
            pricingMode: "spot-first",
            state: "stopped",
            lastActiveAt: now,
            stoppedAt: now,
            hibernatedAt: null,
            terminatedAt: null,
            snapshotPath: null,
            snapshotSha256: null,
            snapshotCreatedAt: null,
            cachedGitStatusJson: JSON.stringify({
              isRepo: true,
              hasOriginRemote: true,
              isDefaultBranch: false,
              branch: "feat/usa-9999",
              upstreamRef: "origin/feat/usa-9999",
              hasWorkingTreeChanges: false,
              workingTree: {
                rootPath: "/t3/worktrees/usa-9999",
                files: [],
                insertions: 0,
                deletions: 0,
              },
              hasUpstream: true,
              aheadCount: 2,
              behindCount: 0,
              aheadOfDefaultCount: 2,
            }),
            preferredPortLo: null,
            error: null,
            createdAt: now,
            updatedAt: now,
          });

          // 1. T4ReplyWatch resolves remote worktreePath to mserv's project.workspaceRoot & never wakes box!
          const rw = yield* T4ReplyWatch.T4ReplyWatch;
          yield* rw.watch({
            threadId: "t-watch-sb",
            who: "Devon",
            about: "status",
            check: "echo ''",
            via: "chat",
            cwd: "/t3/worktrees/usa-9999",
            deadlineMs: 3_600_000,
            everyMs: 60_000,
          });
          yield* rw.sweep;
          expect(ranCwds).toEqual(["/srv/Code/usa-rs"]);
          expect(awsStarts).toEqual([]);

          // 2. GitVcsDriver.statusDetailsLocal returns cached git status on stopped box without waking!
          const git = yield* GitVcsDriver.GitVcsDriver;
          const details = yield* git.statusDetailsLocal("/t3/worktrees/usa-9999");
          expect(details.branch).toBe("feat/usa-9999");
          expect(details.aheadCount).toBe(2);
          expect(awsStarts).toEqual([]);
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              managerLayer,
              replyWatchLayer,
              projectLayer,
              GitVcsDriver.layer.pipe(
                Layer.provide(ServerConfig.layerTest(tmp, { prefix: "t4-sb-git-" })),
                Layer.provide(layerNode),
              ),
              NodeServices.layer,
            ),
          ),
        );
      }),
  );

  it.effect(
    "exposes all /api/t4/internal/* and /api/t4/session-boxes* HTTP endpoints with auth checks",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const clock = yield* Clock.Clock;
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-http-"))),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const homeDir = NodePath.join(tmp, "home");
        const pair = ensureSessionBoxKeyPair(
          NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem"),
        );
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-http-1",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: NodePath.join(tmp, "http-box-root"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const cfg: SessionBoxConfig = {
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
          mockEndpoint: null,
          devboxBin: "/defaults/bin/devbox",
          devPortRange: { lo: 10420, hi: 10425 },
          mopePublicHost: null,
          worktreesDir: "/t3/worktrees",
        };

        const layerNode = Layer.mergeAll(NodeServices.layer, NodeCryptoLayer.layer);
        const storeLayer = T4SessionBoxStore.layerWithOptions({
          activeIndexPath: cfg.activeIndexPath,
        }).pipe(Layer.provide(T4Sql.layerMemory));
        const managerLayer = T4SessionBoxManager.layerWithOptions({
          config: () => cfg,
          homeDir,
          awsDriver: {
            launch: async () => ({ instanceId: "i-h", privateIp: "172.31.1.8" }),
            start: async () => ({ instanceId: "i-h", privateIp: "172.31.1.8" }),
            stop: async () => {},
            terminate: async () => {},
            describe: async () => ({ state: "running" }),
          },
        }).pipe(Layer.provideMerge(storeLayer));

        const layerConfig = ServerConfig.layerTest(tmp, {
          prefix: "t4-sb-http-auth-",
        }).pipe(Layer.provide(layerNode));
        const layerAuth = EnvironmentAuth.layer.pipe(
          Layer.provide(ManagedPolicy.layerTest()),
          Layer.provide(
            ServerSecretStore.layer.pipe(Layer.provide(layerConfig), Layer.provide(layerNode)),
          ),
          Layer.provide(ServerEnvironment.layerIdentity),
          Layer.provide(layerConfig),
          Layer.provide(SqlitePersistence.layerMemory),
          Layer.provide(layerNode),
        );

        const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
        yield* Effect.addFinalizer(() => Effect.promise(dispose));

        const services = yield* Layer.build(
          Layer.mergeAll(managerLayer, layerAuth, layerNode, Layer.succeed(Clock.Clock, clock)),
        );
        const auth = Context.get(services, EnvironmentAuth.EnvironmentAuth);
        const session = yield* auth.issueSession({
          scopes: [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
        });
        const call = (method: "GET" | "POST", path: string, body?: unknown) =>
          Effect.promise(() =>
            handler(
              new Request(`http://t4.local${path}`, {
                method,
                headers: {
                  authorization: `Bearer ${session.token}`,
                  ...(body !== undefined ? { "content-type": "application/json" } : {}),
                },
                ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
              }),
              Context.makeUnsafe(services.mapUnsafe),
            ),
          );

        // Seed one box for box-event and action tests.
        const store = Context.get(services, T4SessionBoxStore.T4SessionBoxStore);
        const now = "2026-12-29T10:00:00.000Z";
        yield* store.upsertBox({
          boxId: "box-http-1",
          threadId: "t-http-1",
          projectId: "p-1",
          worktreePath: "/t3/worktrees/http-1",
          branch: "main",
          instanceId: "i-h",
          privateIp: "127.0.0.1",
          directEndpoint: agent.url,
          az: null,
          instanceType: null,
          pricingMode: "spot-first",
          state: "running",
          lastActiveAt: now,
          stoppedAt: null,
          hibernatedAt: null,
          terminatedAt: null,
          snapshotPath: null,
          snapshotSha256: null,
          snapshotCreatedAt: null,
          cachedGitStatusJson: null,
          preferredPortLo: null,
          error: null,
          createdAt: now,
          updatedAt: now,
        });

        // 1. Preview ports lease & release via HTTP.
        const leaseRes = yield* call("POST", "/api/t4/internal/preview-ports/lease", {
          boxId: "box-http-1",
          threadId: "t-http-1",
        });
        expect(leaseRes.status).toBe(200);
        expect(yield* Effect.promise(() => leaseRes.json())).toEqual({
          ok: true,
          lo: 10420,
          hi: 10421,
          range: "10420-10421",
        });

        // 2. GET /api/t4/session-boxes returns boxes, ports, and config.
        const listRes = yield* call("GET", "/api/t4/session-boxes");
        expect(listRes.status).toBe(200);
        const listed = (yield* Effect.promise(() => listRes.json())) as {
          boxes: ReadonlyArray<{ boxId: string }>;
          ports: ReadonlyArray<{ portLo: number }>;
        };
        expect(listed.boxes.map((b) => b.boxId)).toEqual(["box-http-1"]);
        expect(listed.ports.map((p) => p.portLo)).toEqual([10420]);

        // 3. Spot reclaim flips pricing_mode to on-demand, snapshots, releases ports, and transitions out of running.
        const evRes = yield* call("POST", "/api/t4/internal/box-event", {
          boxId: "box-http-1",
          event: "spot_reclaim",
          detail: "imds-2m-warning",
        });
        expect(evRes.status).toBe(200);
        const reclaimed = yield* store.getByBoxId("box-http-1");
        expect(reclaimed?.pricingMode).toBe("on-demand");
        expect(reclaimed?.state).toBe("hibernated");
        expect(reclaimed?.instanceId).toBeNull();
        expect(yield* store.listPreviewPorts()).toEqual([]);

        // 4. POST /api/t4/internal/codex-auth-sync rejects path-traversal accountKey.
        const badKeyRes = yield* call("POST", "/api/t4/internal/codex-auth-sync", {
          accountKey: "..",
          authJson: '{"last_refresh":"2026-12-29T10:00:00Z"}',
        });
        expect(badKeyRes.status).toBe(400);

        // 5. POST /api/t4/internal/artifact-sync verifies sha256 & refuses secret names.
        const payload = Buffer.from("proof-ok", "utf8");
        const sha = NodeCrypto.createHash("sha256").update(payload).digest("hex");
        const artOk = yield* call("POST", "/api/t4/internal/artifact-sync", {
          boxId: "box-http-1",
          relPath: "USA-6001/proof.txt",
          sha256: sha,
          contentB64: payload.toString("base64"),
        });
        expect(artOk.status).toBe(200);
        const artBad = yield* call("POST", "/api/t4/internal/artifact-sync", {
          boxId: "box-http-1",
          relPath: "USA-6001/.env",
          sha256: sha,
          contentB64: payload.toString("base64"),
        });
        expect(artBad.status).toBe(400);

        // 6. POST /api/t4/session-boxes/:boxId/action returns 404 for unknown box and terminates known box.
        const missingRes = yield* call("POST", "/api/t4/session-boxes/box-missing/action", {
          action: "terminate",
        });
        expect(missingRes.status).toBe(404);
        const termRes = yield* call("POST", "/api/t4/session-boxes/box-http-1/action", {
          action: "terminate",
        });
        expect(termRes.status).toBe(200);
        expect((yield* store.getByBoxId("box-http-1"))?.state).toBe("terminated");
        expect(yield* store.listPreviewPorts()).toEqual([]);
      }),
  );
});
