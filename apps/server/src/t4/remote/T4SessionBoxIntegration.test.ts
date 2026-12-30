// oxlint-disable effecttsgo/node-builtin-import -- temp dirs & files for Session Box integration tests.
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import type * as NodeNet from "node:net";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  CommandId,
  ProjectId,
  ProviderSessionId,
  ThreadId,
  type VcsStatusLocalResult,
} from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as HttpRouter from "effect/http/HttpRouter";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeCryptoLayer from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as ServerSecretStore from "../../auth/ServerSecretStore.ts";
import * as BackgroundPolicy from "../../background/BackgroundPolicy.ts";
import * as ServerConfig from "../../config.ts";
import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import * as DeviceService from "../../device/DeviceService.ts";
import * as GitWorkflowService from "../../git/GitWorkflowService.ts";
import { liveThreadShell } from "../../mcp/McpToolAccess.testkit.ts";
import * as EventSink from "../../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../../orchestration-v2/Orchestrator.ts";
import * as PendingSettleScripts from "../../orchestration-v2/PendingSettleScripts.ts";
import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../../orchestration-v2/ProjectStore.ts";
import * as ProviderAdapterRegistry from "../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ResourceCleanupService from "../../orchestration-v2/ResourceCleanupService.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as ThreadSettlementService from "../../orchestration-v2/ThreadSettlementService.ts";
import { tailClaudeTaskOutput } from "../../orchestration-v2/Adapters/ClaudeTaskOutputTail.ts";
import * as SqlitePersistence from "../../persistence/Sqlite.ts";
import * as ManagedPolicy from "../../policy/ManagedPolicy.ts";
import * as PreviewManager from "../../preview/Manager.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as ProjectSetupScriptRunner from "../../project/ProjectSetupScriptRunner.ts";
import * as ScheduledTaskService from "../../scheduledTasks/ScheduledTaskService.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as TerminalManager from "../../terminal/Manager.ts";
import * as McpToolkitSupport from "../../../testkit/McpToolkitSupport.ts";
import { makeThread, threadCreatedEvent } from "../../../testkit/PersistenceFixtures.ts";
import * as ProviderReplayHarness from "../../../testkit/ProviderReplayHarness.ts";
import {
  gitManagerTestLayer,
  pullRequestServiceTestLayer,
  repositoryIdentityResolverTestLayer,
} from "../../../testkit/PullRequestFixtures.ts";
import {
  codexAccountFromSessionId,
  codexAccountSessionBoxId,
  codexBoxIdFromSessionId,
  resetCodexAccountState,
  resolveCodexReusableSessionId,
} from "../codexAccounts.ts";
import { codexAskGuard } from "../codexAskGuard.ts";
import { persistAssistantImages } from "../durableImages.ts";
import { handoffGuard } from "../handoffGuard.ts";
import { planBriefGuard } from "../planBriefGate.ts";
import * as T4Delivery from "../T4Delivery.ts";
import * as T4Http from "../T4Http.ts";
import * as T4ReplyStreams from "../T4ReplyStreams.ts";
import * as T4ReplyWatch from "../T4ReplyWatch.ts";
import * as T4Store from "../T4Store.ts";
import * as ProcessRunner from "../../processRunner.ts";
import * as VcsAutomaticFetchInterval from "../../vcs/VcsAutomaticFetchInterval.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import * as GitVcsDriver from "../../vcs/GitVcsDriver.ts";
import * as VcsStatusBroadcaster from "../../vcs/VcsStatusBroadcaster.ts";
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
        const agentReclaimFail = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-http-reclaim-413",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: NodePath.join(tmp, "http-box-reclaim-fail-root"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        agentReclaimFail.state.snapshotTooLarge = true;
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
        const awsTerminated: Array<{ readonly boxId: string; readonly instanceId: string }> = [];
        const managerLayer = T4SessionBoxManager.layerWithOptions({
          config: () => cfg,
          homeDir,
          awsDriver: {
            launch: async () => ({ instanceId: "i-h", privateIp: "172.31.1.8" }),
            start: async () => ({ instanceId: "i-h", privateIp: "172.31.1.8" }),
            stop: async () => {},
            terminate: async (input) => {
              awsTerminated.push(input);
            },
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

        // 3. Spot reclaim & idle_poweroff accept object `detail` payloads (matching t4-session-agent).
        const evRes = yield* call("POST", "/api/t4/internal/box-event", {
          boxId: "box-http-1",
          event: "spot_reclaim",
          detail: { action: "stop", time: "2026-12-29T12:02:00Z" },
        });
        expect(evRes.status).toBe(200);
        const reclaimed = yield* store.getByBoxId("box-http-1");
        expect(reclaimed?.pricingMode).toBe("on-demand");
        expect(reclaimed?.state).toBe("hibernated");
        expect(reclaimed?.instanceId).toBeNull();
        expect(reclaimed?.error).toContain('"action":"stop"');
        expect(yield* store.listPreviewPorts()).toEqual([]);

        yield* store.upsertBox({
          boxId: "box-http-idle",
          threadId: "t-http-idle",
          projectId: "p-1",
          worktreePath: "/t3/worktrees/http-idle",
          branch: "main",
          instanceId: "i-idle",
          privateIp: "127.0.0.1",
          directEndpoint: null,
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
        const idleRes = yield* call("POST", "/api/t4/internal/box-event", {
          boxId: "box-http-idle",
          event: "idle_poweroff",
          detail: { idleMs: 600000, thresholdMs: 600000 },
        });
        expect(idleRes.status).toBe(200);
        const poweredOff = yield* store.getByBoxId("box-http-idle");
        expect(poweredOff?.state).toBe("stopped");
        expect(poweredOff?.stoppedAt).not.toBeNull();

        // 3b. When spot_reclaim emergency snapshot export fails (413 or agent error), even if a valid
        // older snapshot existed on disk, the box transitions to "stopped" (never "hibernated").
        NodeFS.mkdirSync(cfg.snapshotDir, { recursive: true });
        const olderSnapBytes = Buffer.from("older-valid-snapshot-archive", "utf8");
        const olderSnapSha = NodeCrypto.createHash("sha256").update(olderSnapBytes).digest("hex");
        const olderSnap413Path = NodePath.join(cfg.snapshotDir, "box-http-reclaim-413.tar.zst");
        const olderSnapErrPath = NodePath.join(cfg.snapshotDir, "box-http-reclaim-err.tar.zst");
        NodeFS.writeFileSync(olderSnap413Path, olderSnapBytes);
        NodeFS.writeFileSync(olderSnapErrPath, olderSnapBytes);
        const olderSnapCreatedAt = "2026-12-29T11:30:00.000Z";

        yield* store.upsertBox({
          boxId: "box-http-reclaim-413",
          threadId: "t-http-reclaim-413",
          projectId: "p-1",
          worktreePath: "/t3/worktrees/http-reclaim-413",
          branch: "main",
          instanceId: "i-reclaim-413",
          privateIp: "127.0.0.1",
          directEndpoint: agentReclaimFail.url,
          az: null,
          instanceType: null,
          pricingMode: "spot-first",
          state: "running",
          lastActiveAt: now,
          stoppedAt: null,
          hibernatedAt: null,
          terminatedAt: null,
          snapshotPath: olderSnap413Path,
          snapshotSha256: olderSnapSha,
          snapshotCreatedAt: olderSnapCreatedAt,
          cachedGitStatusJson: null,
          preferredPortLo: null,
          error: null,
          createdAt: now,
          updatedAt: now,
        });
        const reclaim413Res = yield* call("POST", "/api/t4/internal/box-event", {
          boxId: "box-http-reclaim-413",
          event: "spot_reclaim",
          detail: { action: "stop", time: "2026-12-29T12:02:00Z" },
        });
        expect(reclaim413Res.status).toBe(200);
        const reclaimed413 = yield* store.getByBoxId("box-http-reclaim-413");
        expect(reclaimed413?.state).toBe("stopped");
        expect(reclaimed413?.instanceId).toBe("i-reclaim-413");
        expect(reclaimed413?.pricingMode).toBe("on-demand");
        expect(reclaimed413?.error).toBe("spot_reclaim_snapshot_failed");

        // Mismatched boxId causes an immediate 401 transport failure without writing snapshot_too_large,
        // proving fail-closed behavior does not hibernate using the older valid snapshot on disk.
        yield* store.upsertBox({
          boxId: "box-http-reclaim-err",
          threadId: "t-http-reclaim-err",
          projectId: "p-1",
          worktreePath: "/t3/worktrees/http-reclaim-err",
          branch: "main",
          instanceId: "i-reclaim-err",
          privateIp: "127.0.0.1",
          directEndpoint: agentReclaimFail.url,
          az: null,
          instanceType: null,
          pricingMode: "spot-first",
          state: "running",
          lastActiveAt: now,
          stoppedAt: null,
          hibernatedAt: null,
          terminatedAt: null,
          snapshotPath: olderSnapErrPath,
          snapshotSha256: olderSnapSha,
          snapshotCreatedAt: olderSnapCreatedAt,
          cachedGitStatusJson: null,
          preferredPortLo: null,
          error: null,
          createdAt: now,
          updatedAt: now,
        });
        const reclaimErrRes = yield* call("POST", "/api/t4/internal/box-event", {
          boxId: "box-http-reclaim-err",
          event: "spot_reclaim",
          detail: { action: "stop", time: "2026-12-29T12:02:00Z" },
        });
        expect(reclaimErrRes.status).toBe(200);
        const reclaimedErr = yield* store.getByBoxId("box-http-reclaim-err");
        expect(reclaimedErr?.state).toBe("stopped");
        expect(reclaimedErr?.instanceId).toBe("i-reclaim-err");
        expect(reclaimedErr?.pricingMode).toBe("on-demand");
        expect(reclaimedErr?.error).toBe("spot_reclaim_snapshot_failed");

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

        // 6. POST /api/t4/session-boxes/:boxId/action returns 404 for unknown box, terminates known box,
        //    and respects force for both terminate (stale_snapshot override) and stop.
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

        const staleSnapPath = NodePath.join(cfg.snapshotDir, "box-http-stale.tar.zst");
        NodeFS.writeFileSync(staleSnapPath, olderSnapBytes);
        yield* store.upsertBox({
          boxId: "box-http-stale",
          threadId: "t-http-stale",
          projectId: "p-1",
          worktreePath: "/t3/worktrees/http-stale",
          branch: "main",
          instanceId: "i-http-stale",
          privateIp: null,
          directEndpoint: null,
          az: null,
          instanceType: null,
          pricingMode: "spot-first",
          state: "stopped",
          lastActiveAt: "2026-12-29T11:50:00.000Z",
          stoppedAt: "2026-12-29T11:55:00.000Z",
          hibernatedAt: null,
          terminatedAt: null,
          snapshotPath: staleSnapPath,
          snapshotSha256: olderSnapSha,
          snapshotCreatedAt: "2026-12-29T11:40:00.000Z",
          cachedGitStatusJson: null,
          preferredPortLo: null,
          error: "stale_snapshot",
          createdAt: now,
          updatedAt: "2026-12-29T11:55:00.000Z",
        });
        const unforcedStaleRes = yield* call(
          "POST",
          "/api/t4/session-boxes/box-http-stale/action",
          { action: "terminate" },
        );
        expect(unforcedStaleRes.status).toBe(409);
        expect(yield* Effect.promise(() => unforcedStaleRes.json())).toEqual({
          ok: false,
          reason: "stale_snapshot",
        });
        expect((yield* store.getByBoxId("box-http-stale"))?.state).toBe("stopped");
        expect(awsTerminated.some((c) => c.boxId === "box-http-stale")).toBe(false);

        const forcedStaleRes = yield* call("POST", "/api/t4/session-boxes/box-http-stale/action", {
          action: "terminate",
          force: true,
        });
        expect(forcedStaleRes.status).toBe(200);
        expect(yield* Effect.promise(() => forcedStaleRes.json())).toEqual({ ok: true });
        const afterForcedStale = yield* store.getByBoxId("box-http-stale");
        expect(afterForcedStale?.state).toBe("terminated");
        expect(afterForcedStale?.instanceId).toBeNull();
        expect(awsTerminated).toContainEqual({
          boxId: "box-http-stale",
          instanceId: "i-http-stale",
        });

        const mgr = Context.get(services, T4SessionBoxManager.T4SessionBoxManager);
        yield* store.upsertBox({
          boxId: "box-http-stop",
          threadId: "t-http-stop",
          projectId: "p-1",
          worktreePath: "/t3/worktrees/http-stop",
          branch: "main",
          instanceId: "i-http-stop",
          privateIp: null,
          directEndpoint: null,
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
        yield* mgr.withActiveRef(
          "box-http-stop",
          Effect.gen(function* () {
            const safeStopRes = yield* call("POST", "/api/t4/session-boxes/box-http-stop/action", {
              action: "stop",
              force: false,
            });
            expect(safeStopRes.status).toBe(409);
            expect(yield* Effect.promise(() => safeStopRes.json())).toEqual({
              ok: false,
              reason: "active_refs:1",
            });
            const forcedStopRes = yield* call(
              "POST",
              "/api/t4/session-boxes/box-http-stop/action",
              { action: "stop", force: true },
            );
            expect(forcedStopRes.status).toBe(200);
            expect((yield* store.getByBoxId("box-http-stop"))?.state).toBe("stopped");
          }),
        );
      }),
  );

  it.effect(
    "keeps lastActiveAt unchanged during background VCS polls on a running Session Box and advances it on foreground VCS",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-b9-"))),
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
          devPortRange: { lo: 10430, hi: 10435 },
          mopePublicHost: null,
          worktreesDir: "/t3/worktrees",
        };
        const awsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          launch: async (i) => ({
            instanceId: `i-${i.boxId}`,
            privateIp: "127.0.0.1",
            directEndpoint: agent.url,
          }),
          start: async (i) => ({
            instanceId: i.instanceId,
            privateIp: "127.0.0.1",
            directEndpoint: agent.url,
          }),
          stop: async () => {},
          terminate: async () => {},
          describe: async () => ({ state: "running", privateIp: "127.0.0.1" }),
        };

        const layerNode = Layer.mergeAll(NodeServices.layer, NodeCryptoLayer.layer);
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

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const vcs = yield* VcsProcess.VcsProcess;
          const git = yield* GitVcsDriver.GitVcsDriver;
          const t0 = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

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
            state: "running",
            lastActiveAt: t0,
            stoppedAt: null,
            hibernatedAt: null,
            terminatedAt: null,
            snapshotPath: null,
            snapshotSha256: null,
            snapshotCreatedAt: null,
            cachedGitStatusJson: null,
            preferredPortLo: null,
            error: null,
            createdAt: t0,
            updatedAt: t0,
          });

          // Initialize the remote worktree at T0 so statusDetailsLocal runs real git commands on the box.
          const initRes = yield* vcs.run({
            operation: "test.gitInit",
            command: "git",
            args: ["init", "-b", "feat/int-1"],
            cwd: "/t3/worktrees/int-1",
          });
          expect(initRes.exitCode).toBe(0);
          expect((yield* store.getByBoxId("box-int"))?.lastActiveAt).toBe(t0);

          yield* TestClock.adjust(Duration.minutes(5));
          const spawnsBeforeBg = agent.state.spawns.length;

          const bgProcRes = yield* vcs
            .run({
              operation: "test.bgVcsRun",
              command: "git",
              args: ["status", "--porcelain"],
              cwd: "/t3/worktrees/int-1",
            })
            .pipe(Effect.provideService(VcsProcess.Background, true));
          expect(bgProcRes.exitCode).toBe(0);
          expect(agent.state.spawns.length).toBeGreaterThan(spawnsBeforeBg);
          expect((yield* store.getByBoxId("box-int"))?.lastActiveAt).toBe(t0);

          const spawnsAfterBgProc = agent.state.spawns.length;
          const bgStatus = yield* git
            .statusDetailsLocal("/t3/worktrees/int-1")
            .pipe(Effect.provideService(GitVcsDriver.BackgroundGitWork, true));
          expect(bgStatus.isRepo).toBe(true);
          expect(bgStatus.branch).toBe("feat/int-1");
          expect(agent.state.spawns.length).toBeGreaterThan(spawnsAfterBgProc);
          expect((yield* store.getByBoxId("box-int"))?.lastActiveAt).toBe(t0);

          const fgRes = yield* vcs.run({
            operation: "test.fgVcsRun",
            command: "echo",
            args: ["fg-touched"],
            cwd: "/t3/worktrees/int-1",
          });
          expect(fgRes.stdout.trim()).toBe("fg-touched");
          const expectedT5 = DateTime.formatIso(
            DateTime.makeUnsafe(BASE_TIME_MS + Duration.toMillis(Duration.minutes(5))),
          );
          expect((yield* store.getByBoxId("box-int"))?.lastActiveAt).toBe(expectedT5);
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              managerLayer,
              VcsProcess.layer.pipe(
                Layer.provide(ProcessRunner.layer),
                Layer.provide(NodeServices.layer),
              ),
              GitVcsDriver.layer.pipe(
                Layer.provide(ServerConfig.layerTest(tmp, { prefix: "t4-sb-b9-git-" })),
                Layer.provide(layerNode),
              ),
              NodeServices.layer,
            ),
          ),
        );
      }),
  );

  it.effect(
    "resolves a parent Session Box for Codex child threads via path fallback and persists attachedThreadsJson across restarts",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-b10-"))),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const homeDir = NodePath.join(tmp, "home");
        const pair = ensureSessionBoxKeyPair(
          NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem"),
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
          devPortRange: { lo: 10440, hi: 10445 },
          mopePublicHost: null,
          worktreesDir: "/t3/worktrees",
        };
        const awsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          launch: async (i) => ({ instanceId: `i-${i.boxId}`, privateIp: "127.0.0.1" }),
          start: async (i) => ({ instanceId: i.instanceId, privateIp: "127.0.0.1" }),
          stop: async () => {},
          terminate: async () => {},
          describe: async () => ({ state: "running", privateIp: "127.0.0.1" }),
        };

        // Share one SQLite connection across two freshly built managers to simulate a server restart.
        const sqlServices = yield* Layer.build(T4Sql.layerMemory);
        const sharedSqlLayer = Layer.succeed(
          SqlClient.SqlClient,
          Context.get(sqlServices, SqlClient.SqlClient),
        );
        const makeFreshManagerLayer = () =>
          T4SessionBoxManager.layerWithOptions({
            config: () => cfg,
            awsDriver,
            homeDir,
          }).pipe(
            Layer.provideMerge(
              T4SessionBoxStore.layerWithOptions({ activeIndexPath: cfg.activeIndexPath }),
            ),
            Layer.provide(sharedSqlLayer),
          );

        const oldIso = DateTime.formatIso(
          DateTime.makeUnsafe(BASE_TIME_MS - Duration.toMillis(Duration.minutes(30))),
        );
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          yield* store.upsertBox({
            boxId: "box-parent-codex",
            threadId: "thread-parent-codex",
            projectId: "p-1",
            worktreePath: "/t3/worktrees/codex-shared",
            branch: "feat/codex-shared",
            instanceId: "i-parent-codex",
            privateIp: "172.31.1.30",
            directEndpoint: null,
            az: null,
            instanceType: null,
            pricingMode: "spot-first",
            state: "running",
            lastActiveAt: oldIso,
            stoppedAt: null,
            hibernatedAt: null,
            terminatedAt: null,
            snapshotPath: null,
            snapshotSha256: null,
            snapshotCreatedAt: null,
            cachedGitStatusJson: null,
            preferredPortLo: null,
            error: null,
            createdAt: oldIso,
            updatedAt: oldIso,
          });

          // Unregistered, unattached Codex child thread falls back to parent box via worktreePath.
          expect(yield* mgr.getBoxForThread("thread-child-codex")).toBeNull();
          const byExactPath = yield* mgr.getBoxForPath("/t3/worktrees/codex-shared");
          const bySubPath = yield* mgr.getBoxForPath("/t3/worktrees/codex-shared/packages/app");
          expect(byExactPath?.boxId).toBe("box-parent-codex");
          expect(bySubPath?.boxId).toBe("box-parent-codex");
          expect(
            resolveCodexReusableSessionId(
              ProviderSessionId.make("provider-session:codex"),
              1_000,
              {},
              byExactPath?.boxId ?? null,
            ),
          ).toBe("provider-session:codex:t4-acct:main:box:box-parent-codex");

          // Attach another child thread and verify attachedThreadsJson is persisted in SQLite.
          const attached = yield* mgr.attachThreadToWorktree({
            threadId: "thread-child-attached",
            worktreePath: "/t3/worktrees/codex-shared",
          });
          expect(attached?.boxId).toBe("box-parent-codex");
          expect((yield* store.getByBoxId("box-parent-codex"))?.attachedThreadsJson).toBe(
            JSON.stringify(["thread-child-attached"]),
          );
        }).pipe(Effect.provide(makeFreshManagerLayer()));

        // Fresh manager with empty in-memory maps resolves persisted attachment over the same DB.
        yield* Effect.gen(function* () {
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const resolvedAfterRestart = yield* mgr.getBoxForThread("thread-child-attached");
          expect(resolvedAfterRestart?.boxId).toBe("box-parent-codex");

          expect(yield* mgr.getBoxForThread("thread-child-codex")).toBeNull();
          expect((yield* mgr.getBoxForPath("/t3/worktrees/codex-shared"))?.boxId).toBe(
            "box-parent-codex",
          );

          const reapRes = yield* mgr.reap({
            isThreadActive: (tid) => Effect.succeed(tid === "thread-child-attached"),
          });
          expect(reapRes.stopped).toEqual([]);
          expect(reapRes.skipped).toContainEqual({
            boxId: "box-parent-codex",
            reason: "child_thread_active",
          });
        }).pipe(Effect.provide(makeFreshManagerLayer()));
      }),
  );

  it.effect(
    "keeps VcsStatusBroadcaster local non-Session-Box paths off BackgroundGitWork while tagging Session Box paths",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-b12-"))),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const homeDir = NodePath.join(tmp, "home");
        const pair = ensureSessionBoxKeyPair(
          NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem"),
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
          devPortRange: { lo: 10450, hi: 10455 },
          mopePublicHost: null,
          worktreesDir: "/t3/worktrees",
        };
        const awsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          launch: async (i) => ({ instanceId: `i-${i.boxId}`, privateIp: "127.0.0.1" }),
          start: async (i) => ({ instanceId: i.instanceId, privateIp: "127.0.0.1" }),
          stop: async () => {},
          terminate: async () => {},
          describe: async () => ({ state: "running", privateIp: "127.0.0.1" }),
        };

        const observed: Array<{
          readonly op: "localStatus" | "headPath";
          readonly cwd: string;
          readonly backgroundGitWork: boolean;
        }> = [];
        const baseLocalStatus: VcsStatusLocalResult = {
          isRepo: true,
          hasPrimaryRemote: true,
          isDefaultRef: false,
          refName: "feat/b12",
          hasWorkingTreeChanges: false,
          workingTree: { files: [], insertions: 0, deletions: 0 },
        };
        const unimplemented = (method: string) =>
          Effect.die(`unexpected GitWorkflowService.${method}`);
        const workflowLayer = Layer.succeed(
          GitWorkflowService.GitWorkflowService,
          GitWorkflowService.GitWorkflowService.of({
            repositoryRoot: () => Effect.succeed("/repo"),
            hasCommit: () => unimplemented("hasCommit"),
            hasRefNamed: () => unimplemented("hasRefNamed"),
            status: () => unimplemented("status"),
            localStatus: (input) =>
              Effect.map(GitVcsDriver.BackgroundGitWork, (backgroundGitWork) => {
                observed.push({ op: "localStatus", cwd: input.cwd, backgroundGitWork });
                return baseLocalStatus;
              }),
            currentBranch: () => Effect.succeed(baseLocalStatus.refName),
            upstreamDivergence: () => Effect.succeed(null),
            remoteStatus: () => Effect.succeed(null),
            invalidateLocalStatus: () => Effect.void,
            invalidateRemoteStatus: () => Effect.void,
            readStatusRefreshRefs: () => Effect.succeed(null),
            readStatusPoll: () => Effect.succeed(null),
            readRefSnapshot: () => Effect.succeed(null),
            invalidateStatus: () => Effect.void,
            headPath: (cwd) =>
              Effect.map(GitVcsDriver.BackgroundGitWork, (backgroundGitWork) => {
                observed.push({ op: "headPath", cwd, backgroundGitWork });
                return null;
              }),
            pullCurrentBranch: () => unimplemented("pullCurrentBranch"),
            autoPullDefaultBranch: () => unimplemented("autoPullDefaultBranch"),
            runStackedAction: () => unimplemented("runStackedAction"),
            resolvePullRequest: () => unimplemented("resolvePullRequest"),
            preparePullRequestThread: () => unimplemented("preparePullRequestThread"),
            listRefs: () => unimplemented("listRefs"),
            isUnusedAncestorBranch: () => Effect.succeed(false),
            createWorktree: () => unimplemented("createWorktree"),
            updateWorktreeSubmodules: () => unimplemented("updateWorktreeSubmodules"),
            listLocalBranchNames: () => unimplemented("listLocalBranchNames"),
            fetchRemote: () => unimplemented("fetchRemote"),
            remoteExists: () => unimplemented("remoteExists"),
            remoteBranchExists: () => unimplemented("remoteBranchExists"),
            resolvePrimaryRemoteName: () => unimplemented("resolvePrimaryRemoteName"),
            resolvePublishedBranchRef: () => unimplemented("resolvePublishedBranchRef"),
            resolveRemoteTrackingCommit: () => unimplemented("resolveRemoteTrackingCommit"),
            resolveWorktreeBaseRemote: () => unimplemented("resolveWorktreeBaseRemote"),
            fetchWorktreeBaseCommit: () => unimplemented("fetchWorktreeBaseCommit"),
            resolveDefaultBranchName: () => unimplemented("resolveDefaultBranchName"),
            removeWorktree: () => unimplemented("removeWorktree"),
            pruneWorktrees: () => unimplemented("pruneWorktrees"),
            deleteLocalBranch: () => unimplemented("deleteLocalBranch"),
            createRef: () => unimplemented("createRef"),
            switchRef: () => unimplemented("switchRef"),
            renameBranch: () => unimplemented("renameBranch"),
          }),
        );
        const testTime = DateTime.makeUnsafe(BASE_TIME_MS);
        const backgroundPolicyLayer = Layer.succeed(
          BackgroundPolicy.BackgroundPolicy,
          BackgroundPolicy.BackgroundPolicy.of({
            reportClientActivity: () => Effect.void,
            removeRpcClient: () => Effect.void,
            snapshot: Effect.succeed({
              hostPower: {
                source: "unknown",
                idle: "unknown",
                idleSeconds: null,
                locked: "unknown",
                suspended: false,
                onBattery: "unknown",
                lowPowerMode: "unknown",
                thermalState: "unknown",
                stale: true,
                updatedAt: testTime,
              },
              leases: [],
              activeForegroundLeaseCount: 0,
              activeScopeKeys: [],
              shouldRunOpportunisticWork: false,
              updatedAt: testTime,
            }),
            shouldRunScopeWork: () => Effect.succeed(true),
            shouldRunOpportunisticWork: Effect.succeed(true),
            shouldRunHostWork: Effect.succeed(true),
          }),
        );

        const storeLayer = T4SessionBoxStore.layerWithOptions({
          activeIndexPath: cfg.activeIndexPath,
        }).pipe(Layer.provide(T4Sql.layerMemory));
        const managerLayer = T4SessionBoxManager.layerWithOptions({
          config: () => cfg,
          awsDriver,
          homeDir,
        }).pipe(Layer.provideMerge(storeLayer));
        const appLayer = VcsStatusBroadcaster.layer.pipe(
          Layer.provideMerge(managerLayer),
          Layer.provide(workflowLayer),
          Layer.provide(backgroundPolicyLayer),
          Layer.provide(
            Layer.succeed(
              VcsAutomaticFetchInterval.VcsAutomaticFetchInterval,
              Effect.succeed(Duration.zero),
            ),
          ),
          Layer.provideMerge(NodeServices.layer),
        );

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const broadcaster = yield* VcsStatusBroadcaster.VcsStatusBroadcaster;
          const now = DateTime.formatIso(testTime);
          const sessionBoxPath = "/t3/worktrees/sb-b12";
          const terminatedBoxPath = "/t3/worktrees/sb-b12-term";
          const localPath = NodePath.join(tmp, "local-b12");
          const localStreamPath = NodePath.join(tmp, "local-b12-stream");

          yield* store.upsertBox({
            boxId: "box-b12",
            threadId: "t-b12",
            projectId: "p-1",
            worktreePath: sessionBoxPath,
            branch: "feat/b12",
            instanceId: "i-b12",
            privateIp: "172.31.1.40",
            directEndpoint: null,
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
          yield* store.upsertBox({
            boxId: "box-b12-term",
            threadId: "t-b12-term",
            projectId: "p-1",
            worktreePath: terminatedBoxPath,
            branch: "feat/b12-term",
            instanceId: null,
            privateIp: null,
            directEndpoint: null,
            az: null,
            instanceType: null,
            pricingMode: "spot-first",
            state: "terminated",
            lastActiveAt: now,
            stoppedAt: null,
            hibernatedAt: null,
            terminatedAt: now,
            snapshotPath: null,
            snapshotSha256: null,
            snapshotCreatedAt: null,
            cachedGitStatusJson: null,
            preferredPortLo: null,
            error: null,
            createdAt: now,
            updatedAt: now,
          });

          // 1. refreshLocalStatus keeps local & terminated paths off BackgroundGitWork (false),
          //    and routes active Session Box paths onto BackgroundGitWork (true).
          yield* broadcaster.refreshLocalStatus(localPath);
          yield* broadcaster.refreshLocalStatus(sessionBoxPath);
          yield* broadcaster.refreshLocalStatus(terminatedBoxPath);
          expect(observed).toEqual([
            { op: "localStatus", cwd: localPath, backgroundGitWork: false },
            { op: "localStatus", cwd: sessionBoxPath, backgroundGitWork: true },
            { op: "localStatus", cwd: terminatedBoxPath, backgroundGitWork: false },
          ]);

          // 2. streamStatus preserves the same BackgroundGitWork split for both headPath and localStatus.
          observed.length = 0;
          yield* Effect.scoped(
            Stream.runHead(
              broadcaster.streamStatus({ cwd: localStreamPath, includeRemote: false }),
            ),
          );
          yield* Effect.scoped(
            Stream.runHead(broadcaster.streamStatus({ cwd: sessionBoxPath, includeRemote: false })),
          );
          expect(observed).toEqual([
            { op: "headPath", cwd: localStreamPath, backgroundGitWork: false },
            { op: "localStatus", cwd: localStreamPath, backgroundGitWork: false },
            { op: "headPath", cwd: sessionBoxPath, backgroundGitWork: true },
            { op: "localStatus", cwd: sessionBoxPath, backgroundGitWork: true },
          ]);
        }).pipe(Effect.provide(appLayer));
      }),
  );

  it.effect(
    "routes unattached child thread media collection and Claude task output tail via shared worktreePath fallback",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-n5-"))),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const homeDir = NodePath.join(tmp, "home");
        const boxFsRoot = NodePath.join(tmp, "box-root");
        const worktreePath = "/t3/worktrees/n5-shared";
        const pair = ensureSessionBoxKeyPair(
          NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem"),
        );
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-n5-parent",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: boxFsRoot,
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );

        const remoteChildPng = NodePath.join(boxFsRoot, "tmp", "child.png");
        NodeFS.mkdirSync(NodePath.dirname(remoteChildPng), { recursive: true });
        NodeFS.writeFileSync(remoteChildPng, Buffer.from("fake-png-bytes-from-box", "utf8"));

        const remoteTaskFile = NodePath.join(
          boxFsRoot,
          "tmp",
          "claude-tasks",
          "proj-n5",
          "s1",
          "tasks",
          "t1.output",
        );
        NodeFS.mkdirSync(NodePath.dirname(remoteTaskFile), { recursive: true });
        NodeFS.writeFileSync(remoteTaskFile, "remote-child-task-output\n", "utf8");

        const durableImagesDir = NodePath.join(homeDir, "artifacts", "images");
        const env: NodeJS.ProcessEnv = { T4_DURABLE_IMAGES_DIR: durableImagesDir };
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
          devPortRange: { lo: 10460, hi: 10470 },
          mopePublicHost: null,
          worktreesDir: "/t3/worktrees",
        };
        const awsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          launch: async (i) => ({
            instanceId: `i-${i.boxId}`,
            privateIp: "127.0.0.1",
            directEndpoint: agent.url,
          }),
          start: async (i) => ({
            instanceId: i.instanceId,
            privateIp: "127.0.0.1",
            directEndpoint: agent.url,
          }),
          stop: async () => {},
          terminate: async () => {},
          describe: async () => ({ state: "running", privateIp: "127.0.0.1" }),
        };

        const storeLayer = T4SessionBoxStore.layerWithOptions({
          activeIndexPath: cfg.activeIndexPath,
        }).pipe(Layer.provide(T4Sql.layerMemory));
        const managerLayer = T4SessionBoxManager.layerWithOptions({
          config: () => cfg,
          awsDriver,
          homeDir,
          env,
        }).pipe(Layer.provideMerge(storeLayer));
        const appLayer = managerLayer.pipe(Layer.provideMerge(NodeServices.layer));

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const manager = yield* T4SessionBoxManager.T4SessionBoxManager;
          const now = "2026-12-29T10:00:00.000Z";
          yield* store.upsertBox({
            boxId: "box-n5-parent",
            threadId: "thread-parent",
            projectId: "p-1",
            worktreePath,
            branch: "feat/n5",
            instanceId: "i-box-n5-parent",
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

          // Confirm the child thread was never passed to attachThreadToWorktree.
          expect(yield* manager.getBoxForThread("thread-create-child")).toBeNull();

          const rewritten = yield* persistAssistantImages(
            "thread-create-child",
            "![shot](/tmp/child.png)",
            env,
            worktreePath,
          );
          const persistedPath = /!\[shot\]\(([^)]+)\)/.exec(rewritten)?.[1];
          expect(persistedPath).toBeDefined();
          expect(persistedPath!.startsWith(`${durableImagesDir}${NodePath.sep}`)).toBe(true);
          expect(persistedPath!.endsWith("-child.png")).toBe(true);
          expect(NodeFS.readFileSync(persistedPath!, "utf8")).toBe("fake-png-bytes-from-box");

          const stop = yield* Deferred.make<void>();
          yield* Deferred.succeed(stop, undefined);
          const chunks: Array<string> = [];
          yield* tailClaudeTaskOutput({
            root: "/tmp/claude-tasks",
            sessionId: "s1",
            taskId: "t1",
            threadId: "thread-create-child",
            cwd: worktreePath,
            stop,
            onChunk: (chunk) =>
              Effect.sync(() => {
                chunks.push(chunk);
              }),
          });
          expect(chunks.join("")).toBe("remote-child-task-output\n");
        }).pipe(Effect.provide(appLayer));
      }),
  );

  it.effect(
    "force-terminates Session Boxes on permanent thread deletion while keeping thread settlement fail-closed",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() =>
            NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-del-settle-")),
          ),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const homeDir = NodePath.join(tmp, "home");
        const pair = ensureSessionBoxKeyPair(
          NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem"),
        );
        const awsTerminates: Array<{ readonly boxId: string; readonly instanceId: string }> = [];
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
          devPortRange: { lo: 10470, hi: 10475 },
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
            launch: async (i) => ({ instanceId: `i-${i.boxId}`, privateIp: "127.0.0.1" }),
            start: async (i) => ({ instanceId: i.instanceId, privateIp: "127.0.0.1" }),
            stop: async () => {},
            terminate: async (i) => {
              awsTerminates.push(i);
            },
            describe: async () => ({ state: "stopped", privateIp: null }),
          },
        }).pipe(Layer.provideMerge(storeLayer));

        const databaseLayer = SqlitePersistence.layerMemory;
        const serverConfigLayer = ServerConfig.layerTest(tmp, {
          prefix: "t4-sb-del-settle-cfg-",
        }).pipe(Layer.provide(layerNode));
        const baseRuntime = ProviderReplayHarness.layerWithRegistry(
          { name: "t4-sb-del-settle" },
          ProviderAdapterRegistry.layerFromAdapters([]),
          { databaseLayer, runEffectWorker: false },
        );
        const terminalLayer = Layer.effect(
          TerminalManager.TerminalManager,
          Effect.flatMap(ServerConfig.ServerConfig, (config) =>
            TerminalManager.makeWithOptions({
              logsDir: config.terminalLogsDir,
              ptyAdapter: { spawn: () => Effect.die("unused pty") },
            }),
          ),
        ).pipe(Layer.provide(Layer.mergeAll(serverConfigLayer, layerNode)));
        const unimplementedTask = (name: string) =>
          Effect.die(`unused ScheduledTaskService.${name}`);
        const scheduledTasksLayer = Layer.succeed(
          ScheduledTaskService.ScheduledTaskService,
          ScheduledTaskService.ScheduledTaskService.of({
            list: () => unimplementedTask("list"),
            find: () => unimplementedTask("find"),
            findSettled: () => unimplementedTask("findSettled"),
            subscribeList: () => Stream.empty,
            upsert: () => unimplementedTask("upsert"),
            setEnabled: () => unimplementedTask("setEnabled"),
            delete: () => unimplementedTask("delete"),
            deleteForThread: () => Effect.void,
            moveThreadTasks: () => unimplementedTask("moveThreadTasks"),
            runNow: () => unimplementedTask("runNow"),
            rotateWebhookToken: () => unimplementedTask("rotateWebhookToken"),
            listWebhookDeliveries: () => unimplementedTask("listWebhookDeliveries"),
            getWebhookDelivery: () => unimplementedTask("getWebhookDelivery"),
            triggerWebhook: () => unimplementedTask("triggerWebhook"),
          }),
        );
        const baseServices = Layer.mergeAll(
          ProcessRunner.layer,
          serverConfigLayer,
          ServerSettings.layerTest(),
        ).pipe(Layer.provideMerge(layerNode));
        const resourceCleanupLayer = ResourceCleanupService.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              terminalLayer,
              PreviewManager.layer,
              Layer.effect(DeviceService.DeviceService, DeviceService.makeWithHosts(new Map())),
              scheduledTasksLayer,
              managerLayer,
              baseRuntime,
            ).pipe(Layer.provideMerge(baseServices)),
          ),
        );
        const vcsLayer = GitVcsDriver.layer.pipe(Layer.provide(VcsProcess.layer));
        const appLayer = Layer.mergeAll(
          baseRuntime,
          managerLayer,
          resourceCleanupLayer,
          ProjectStore.layer.pipe(Layer.provide(databaseLayer)),
          PendingSettleScripts.layer.pipe(Layer.provide(databaseLayer)),
          gitManagerTestLayer(),
          pullRequestServiceTestLayer(),
          repositoryIdentityResolverTestLayer(),
          vcsLayer,
          Layer.succeed(
            ProjectSetupScriptRunner.ProjectSetupScriptRunner,
            ProjectSetupScriptRunner.ProjectSetupScriptRunner.of({
              runForThread: () => Effect.succeed({ status: "no-script" as const }),
            }),
          ),
          terminalLayer,
        ).pipe(Layer.provideMerge(baseServices));

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const cleanup = yield* ResourceCleanupService.ResourceCleanupService;
          const sink = yield* EventSink.EventSinkV2;
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const now = DateTime.makeUnsafe(BASE_TIME_MS);
          const nowIso = DateTime.formatIso(now);

          // 1. Permanent thread deletion force-terminates a stopped box with stale_snapshot.
          const deletedThreadId = ThreadId.make("t-del-force");
          yield* store.upsertBox({
            boxId: "box-del-force",
            threadId: deletedThreadId,
            projectId: "p-1",
            worktreePath: "/t3/worktrees/del-force",
            branch: "feat/del-force",
            instanceId: "i-del-force",
            privateIp: null,
            directEndpoint: null,
            az: null,
            instanceType: null,
            pricingMode: "spot-first",
            state: "stopped",
            lastActiveAt: nowIso,
            stoppedAt: nowIso,
            hibernatedAt: null,
            terminatedAt: null,
            snapshotPath: null,
            snapshotSha256: null,
            snapshotCreatedAt: null,
            cachedGitStatusJson: null,
            preferredPortLo: null,
            error: "stale_snapshot",
            createdAt: nowIso,
            updatedAt: nowIso,
          });
          yield* cleanup.cleanupPreviews(deletedThreadId);
          const afterDelete = yield* store.getByBoxId("box-del-force");
          expect(afterDelete?.state).toBe("terminated");
          expect(afterDelete?.instanceId).toBeNull();
          expect(awsTerminates).toContainEqual({
            boxId: "box-del-force",
            instanceId: "i-del-force",
          });

          // 2. Permanent deletion detaches instead of terminating when another live thread shares the worktree.
          const sharedDeletedId = ThreadId.make("t-del-shared-1");
          const sharedLiveId = ThreadId.make("t-del-shared-2");
          yield* sink.write({
            events: [
              threadCreatedEvent(
                "event:create:shared-live",
                makeThread(sharedLiveId, now, { worktreePath: "/t3/worktrees/del-shared" }),
                now,
              ),
            ],
          });
          yield* store.upsertBox({
            boxId: "box-del-shared",
            threadId: sharedDeletedId,
            projectId: "p-1",
            worktreePath: "/t3/worktrees/del-shared",
            branch: "feat/del-shared",
            instanceId: "i-del-shared",
            privateIp: null,
            directEndpoint: null,
            az: null,
            instanceType: null,
            pricingMode: "spot-first",
            state: "stopped",
            lastActiveAt: nowIso,
            stoppedAt: nowIso,
            hibernatedAt: null,
            terminatedAt: null,
            snapshotPath: null,
            snapshotSha256: null,
            snapshotCreatedAt: null,
            cachedGitStatusJson: null,
            preferredPortLo: null,
            error: "stale_snapshot",
            createdAt: nowIso,
            updatedAt: nowIso,
          });
          yield* cleanup.cleanupPreviews(sharedDeletedId);
          expect((yield* store.getByBoxId("box-del-shared"))?.state).toBe("stopped");
          expect(awsTerminates.some((c) => c.boxId === "box-del-shared")).toBe(false);

          // 3. Thread settlement stays fail-closed (does NOT pass force: true) and preserves stopped box with stale_snapshot.
          const settleThreadId = ThreadId.make("t-settle-fail-closed");
          yield* sink.write({
            events: [
              threadCreatedEvent(
                "event:create:settle-fail-closed",
                makeThread(settleThreadId, now, { worktreePath: "/t3/worktrees/settle-fc" }),
                now,
              ),
            ],
          });
          yield* store.upsertBox({
            boxId: "box-settle-fc",
            threadId: settleThreadId,
            projectId: "p-1",
            worktreePath: "/t3/worktrees/settle-fc",
            branch: "feat/settle-fc",
            instanceId: "i-settle-fc",
            privateIp: null,
            directEndpoint: null,
            az: null,
            instanceType: null,
            pricingMode: "spot-first",
            state: "stopped",
            lastActiveAt: nowIso,
            stoppedAt: nowIso,
            hibernatedAt: null,
            terminatedAt: null,
            snapshotPath: null,
            snapshotSha256: null,
            snapshotCreatedAt: null,
            cachedGitStatusJson: null,
            preferredPortLo: null,
            error: "stale_snapshot",
            createdAt: nowIso,
            updatedAt: nowIso,
          });

          const settlement = yield* ThreadSettlementService.make;
          yield* settlement.start();
          yield* orchestrator.dispatch({
            type: "thread.settle",
            commandId: CommandId.make("cmd:settle:fail-closed"),
            threadId: settleThreadId,
          });
          yield* TestClock.adjust(0);
          yield* settlement.drain;

          const afterSettle = yield* store.getByBoxId("box-settle-fc");
          expect(afterSettle?.state).toBe("stopped");
          expect(afterSettle?.instanceId).toBe("i-settle-fc");
          expect(awsTerminates.some((c) => c.boxId === "box-settle-fc")).toBe(false);

          // 4. Failed worktree-bindings lookup during deletion stays fail-closed (no force: true).
          const failedLookupThreadId = ThreadId.make("t-del-lookup-fail");
          yield* store.upsertBox({
            boxId: "box-del-lookup-fail",
            threadId: failedLookupThreadId,
            projectId: "p-1",
            worktreePath: "/t3/worktrees/del-lookup-fail",
            branch: "feat/del-lookup-fail",
            instanceId: "i-del-lookup-fail",
            privateIp: null,
            directEndpoint: null,
            az: null,
            instanceType: null,
            pricingMode: "spot-first",
            state: "stopped",
            lastActiveAt: nowIso,
            stoppedAt: nowIso,
            hibernatedAt: null,
            terminatedAt: null,
            snapshotPath: null,
            snapshotSha256: null,
            snapshotCreatedAt: null,
            cachedGitStatusJson: null,
            preferredPortLo: null,
            error: "stale_snapshot",
            createdAt: nowIso,
            updatedAt: nowIso,
          });
          const realProjections = yield* ProjectionStore.ProjectionStoreV2;
          const failingProjectionsLayer = Layer.succeed(
            ProjectionStore.ProjectionStoreV2,
            ProjectionStore.ProjectionStoreV2.of({
              ...realProjections,
              getThreadWorktreePaths: () =>
                Effect.fail(
                  new ProjectionStore.ProjectionStoreReadError({
                    threadId: failedLookupThreadId,
                    cause: new Error("simulated projection read failure"),
                  }),
                ),
            }),
          );
          const failingCleanupLayer = ResourceCleanupService.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                terminalLayer,
                PreviewManager.layer,
                Layer.effect(DeviceService.DeviceService, DeviceService.makeWithHosts(new Map())),
                scheduledTasksLayer,
                Layer.succeed(
                  T4SessionBoxManager.T4SessionBoxManager,
                  yield* T4SessionBoxManager.T4SessionBoxManager,
                ),
                failingProjectionsLayer,
              ).pipe(Layer.provideMerge(baseServices)),
            ),
          );
          yield* Effect.gen(function* () {
            const failingCleanup = yield* ResourceCleanupService.ResourceCleanupService;
            yield* failingCleanup.cleanupPreviews(failedLookupThreadId);
          }).pipe(Effect.provide(Layer.mergeAll(failingCleanupLayer, failingProjectionsLayer)));

          const afterFailedLookup = yield* store.getByBoxId("box-del-lookup-fail");
          expect(afterFailedLookup?.state).toBe("stopped");
          expect(afterFailedLookup?.instanceId).toBe("i-del-lookup-fail");
          expect(awsTerminates.some((c) => c.boxId === "box-del-lookup-fail")).toBe(false);
        }).pipe(Effect.provide(appLayer));
      }),
  );

  it.effect(
    "boots a provisioned Session Box with HTTP preview-proxy port lease, /run/t4-secrets RAM sync, allowlisted /client bundle, ~/.aws/config, and loopback env defaults",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-parity-"))),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const homeDir = NodePath.join(tmp, "home");
        const secretsDir = NodePath.join(tmp, "run-t4-secrets");
        const clientDir = NodePath.join(tmp, "client");
        const pair = ensureSessionBoxKeyPair(
          NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem"),
        );

        // Set up live Bitwarden RAM secrets layout (files -> .rev-1/files).
        const rev1 = NodePath.join(secretsDir, ".rev-1", "files");
        NodeFS.mkdirSync(NodePath.join(rev1, "usa-rs"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(rev1, "private", "plaud"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(secretsDir, "aws"), { recursive: true });
        NodeFS.writeFileSync(NodePath.join(rev1, "usa-rs", ".env"), "APP_SECRET=rev1\n");
        NodeFS.writeFileSync(NodePath.join(rev1, "private", "plaud", "tok"), "plaud-never");
        NodeFS.symlinkSync(".rev-1/files", NodePath.join(secretsDir, "files"));
        NodeFS.writeFileSync(NodePath.join(secretsDir, "client.token"), "broker-never");
        NodeFS.writeFileSync(NodePath.join(secretsDir, "env.sh"), "export REV=1\n");
        NodeFS.writeFileSync(NodePath.join(secretsDir, "env.json"), '{"REV":"1"}');
        NodeFS.writeFileSync(NodePath.join(secretsDir, "env.dotenv"), "REV=1\n");
        NodeFS.writeFileSync(
          NodePath.join(secretsDir, "aws", "credentials"),
          "[usa-rs]\naws_access_key_id=AKIA1\n",
        );
        NodeFS.writeFileSync(NodePath.join(secretsDir, "gen"), "1\n");

        // Set up /client with allowlisted files + excluded dirs/secrets.
        NodeFS.mkdirSync(NodePath.join(clientDir, "skills", "usa-rs-root-cause"), {
          recursive: true,
        });
        NodeFS.mkdirSync(NodePath.join(clientDir, "backups"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(clientDir, "home"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(clientDir, "session-relay"), { recursive: true });
        NodeFS.writeFileSync(NodePath.join(clientDir, "AGENTS.md"), "# USA-RS\n");
        NodeFS.writeFileSync(NodePath.join(clientDir, "ui-proof.json"), '{"edge":true}\n');
        NodeFS.writeFileSync(
          NodePath.join(clientDir, "skills", "usa-rs-root-cause", "SKILL.md"),
          "# Skill\n",
        );
        NodeFS.writeFileSync(NodePath.join(clientDir, "backups", "dump.sql"), "455MB");
        NodeFS.writeFileSync(NodePath.join(clientDir, "home", "private.txt"), "skip");
        NodeFS.writeFileSync(NodePath.join(clientDir, "session-relay", "r.json"), "skip");
        NodeFS.writeFileSync(NodePath.join(clientDir, ".env"), "SKIP=1\n");
        NodeFS.symlinkSync(NodePath.join(secretsDir, "files"), NodePath.join(clientDir, "secrets"));

        // Set up ~/.aws/config + ~/.aws/credentials.
        const awsConfig =
          "[profile usa-rs]\ncredential_process = /defaults/bin/t4-aws-creds usa-rs\n";
        NodeFS.mkdirSync(NodePath.join(homeDir, ".aws"), { recursive: true });
        NodeFS.writeFileSync(NodePath.join(homeDir, ".aws", "config"), awsConfig, { mode: 0o600 });
        NodeFS.writeFileSync(
          NodePath.join(homeDir, ".aws", "credentials"),
          "[default]\naws_secret_access_key=NEVER\n",
          { mode: 0o600 },
        );

        // Real local HTTP preview-proxy server tracking register/unregister ordering vs /bootstrap.
        const proxyEvents: Array<{
          readonly path: string;
          readonly body: Record<string, unknown>;
          readonly bootstrapsAtCall: number;
        }> = [];
        let activeAgent: Awaited<ReturnType<typeof startMockSessionAgent>> | null = null;
        const proxyServer = yield* Effect.acquireRelease(
          Effect.promise(async () => {
            const server = NodeHttp.createServer((req, res) => {
              const chunks: Array<Buffer> = [];
              req.on("data", (c: Buffer) => chunks.push(c));
              req.on("end", () => {
                const body = JSON.parse(Buffer.concat(chunks).toString("utf8")) as Record<
                  string,
                  unknown
                >;
                proxyEvents.push({
                  path: req.url ?? "",
                  body,
                  bootstrapsAtCall: activeAgent?.state.bootstraps.length ?? 0,
                });
                res.writeHead(200, { "Content-Type": "application/json" });
                res.end('{"ok":true}');
              });
            });
            await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
            const addr = server.address() as NodeNet.AddressInfo;
            return {
              url: `http://127.0.0.1:${addr.port}`,
              close: () => new Promise<void>((resolve) => server.close(() => resolve())),
            };
          }),
          (srv) => Effect.promise(() => srv.close()),
        );

        const cfg: SessionBoxConfig = {
          enabled: true,
          client: "usa-rs",
          projects: ["usa-rs"],
          relayProxyUrl: null,
          previewProxyUrl: proxyServer.url,
          relayIp: "172.31.0.5",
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
          devPortRange: { lo: 12000, hi: 12199 },
          mopePublicHost: "100.115.75.17",
          worktreesDir: "/t3/worktrees",
        };

        const startedAgents: Array<Awaited<ReturnType<typeof startMockSessionAgent>>> = [];
        yield* Effect.addFinalizer(() =>
          Effect.forEach(startedAgents, (a) => Effect.promise(() => a.close()), {
            concurrency: 4,
            discard: true,
          }).pipe(Effect.ignore),
        );

        const awsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          launch: async (i) => {
            const agent = await startMockSessionAgent({
              boxId: i.boxId,
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: NodePath.join(tmp, `box-${i.boxId}`),
            });
            startedAgents.push(agent);
            activeAgent = agent;
            return {
              instanceId: `i-${i.boxId}`,
              privateIp: "172.31.42.10",
              directEndpoint: agent.url,
            };
          },
          start: async (i) => ({
            instanceId: i.instanceId,
            privateIp: "172.31.42.11",
            directEndpoint: activeAgent?.url ?? null,
          }),
          stop: async () => {},
          terminate: async () => {},
          describe: async () => ({ state: "running", privateIp: "172.31.42.10" }),
        };

        const storeLayer = T4SessionBoxStore.layerWithOptions({
          activeIndexPath: cfg.activeIndexPath,
        }).pipe(Layer.provide(T4Sql.layerMemory));
        const managerLayer = T4SessionBoxManager.layerWithOptions({
          config: () => cfg,
          env: {
            T4_SECRETS_DIR: secretsDir,
            T4_CLIENT_DIR: clientDir,
            T4_DEFAULTS_DIR: NodePath.join(tmp, "missing-defaults"),
          },
          awsDriver,
          homeDir,
          healthPollIntervalMs: 20,
          healthTimeoutMs: 5_000,
        }).pipe(Layer.provideMerge(storeLayer));

        yield* Effect.gen(function* () {
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const ready = yield* mgr.provisionBoxForThread({
            threadId: "t-parity-1",
            projectId: "p-usa-rs",
            slug: "usa-6091",
            branch: "feat/usa-6091",
          });
          expect(ready.box.state).toBe("running");
          expect(activeAgent).not.toBeNull();

          // Preview ports registered on real HTTP preview-proxy BEFORE /bootstrap.
          expect(proxyEvents).toEqual([
            {
              path: "/routes/register",
              body: {
                port: 12000,
                targetHost: "172.31.42.10",
                targetPort: 12000,
                boxId: ready.box.boxId,
              },
              bootstrapsAtCall: 0,
            },
            {
              path: "/routes/register",
              body: {
                port: 12001,
                targetHost: "172.31.42.10",
                targetPort: 12001,
                boxId: ready.box.boxId,
              },
              bootstrapsAtCall: 0,
            },
          ]);

          const boot = activeAgent!.state.bootstraps[0];
          expect(boot?.devPortRange).toBe("12000-12001");
          expect(boot?.env).toEqual({
            T4_CLIENT: "usa-rs",
            T4_SESSION_BOX: "1",
            T4_BOX_ID: ready.box.boxId,
            T4_UI_URL: "http://127.0.0.1:7040",
            T4_TOKEN_FILE: "/run/t4-secrets/t3-agents/token",
            DEV_HOST: "127.0.0.1",
            MOPE_PUBLIC_HOST: "100.115.75.17",
          });
          expect(boot?.secrets?.["gen"]).toBe("1\n");
          expect(boot?.secrets?.["env.sh"]).toBe("export REV=1\n");
          expect(boot?.secrets?.["files/usa-rs/.env"]).toBe("APP_SECRET=rev1\n");
          expect(boot?.secrets?.["client.token"]).toBeUndefined();
          expect(boot?.secrets?.["files/private/plaud/tok"]).toBeUndefined();

          const clientEntries = NodeChildProcess.execFileSync("tar", ["-ztf", "-"], {
            input: Buffer.from(boot!.clientBundleB64!, "base64"),
            encoding: "utf8",
          })
            .split(/\r?\n/)
            .map((line) => line.trim())
            .filter(Boolean)
            .toSorted();
          expect(clientEntries).toEqual([
            "AGENTS.md",
            "skills/usa-rs-root-cause/SKILL.md",
            "ui-proof.json",
          ]);
          expect(
            Buffer.from(boot!.sharedHome![".aws/config"]!.contentB64, "base64").toString("utf8"),
          ).toBe(awsConfig);
          expect(boot?.sharedHome?.[".aws/credentials"]).toBeUndefined();

          // Live Bitwarden refresh propagates via /secrets/sync when gen bumps.
          expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(0);
          const rev2 = NodePath.join(secretsDir, ".rev-2", "files");
          NodeFS.mkdirSync(NodePath.join(rev2, "usa-rs"), { recursive: true });
          NodeFS.writeFileSync(NodePath.join(rev2, "usa-rs", ".env"), "APP_SECRET=rev2\n");
          const tmpLink = NodePath.join(secretsDir, "files.tmp");
          NodeFS.symlinkSync(".rev-2/files", tmpLink);
          NodeFS.renameSync(tmpLink, NodePath.join(secretsDir, "files"));
          NodeFS.writeFileSync(NodePath.join(secretsDir, "env.sh"), "export REV=2\n");
          NodeFS.writeFileSync(NodePath.join(secretsDir, "gen"), "2\n");
          expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(1);
          expect(activeAgent!.state.secretSyncs[0]?.envFiles?.["gen"]).toBe("2\n");
          expect(activeAgent!.state.secretSyncs[0]?.envFiles?.["env.sh"]).toBe("export REV=2\n");
          expect(activeAgent!.state.secretSyncs[0]?.envFiles?.["files/usa-rs/.env"]).toBe(
            "APP_SECRET=rev2\n",
          );
          expect(activeAgent!.state.secretSyncs[0]?.envFiles?.["client.token"]).toBeUndefined();

          // Stop unregisters ports; wake re-registers preferred 12000-12001 with new IP before /bootstrap.
          expect(yield* mgr.stopBox(ready.box.boxId, { force: true })).toEqual({ ok: true });
          expect(proxyEvents.at(-1)?.path).toBe("/routes/unregister");
          const woken = yield* mgr.ensureBoxReady(ready.box.boxId);
          expect(woken.box.state).toBe("running");
          expect(activeAgent!.state.bootstraps).toHaveLength(2);
          expect(activeAgent!.state.bootstraps[1]?.devPortRange).toBe("12000-12001");
          expect(proxyEvents.slice(-2)).toEqual([
            {
              path: "/routes/register",
              body: {
                port: 12000,
                targetHost: "172.31.42.11",
                targetPort: 12000,
                boxId: ready.box.boxId,
              },
              bootstrapsAtCall: 1,
            },
            {
              path: "/routes/register",
              body: {
                port: 12001,
                targetHost: "172.31.42.11",
                targetPort: 12001,
                boxId: ready.box.boxId,
              },
              bootstrapsAtCall: 1,
            },
          ]);
        }).pipe(Effect.provide(managerLayer));
      }),
  );
});
