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
  EventId,
  MessageId,
  NodeId,
  ORCHESTRATION_V2_WORKSPACE_PREPARATION_FAILURE_CODE,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ProviderThread,
  type ProviderUserInputAnswers,
  type VcsStatusLocalResult,
} from "@t3tools/contracts";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ByteSize from "effect/ByteSize";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServer from "effect/http/HttpServer";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as Layer from "effect/Layer";
import * as NetAddress from "effect/net/NetAddress";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as Ref from "effect/Ref";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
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
import * as McpAppModelContext from "../../mcpApps/McpAppModelContext.ts";
import * as CommandReceiptStore from "../../orchestration-v2/CommandReceiptStore.ts";
import * as EffectWorker from "../../orchestration-v2/EffectWorker.ts";
import * as EventSink from "../../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../../orchestration-v2/Orchestrator.ts";
import * as PendingSettleScripts from "../../orchestration-v2/PendingSettleScripts.ts";
import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../../orchestration-v2/ProjectStore.ts";
import * as ProviderAdapterRegistry from "../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ProviderSessionManager from "../../orchestration-v2/ProviderSessionManager.ts";
import * as ProviderTurnControlService from "../../orchestration-v2/ProviderTurnControlService.ts";
import * as ResourceCleanupService from "../../orchestration-v2/ResourceCleanupService.ts";
import * as RuntimeRequestService from "../../orchestration-v2/RuntimeRequestService.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as ThreadSettlementService from "../../orchestration-v2/ThreadSettlementService.ts";
import { ClaudeProviderCapabilities } from "../../orchestration-v2/Adapters/ClaudeAdapterSupport.ts";
import { CodexProviderCapabilities } from "../../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import { tailClaudeTaskOutput } from "../../orchestration-v2/Adapters/ClaudeTaskOutputTail.ts";
import * as SqlitePersistence from "../../persistence/Sqlite.ts";
import * as ManagedPolicy from "../../policy/ManagedPolicy.ts";
import * as PreviewManager from "../../preview/Manager.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as ProjectSetupScriptRunner from "../../project/ProjectSetupScriptRunner.ts";
import * as ScheduledTaskService from "../../scheduledTasks/ScheduledTaskService.ts";
import * as Scheduler from "../../scheduling/Scheduler.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as TerminalManager from "../../terminal/Manager.ts";
import * as ThreadLaunchService from "../../orchestration-v2/ThreadLaunchService.ts";
import {
  makeCapturingCodexAdapter,
  type CapturedTurn,
} from "../../../testkit/CapturingCodexAdapter.ts";
import * as McpToolkitSupport from "../../../testkit/McpToolkitSupport.ts";
import {
  makePersistenceLayers,
  makeProviderSession,
  makeRun,
  makeThread,
  threadCreatedEvent,
} from "../../../testkit/PersistenceFixtures.ts";
import * as ProviderReplayHarness from "../../../testkit/ProviderReplayHarness.ts";
import {
  gitManagerTestLayer,
  pullRequestServiceTestLayer,
  repositoryIdentityResolverTestLayer,
} from "../../../testkit/PullRequestFixtures.ts";
import {
  codexAccountFromSessionId,
  codexAccountSessionBoxId,
  resetCodexAccountState,
  resolveCodexReusableSessionId,
} from "../codexAccounts.ts";
import { codexAskGuard } from "../codexAskGuard.ts";
import { persistAssistantImages } from "../durableImages.ts";
import { handoffGuard } from "../handoffGuard.ts";
import * as T4PlanBriefGate from "../planBriefGate.ts";
import * as T4Config from "../T4Config.ts";
import * as T4Delivery from "../T4Delivery.ts";
import * as T4Http from "../T4Http.ts";
import * as T4Jobs from "../T4Jobs.ts";
import * as T4Ledger from "../T4Ledger.ts";
import * as T4ReplyStreams from "../T4ReplyStreams.ts";
import * as T4ReplyWatch from "../T4ReplyWatch.ts";
import * as T4RunWatch from "../T4RunWatch.ts";
import * as T4Settle from "../T4Settle.ts";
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
import {
  loadSessionBoxConfig,
  ensureSessionBoxKeyPair,
  type SessionBoxConfig,
} from "./sessionBoxConfig.ts";
import { connectionBoxId } from "./sessionBoxConnection.ts";
import * as T4SessionBoxManager from "./T4SessionBoxManager.ts";
import * as T4SessionBoxStore from "./T4SessionBoxStore.ts";
import type { BoxFile } from "./sessionBoxFileSync.ts";
import { fileSyncBody } from "./sessionBoxFiles.testkit.ts";
import { boxFile, startMockSessionAgent, withoutBytes } from "./SessionBoxMockAgent.testkit.ts";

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

const BOX_FILE_PORTS = ["T3's own port", "the port for files"] as const;

/** T3's routes for the files of a box, with real sign-in, as they answer on one of the two ports. */
const startBoxFileRoutes = Effect.fn("startBoxFileRoutes")(function* (
  on: (typeof BOX_FILE_PORTS)[number],
) {
  const clock = yield* Clock.Clock;
  const tmp = yield* Effect.acquireRelease(
    Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-files-"))),
    (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
  );
  const homeDir = NodePath.join(tmp, "home");
  const layerNode = Layer.mergeAll(NodeServices.layer, NodeCryptoLayer.layer);
  const managerLayer = T4SessionBoxManager.layerWithOptions({
    config: () => loadSessionBoxConfig({ HOME: homeDir }),
    homeDir,
  }).pipe(
    Layer.provide(
      T4SessionBoxStore.layerWithOptions({ activeIndexPath: NodePath.join(tmp, "active") }),
    ),
    Layer.provide(T4Sql.layerMemory),
  );
  const layerConfig = ServerConfig.layerTest(tmp, { prefix: "t4-sb-files-auth-" }).pipe(
    Layer.provide(layerNode),
  );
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
  const services = yield* Layer.build(
    Layer.mergeAll(
      managerLayer,
      layerAuth,
      layerNode,
      Layer.succeed(Clock.Clock, clock),
      // T3's other API routes take 1 MiB; these set their own limit.
      Layer.succeed(HttpServerRequest.MaxBodySize, ByteSize.bytes(1024 * 1024)),
    ),
  );
  const openOwnPort = Layer.build(
    HttpRouter.serve(
      T4Http.layer.pipe(
        HttpRouter.provideRequest(
          Layer.succeedContext(Context.makeUnsafe<any>(services.mapUnsafe)),
        ),
      ),
      { disableListenLog: true, disableLogger: true },
    ).pipe(Layer.provideMerge(NodeHttpServer.layerTest)),
  ).pipe(
    Effect.map((served) => {
      const { address } = Context.get(served, HttpServer.HttpServer);
      return NetAddress.isInetAddress(address) ? address.port : null;
    }),
  );
  const port = yield* on === "T3's own port"
    ? openOwnPort
    : T4Http.openBoxFilesPort({ host: "127.0.0.1", port: 0 }).pipe(Effect.provide(services));
  const url = `http://127.0.0.1:${port}`;
  const auth = Context.get(services, EnvironmentAuth.EnvironmentAuth);
  const box = yield* auth.issueSession({ scopes: [AuthOrchestrationOperateScope] });
  const reader = yield* auth.issueSession({ scopes: [AuthOrchestrationReadScope] });
  const post = (
    route: string,
    sent: Buffer | ReadonlyArray<Buffer> | object,
    opts: { readonly token?: string | null; readonly length?: number } = {},
  ) =>
    Effect.promise(
      () =>
        new Promise<{ readonly status: number; readonly body: any }>((resolve, reject) => {
          const token = opts.token === undefined ? box.token : opts.token;
          const inPieces = Array.isArray(sent);
          const body = inPieces || Buffer.isBuffer(sent) ? sent : Buffer.from(JSON.stringify(sent));
          const request = NodeHttp.request(
            `${url}/api/t4/internal/${route}`,
            {
              method: "POST",
              agent: false,
              headers: {
                ...(token === null ? {} : { authorization: `Bearer ${token}` }),
                ...(inPieces
                  ? {}
                  : { "content-length": opts.length ?? (body as Buffer).byteLength }),
              },
            },
            (response) => {
              const pieces: Array<Buffer> = [];
              response.on("data", (piece: Buffer) => pieces.push(piece));
              response.on("end", () => {
                request.destroy();
                resolve({
                  status: response.statusCode!,
                  body: JSON.parse(Buffer.concat(pieces).toString("utf8")),
                });
              });
            },
          );
          request.on("error", reject);
          for (const piece of inPieces ? (sent as ReadonlyArray<Buffer>) : [body as Buffer]) {
            request.write(piece);
          }
          // A body that is shorter than it says has no end.
          if (opts.length === undefined) request.end();
        }),
    );
  return { homeDir, readerToken: reader.token, post };
});

describe("t4 Session Box cross-seam integrations", () => {
  it("parses Codex per-box providerSessionId cleanly for account and box routing", () => {
    resetCodexAccountState();
    const id = codexAccountSessionBoxId("fleet-2", "box-99a");
    expect(id).toBe("provider-session:codex:t4-acct:fleet-2:box:box-99a");
    expect(codexAccountFromSessionId(id)).toBe("fleet-2");
    expect(connectionBoxId(id)).toBe("box-99a");

    // Backwards compatibility for local non-box account session IDs.
    expect(codexAccountFromSessionId("provider-session:codex:t4-acct:fleet-2")).toBe("fleet-2");
    expect(connectionBoxId("provider-session:codex:t4-acct:fleet-2")).toBeNull();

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
          const planDenied = yield* T4PlanBriefGate.planBriefGuard({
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
          const planAllowed = yield* T4PlanBriefGate.planBriefGuard({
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
            `${JSON.stringify({ step_index: 0, type: "PLANNER_RESPONSE", status: "RUNNING", model: "gemini-4-neon" })}\n`,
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
        const mgr = Context.get(services, T4SessionBoxManager.T4SessionBoxManager);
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
        const settingsRes = yield* call("GET", "/api/t4/session-boxes?boxes=0");
        expect(yield* Effect.promise(() => settingsRes.json())).toMatchObject({
          boxes: [],
          ports: [],
          config: { previewPorts: null },
        });

        // 3. Spot reclaim & idle_poweroff detach onto background fibers (202 Accepted) and accept object `detail` payloads.
        const evRes = yield* call("POST", "/api/t4/internal/box-event", {
          boxId: "box-http-1",
          event: "spot_reclaim",
          detail: { action: "stop", time: "2026-12-29T12:02:00Z" },
        });
        expect(evRes.status).toBe(202);
        expect(yield* Effect.promise(() => evRes.json())).toEqual({ ok: true, accepted: true });
        yield* mgr.drainBoxEvents();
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
        expect(idleRes.status).toBe(202);
        expect(yield* Effect.promise(() => idleRes.json())).toEqual({ ok: true, accepted: true });
        yield* mgr.drainBoxEvents();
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
        expect(reclaim413Res.status).toBe(202);
        expect(yield* Effect.promise(() => reclaim413Res.json())).toEqual({
          ok: true,
          accepted: true,
        });
        yield* mgr.drainBoxEvents();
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
        expect(reclaimErrRes.status).toBe(202);
        expect(yield* Effect.promise(() => reclaimErrRes.json())).toEqual({
          ok: true,
          accepted: true,
        });
        yield* mgr.drainBoxEvents();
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
            pendingWakes: () => unimplementedTask("pendingWakes"),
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
            T4_SESSION_BOX_JOBS_ENABLED: "0",
            T4_SESSION_BOX_JOB_CPUS: "16",
            T4_SESSION_BOX_JOB_MAX_JOBS: "6",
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
          expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(1);
          expect(activeAgent!.state.secretSyncs).toHaveLength(1);
          expect(activeAgent!.state.secretSyncs[0]?.envFiles?.["gen"]).toBe("1\n");
          const rev2 = NodePath.join(secretsDir, ".rev-2", "files");
          NodeFS.mkdirSync(NodePath.join(rev2, "usa-rs"), { recursive: true });
          NodeFS.writeFileSync(NodePath.join(rev2, "usa-rs", ".env"), "APP_SECRET=rev2\n");
          const tmpLink = NodePath.join(secretsDir, "files.tmp");
          NodeFS.symlinkSync(".rev-2/files", tmpLink);
          NodeFS.renameSync(tmpLink, NodePath.join(secretsDir, "files"));
          NodeFS.writeFileSync(NodePath.join(secretsDir, "env.sh"), "export REV=2\n");
          NodeFS.writeFileSync(NodePath.join(secretsDir, "gen"), "2\n");
          expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(1);
          expect(activeAgent!.state.secretSyncs[1]?.envFiles?.["gen"]).toBe("2\n");
          expect(activeAgent!.state.secretSyncs[1]?.envFiles?.["env.sh"]).toBe("export REV=2\n");
          expect(activeAgent!.state.secretSyncs[1]?.envFiles?.["files/usa-rs/.env"]).toBe(
            "APP_SECRET=rev2\n",
          );
          expect(activeAgent!.state.secretSyncs[1]?.envFiles?.["client.token"]).toBeUndefined();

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

  it.effect(
    "stages inbound native attachments and referenced ~/artifacts across turn start (launch & message-mode answer), live steer, and live runtime-request responses (AI-796)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-delivery-"))),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const homeDir = NodePath.join(tmp, "home");
        const pair = ensureSessionBoxKeyPair(
          NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem"),
        );
        const agentRoot = NodePath.join(tmp, "box-root");
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-delivery",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: agentRoot,
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );

        const writeArtifact = (rel: string, body: string) => {
          const full = NodePath.join(homeDir, "artifacts", rel);
          NodeFS.mkdirSync(NodePath.dirname(full), { recursive: true });
          NodeFS.writeFileSync(full, body, "utf8");
          return full;
        };
        const mapOnBox = (absPath: string) => NodePath.join(agentRoot, absPath.replace(/^\/+/, ""));
        const startWorktreePath = NodePath.join(tmp, "wt-sb-delivery");
        NodeFS.mkdirSync(startWorktreePath, { recursive: true });
        const ctrlWorktreePath = NodePath.join(tmp, "wt-sb-ctrl");
        NodeFS.mkdirSync(ctrlWorktreePath, { recursive: true });

        const launchPdf = writeArtifact(
          "uploads/2026-12-30-a33d30/Holiday Schedule (2026).pdf",
          "%PDF-launch-2026",
        );
        const plaudNote = writeArtifact("plaud/2026-12-30-sync/notes.md", "Plaud sync notes");
        const msgAnswerPdf = writeArtifact(
          "uploads/2026-12-30-319d677858/Holiday Schedule (2027).pdf",
          "%PDF-answer-2027",
        );
        const oversizedPdf = writeArtifact(
          "uploads/2026-12-30-319d677858/too-big.pdf",
          "X".repeat(2048),
        );
        const steerUpload = writeArtifact(
          "uploads/2026-12-30-steer/Steer Doc (v1).pdf",
          "%PDF-steer-doc",
        );
        const liveAnswerUpload = writeArtifact(
          "uploads/2026-12-30-live/Answer Doc (1).pdf",
          "%PDF-live-answer",
        );
        const liveFeedbackUpload = writeArtifact(
          "uploads/2026-12-30-live/Approval Feedback.txt",
          "approval-feedback-attachment",
        );
        const divergedGeneral = writeArtifact("USA-1/report.md", "control-plane-report");
        // Pre-populate a different local box copy of USA-1/report.md to verify overwrite protection.
        const boxGeneral = mapOnBox(divergedGeneral);
        NodeFS.mkdirSync(NodePath.dirname(boxGeneral), { recursive: true });
        NodeFS.writeFileSync(boxGeneral, "unsent-local-box-report-do-not-overwrite", "utf8");

        const cfg: SessionBoxConfig = {
          enabled: true,
          client: "usa-rs",
          projects: ["usa-rs"],
          relayProxyUrl: null,
          previewProxyUrl: null,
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
          mockEndpoint: agent.url,
          devboxBin: "/defaults/bin/devbox",
          devPortRange: null,
          mopePublicHost: null,
          worktreesDir: "/t3/worktrees",
        };
        const storeLayer = T4SessionBoxStore.layerWithOptions({
          activeIndexPath: cfg.activeIndexPath,
        }).pipe(Layer.provide(T4Sql.layerMemory));
        const managerLayer = T4SessionBoxManager.layerWithOptions({
          config: () => cfg,
          env: {},
          homeDir,
          healthPollIntervalMs: 10,
          healthTimeoutMs: 5_000,
        }).pipe(Layer.provideMerge(storeLayer));

        // Part A: ProviderTurnStartService (launch turn + message-mode card answer turn).
        const deliveredStartTexts: Array<string> = [];
        const providerInstanceId = ProviderInstanceId.make("codex");
        const driver = ProviderDriverKind.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "gpt-6" };
        const startThreadId = ThreadId.make("thread:sb-delivery-start");
        const fakeStartAdapter: ProviderAdapter.ProviderAdapter["Service"] = {
          instanceId: providerInstanceId,
          driver,
          getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
          planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
          openSession: (openInput) =>
            Effect.gen(function* () {
              const now = yield* DateTime.now;
              return {
                instanceId: providerInstanceId,
                driver,
                providerSessionId: openInput.providerSessionId,
                providerSession: makeProviderSession(openInput.providerSessionId, now, {
                  status: "ready",
                  ...(openInput.runtimePolicy.cwd === null
                    ? {}
                    : { cwd: openInput.runtimePolicy.cwd }),
                  model: openInput.modelSelection.model,
                  capabilities: CodexProviderCapabilities,
                }),
                events: Stream.never,
                ensureThread: (threadInput) => {
                  const existing = threadInput.existingProviderThread;
                  const thread: OrchestrationV2ProviderThread = {
                    id: existing?.id ?? ProviderThreadId.make("provider-thread:sb-delivery"),
                    driver,
                    providerInstanceId,
                    providerSessionId: openInput.providerSessionId,
                    appThreadId: threadInput.threadId,
                    ownerNodeId: existing?.ownerNodeId ?? null,
                    nativeThreadRef: {
                      driver,
                      nativeId: "native-delivery-1",
                      strength: "strong",
                    },
                    nativeConversationHeadRef: null,
                    status: "active",
                    firstRunOrdinal: existing?.firstRunOrdinal ?? 1,
                    lastRunOrdinal: existing?.lastRunOrdinal ?? 1,
                    handoffIds: existing?.handoffIds ?? [],
                    forkedFrom: existing?.forkedFrom ?? null,
                    createdAt: existing?.createdAt ?? now,
                    updatedAt: now,
                  };
                  return Effect.succeed(thread);
                },
                resumeThread: (threadInput) =>
                  Effect.succeed({
                    ...threadInput.providerThread,
                    nativeThreadRef: {
                      driver,
                      nativeId: "native-delivery-1",
                      strength: "strong",
                    },
                    nativeConversationHeadRef: null,
                  }),
                startTurn: (turnInput) =>
                  Effect.sync(() => {
                    deliveredStartTexts.push(turnInput.message.text);
                    return {
                      nativeTurnRef: {
                        driver,
                        nativeId: `native-turn-${deliveredStartTexts.length}`,
                        strength: "strong",
                      },
                    };
                  }),
                steerTurn: () => Effect.void,
                interruptTurn: () => Effect.void,
                respondToRuntimeRequest: () => Effect.void,
                unloadThread: () => Effect.void,
                readThreadSnapshot: () => Effect.die("unused"),
                rollbackThread: () => Effect.die("unused"),
                forkThread: () => Effect.die("unused"),
              } satisfies ProviderAdapter.ProviderAdapterSessionRuntime;
            }),
        };

        const replayDb = SqlitePersistence.layerMemory;
        const replayRuntime = ProviderReplayHarness.layerWithRegistry(
          { name: "t4-sb-delivery" },
          ProviderAdapterRegistry.layerFromAdapters([fakeStartAdapter]),
          {
            databaseLayer: replayDb,
            runEffectWorker: false,
            settings: {
              providerInstances: {
                [providerInstanceId]: { driver, enabled: true },
              },
            },
          },
        );

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const eventSink = yield* EventSink.EventSinkV2;
          const now = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
          const nowUtc = DateTime.makeUnsafe(BASE_TIME_MS);

          yield* store.upsertBox({
            boxId: "box-delivery",
            threadId: startThreadId,
            projectId: "project:sb-delivery",
            worktreePath: startWorktreePath,
            branch: "fix/ai-796",
            instanceId: "i-delivery-1",
            privateIp: "172.31.10.99",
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
            sessionMetadataJson: null,
            attachedThreadsJson: null,
            error: null,
            createdAt: now,
            updatedAt: now,
          });

          // Launch thread + Turn 1 prompt referencing Holiday Schedule (2026).pdf, plaud note & diverged USA-1/report.md.
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("cmd:create-sb-delivery"),
            threadId: startThreadId,
            projectId: ProjectId.make("project:sb-delivery"),
            title: "AI-796 delivery test",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: "fix/ai-796",
            worktreePath: startWorktreePath,
            createdBy: "user",
            creationSource: "web",
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("cmd:turn1"),
            threadId: startThreadId,
            messageId: MessageId.make("msg:turn1"),
            text: `Review [Holiday 2026](${launchPdf}), ~/artifacts/plaud/2026-12-30-sync/notes.md, and ${divergedGeneral}`,
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            modelSelection,
            createdBy: "user",
            creationSource: "web",
          });

          const drained1 = yield* worker
            .drain()
            .pipe(Effect.provideService(T4SessionBoxManager.T4SessionBoxManager, mgr));
          expect(drained1).toBeGreaterThanOrEqual(1);
          expect(deliveredStartTexts).toHaveLength(1);
          expect(NodeFS.readFileSync(mapOnBox(launchPdf), "utf8")).toBe("%PDF-launch-2026");
          expect(NodeFS.readFileSync(mapOnBox(plaudNote), "utf8")).toBe("Plaud sync notes");
          expect(NodeFS.readFileSync(boxGeneral, "utf8")).toBe(
            "unsent-local-box-report-do-not-overwrite",
          );
          expect(deliveredStartTexts[0]).toContain("[Session Box artifact staging notice]");
          expect(deliveredStartTexts[0]).toContain(divergedGeneral);

          // Complete Turn 1 cleanly and open a message-mode card answer (Turn 2) with one valid PDF + one 413 oversized PDF.
          const projAfterTurn1 = yield* orchestrator.getThreadProjection(startThreadId);
          const run1 = projAfterTurn1.runs[0]!;
          const attempt1 = projAfterTurn1.attempts[0]!;
          const turn1 = projAfterTurn1.providerTurns[0];
          const rootNodeId = run1.rootNodeId!;
          const msgRequestId = RuntimeRequestId.make("req:msg-mode-card");
          const msgModeEvents: Array<OrchestrationV2DomainEvent> = [];
          if (turn1 !== undefined) {
            msgModeEvents.push({
              id: EventId.make("ev:turn1-done"),
              threadId: startThreadId,
              occurredAt: nowUtc,
              type: "provider-turn.updated",
              payload: { ...turn1, status: "completed", completedAt: nowUtc },
            });
          }
          msgModeEvents.push(
            {
              id: EventId.make("ev:attempt1-done"),
              threadId: startThreadId,
              occurredAt: nowUtc,
              type: "run-attempt.updated",
              payload: { ...attempt1, status: "completed", completedAt: nowUtc },
            },
            {
              id: EventId.make("ev:run1-done"),
              threadId: startThreadId,
              occurredAt: nowUtc,
              type: "run.updated",
              payload: {
                ...run1,
                status: "completed",
                activeAttemptId: null,
                completedAt: nowUtc,
              },
            },
            {
              id: EventId.make("ev:msg-req"),
              threadId: startThreadId,
              occurredAt: nowUtc,
              type: "runtime-request.updated",
              payload: {
                id: msgRequestId,
                nodeId: rootNodeId,
                providerTurnId: turn1?.id ?? null,
                nativeRequestRef: null,
                kind: "user_input",
                status: "pending",
                responseCapability: { type: "message" },
                createdAt: nowUtc,
                resolvedAt: null,
              },
            },
            {
              id: EventId.make("ev:msg-req-item"),
              threadId: startThreadId,
              occurredAt: nowUtc,
              type: "turn-item.updated",
              payload: {
                id: TurnItemId.make("turn-item:msg-mode-card"),
                threadId: startThreadId,
                runId: run1.id,
                nodeId: rootNodeId,
                providerThreadId: run1.providerThreadId,
                providerTurnId: turn1?.id ?? null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 1000002,
                status: "running",
                title: null,
                startedAt: nowUtc,
                completedAt: null,
                updatedAt: nowUtc,
                type: "user_input_request",
                requestId: msgRequestId,
                questions: [
                  {
                    id: "q1",
                    header: "Question",
                    question: "Attach PDFs?",
                    options: [{ label: "Done", description: "Attached" }],
                  },
                ],
              },
            },
          );
          yield* eventSink.write({ events: msgModeEvents });

          agent.state.maxFsWriteBytes = 512;
          yield* orchestrator.dispatch({
            type: "runtime-request.respond",
            commandId: CommandId.make("cmd:msg-answer"),
            threadId: startThreadId,
            requestId: msgRequestId,
            answers: {
              q1: `Attached:\n- File 1: ${msgAnswerPdf}\n- File 2: ${oversizedPdf}`,
            },
            createdBy: "user",
            creationSource: "web",
          });
          const drained2 = yield* worker
            .drain()
            .pipe(Effect.provideService(T4SessionBoxManager.T4SessionBoxManager, mgr));
          agent.state.maxFsWriteBytes = null;
          expect(drained2).toBeGreaterThanOrEqual(1);
          expect(deliveredStartTexts).toHaveLength(2);
          expect(NodeFS.readFileSync(mapOnBox(msgAnswerPdf), "utf8")).toBe("%PDF-answer-2027");
          expect(NodeFS.existsSync(mapOnBox(oversizedPdf))).toBe(false);
          expect(deliveredStartTexts[1]).toContain("[Session Box artifact staging notice]");
          expect(deliveredStartTexts[1]).toContain(oversizedPdf);
          expect(deliveredStartTexts[1]).toContain("HTTP 413");
        }).pipe(Effect.provide(Layer.mergeAll(replayRuntime, managerLayer, replayDb)));

        // Part B: ProviderTurnControlService.steer + RuntimeRequestService.respond
        //         (verifying layer-captured T4SessionBoxManager/ServerConfig/FileSystem).
        const { layerAll: layerPersistence } = makePersistenceLayers();
        const serverConfigLayer = ServerConfig.layerTest(tmp, { prefix: "t4-sb-ctrl-cfg-" }).pipe(
          Layer.provide(NodeServices.layer),
        );
        const ctrlThreadId = ThreadId.make("thread:sb-ctrl");
        const ctrlProviderThreadId = ProviderThreadId.make("provider-thread:sb-ctrl");
        const ctrlProviderTurnId = ProviderTurnId.make("provider-turn:sb-ctrl");
        const ctrlSessionId = ProviderSessionId.make("session:sb-ctrl");
        const ctrlAttemptId = RunAttemptId.make("attempt:sb-ctrl");
        const ctrlRunId = RunId.make("run:sb-ctrl");
        const ctrlNodeId = NodeId.make("node:sb-ctrl");
        const steerMsgId = MessageId.make("msg:steer-sb");
        const liveUserInputReqId = RuntimeRequestId.make("req:live-user-input");
        const liveApprovalReqId = RuntimeRequestId.make("req:live-approval");
        const steerAttachmentId = "thread-sb-ctrl-00000000-0000-4000-8000-000000000001-txt";

        const capturedSteers: Array<string> = [];
        const capturedResponses: Array<{
          readonly requestId: RuntimeRequestId;
          readonly feedback?: string;
          readonly answers?: ProviderUserInputAnswers;
        }> = [];

        yield* Effect.gen(function* () {
          const store = yield* ProjectionStore.ProjectionStoreV2;
          const eventSink = yield* EventSink.EventSinkV2;
          const config = yield* ServerConfig.ServerConfig;
          const boxStore = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowUtc = DateTime.makeUnsafe(BASE_TIME_MS);
          const nowIso = DateTime.formatIso(nowUtc);

          // Bind ctrlThreadId to box-delivery via attachedThreadsJson/worktreePath or dedicated row.
          yield* boxStore.upsertBox({
            boxId: "box-delivery",
            threadId: ctrlThreadId,
            projectId: "project:sb-ctrl",
            worktreePath: ctrlWorktreePath,
            branch: "fix/ai-796",
            instanceId: "i-delivery-1",
            privateIp: "172.31.10.99",
            directEndpoint: agent.url,
            az: null,
            instanceType: null,
            pricingMode: "spot-first",
            state: "running",
            lastActiveAt: nowIso,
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
            createdAt: nowIso,
            updatedAt: nowIso,
          });

          // Create native attachment file in ServerConfig.attachmentsDir.
          const nativeSteerFile = NodePath.join(config.attachmentsDir, `${steerAttachmentId}.txt`);
          NodeFS.mkdirSync(NodePath.dirname(nativeSteerFile), { recursive: true });
          NodeFS.writeFileSync(nativeSteerFile, "steer-native-attachment-bytes", "utf8");

          const common = { threadId: ctrlThreadId, occurredAt: nowUtc };
          const events: ReadonlyArray<OrchestrationV2DomainEvent> = [
            {
              ...common,
              id: EventId.make("ctrl:thread"),
              type: "thread.created",
              payload: {
                id: ctrlThreadId,
                projectId: ProjectId.make("project:sb-ctrl"),
                title: "Ctrl thread",
                providerInstanceId,
                modelSelection,
                createdBy: "user",
                creationSource: "web",
                runtimeMode: "full-access",
                interactionMode: "default",
                branch: "fix/ai-796",
                worktreePath: ctrlWorktreePath,
                activeProviderThreadId: ctrlProviderThreadId,
                lineage: {
                  parentThreadId: null,
                  relationshipToParent: null,
                  rootThreadId: ctrlThreadId,
                },
                forkedFrom: null,
                createdAt: nowUtc,
                updatedAt: nowUtc,
                archivedAt: null,
                settledOverride: null,
                settledAt: null,
                lastVisitedAt: null,
                deletedAt: null,
              },
            },
            {
              ...common,
              id: EventId.make("ctrl:pt"),
              type: "provider-thread.updated",
              payload: {
                id: ctrlProviderThreadId,
                driver,
                providerInstanceId,
                providerSessionId: ctrlSessionId,
                appThreadId: ctrlThreadId,
                ownerNodeId: null,
                nativeThreadRef: { driver, nativeId: "native-ctrl-1", strength: "strong" },
                nativeConversationHeadRef: null,
                status: "active",
                firstRunOrdinal: 1,
                lastRunOrdinal: 1,
                handoffIds: [],
                forkedFrom: null,
                createdAt: nowUtc,
                updatedAt: nowUtc,
              },
            },
            {
              ...common,
              id: EventId.make("ctrl:run"),
              type: "run.created",
              payload: {
                id: ctrlRunId,
                threadId: ctrlThreadId,
                ordinal: 1,
                providerInstanceId,
                modelSelection,
                providerThreadId: ctrlProviderThreadId,
                userMessageId: steerMsgId,
                rootNodeId: ctrlNodeId,
                activeAttemptId: ctrlAttemptId,
                status: "running",
                requestedAt: nowUtc,
                startedAt: nowUtc,
                completedAt: null,
                checkpointId: null,
                contextHandoffId: null,
              },
            },
            {
              ...common,
              id: EventId.make("ctrl:attempt"),
              type: "run-attempt.created",
              payload: {
                id: ctrlAttemptId,
                runId: ctrlRunId,
                attemptOrdinal: 1,
                rootNodeId: ctrlNodeId,
                providerInstanceId,
                providerThreadId: ctrlProviderThreadId,
                providerTurnId: ctrlProviderTurnId,
                reason: "initial",
                status: "running",
                startedAt: nowUtc,
                completedAt: null,
              },
            },
            {
              ...common,
              id: EventId.make("ctrl:turn"),
              type: "provider-turn.updated",
              payload: {
                id: ctrlProviderTurnId,
                providerThreadId: ctrlProviderThreadId,
                nodeId: ctrlNodeId,
                runAttemptId: ctrlAttemptId,
                nativeTurnRef: { driver, nativeId: "native-turn-ctrl", strength: "strong" },
                ordinal: 1,
                status: "running",
                startedAt: nowUtc,
                completedAt: null,
              },
            },
            {
              ...common,
              id: EventId.make("ctrl:msg"),
              type: "message.updated",
              payload: {
                id: steerMsgId,
                threadId: ctrlThreadId,
                runId: ctrlRunId,
                nodeId: ctrlNodeId,
                role: "user",
                text: `Steer with ${steerUpload} and ${oversizedPdf}`,
                attachments: [
                  {
                    type: "file",
                    id: steerAttachmentId,
                    name: "steer-spec.txt",
                    mimeType: "text/plain",
                    sizeBytes: 29,
                  },
                ],
                streaming: false,
                createdBy: "user",
                creationSource: "web",
                createdAt: nowUtc,
                updatedAt: nowUtc,
              },
            },
            {
              ...common,
              id: EventId.make("ctrl:req-ui"),
              type: "runtime-request.updated",
              payload: {
                id: liveUserInputReqId,
                nodeId: ctrlNodeId,
                providerTurnId: ctrlProviderTurnId,
                nativeRequestRef: null,
                kind: "user_input",
                status: "resolved",
                responseCapability: { type: "live", providerSessionId: ctrlSessionId },
                createdAt: nowUtc,
                resolvedAt: nowUtc,
              },
            },
            {
              ...common,
              id: EventId.make("ctrl:req-app"),
              type: "runtime-request.updated",
              payload: {
                id: liveApprovalReqId,
                nodeId: ctrlNodeId,
                providerTurnId: ctrlProviderTurnId,
                nativeRequestRef: null,
                kind: "command",
                status: "resolved",
                responseCapability: { type: "live", providerSessionId: ctrlSessionId },
                createdAt: nowUtc,
                resolvedAt: nowUtc,
              },
            },
          ];
          yield* eventSink.write({ events });

          const fakeCtrlSession: ProviderAdapter.ProviderAdapterSessionRuntime = {
            instanceId: providerInstanceId,
            driver,
            providerSessionId: ctrlSessionId,
            providerSession: makeProviderSession(ctrlSessionId, nowUtc, { status: "ready" }),
            events: Stream.empty,
            ensureThread: () => Effect.die("unused"),
            resumeThread: () => Effect.die("unused"),
            startTurn: () => Effect.die("unused"),
            steerTurn: (steerInput) =>
              Effect.sync(() => {
                capturedSteers.push(steerInput.message.text);
              }),
            interruptTurn: () => Effect.void,
            respondToRuntimeRequest: (reqInput) =>
              Effect.sync(() => {
                capturedResponses.push({
                  requestId: reqInput.requestId,
                  ...(reqInput.feedback === undefined ? {} : { feedback: reqInput.feedback }),
                  ...(reqInput.answers === undefined ? {} : { answers: reqInput.answers }),
                });
              }),
            unloadThread: () => Effect.void,
            readThreadSnapshot: () => Effect.die("unused"),
            rollbackThread: () => Effect.die("unused"),
            forkThread: () => Effect.die("unused"),
          };
          const layerSessions = Layer.succeed(
            ProviderSessionManager.ProviderSessionManagerV2,
            ProviderSessionManager.ProviderSessionManagerV2.of({
              shutdown: Effect.void,
              checkCompatible: () => Effect.void,
              connectionFor: (input) => Effect.succeed(input.providerSessionId),
              open: () => Effect.die("unused"),
              get: (id) =>
                Effect.succeed(id === ctrlSessionId ? Option.some(fakeCtrlSession) : Option.none()),
              isLive: () => Effect.succeed(true),
              ownsMcpCredential: () => Effect.succeed(false),
              close: () => Effect.void,
              closeInstance: () => Effect.void,
              release: () => Effect.void,
              detach: () => Effect.void,
              otherWorkingThreads: () => Effect.succeed([]),
              releaseUnlessBusy: () => Effect.succeed(true),
              releaseIdleOnBox: () => Effect.void,
              holdForTurnStart: (_input, effect) => effect,
              forgetLoadedProviderThread: () => Effect.void,
              subscribePromptSuggestion: () => Stream.empty,
            }),
          );

          const servicesLayer = Layer.merge(
            ProviderTurnControlService.layer,
            RuntimeRequestService.layer,
          ).pipe(
            Layer.provide(
              Layer.mergeAll(
                Layer.succeed(ProjectionStore.ProjectionStoreV2, store),
                Layer.succeed(EventSink.EventSinkV2, eventSink),
                layerSessions,
                McpAppModelContext.layerEmpty,
                Layer.succeed(T4SessionBoxManager.T4SessionBoxManager, mgr),
                Layer.succeed(ServerConfig.ServerConfig, config),
                NodeServices.layer,
              ),
            ),
          );

          yield* Effect.gen(function* () {
            const control = yield* ProviderTurnControlService.ProviderTurnControlServiceV2;
            const runtimeRequests = yield* RuntimeRequestService.RuntimeRequestServiceV2;

            // 1. Live steer stages BOTH native attachment and referenced upload (and notes 413 on oversizedPdf).
            agent.state.maxFsWriteBytes = 512;
            yield* control.steer({
              threadId: ctrlThreadId,
              providerSessionId: ctrlSessionId,
              providerThreadId: ctrlProviderThreadId,
              providerTurnId: ctrlProviderTurnId,
              messageId: steerMsgId,
            });
            agent.state.maxFsWriteBytes = null;

            const expectedNativeRemote = `/tmp/t3-attachments/box-delivery/${steerAttachmentId}.txt`;
            expect(NodeFS.readFileSync(mapOnBox(expectedNativeRemote), "utf8")).toBe(
              "steer-native-attachment-bytes",
            );
            expect(NodeFS.readFileSync(mapOnBox(steerUpload), "utf8")).toBe("%PDF-steer-doc");
            expect(capturedSteers).toHaveLength(1);
            expect(capturedSteers[0]).toContain("[Session Box staged attachments]");
            expect(capturedSteers[0]).toContain(expectedNativeRemote);
            expect(capturedSteers[0]).toContain("[Session Box artifact staging notice]");
            expect(capturedSteers[0]).toContain(oversizedPdf);
            expect(capturedSteers[0]).toContain("HTTP 413");

            // 2. Live user_input answers (string & string-array) stage uploads and report diverged general artifact.
            yield* runtimeRequests.respond({
              threadId: ctrlThreadId,
              providerSessionId: ctrlSessionId,
              requestId: liveUserInputReqId,
              answers: {
                q1: `See ~/artifacts/uploads/2026-12-30-live/Answer Doc (1).pdf`,
                q2: [`Compare with ${divergedGeneral}`],
              },
            });
            expect(NodeFS.readFileSync(mapOnBox(liveAnswerUpload), "utf8")).toBe(
              "%PDF-live-answer",
            );
            expect(NodeFS.readFileSync(boxGeneral, "utf8")).toBe(
              "unsent-local-box-report-do-not-overwrite",
            );
            expect(capturedResponses).toHaveLength(1);
            expect(capturedResponses[0]!.answers?.q1).toBe(
              `See ~/artifacts/uploads/2026-12-30-live/Answer Doc (1).pdf`,
            );
            expect(capturedResponses[0]!.answers?.q2).toEqual([
              `Compare with ${divergedGeneral}`,
              expect.stringContaining(divergedGeneral),
            ]);

            // 3. Live approval feedback stages upload and notes 413 on oversizedPdf.
            agent.state.maxFsWriteBytes = 512;
            yield* runtimeRequests.respond({
              threadId: ctrlThreadId,
              providerSessionId: ctrlSessionId,
              requestId: liveApprovalReqId,
              decision: "decline",
              feedback: `Use ${liveFeedbackUpload} instead of ${oversizedPdf}`,
            });
            agent.state.maxFsWriteBytes = null;
            expect(NodeFS.readFileSync(mapOnBox(liveFeedbackUpload), "utf8")).toBe(
              "approval-feedback-attachment",
            );
            expect(capturedResponses).toHaveLength(2);
            expect(capturedResponses[1]!.feedback).toContain(
              "[Session Box artifact staging notice]",
            );
            expect(capturedResponses[1]!.feedback).toContain(oversizedPdf);
            expect(capturedResponses[1]!.feedback).toContain("HTTP 413");
          }).pipe(Effect.provide(servicesLayer));
        }).pipe(
          Effect.provide(
            Layer.mergeAll(Layer.fresh(layerPersistence), serverConfigLayer, managerLayer),
          ),
        );
      }),
  );

  it.effect(
    "stages ~/artifacts referenced in a failed turn when a subsequent follow-up retries via retryHandoff (AI-796)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() =>
            NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-missed-turn-")),
          ),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const homeDir = NodePath.join(tmp, "home");
        const pair = ensureSessionBoxKeyPair(
          NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem"),
        );
        const agentRoot = NodePath.join(tmp, "box-root");
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-missed",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: agentRoot,
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );

        const writeArtifact = (rel: string, body: string) => {
          const full = NodePath.join(homeDir, "artifacts", rel);
          NodeFS.mkdirSync(NodePath.dirname(full), { recursive: true });
          NodeFS.writeFileSync(full, body, "utf8");
          return full;
        };
        const mapOnBox = (absPath: string) => NodePath.join(agentRoot, absPath.replace(/^\/+/, ""));
        const worktreePath = NodePath.join(tmp, "wt-missed");
        NodeFS.mkdirSync(worktreePath, { recursive: true });

        const uploadPdf = writeArtifact(
          "uploads/2026-12-30-retry/Holiday Schedule (2026).pdf",
          "%PDF-missed-upload",
        );
        const plaudNotes = writeArtifact("plaud/2026-12-30-retry/call.md", "Plaud retry notes");
        const divergedGeneral = writeArtifact("USA-1/retry-report.md", "control-plane-copy");
        const boxGeneral = mapOnBox(divergedGeneral);
        NodeFS.mkdirSync(NodePath.dirname(boxGeneral), { recursive: true });
        NodeFS.writeFileSync(boxGeneral, "unsent-local-box-edit-preserve-me", "utf8");

        const cfg: SessionBoxConfig = {
          enabled: true,
          client: "usa-rs",
          projects: ["usa-rs"],
          relayProxyUrl: null,
          previewProxyUrl: null,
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
          mockEndpoint: agent.url,
          devboxBin: "/defaults/bin/devbox",
          devPortRange: null,
          mopePublicHost: null,
          worktreesDir: "/t3/worktrees",
        };
        const storeLayer = T4SessionBoxStore.layerWithOptions({
          activeIndexPath: cfg.activeIndexPath,
        }).pipe(Layer.provide(T4Sql.layerMemory));
        const managerLayer = T4SessionBoxManager.layerWithOptions({
          config: () => cfg,
          env: {},
          homeDir,
          healthPollIntervalMs: 10,
          healthTimeoutMs: 5_000,
        }).pipe(Layer.provideMerge(storeLayer));

        const deliveredTexts: Array<string> = [];
        let failOpenSession = true;
        const providerInstanceId = ProviderInstanceId.make("codex");
        const driver = ProviderDriverKind.make("codex");
        const modelSelection = { instanceId: providerInstanceId, model: "gpt-6" };
        const missedThreadId = ThreadId.make("thread:sb-missed-turn");
        const fakeAdapter: ProviderAdapter.ProviderAdapter["Service"] = {
          instanceId: providerInstanceId,
          driver,
          getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
          planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
          openSession: (openInput) =>
            Effect.gen(function* () {
              if (failOpenSession) {
                return yield* new ProviderAdapter.ProviderAdapterOpenSessionError({
                  driver,
                  providerSessionId: openInput.providerSessionId,
                  cause: "session box failed to wake",
                });
              }
              const now = yield* DateTime.now;
              return {
                instanceId: providerInstanceId,
                driver,
                providerSessionId: openInput.providerSessionId,
                providerSession: makeProviderSession(openInput.providerSessionId, now, {
                  status: "ready",
                  ...(openInput.runtimePolicy.cwd === null
                    ? {}
                    : { cwd: openInput.runtimePolicy.cwd }),
                  model: openInput.modelSelection.model,
                  capabilities: CodexProviderCapabilities,
                }),
                events: Stream.never,
                ensureThread: (threadInput) => {
                  const existing = threadInput.existingProviderThread;
                  const thread: OrchestrationV2ProviderThread = {
                    id: existing?.id ?? ProviderThreadId.make("provider-thread:sb-missed"),
                    driver,
                    providerInstanceId,
                    providerSessionId: openInput.providerSessionId,
                    appThreadId: threadInput.threadId,
                    ownerNodeId: existing?.ownerNodeId ?? null,
                    nativeThreadRef: {
                      driver,
                      nativeId: "native-missed-1",
                      strength: "strong",
                    },
                    nativeConversationHeadRef: null,
                    status: "active",
                    firstRunOrdinal: existing?.firstRunOrdinal ?? 1,
                    lastRunOrdinal: existing?.lastRunOrdinal ?? 1,
                    handoffIds: existing?.handoffIds ?? [],
                    forkedFrom: existing?.forkedFrom ?? null,
                    createdAt: existing?.createdAt ?? now,
                    updatedAt: now,
                  };
                  return Effect.succeed(thread);
                },
                resumeThread: (threadInput) =>
                  Effect.succeed({
                    ...threadInput.providerThread,
                    nativeThreadRef: {
                      driver,
                      nativeId: "native-missed-1",
                      strength: "strong",
                    },
                    nativeConversationHeadRef: null,
                  }),
                startTurn: (turnInput) =>
                  Effect.sync(() => {
                    deliveredTexts.push(turnInput.message.text);
                    return {
                      nativeTurnRef: {
                        driver,
                        nativeId: `native-turn-${deliveredTexts.length}`,
                        strength: "strong",
                      },
                    };
                  }),
                steerTurn: () => Effect.void,
                interruptTurn: () => Effect.void,
                respondToRuntimeRequest: () => Effect.void,
                unloadThread: () => Effect.void,
                readThreadSnapshot: () => Effect.die("unused"),
                rollbackThread: () => Effect.die("unused"),
                forkThread: () => Effect.die("unused"),
              } satisfies ProviderAdapter.ProviderAdapterSessionRuntime;
            }),
        };

        const replayDb = SqlitePersistence.layerMemory;
        const replayRuntime = ProviderReplayHarness.layerWithRegistry(
          { name: "t4-sb-missed-turn" },
          ProviderAdapterRegistry.layerFromAdapters([fakeAdapter]),
          {
            databaseLayer: replayDb,
            runEffectWorker: false,
            settings: {
              providerInstances: {
                [providerInstanceId]: { driver, enabled: true },
              },
            },
          },
        );

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          yield* store.upsertBox({
            boxId: "box-missed",
            threadId: missedThreadId,
            projectId: "project:sb-missed",
            worktreePath,
            branch: "fix/ai-796",
            instanceId: "i-missed-1",
            privateIp: "172.31.10.100",
            directEndpoint: agent.url,
            az: null,
            instanceType: null,
            pricingMode: "spot-first",
            state: "running",
            lastActiveAt: nowIso,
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
            createdAt: nowIso,
            updatedAt: nowIso,
          });

          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("cmd:create-missed"),
            threadId: missedThreadId,
            projectId: ProjectId.make("project:sb-missed"),
            title: "AI-796 missed turn retry",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: "fix/ai-796",
            worktreePath,
            createdBy: "user",
            creationSource: "web",
          });

          // Turn 1 references upload, plaud, and diverged general file, but fails during openSession.
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("cmd:missed-turn1"),
            threadId: missedThreadId,
            messageId: MessageId.make("msg:missed-turn1"),
            text: `Check [Schedule](${uploadPdf}), ~/artifacts/plaud/2026-12-30-retry/call.md, and ${divergedGeneral}`,
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            modelSelection,
            createdBy: "user",
            creationSource: "web",
          });

          // Exhaust retries so Run 1 settles as failed before staging ever ran.
          yield* worker
            .drain()
            .pipe(Effect.provideService(T4SessionBoxManager.T4SessionBoxManager, mgr));
          for (let i = 0; i < 12; i += 1) {
            yield* TestClock.adjust("10 minutes");
            yield* worker
              .drain()
              .pipe(Effect.provideService(T4SessionBoxManager.T4SessionBoxManager, mgr));
          }
          const projAfterFail = yield* orchestrator.getThreadProjection(missedThreadId);
          expect(projAfterFail.runs[0]?.status).toBe("failed");
          expect(deliveredTexts).toHaveLength(0);
          expect(NodeFS.existsSync(mapOnBox(uploadPdf))).toBe(false);
          expect(NodeFS.existsSync(mapOnBox(plaudNotes))).toBe(false);

          // Session Box recovers; user follows up with plain "try again" (no paths in Turn 2 itself).
          failOpenSession = false;
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("cmd:missed-turn2"),
            threadId: missedThreadId,
            messageId: MessageId.make("msg:missed-turn2"),
            text: "try again",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            modelSelection,
            createdBy: "user",
            creationSource: "web",
          });

          yield* worker
            .drain()
            .pipe(Effect.provideService(T4SessionBoxManager.T4SessionBoxManager, mgr));

          expect(deliveredTexts).toHaveLength(1);
          expect(NodeFS.readFileSync(mapOnBox(uploadPdf), "utf8")).toBe("%PDF-missed-upload");
          expect(NodeFS.readFileSync(mapOnBox(plaudNotes), "utf8")).toBe("Plaud retry notes");
          expect(NodeFS.readFileSync(boxGeneral, "utf8")).toBe("unsent-local-box-edit-preserve-me");
          expect(deliveredTexts[0]).toContain("[Session Box artifact staging notice]");
          expect(deliveredTexts[0]).toContain(divergedGeneral);
        }).pipe(Effect.provide(Layer.mergeAll(replayRuntime, managerLayer, replayDb)));
      }),
  );

  it.effect(
    "stages ~/artifacts from an undelivered Codex run after switching providers to Claude and keeps slash commands clean (AI-796)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-switch-"))),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const homeDir = NodePath.join(tmp, "home");
        const worktreePath = NodePath.join(tmp, "worktree");
        const worktreePathSlash = NodePath.join(tmp, "worktree-slash");
        NodeFS.mkdirSync(worktreePath, { recursive: true });
        NodeFS.mkdirSync(worktreePathSlash, { recursive: true });
        const pair = ensureSessionBoxKeyPair(
          NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem"),
        );
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-switch",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: NodePath.join(tmp, "box-root"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentSlash = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-slash",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: NodePath.join(tmp, "box-root-slash"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const mapOnBox = (p: string) => NodePath.join(agent.state.fsRoot, p.replace(/^\/+/, ""));
        const writeArtifact = (rel: string, content: string): string => {
          const full = NodePath.join(homeDir, "artifacts", rel);
          NodeFS.mkdirSync(NodePath.dirname(full), { recursive: true });
          NodeFS.writeFileSync(full, content, "utf8");
          return full;
        };

        const uploadPdf = writeArtifact(
          "uploads/2026-12-30-switch/Holiday Schedule (2026).pdf",
          "%PDF-switch-upload",
        );
        const plaudNotes = writeArtifact("plaud/2026-12-30-switch/call.md", "Plaud switch notes");
        const divergedGeneral = writeArtifact("USA-1/switch-report.md", "control-plane-copy");
        const boxGeneral = mapOnBox(divergedGeneral);
        NodeFS.mkdirSync(NodePath.dirname(boxGeneral), { recursive: true });
        NodeFS.writeFileSync(boxGeneral, "unsent-local-box-edit-preserve-me", "utf8");

        const cfg: SessionBoxConfig = {
          enabled: true,
          client: "usa-rs",
          projects: ["usa-rs"],
          relayProxyUrl: null,
          previewProxyUrl: null,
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
          mockEndpoint: agent.url,
          devboxBin: "/defaults/bin/devbox",
          devPortRange: null,
          mopePublicHost: null,
          worktreesDir: "/t3/worktrees",
        };
        const storeLayer = T4SessionBoxStore.layerWithOptions({
          activeIndexPath: cfg.activeIndexPath,
        }).pipe(Layer.provide(T4Sql.layerMemory));
        const managerLayer = T4SessionBoxManager.layerWithOptions({
          config: () => cfg,
          env: {},
          homeDir,
          healthPollIntervalMs: 10,
          healthTimeoutMs: 5_000,
        }).pipe(Layer.provideMerge(storeLayer));

        const deliveredTexts: Array<{ readonly driver: string; readonly text: string }> = [];
        let failOpenSession = true;
        const codexInstanceId = ProviderInstanceId.make("codex");
        const codexDriver = ProviderDriverKind.make("codex");
        const claudeInstanceId = ProviderInstanceId.make("claudeAgent");
        const claudeDriver = ProviderDriverKind.make("claudeAgent");
        const makeSwitchAdapter = (
          instanceId: ProviderInstanceId,
          driver: ProviderDriverKind,
          capabilities: typeof CodexProviderCapabilities | typeof ClaudeProviderCapabilities,
        ): ProviderAdapter.ProviderAdapter["Service"] => ({
          instanceId,
          driver,
          getCapabilities: () => Effect.succeed(capabilities),
          planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
          openSession: (openInput) =>
            Effect.gen(function* () {
              if (failOpenSession) {
                return yield* new ProviderAdapter.ProviderAdapterOpenSessionError({
                  driver,
                  providerSessionId: openInput.providerSessionId,
                  cause: "session box failed to wake",
                });
              }
              const now = yield* DateTime.now;
              return {
                instanceId,
                driver,
                providerSessionId: openInput.providerSessionId,
                providerSession: makeProviderSession(openInput.providerSessionId, now, {
                  status: "ready",
                  ...(openInput.runtimePolicy.cwd === null
                    ? {}
                    : { cwd: openInput.runtimePolicy.cwd }),
                  model: openInput.modelSelection.model,
                  capabilities,
                }),
                events: Stream.never,
                ensureThread: (threadInput) => {
                  const existing = threadInput.existingProviderThread;
                  const thread: OrchestrationV2ProviderThread = {
                    id:
                      existing?.id ??
                      ProviderThreadId.make(
                        `provider-thread:sb-switch-${driver}-${threadInput.threadId}`,
                      ),
                    driver,
                    providerInstanceId: instanceId,
                    providerSessionId: openInput.providerSessionId,
                    appThreadId: threadInput.threadId,
                    ownerNodeId: existing?.ownerNodeId ?? null,
                    nativeThreadRef: {
                      driver,
                      nativeId: `native-switch-${driver}-${threadInput.threadId}`,
                      strength: "strong",
                    },
                    nativeConversationHeadRef: null,
                    status: "active",
                    firstRunOrdinal: existing?.firstRunOrdinal ?? 1,
                    lastRunOrdinal: existing?.lastRunOrdinal ?? 1,
                    handoffIds: existing?.handoffIds ?? [],
                    forkedFrom: existing?.forkedFrom ?? null,
                    createdAt: existing?.createdAt ?? now,
                    updatedAt: now,
                  };
                  return Effect.succeed(thread);
                },
                resumeThread: (threadInput) =>
                  Effect.succeed({
                    ...threadInput.providerThread,
                    nativeThreadRef: {
                      driver,
                      nativeId: `native-switch-${driver}-${threadInput.providerThread.appThreadId}`,
                      strength: "strong",
                    },
                    nativeConversationHeadRef: null,
                  }),
                startTurn: (turnInput) =>
                  Effect.sync(() => {
                    deliveredTexts.push({ driver, text: turnInput.message.text });
                    return {
                      nativeTurnRef: {
                        driver,
                        nativeId: `native-turn-${driver}-${deliveredTexts.length}`,
                        strength: "strong",
                      },
                    };
                  }),
                steerTurn: () => Effect.void,
                interruptTurn: () => Effect.void,
                respondToRuntimeRequest: () => Effect.void,
                unloadThread: () => Effect.void,
                readThreadSnapshot: () => Effect.die("unused"),
                rollbackThread: () => Effect.die("unused"),
                forkThread: () => Effect.die("unused"),
              } satisfies ProviderAdapter.ProviderAdapterSessionRuntime;
            }),
        });

        const replayDb = SqlitePersistence.layerMemory;
        const replayRuntime = ProviderReplayHarness.layerWithRegistry(
          { name: "t4-sb-switch-missed-turn" },
          ProviderAdapterRegistry.layerFromAdapters([
            makeSwitchAdapter(codexInstanceId, codexDriver, CodexProviderCapabilities),
            makeSwitchAdapter(claudeInstanceId, claudeDriver, ClaudeProviderCapabilities),
          ]),
          {
            databaseLayer: replayDb,
            runEffectWorker: false,
            settings: {
              providerInstances: {
                [codexInstanceId]: { driver: codexDriver, enabled: true },
                [claudeInstanceId]: { driver: claudeDriver, enabled: true },
              },
            },
          },
        );

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
          const switchThreadId = ThreadId.make("thread:sb-switch-missed");
          const slashThreadId = ThreadId.make("thread:sb-slash-after-miss");

          for (const [boxId, tid, wt, endpoint] of [
            ["box-switch", switchThreadId, worktreePath, agent.url],
            ["box-slash", slashThreadId, worktreePathSlash, agentSlash.url],
          ] as const) {
            yield* store.upsertBox({
              boxId,
              threadId: tid,
              projectId: "project:sb-switch",
              worktreePath: wt,
              branch: "fix/ai-796",
              instanceId: `i-${boxId}`,
              privateIp: "172.31.10.101",
              directEndpoint: endpoint,
              az: null,
              instanceType: null,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: nowIso,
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
              createdAt: nowIso,
              updatedAt: nowIso,
            });
          }

          // Thread A: Codex Run 1 fails at openSession, then user switches to Claude with "try again".
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("cmd:create-switch"),
            threadId: switchThreadId,
            projectId: ProjectId.make("project:sb-switch"),
            title: "AI-796 provider-switch missed turn",
            modelSelection: { instanceId: codexInstanceId, model: "gpt-6" },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: "fix/ai-796",
            worktreePath,
            createdBy: "user",
            creationSource: "web",
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("cmd:switch-turn1"),
            threadId: switchThreadId,
            messageId: MessageId.make("msg:switch-turn1"),
            text: `Check [Schedule](${uploadPdf}), ~/artifacts/plaud/2026-12-30-switch/call.md, and ${divergedGeneral}`,
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            modelSelection: { instanceId: codexInstanceId, model: "gpt-6" },
            createdBy: "user",
            creationSource: "web",
          });
          // Thread B: Codex Run 1 fails at openSession, then user runs a slash command "/status".
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("cmd:create-slash"),
            threadId: slashThreadId,
            projectId: ProjectId.make("project:sb-switch"),
            title: "AI-796 slash after missed turn",
            modelSelection: { instanceId: codexInstanceId, model: "gpt-6" },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: "fix/ai-796",
            worktreePath: worktreePathSlash,
            createdBy: "user",
            creationSource: "web",
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("cmd:slash-turn1"),
            threadId: slashThreadId,
            messageId: MessageId.make("msg:slash-turn1"),
            text: `Check ${divergedGeneral}`,
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            modelSelection: { instanceId: codexInstanceId, model: "gpt-6" },
            createdBy: "user",
            creationSource: "web",
          });

          // Exhaust retries so both Turn 1 runs fail before staging ever runs.
          yield* worker
            .drain()
            .pipe(Effect.provideService(T4SessionBoxManager.T4SessionBoxManager, mgr));
          for (let i = 0; i < 12; i += 1) {
            yield* TestClock.adjust("10 minutes");
            yield* worker
              .drain()
              .pipe(Effect.provideService(T4SessionBoxManager.T4SessionBoxManager, mgr));
          }
          expect((yield* orchestrator.getThreadProjection(switchThreadId)).runs[0]?.status).toBe(
            "failed",
          );
          expect((yield* orchestrator.getThreadProjection(slashThreadId)).runs[0]?.status).toBe(
            "failed",
          );
          expect(deliveredTexts).toHaveLength(0);
          expect(NodeFS.existsSync(mapOnBox(uploadPdf))).toBe(false);
          expect(NodeFS.existsSync(mapOnBox(plaudNotes))).toBe(false);

          // Session Box recovers:
          // 1. Thread A follows up on Claude (provider switch) with plain "try again".
          // 2. Thread B follows up on Claude with slash command "/status" (must stay clean).
          failOpenSession = false;
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("cmd:switch-turn2"),
            threadId: switchThreadId,
            messageId: MessageId.make("msg:switch-turn2"),
            text: "try again",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            modelSelection: { instanceId: claudeInstanceId, model: "claude-haiku-5-5" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("cmd:slash-turn2"),
            threadId: slashThreadId,
            messageId: MessageId.make("msg:slash-turn2"),
            text: "/status",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            modelSelection: { instanceId: claudeInstanceId, model: "claude-haiku-5-5" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* worker
            .drain()
            .pipe(Effect.provideService(T4SessionBoxManager.T4SessionBoxManager, mgr));

          const switchDelivery = deliveredTexts.find((entry) => entry.text.includes("try again"));
          expect(switchDelivery?.driver).toBe(claudeDriver);
          expect(switchDelivery?.text).toContain("[Session Box artifact staging notice]");
          expect(switchDelivery?.text).toContain(divergedGeneral);
          expect(NodeFS.readFileSync(mapOnBox(uploadPdf), "utf8")).toBe("%PDF-switch-upload");
          expect(NodeFS.readFileSync(mapOnBox(plaudNotes), "utf8")).toBe("Plaud switch notes");
          expect(NodeFS.readFileSync(boxGeneral, "utf8")).toBe("unsent-local-box-edit-preserve-me");

          const slashDelivery = deliveredTexts.find((entry) => entry.text.startsWith("/status"));
          expect(slashDelivery?.text).toBe("/status");
          expect(agentSlash.state.fsWriteCalls).toEqual([]);
          expect(agentSlash.state.fsStatCalls).toEqual([]);
        }).pipe(Effect.provide(Layer.mergeAll(replayRuntime, managerLayer, replayDb)));
      }),
  );

  it.effect(
    "end-to-end Spot reclaim incident replay: failed emergency snapshot -> reboot inside 15s window -> 412 re-bootstrap recovery -> clean stop migrates off persistent Spot onto on-demand",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(1_767_000_000_000);
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-int-spot-"))),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const homeDir = NodePath.join(tmp, "home");
        const ramSecretsDir = NodePath.join(tmp, "ram-secrets");
        NodeFS.mkdirSync(ramSecretsDir, { recursive: true });
        const aiProxyTokenFile = NodePath.join(ramSecretsDir, "ai-proxy.token");
        NodeFS.writeFileSync(aiProxyTokenFile, "proxy-tok-1", "utf8");
        NodeFS.writeFileSync(NodePath.join(ramSecretsDir, "gen"), "gen-1", "utf8");
        const pair = ensureSessionBoxKeyPair(
          NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem"),
        );

        let failEmergencySnap = true;
        const spotAgent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-inc-6063",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: NodePath.join(tmp, "spot-agent"),
              onBeforeSnapshotExport: async () => {
                if (failEmergencySnap) throw new Error("spot_reclaim snapshot timeout");
              },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const onDemandAgent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-inc-6063",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: NodePath.join(tmp, "od-agent"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );

        const awsOps: Array<{
          readonly op: string;
          readonly instanceId?: string;
          readonly pricingMode?: string;
        }> = [];
        const ec2States = new Map<string, string>([["i-sir-6063", "running"]]);
        const awsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          launch: async (input) => {
            awsOps.push({ op: "launch", pricingMode: input.pricingMode });
            ec2States.set("i-od-6063", "running");
            return {
              instanceId: "i-od-6063",
              privateIp: "172.31.40.220",
              directEndpoint: onDemandAgent.url,
            };
          },
          start: async (input) => {
            awsOps.push({ op: "start", instanceId: input.instanceId });
            ec2States.set(input.instanceId, "running");
            return {
              instanceId: input.instanceId,
              privateIp: "172.31.40.215",
              directEndpoint: spotAgent.url,
            };
          },
          stop: async (input) => {
            awsOps.push({ op: "stop", instanceId: input.instanceId });
            ec2States.set(input.instanceId, "stopped");
          },
          terminate: async (input) => {
            awsOps.push({ op: "terminate", instanceId: input.instanceId });
            ec2States.set(input.instanceId, "terminated");
          },
          describe: async (input) => {
            awsOps.push({ op: "describe", instanceId: input.instanceId });
            return {
              state: ec2States.get(input.instanceId) ?? "stopped",
              privateIp: "172.31.40.215",
            };
          },
        };

        const cfg: SessionBoxConfig = {
          enabled: true,
          client: "usa-rs",
          projects: ["usa-rs"],
          relayProxyUrl: null,
          previewProxyUrl: null,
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
          devPortRange: null,
          mopePublicHost: null,
          worktreesDir: "/t3/worktrees",
        };
        const storeLayer = T4SessionBoxStore.layerWithOptions({
          activeIndexPath: cfg.activeIndexPath,
        }).pipe(Layer.provide(T4Sql.layerMemory));
        const managerLayer = T4SessionBoxManager.layerWithOptions({
          config: () => cfg,
          env: {
            T4_SECRETS_DIR: ramSecretsDir,
            T4_AI_PROXY_TOKEN_FILE: aiProxyTokenFile,
          },
          homeDir,
          awsDriver,
          healthPollIntervalMs: 10,
          healthTimeoutMs: 5_000,
        }).pipe(Layer.provideMerge(storeLayer));

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(yield* Clock.currentTimeMillis));

          yield* store.upsertBox({
            boxId: "box-inc-6063",
            threadId: "t-inc-6063",
            projectId: "p-usa-rs",
            worktreePath: "/t3/worktrees/inc-6063",
            branch: "fix/usa-6063",
            instanceId: "i-sir-6063",
            privateIp: "172.31.40.215",
            directEndpoint: spotAgent.url,
            az: "us-west-2a",
            instanceType: "r8i.large",
            pricingMode: "spot-first",
            state: "running",
            lastActiveAt: nowIso,
            stoppedAt: null,
            hibernatedAt: null,
            terminatedAt: null,
            snapshotPath: null,
            snapshotSha256: null,
            snapshotCreatedAt: null,
            cachedGitStatusJson: null,
            preferredPortLo: null,
            error: null,
            createdAt: nowIso,
            updatedAt: nowIso,
          });

          // 1. Spot reclaim emergency snapshot fails -> stopped + on-demand + needsOnDemandMigration=true.
          const reclaim = yield* mgr.recordBoxEvent({
            boxId: "box-inc-6063",
            event: "spot_reclaim",
            detail: "2m interruption",
          });
          expect(reclaim.box?.state).toBe("stopped");
          expect(reclaim.box?.instanceId).toBe("i-sir-6063");
          expect(reclaim.box?.pricingMode).toBe("on-demand");
          expect(reclaim.box?.error).toBe("spot_reclaim_snapshot_failed");

          // 2. Wake starts preserved persistent Spot box so EBS worktree stays intact.
          const ready1 = yield* mgr.ensureBoxReady("box-inc-6063");
          expect(ready1.box.instanceId).toBe("i-sir-6063");
          expect(spotAgent.state.bootstraps).toHaveLength(1);

          // 3. AWS Spot reclaims & auto-restarts 70s later inside fast-path cache window (RAM secrets wiped!).
          //    Claude spawnNodeChildProcess catches 412, re-bootstraps RAM secrets without snapshot overwrite, and runs cleanly.
          yield* TestClock.adjust("5 seconds");
          spotAgent.simulateReboot();
          const child = mgr.spawnNodeChildProcess(ready1, {
            command: "sh",
            args: ["-c", "echo recovered-turn-ok"],
            cwd: "/t3/worktrees/inc-6063",
            cgroup: "ai-cli",
          });
          const turnOut = yield* Effect.promise(
            () =>
              new Promise<{ readonly out: string; readonly code: number | null }>(
                (resolve, reject) => {
                  let out = "";
                  child.stdout.on("data", (c: Buffer) => {
                    out += c.toString("utf8");
                  });
                  child.once("error", reject);
                  child.once("exit", (code) => resolve({ out: out.trim(), code }));
                },
              ),
          );
          expect(turnOut).toEqual({ out: "recovered-turn-ok", code: 0 });
          expect(spotAgent.state.bootstraps).toHaveLength(2);
          expect(spotAgent.state.bootstraps[1]?.snapshotB64).toBeUndefined();
          expect(spotAgent.state.bootstraps[1]?.secrets?.["ai-proxy.token"]).toBe("proxy-tok-1");

          // 4. Next clean stop migrates persistent sir-* Spot instance straight to hibernated on-demand.
          failEmergencySnap = false;
          const stopped = yield* mgr.stopBox("box-inc-6063");
          expect(stopped).toEqual({ ok: true });
          const hibernated = yield* store.getByBoxId("box-inc-6063");
          expect(hibernated?.state).toBe("hibernated");
          expect(hibernated?.instanceId).toBeNull();
          expect(hibernated?.pricingMode).toBe("on-demand");
          expect(awsOps).toContainEqual({ op: "terminate", instanceId: "i-sir-6063" });

          // 5. Next wake launches a genuine on-demand instance and hydrates the verified snapshot.
          const readyOnDemand = yield* mgr.ensureBoxReady("box-inc-6063");
          expect(readyOnDemand.box.instanceId).toBe("i-od-6063");
          expect(readyOnDemand.box.pricingMode).toBe("on-demand");
          expect(awsOps).toContainEqual({ op: "launch", pricingMode: "on-demand" });
          expect(onDemandAgent.state.bootstraps).toHaveLength(1);
          expect(onDemandAgent.state.bootstraps[0]?.snapshotB64).toBeTruthy();
        }).pipe(Effect.provide(managerLayer));
      }),
  );

  it.effect(
    "stages and rewrites request_secret / pasted secret paths across turn start, live steer, runtime-request responses, handoff replay, two-box forwarding, Box->local reverse rewrite, and leaves local threads unchanged (AI-798)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-ai798-"))),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const homeDir = NodePath.join(tmp, "home");
        const keyPath = NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem");
        const pair = ensureSessionBoxKeyPair(keyPath);

        const agentA = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-ai798-a",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: NodePath.join(tmp, "agent-a"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentB = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-ai798-b",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: NodePath.join(tmp, "agent-b"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentC = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-ai798-c",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: NodePath.join(tmp, "agent-c"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentHandoff = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-ai798-handoff",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: NodePath.join(tmp, "agent-handoff"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );

        const wtA = NodePath.join(tmp, "wt-a");
        const wtB = NodePath.join(tmp, "wt-b");
        const wtC = NodePath.join(tmp, "wt-c");
        const wtHandoff = NodePath.join(tmp, "wt-handoff");
        const wtLocal = NodePath.join(tmp, "wt-local");
        for (const wt of [wtA, wtB, wtC, wtHandoff, wtLocal]) {
          NodeFS.mkdirSync(wt, { recursive: true });
        }

        const serverConfigLayer = ServerConfig.layerTest(tmp, { prefix: "t4-ai798-cfg-" }).pipe(
          Layer.provide(NodeServices.layer),
        );

        const managerLayer = T4SessionBoxManager.layerWithOptions({
          config: () => ({
            enabled: true,
            client: "usa-rs",
            projects: ["*"],
            relayProxyUrl: null,
            previewProxyUrl: null,
            relayIp: null,
            idleMinutes: 10,
            deleteStoppedAfterHours: 4,
            snapshotRetentionDays: 30,
            maxRunning: 10,
            maxSnapshotBytes: 10_000_000,
            instanceType: null,
            pricingMode: "spot-first",
            ed25519KeyPath: keyPath,
            snapshotDir: NodePath.join(tmp, "snapshots"),
            activeIndexPath: NodePath.join(tmp, "active"),
            mockEndpoint: null,
            devboxBin: "/bin/false",
            devPortRange: null,
            mopePublicHost: null,
            worktreesDir: tmp,
          }),
          homeDir,
          env: { HOME: homeDir, T4_SECRETS_DIR: NodePath.join(tmp, "missing-ram") },
          healthPollIntervalMs: 10,
          healthTimeoutMs: 5_000,
        }).pipe(Layer.provideMerge(T4SessionBoxStore.layer), Layer.provide(T4Sql.layerMemory));

        const codexInstanceId = ProviderInstanceId.make("codex");
        const claudeInstanceId = ProviderInstanceId.make("claudeAgent");
        const codexDriver = ProviderDriverKind.make("codex");
        const claudeDriver = ProviderDriverKind.make("claudeAgent");

        let failCodexOpen = false;
        const deliveredByThread = new Map<string, Array<string>>();
        const recordDelivery = (tid: string, text: string) => {
          const list = deliveredByThread.get(tid) ?? [];
          list.push(text);
          deliveredByThread.set(tid, list);
        };
        const makeFakeAdapter = (
          instanceId: ProviderInstanceId,
          driver: ProviderDriverKind,
          capabilities: typeof CodexProviderCapabilities | typeof ClaudeProviderCapabilities,
        ): ProviderAdapter.ProviderAdapter["Service"] => ({
          instanceId,
          driver,
          getCapabilities: () => Effect.succeed(capabilities),
          planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
          openSession: (openInput) =>
            Effect.gen(function* () {
              if (driver === codexDriver && failCodexOpen) {
                return yield* new ProviderAdapter.ProviderAdapterOpenSessionError({
                  driver,
                  providerSessionId: openInput.providerSessionId,
                  cause: "simulated transient Box A disconnect",
                });
              }
              const now = yield* DateTime.now;
              return {
                instanceId,
                driver,
                providerSessionId: openInput.providerSessionId,
                providerSession: makeProviderSession(openInput.providerSessionId, now, {
                  status: "ready",
                  ...(openInput.runtimePolicy.cwd === null
                    ? {}
                    : { cwd: openInput.runtimePolicy.cwd }),
                  model: openInput.modelSelection.model,
                  capabilities,
                }),
                events: Stream.never,
                ensureThread: (threadInput) => {
                  const existing = threadInput.existingProviderThread;
                  const thread: OrchestrationV2ProviderThread = {
                    id:
                      existing?.id ??
                      ProviderThreadId.make(
                        `provider-thread:ai798-${driver}-${threadInput.threadId}`,
                      ),
                    driver,
                    providerInstanceId: instanceId,
                    providerSessionId: openInput.providerSessionId,
                    appThreadId: threadInput.threadId,
                    ownerNodeId: existing?.ownerNodeId ?? null,
                    nativeThreadRef: {
                      driver,
                      nativeId: `native-${driver}-${threadInput.threadId}`,
                      strength: "strong",
                    },
                    nativeConversationHeadRef: null,
                    status: "active",
                    firstRunOrdinal: existing?.firstRunOrdinal ?? 1,
                    lastRunOrdinal: existing?.lastRunOrdinal ?? 1,
                    handoffIds: existing?.handoffIds ?? [],
                    forkedFrom: existing?.forkedFrom ?? null,
                    createdAt: existing?.createdAt ?? now,
                    updatedAt: now,
                  };
                  return Effect.succeed(thread);
                },
                resumeThread: (threadInput) =>
                  Effect.succeed({
                    ...threadInput.providerThread,
                    nativeThreadRef: {
                      driver,
                      nativeId: `native-${driver}-${threadInput.providerThread.appThreadId}`,
                      strength: "strong",
                    },
                    nativeConversationHeadRef: null,
                  }),
                startTurn: (turnInput) =>
                  Effect.sync(() => {
                    recordDelivery(turnInput.threadId, turnInput.message.text);
                    return {
                      nativeTurnRef: {
                        driver,
                        nativeId: `turn-${driver}-${turnInput.message.messageId}`,
                        strength: "strong",
                      },
                    };
                  }),
                steerTurn: () => Effect.void,
                interruptTurn: () => Effect.void,
                respondToRuntimeRequest: () => Effect.void,
                unloadThread: () => Effect.void,
                readThreadSnapshot: () => Effect.die("unused"),
                rollbackThread: () => Effect.die("unused"),
                forkThread: () => Effect.die("unused"),
              } satisfies ProviderAdapter.ProviderAdapterSessionRuntime;
            }),
        });

        const replayDb = SqlitePersistence.layerMemory;
        const replayRuntime = ProviderReplayHarness.layerWithRegistry(
          { name: "t4-sb-ai798" },
          ProviderAdapterRegistry.layerFromAdapters([
            makeFakeAdapter(codexInstanceId, codexDriver, CodexProviderCapabilities),
            makeFakeAdapter(claudeInstanceId, claudeDriver, ClaudeProviderCapabilities),
          ]),
          {
            databaseLayer: replayDb,
            runEffectWorker: false,
            settings: {
              providerInstances: {
                [codexInstanceId]: { driver: codexDriver, enabled: true },
                [claudeInstanceId]: { driver: claudeDriver, enabled: true },
              },
            },
          },
        );

        yield* Effect.gen(function* () {
          const config = yield* ServerConfig.ServerConfig;
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          const filesDir = NodePath.join(config.secretsDir, "files");
          NodeFS.mkdirSync(filesDir, { recursive: true, mode: 0o700 });
          const hexSingle = "11111111111111111111111111111111";
          const hexField1 = "22222222222222222222222222222222";
          const hexField2 = "33333333333333333333333333333333";
          const hexHandoff = "44444444444444444444444444444444";
          const hexForward = "55555555555555555555555555555555";
          const hexExpired = "99999999999999999999999999999999";
          const hexSymlink = "abababababababababababababababab";

          const writeSecret = (hex: string, val: string) => {
            const p = NodePath.join(filesDir, hex);
            NodeFS.writeFileSync(p, val, { mode: 0o600 });
            return p;
          };
          const hostSingle = writeSecret(hexSingle, "val-single-secret");
          const hostField1 = writeSecret(hexField1, "val-field-1");
          const hostField2 = writeSecret(hexField2, "val-field-2");
          const hostHandoff = writeSecret(hexHandoff, "val-handoff-secret");
          const hostForward = writeSecret(hexForward, "val-forward-secret");
          const hostExpired = NodePath.join(filesDir, hexExpired);
          const outsideTarget = NodePath.join(tmp, "outside-secret-link.txt");
          NodeFS.writeFileSync(outsideTarget, "do-not-follow", "utf8");
          NodeFS.symlinkSync(outsideTarget, NodePath.join(filesDir, hexSymlink));

          const remoteOf = (hex: string) => `/run/t4-secrets/request-secrets/${hex}`;

          const threadA = ThreadId.make("thread:ai798-box-a");
          const threadB = ThreadId.make("thread:ai798-box-b");
          const threadC = ThreadId.make("thread:ai798-box-c");
          const threadHandoff = ThreadId.make("thread:ai798-handoff");
          const threadLocal = ThreadId.make("thread:ai798-local");

          for (const [boxId, tid, wt, endpoint] of [
            ["box-ai798-a", threadA, wtA, agentA.url],
            ["box-ai798-b", threadB, wtB, agentB.url],
            ["box-ai798-c", threadC, wtC, agentC.url],
            ["box-ai798-handoff", threadHandoff, wtHandoff, agentHandoff.url],
          ] as const) {
            yield* store.upsertBox({
              boxId,
              threadId: tid,
              projectId: "project:ai798",
              worktreePath: wt,
              branch: "fix/ai-798",
              instanceId: `i-${boxId}`,
              privateIp: "172.31.10.99",
              directEndpoint: endpoint,
              az: null,
              instanceType: null,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: nowIso,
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
              createdAt: nowIso,
              updatedAt: nowIso,
            });
          }
          // Keep attachThreadToWorktree exercised via subagent thread on Box A as well.
          const subagentThread = ThreadId.make("thread:ai798-subagent");
          yield* mgr.attachThreadToWorktree({ threadId: subagentThread, worktreePath: wtA });
          expect((yield* mgr.getBoxForThread(subagentThread))?.boxId).toBe("box-ai798-a");

          const createThread = (tid: ThreadId, worktreePath: string) =>
            orchestrator.dispatch({
              type: "thread.create",
              commandId: CommandId.make(`cmd:create:${tid}`),
              threadId: tid,
              projectId: ProjectId.make("project:ai798"),
              title: `Thread ${tid}`,
              modelSelection: { instanceId: codexInstanceId, model: "gpt-6" },
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: "fix/ai-798",
              worktreePath,
              createdBy: "user",
              creationSource: "web",
            });

          const drainAll = () =>
            worker
              .drain()
              .pipe(
                Effect.provideService(T4SessionBoxManager.T4SessionBoxManager, mgr),
                Effect.provideService(ServerConfig.ServerConfig, config),
                Effect.provide(NodeServices.layer),
              );

          // 1. Single-field + multi-field request_secret answer notices on Box A turn start.
          yield* createThread(threadA, wtA);
          const singleNotice = `The user entered "API key". It is in the file ${hostSingle}: read it inside your commands, e.g. VALUE="$(cat ${hostSingle})", and never print it. The file is deleted after 24 hours.`;
          const multiNotice = `The user entered "Creds". Each value is in its own file:\n- client_id: ${hostField1}\n- client_secret: ${hostField2}\nMissing ref: ${hostExpired}\nRead them inside your commands.`;
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("cmd:a-turn1"),
            threadId: threadA,
            messageId: MessageId.make("msg:a-turn1"),
            text: `${singleNotice}\n\n${multiNotice}`,
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            modelSelection: { instanceId: codexInstanceId, model: "gpt-6" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* drainAll();

          const deliveredA = deliveredByThread.get(threadA)?.[0] ?? "";
          expect(deliveredA).toContain(`It is in the file ${remoteOf(hexSingle)}:`);
          expect(deliveredA).toContain(`VALUE="$(cat ${remoteOf(hexSingle)})"`);
          expect(deliveredA).toContain(`- client_id: ${remoteOf(hexField1)}`);
          expect(deliveredA).toContain(`- client_secret: ${remoteOf(hexField2)}`);
          expect(deliveredA).not.toContain(hostSingle);
          expect(deliveredA).not.toContain(hostField1);
          expect(deliveredA).not.toContain(hostField2);
          expect(deliveredA).toContain("[Session Box secret staging notice]");
          expect(deliveredA).toContain(hexExpired);
          expect(deliveredA).not.toContain("val-single-secret");
          expect(agentA.state.secretSyncs.at(-1)?.envFiles).toEqual({
            [`request-secrets/${hexSingle}`]: "val-single-secret",
            [`request-secrets/${hexField1}`]: "val-field-1",
            [`request-secrets/${hexField2}`]: "val-field-2",
          });
          expect(agentB.state.secretSyncs).toHaveLength(0);
          expect(agentC.state.secretSyncs).toHaveLength(0);

          // 2. Parent-to-child secret path forwarding across TWO Session Boxes (Box A -> Box B, never Box C).
          yield* createThread(threadB, wtB);
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("cmd:b-forward"),
            threadId: threadB,
            messageId: MessageId.make("msg:b-forward"),
            text: `Use token at ${remoteOf(hexForward)} from parent Box A.`,
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            modelSelection: { instanceId: codexInstanceId, model: "gpt-6" },
            createdBy: "agent",
            creationSource: "mcp",
          });
          yield* drainAll();

          const deliveredB = deliveredByThread.get(threadB)?.[0] ?? "";
          expect(deliveredB).toContain(`Use token at ${remoteOf(hexForward)} from parent Box A.`);
          expect(deliveredB).not.toContain(hostForward);
          expect(deliveredB).not.toContain("[Session Box secret staging notice]");
          expect(agentB.state.secretSyncs).toHaveLength(1);
          expect(agentB.state.secretSyncs[0]?.envFiles).toEqual({
            [`request-secrets/${hexForward}`]: "val-forward-secret",
          });
          expect(agentC.state.secretSyncs).toHaveLength(0);

          // 3. Session Box -> local mserv thread reverse rewrite + normal local thread unchanged + symlink/missing untouched.
          yield* createThread(threadLocal, wtLocal);
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("cmd:local-forward"),
            threadId: threadLocal,
            messageId: MessageId.make("msg:local-forward"),
            text: `Forwarded ${remoteOf(hexForward)}, local ${hostSingle}, symlink ${remoteOf(hexSymlink)}, expired ${remoteOf(hexExpired)}.`,
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            modelSelection: { instanceId: codexInstanceId, model: "gpt-6" },
            createdBy: "agent",
            creationSource: "mcp",
          });
          yield* drainAll();

          const deliveredLocal = deliveredByThread.get(threadLocal)?.[0] ?? "";
          expect(deliveredLocal).toContain(
            `Forwarded ${hostForward}, local ${hostSingle}, symlink ${remoteOf(hexSymlink)}, expired ${remoteOf(hexExpired)}.`,
          );
          expect(deliveredLocal).not.toContain(remoteOf(hexForward));
          expect(agentC.state.secretSyncs).toHaveLength(0);

          // 4. Undelivered handoff replay (Codex Run 1 fails openSession -> switches to Claude):
          //    stages secret file onto Box A AND rewrites paths in handoff history messages.
          failCodexOpen = true;
          yield* createThread(threadHandoff, wtHandoff);
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("cmd:handoff-turn1"),
            threadId: threadHandoff,
            messageId: MessageId.make("msg:handoff-turn1"),
            text: `The user entered "Handoff key". It is in the file ${hostHandoff}: read it.`,
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            modelSelection: { instanceId: codexInstanceId, model: "gpt-6" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* drainAll();
          for (let i = 0; i < 12; i += 1) {
            yield* TestClock.adjust("10 minutes");
            yield* drainAll();
          }
          expect((yield* orchestrator.getThreadProjection(threadHandoff)).runs[0]?.status).toBe(
            "failed",
          );
          expect(deliveredByThread.get(threadHandoff)).toBeUndefined();

          failCodexOpen = false;
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("cmd:handoff-turn2"),
            threadId: threadHandoff,
            messageId: MessageId.make("msg:handoff-turn2"),
            text: "continue with Claude",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            modelSelection: { instanceId: claudeInstanceId, model: "claude-haiku-5-5" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* drainAll();

          const deliveredHandoff = deliveredByThread.get(threadHandoff)?.[0] ?? "";
          expect(deliveredHandoff).toContain(remoteOf(hexHandoff));
          expect(deliveredHandoff).not.toContain(hostHandoff);
          expect(agentHandoff.state.secretSyncs.at(-1)?.envFiles).toEqual({
            [`request-secrets/${hexHandoff}`]: "val-handoff-secret",
          });
          // Canonical persisted handoff keeps original host path in DB.
          const persistedHandoff = (yield* orchestrator.getThreadProjection(threadHandoff))
            .contextHandoffs[0];
          expect(
            persistedHandoff?.history?.messages.some((m) => m.text.includes(hostHandoff)),
          ).toBe(true);
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              replayRuntime,
              serverConfigLayer,
              managerLayer,
              replayDb,
              NodeServices.layer,
            ),
          ),
        );

        // 5. Live steer & live runtime-request responses (user_input answers + approval feedback)
        //    stage & rewrite secret paths and report missing files.
        const { layerAll: layerPersistence } = makePersistenceLayers();
        yield* Effect.gen(function* () {
          const config = yield* ServerConfig.ServerConfig;
          const projStore = yield* ProjectionStore.ProjectionStoreV2;
          const eventSink = yield* EventSink.EventSinkV2;
          const sbStore = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowUtc = DateTime.makeUnsafe(BASE_TIME_MS);
          const nowIso = DateTime.formatIso(nowUtc);

          const filesDir = NodePath.join(config.secretsDir, "files");
          NodeFS.mkdirSync(filesDir, { recursive: true, mode: 0o700 });
          const hexSteer = "66666666666666666666666666666666";
          const hexAnswer = "77777777777777777777777777777777";
          const hexFeedback = "88888888888888888888888888888888";
          const hexMissing = "99999999999999999999999999999999";
          const hostSteer = NodePath.join(filesDir, hexSteer);
          const hostAnswer = NodePath.join(filesDir, hexAnswer);
          const hostFeedback = NodePath.join(filesDir, hexFeedback);
          const hostMissing = NodePath.join(filesDir, hexMissing);
          NodeFS.writeFileSync(hostSteer, "val-steer-live", { mode: 0o600 });
          NodeFS.writeFileSync(hostAnswer, "val-answer-live", { mode: 0o600 });
          NodeFS.writeFileSync(hostFeedback, "val-feedback-live", { mode: 0o600 });
          const remoteOf = (hex: string) => `/run/t4-secrets/request-secrets/${hex}`;

          const ctrlThreadId = ThreadId.make("thread:ai798-ctrl");
          const ctrlSessionId = ProviderSessionId.make("session:ai798-ctrl");
          const ctrlProviderThreadId = ProviderThreadId.make("pthread:ai798-ctrl");
          const ctrlRunId = RunId.make("run:ai798-ctrl");
          const ctrlAttemptId = RunAttemptId.make("attempt:ai798-ctrl");
          const ctrlProviderTurnId = ProviderTurnId.make("pturn:ai798-ctrl");
          const ctrlNodeId = NodeId.make("node:ai798-ctrl");
          const steerMsgId = MessageId.make("msg:ai798-steer");
          const answerReqId = RuntimeRequestId.make("req:ai798-answer");
          const feedbackReqId = RuntimeRequestId.make("req:ai798-feedback");
          const ctrlModelSelection = { instanceId: codexInstanceId, model: "gpt-6" };

          yield* sbStore.upsertBox({
            boxId: "box-ai798-a",
            threadId: ctrlThreadId,
            projectId: "project:ai798",
            worktreePath: wtA,
            branch: "fix/ai-798",
            instanceId: "i-box-ai798-a",
            privateIp: "172.31.10.99",
            directEndpoint: agentA.url,
            az: null,
            instanceType: null,
            pricingMode: "spot-first",
            state: "running",
            lastActiveAt: nowIso,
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
            createdAt: nowIso,
            updatedAt: nowIso,
          });

          const common = { threadId: ctrlThreadId, occurredAt: nowUtc };
          const events: ReadonlyArray<OrchestrationV2DomainEvent> = [
            {
              ...common,
              id: EventId.make("ev:ai798-ctrl-thread"),
              type: "thread.created",
              payload: {
                id: ctrlThreadId,
                projectId: ProjectId.make("project:ai798"),
                title: "AI-798 ctrl thread",
                providerInstanceId: codexInstanceId,
                modelSelection: ctrlModelSelection,
                createdBy: "user",
                creationSource: "web",
                runtimeMode: "full-access",
                interactionMode: "default",
                branch: "fix/ai-798",
                worktreePath: wtA,
                activeProviderThreadId: ctrlProviderThreadId,
                lineage: {
                  parentThreadId: null,
                  relationshipToParent: null,
                  rootThreadId: ctrlThreadId,
                },
                forkedFrom: null,
                createdAt: nowUtc,
                updatedAt: nowUtc,
                archivedAt: null,
                settledOverride: null,
                settledAt: null,
                lastVisitedAt: null,
                deletedAt: null,
              },
            },
            {
              ...common,
              id: EventId.make("ev:ai798-ctrl-pthread"),
              type: "provider-thread.updated",
              payload: {
                id: ctrlProviderThreadId,
                driver: codexDriver,
                providerInstanceId: codexInstanceId,
                providerSessionId: ctrlSessionId,
                appThreadId: ctrlThreadId,
                ownerNodeId: null,
                nativeThreadRef: {
                  driver: codexDriver,
                  nativeId: "nat-ctrl",
                  strength: "strong",
                },
                nativeConversationHeadRef: null,
                status: "active",
                firstRunOrdinal: 1,
                lastRunOrdinal: 1,
                handoffIds: [],
                forkedFrom: null,
                createdAt: nowUtc,
                updatedAt: nowUtc,
              },
            },
            {
              ...common,
              id: EventId.make("ev:ai798-ctrl-run"),
              type: "run.created",
              payload: {
                id: ctrlRunId,
                threadId: ctrlThreadId,
                ordinal: 1,
                providerInstanceId: codexInstanceId,
                modelSelection: ctrlModelSelection,
                providerThreadId: ctrlProviderThreadId,
                userMessageId: steerMsgId,
                rootNodeId: ctrlNodeId,
                activeAttemptId: ctrlAttemptId,
                status: "running",
                requestedAt: nowUtc,
                startedAt: nowUtc,
                completedAt: null,
                checkpointId: null,
                contextHandoffId: null,
              },
            },
            {
              ...common,
              id: EventId.make("ev:ai798-ctrl-attempt"),
              type: "run-attempt.created",
              payload: {
                id: ctrlAttemptId,
                runId: ctrlRunId,
                attemptOrdinal: 1,
                rootNodeId: ctrlNodeId,
                providerInstanceId: codexInstanceId,
                providerThreadId: ctrlProviderThreadId,
                providerTurnId: ctrlProviderTurnId,
                reason: "initial",
                status: "running",
                startedAt: nowUtc,
                completedAt: null,
              },
            },
            {
              ...common,
              id: EventId.make("ev:ai798-ctrl-pturn"),
              type: "provider-turn.updated",
              payload: {
                id: ctrlProviderTurnId,
                providerThreadId: ctrlProviderThreadId,
                nodeId: ctrlNodeId,
                runAttemptId: ctrlAttemptId,
                nativeTurnRef: { driver: codexDriver, nativeId: "nat-turn", strength: "strong" },
                ordinal: 1,
                status: "running",
                startedAt: nowUtc,
                completedAt: null,
              },
            },
            {
              ...common,
              id: EventId.make("ev:ai798-ctrl-msg"),
              type: "message.updated",
              payload: {
                id: steerMsgId,
                threadId: ctrlThreadId,
                runId: ctrlRunId,
                nodeId: ctrlNodeId,
                role: "user",
                text: `Use pasted key ${hostSteer} (expired: ${hostMissing})`,
                attachments: [],
                streaming: false,
                createdBy: "user",
                creationSource: "web",
                createdAt: nowUtc,
                updatedAt: nowUtc,
              },
            },
            {
              ...common,
              id: EventId.make("ev:ai798-ctrl-req1"),
              type: "runtime-request.updated",
              payload: {
                id: answerReqId,
                nodeId: ctrlNodeId,
                providerTurnId: ctrlProviderTurnId,
                nativeRequestRef: null,
                kind: "user_input",
                status: "resolved",
                responseCapability: { type: "live", providerSessionId: ctrlSessionId },
                createdAt: nowUtc,
                resolvedAt: nowUtc,
              },
            },
            {
              ...common,
              id: EventId.make("ev:ai798-ctrl-req2"),
              type: "runtime-request.updated",
              payload: {
                id: feedbackReqId,
                nodeId: ctrlNodeId,
                providerTurnId: ctrlProviderTurnId,
                nativeRequestRef: null,
                kind: "command",
                status: "resolved",
                responseCapability: { type: "live", providerSessionId: ctrlSessionId },
                createdAt: nowUtc,
                resolvedAt: nowUtc,
              },
            },
          ];
          yield* eventSink.write({ events });

          const capturedSteers: Array<string> = [];
          const capturedResponses: Array<{
            readonly feedback?: string;
            readonly answers?: ProviderUserInputAnswers;
          }> = [];
          const fakeCtrlSession: ProviderAdapter.ProviderAdapterSessionRuntime = {
            instanceId: codexInstanceId,
            driver: codexDriver,
            providerSessionId: ctrlSessionId,
            providerSession: makeProviderSession(ctrlSessionId, nowUtc, { status: "ready" }),
            events: Stream.empty,
            ensureThread: () => Effect.die("unused"),
            resumeThread: () => Effect.die("unused"),
            startTurn: () => Effect.die("unused"),
            steerTurn: (steerInput) =>
              Effect.sync(() => {
                capturedSteers.push(steerInput.message.text);
              }),
            interruptTurn: () => Effect.void,
            respondToRuntimeRequest: (reqInput) =>
              Effect.sync(() => {
                capturedResponses.push({
                  ...(reqInput.feedback === undefined ? {} : { feedback: reqInput.feedback }),
                  ...(reqInput.answers === undefined ? {} : { answers: reqInput.answers }),
                });
              }),
            unloadThread: () => Effect.void,
            readThreadSnapshot: () => Effect.die("unused"),
            rollbackThread: () => Effect.die("unused"),
            forkThread: () => Effect.die("unused"),
          };
          const layerSessions = Layer.succeed(
            ProviderSessionManager.ProviderSessionManagerV2,
            ProviderSessionManager.ProviderSessionManagerV2.of({
              shutdown: Effect.void,
              checkCompatible: () => Effect.void,
              connectionFor: (input) => Effect.succeed(input.providerSessionId),
              open: () => Effect.die("unused"),
              get: (id) =>
                Effect.succeed(id === ctrlSessionId ? Option.some(fakeCtrlSession) : Option.none()),
              isLive: () => Effect.succeed(true),
              ownsMcpCredential: () => Effect.succeed(false),
              close: () => Effect.void,
              closeInstance: () => Effect.void,
              release: () => Effect.void,
              detach: () => Effect.void,
              otherWorkingThreads: () => Effect.succeed([]),
              releaseUnlessBusy: () => Effect.succeed(true),
              releaseIdleOnBox: () => Effect.void,
              holdForTurnStart: (_input, effect) => effect,
              forgetLoadedProviderThread: () => Effect.void,
              subscribePromptSuggestion: () => Stream.empty,
            }),
          );
          const ctrlServicesLayer = Layer.merge(
            ProviderTurnControlService.layer,
            RuntimeRequestService.layer,
          ).pipe(
            Layer.provide(
              Layer.mergeAll(
                Layer.succeed(ProjectionStore.ProjectionStoreV2, projStore),
                Layer.succeed(EventSink.EventSinkV2, eventSink),
                layerSessions,
                McpAppModelContext.layerEmpty,
                Layer.succeed(T4SessionBoxManager.T4SessionBoxManager, mgr),
                Layer.succeed(ServerConfig.ServerConfig, config),
                NodeServices.layer,
              ),
            ),
          );

          yield* Effect.gen(function* () {
            const control = yield* ProviderTurnControlService.ProviderTurnControlServiceV2;
            const runtimeRequests = yield* RuntimeRequestService.RuntimeRequestServiceV2;

            yield* control.steer({
              threadId: ctrlThreadId,
              providerSessionId: ctrlSessionId,
              providerThreadId: ctrlProviderThreadId,
              providerTurnId: ctrlProviderTurnId,
              messageId: steerMsgId,
            });
            expect(capturedSteers).toHaveLength(1);
            expect(capturedSteers[0]).toContain(remoteOf(hexSteer));
            expect(capturedSteers[0]).not.toContain(hostSteer);
            expect(capturedSteers[0]).toContain("[Session Box secret staging notice]");
            expect(capturedSteers[0]).toContain(hexMissing);
            expect(agentA.state.secretSyncs.at(-1)?.envFiles).toEqual({
              [`request-secrets/${hexSteer}`]: "val-steer-live",
            });

            yield* runtimeRequests.respond({
              threadId: ctrlThreadId,
              providerSessionId: ctrlSessionId,
              requestId: answerReqId,
              answers: {
                q1: `Read ${hostAnswer}`,
                q2: [`Missing ${hostMissing}`],
              },
            });
            expect(capturedResponses).toHaveLength(1);
            expect(capturedResponses[0]?.answers?.q1).toBe(`Read ${remoteOf(hexAnswer)}`);
            expect(capturedResponses[0]?.answers?.q2).toEqual([
              `Missing ${hostMissing}`,
              expect.stringContaining(hexMissing),
            ]);
            expect(agentA.state.secretSyncs.at(-1)?.envFiles).toEqual({
              [`request-secrets/${hexAnswer}`]: "val-answer-live",
            });

            yield* runtimeRequests.respond({
              threadId: ctrlThreadId,
              providerSessionId: ctrlSessionId,
              requestId: feedbackReqId,
              decision: "decline",
              feedback: `Use ${hostFeedback} instead of ${hostMissing}`,
            });
            expect(capturedResponses).toHaveLength(2);
            expect(capturedResponses[1]?.feedback).toContain(remoteOf(hexFeedback));
            expect(capturedResponses[1]?.feedback).not.toContain(hostFeedback);
            expect(capturedResponses[1]?.feedback).toContain(hexMissing);
            expect(agentA.state.secretSyncs.at(-1)?.envFiles).toEqual({
              [`request-secrets/${hexFeedback}`]: "val-feedback-live",
            });
          }).pipe(Effect.provide(ctrlServicesLayer));
        }).pipe(
          Effect.provide(
            Layer.mergeAll(Layer.fresh(layerPersistence), serverConfigLayer, managerLayer),
          ),
        );
      }),
  );

  it.effect(
    "HTTP POST /api/t4/internal/box-event returns 202 immediately while snapshot export runs detached, coalesces retries, and completes snapshot + terminate + hibernation (AI-802)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(Date.parse("2026-12-30T18:00:00.000Z"));
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() =>
            NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-ai802-http-")),
          ),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const homeDir = NodePath.join(tmp, "home");
        const keyPath = NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem");
        const pair = ensureSessionBoxKeyPair(keyPath);
        const exportEntered = Promise.withResolvers<void>();
        const releaseExport = Promise.withResolvers<void>();
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-ai802-http",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: NodePath.join(tmp, "agent-ai802"),
              initialBootstrapped: true,
              onBeforeSnapshotExport: async () => {
                exportEntered.resolve();
                await releaseExport.promise;
              },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );

        const cfg: SessionBoxConfig = {
          enabled: true,
          client: "usa-rs",
          projects: ["usa-rs"],
          idleMinutes: 10,
          deleteStoppedAfterHours: 4,
          snapshotRetentionDays: 30,
          maxRunning: 5,
          maxSnapshotBytes: 500 * 1024 * 1024,
          pricingMode: "spot-first",
          instanceType: "r8i.large",
          relayIp: "172.31.0.5",
          sgId: "sg-ai802",
          relayProxyUrl: null,
          previewProxyUrl: null,
          devPortRange: null,
          mopePublicHost: null,
          relayAz: null,
          relayAzId: null,
          ed25519KeyPath: keyPath,
          snapshotDir: NodePath.join(tmp, "snapshots"),
          worktreesDir: "/t3/worktrees",
          activeIndexPath: NodePath.join(tmp, "active"),
          devboxBin: "devbox",
          mockEndpoint: null,
        };

        const terminated: Array<{ readonly boxId: string; readonly instanceId: string }> = [];
        const clock = yield* Clock.Clock;
        const layerNode = Layer.mergeAll(NodeServices.layer, NodeCryptoLayer.layer);
        const storeLayer = T4SessionBoxStore.layerWithOptions({
          activeIndexPath: cfg.activeIndexPath,
        }).pipe(Layer.provide(T4Sql.layerMemory));
        const managerLayer = T4SessionBoxManager.layerWithOptions({
          config: () => cfg,
          homeDir,
          env: {
            T4_SECRETS_DIR: NodePath.join(tmp, "no-sec"),
            T4_CLIENT_DIR: NodePath.join(tmp, "no-cli"),
            T4_DEFAULTS_DIR: NodePath.join(tmp, "no-def"),
          },
          isThreadActive: (tid) => Effect.succeed(tid === "t-ai802-http"),
          awsDriver: {
            launch: async () => ({ instanceId: "i-od", privateIp: "172.31.1.9" }),
            start: async () => ({ instanceId: "i-od", privateIp: "172.31.1.9" }),
            stop: async () => {},
            terminate: async (input) => {
              terminated.push(input);
            },
            describe: async () => ({ state: "running" }),
          },
        }).pipe(Layer.provideMerge(storeLayer));

        const layerConfig = ServerConfig.layerTest(tmp, {
          prefix: "t4-sb-ai802-auth-",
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
        const store = Context.get(services, T4SessionBoxStore.T4SessionBoxStore);
        const mgr = Context.get(services, T4SessionBoxManager.T4SessionBoxManager);
        const now = "2026-12-30T18:00:00.000Z";
        yield* store.upsertBox({
          boxId: "box-ai802-http",
          threadId: "t-ai802-http",
          projectId: "p-usa-rs",
          worktreePath: "/t3/worktrees/ai802-http",
          branch: "fix/ai-802",
          instanceId: "i-sir-ai802",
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

        const postSpotReclaim = (detail: Record<string, string>) =>
          Effect.promise(() =>
            handler(
              new Request("http://t4.local/api/t4/internal/box-event", {
                method: "POST",
                headers: {
                  authorization: `Bearer ${session.token}`,
                  "content-type": "application/json",
                },
                body: JSON.stringify({
                  boxId: "box-ai802-http",
                  event: "spot_reclaim",
                  detail,
                }),
              }),
              Context.makeUnsafe(services.mapUnsafe),
            ),
          );

        // 1. First HTTP request returns 202 IMMEDIATELY even though snapshot export is still blocked!
        const res1 = yield* postSpotReclaim({ action: "stop", attempt: "1" });
        expect(res1.status).toBe(202);
        expect(yield* Effect.promise(() => res1.json())).toEqual({ ok: true, accepted: true });

        // Wait until the detached fiber has entered snapshot export, then send a duplicate retry.
        yield* Effect.promise(() => exportEntered.promise);
        const res2 = yield* postSpotReclaim({ action: "stop", attempt: "2" });
        expect(res2.status).toBe(202);
        expect(yield* Effect.promise(() => res2.json())).toEqual({ ok: true, accepted: true });

        // Release snapshot export and drain the detached fiber -> verify snapshot, terminate, DB & resume metadata.
        releaseExport.resolve();
        yield* mgr.drainBoxEvents();

        expect(agent.state.snapshotExports).toHaveLength(1);
        expect(terminated).toEqual([{ boxId: "box-ai802-http", instanceId: "i-sir-ai802" }]);
        const finalBox = yield* store.getByBoxId("box-ai802-http");
        expect(finalBox?.state).toBe("hibernated");
        expect(finalBox?.pricingMode).toBe("on-demand");
        expect(finalBox?.instanceId).toBeNull();
        expect(finalBox?.snapshotPath).not.toBeNull();
        const meta = JSON.parse(
          finalBox?.sessionMetadataJson ?? "{}",
        ) as T4SessionBoxManager.SessionBoxProviderMetadata;
        expect(meta.pendingSpotReclaimResume?.threadIds).toEqual(["t-ai802-http"]);
      }),
  );

  it.effect(
    "T4Jobs registers t4-session-box-infra-recovery every 30s, reads error turn item failure.message (ERR_PROXY_TUNNEL), heals the box first, and delivers one idempotent recovery note (AI-770)",
    () =>
      Effect.gen(function* () {
        const baseMs = Date.parse("2026-12-30T18:00:00.000Z");
        yield* TestClock.setTime(baseMs);
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-jobs-"))),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const homeDir = NodePath.join(tmp, "home");
        const keyPath = NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem");
        const pair = ensureSessionBoxKeyPair(keyPath);
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-jobs-infra",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: NodePath.join(tmp, "agent-fs"),
              initialBootstrapped: true,
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );

        const cfg: SessionBoxConfig = {
          enabled: true,
          client: "usa-rs",
          projects: ["usa-rs"],
          idleMinutes: 10,
          deleteStoppedAfterHours: 4,
          snapshotRetentionDays: 30,
          maxRunning: 5,
          maxSnapshotBytes: 500 * 1024 * 1024,
          pricingMode: "on-demand",
          instanceType: "r8i.large",
          relayIp: "172.31.0.5",
          sgId: "sg-jobs-infra",
          relayProxyUrl: null,
          previewProxyUrl: null,
          devPortRange: null,
          mopePublicHost: null,
          relayAz: null,
          relayAzId: null,
          ed25519KeyPath: keyPath,
          snapshotDir: NodePath.join(tmp, "snapshots"),
          worktreesDir: "/t3/worktrees",
          activeIndexPath: NodePath.join(tmp, "active"),
          devboxBin: "devbox",
          mockEndpoint: null,
        };

        const threadId = ThreadId.make("t-jobs-infra");
        const projectId = ProjectId.make("p-jobs-infra");
        const runId = RunId.make("run-jobs-infra-1");
        const failedAt = DateTime.makeUnsafe(baseMs - 20_000);
        const failedShell = {
          ...liveThreadShell(threadId),
          projectId,
          status: "failed" as const,
          activeRunId: null,
          latestRunId: runId,
          latestRunCompletedAt: failedAt,
          latestRunStopRequested: false,
          lastError: "Claude Code exited with code 1",
          lastErrorClass: null,
          updatedAt: failedAt,
        };

        const recordQueries: Array<{
          readonly fields: ReadonlyArray<string>;
          readonly filter: unknown;
        }> = [];
        const delivered: Array<{
          readonly input: T4Delivery.T4DeliverInput;
          readonly bootstrapsAtDeliver: number;
        }> = [];
        const registeredJobs = new Map<string, Effect.Effect<void>>();

        const clock = yield* Clock.Clock;
        const layerNode = Layer.mergeAll(NodeServices.layer, NodeCryptoLayer.layer);
        const t4SqlLayer = T4Sql.layerMemory;
        const storeLayer = T4SessionBoxStore.layerWithOptions({
          activeIndexPath: cfg.activeIndexPath,
        }).pipe(Layer.provide(t4SqlLayer));
        const managerLayer = T4SessionBoxManager.layerWithOptions({
          config: () => cfg,
          homeDir,
          env: {
            T4_SECRETS_DIR: NodePath.join(tmp, "no-sec"),
            T4_CLIENT_DIR: NodePath.join(tmp, "no-cli"),
            T4_DEFAULTS_DIR: NodePath.join(tmp, "no-def"),
          },
          awsDriver: {
            launch: async () => ({
              instanceId: "i-jobs-infra",
              privateIp: "127.0.0.1",
              directEndpoint: agent.url,
            }),
            start: async () => ({
              instanceId: "i-jobs-infra",
              privateIp: "127.0.0.1",
              directEndpoint: agent.url,
            }),
            stop: async () => {},
            terminate: async () => {},
            describe: async () => ({ state: "running", privateIp: "127.0.0.1" }),
          },
        }).pipe(Layer.provideMerge(storeLayer));

        const schedulerLayer = Layer.succeed(
          Scheduler.Scheduler,
          Scheduler.Scheduler.of({
            register: <E, R>(name: string, runDueWork: Effect.Effect<void, E, R>) =>
              Effect.gen(function* () {
                const ctx = yield* Effect.context<R>();
                registeredJobs.set(
                  name,
                  runDueWork.pipe(Effect.provideContext(ctx), Effect.ignore),
                );
              }),
          }),
        );
        const t4StoreLayer = T4Store.layer.pipe(
          Layer.provide(t4SqlLayer),
          Layer.provide(layerNode),
        );
        const threadsLayer = Layer.succeed(ThreadManagementService.ThreadManagementService, {
          getThreadShell: (id: ThreadId) => Effect.succeed(id === threadId ? failedShell : null),
          getProjectThreadRecords: (
            _target: { readonly projectId: ProjectId; readonly threadId: ThreadId },
            fields: ReadonlyArray<string>,
            filter?: unknown,
          ) => {
            recordQueries.push({ fields, filter });
            return Effect.succeed({
              turnItems: [
                {
                  type: "error",
                  id: TurnItemId.make("item-err-1"),
                  threadId,
                  runId,
                  nodeId: null,
                  providerThreadId: null,
                  providerTurnId: null,
                  nativeItemRef: null,
                  parentItemId: null,
                  ordinal: 2,
                  status: "failed",
                  title: null,
                  startedAt: failedAt,
                  completedAt: failedAt,
                  updatedAt: failedAt,
                  failure: {
                    class: "network",
                    message:
                      "API Error: Couldn't connect through your proxy (ERR_PROXY_TUNNEL) — the proxy refused the tunnel: check its credentials and that it allows this host",
                    code: "ERR_PROXY_TUNNEL",
                    retryable: true,
                  },
                },
              ],
            });
          },
          streamDomainEvents: Stream.empty,
        } as unknown as ThreadManagementService.ThreadManagementService["Service"]);
        const deliveryLayer = Layer.succeed(
          T4Delivery.T4Delivery,
          T4Delivery.T4Delivery.of({
            deliver: (input) =>
              Effect.sync(() => {
                delivered.push({
                  input,
                  bootstrapsAtDeliver: agent.state.bootstraps.length,
                });
                return {
                  messageId: MessageId.make("msg-infra-1"),
                  delivery: "started",
                  how: "delivered",
                };
              }),
            decorate: () => Effect.succeed(""),
          }),
        );
        const stubSettle = Layer.succeed(T4Settle.T4Settle, {
          sweep: Effect.void,
        } as unknown as T4Settle.T4Settle["Service"]);
        const stubRunWatch = Layer.succeed(T4RunWatch.T4RunWatch, {
          sweep: Effect.void,
          watches: Effect.succeed([]),
        } as unknown as T4RunWatch.T4RunWatch["Service"]);
        const stubReplyWatch = Layer.succeed(T4ReplyWatch.T4ReplyWatch, {
          sweep: Effect.void,
          watches: Effect.succeed([]),
        } as unknown as T4ReplyWatch.T4ReplyWatch["Service"]);
        const stubLedger = Layer.succeed(T4Ledger.T4Ledger, {
          world: () => Effect.succeed({ byId: new Map(), threads: [] }),
        } as unknown as T4Ledger.T4Ledger["Service"]);
        const stubConfig = Layer.succeed(T4Config.T4ServerConfig, {
          dataDir: tmp,
        } as unknown as T4Config.T4ServerConfig["Service"]);
        const stubScheduled = Layer.succeed(ScheduledTaskService.ScheduledTaskService, {
          list: () => Effect.succeed({ tasks: [] }),
        } as unknown as ScheduledTaskService.ScheduledTaskService["Service"]);
        const stubLaunch = Layer.succeed(
          ThreadLaunchService.ThreadLaunchService,
          {} as unknown as ThreadLaunchService.ThreadLaunchService["Service"],
        );
        const stubProject = Layer.succeed(ProjectService.ProjectService, {
          listProjects: () => Effect.succeed([]),
        } as unknown as ProjectService.ProjectService["Service"]);
        const stubProcessRunner = Layer.succeed(
          ProcessRunner.ProcessRunner,
          ProcessRunner.ProcessRunner.of({
            run: () =>
              Effect.succeed({
                code: ChildProcessSpawner.ExitCode(0),
                stdout: "",
                stderr: "",
                timedOut: false,
                stdoutTruncated: false,
                stderrTruncated: false,
                stdoutInvalidUtf8: false,
                stderrInvalidUtf8: false,
              }),
          }),
        );
        const stubServerConfig = ServerConfig.layerTest(tmp, { prefix: "t4-sb-jobs-cfg-" }).pipe(
          Layer.provide(layerNode),
        );

        const stubProviderSessions = Layer.succeed(
          ProviderSessionManager.ProviderSessionManagerV2,
          {} as unknown as ProviderSessionManager.ProviderSessionManagerV2["Service"],
        );

        const stubProjections = Layer.succeed(ProjectionStore.ProjectionStoreV2, {
          listFailedThreadIds: (ids: ReadonlyArray<ThreadId>) =>
            Effect.succeed(ids.filter((id) => id === threadId)),
        } as unknown as ProjectionStore.ProjectionStoreV2["Service"]);

        const deps = Layer.mergeAll(
          schedulerLayer,
          stubProviderSessions,
          stubProjections,
          managerLayer,
          t4StoreLayer,
          threadsLayer,
          deliveryLayer,
          stubSettle,
          stubRunWatch,
          stubReplyWatch,
          stubLedger,
          stubConfig,
          stubScheduled,
          stubLaunch,
          stubProject,
          stubProcessRunner,
          stubServerConfig,
          ServerSettings.layerTest(),
          layerNode,
          T4PlanBriefGate.layer,
          Layer.succeed(Clock.Clock, clock),
        );
        const fullLayer = Layer.merge(deps, T4Jobs.layer.pipe(Layer.provide(deps)));

        const services = yield* Layer.build(fullLayer);
        const store = Context.get(services, T4SessionBoxStore.T4SessionBoxStore);
        const nowIso = DateTime.formatIso(DateTime.makeUnsafe(baseMs));
        yield* store.upsertBox({
          boxId: "box-jobs-infra",
          threadId,
          projectId,
          worktreePath: "/t3/worktrees/jobs-infra",
          branch: "fix/ai-770",
          instanceId: "i-jobs-infra",
          privateIp: "127.0.0.1",
          directEndpoint: agent.url,
          az: null,
          instanceType: null,
          pricingMode: "on-demand",
          state: "running",
          lastActiveAt: nowIso,
          stoppedAt: null,
          hibernatedAt: null,
          terminatedAt: null,
          snapshotPath: null,
          snapshotSha256: null,
          snapshotCreatedAt: null,
          cachedGitStatusJson: null,
          preferredPortLo: null,
          error: null,
          createdAt: nowIso,
          updatedAt: nowIso,
        });

        const infraJob = registeredJobs.get("t4-session-box-infra-recovery");
        expect(infraJob).toBeDefined();

        // First run executes immediately (last=0), queries error turn items, heals box, delivers once.
        yield* infraJob!;
        expect(recordQueries).toEqual([
          {
            fields: ["turnItems"],
            filter: { turnItemTypes: ["error"], turnItemRunIds: [runId] },
          },
        ]);
        expect(delivered).toHaveLength(1);
        expect(delivered[0]?.bootstrapsAtDeliver).toBe(1);
        expect(delivered[0]?.input.deliveryKey).toBe(`box-infra-recovery:${threadId}:${runId}`);
        expect(delivered[0]?.input.force).toBe(true);
        expect(delivered[0]?.input.patient).toBe(true);
        expect(delivered[0]?.input.createdBy).toBe("system");
        expect(delivered[0]?.input.creationSource).toBe("server");
        expect(delivered[0]?.input.text).toMatch(/^Note from t4, not the user:/);
        expect(delivered[0]?.input.text).toContain("ERR_PROXY_TUNNEL");

        // Second run within 30s is throttled (does not query turnItems again).
        yield* TestClock.adjust("10 seconds");
        yield* infraJob!;
        expect(recordQueries).toHaveLength(1);
        expect(delivered).toHaveLength(1);
      }),
  );

  it.effect.each(BOX_FILE_PORTS)(
    "artifact-sync and private-sync answer alike on %s: 200, 400, 401, 403, 413 and 500 (AI-802, AI-807, AI-923)",
    (on) =>
      Effect.gen(function* () {
        const { homeDir, readerToken, post } = yield* startBoxFileRoutes(on);
        const shaOf = (bytes: Buffer) =>
          NodeCrypto.createHash("sha256").update(bytes).digest("hex");
        const sent = (relPath: string, bytes = Buffer.from("test"), more: object = {}) => ({
          boxId: "box-1",
          relPath,
          sha256: shaOf(bytes),
          contentB64: bytes.toString("base64"),
          ...more,
        });
        const good = sent("AI-807/tokens.json", undefined, { mode: 0o755, mtimeMs: BASE_TIME_MS });

        for (const [token, status, error] of [
          [null, 401, "unauthorized"],
          ["wrong", 401, "unauthorized"],
          [readerToken, 403, "needs orchestration:operate"],
        ] as const) {
          for (const route of ["artifact-sync", "private-sync", "file-sync"]) {
            expect(yield* post(route, good, { token })).toEqual({ status, body: { error } });
            // Refused before the rest of its body comes, so nobody fills T3's memory without a token.
            const begun = yield* post(route, Buffer.from("{"), { token, length: 48 * 1024 * 1024 });
            expect(begun).toEqual({ status, body: { error } });
          }
        }
        const tooLong = 48 * 1024 * 1024 + 1;
        for (const route of ["artifact-sync", "private-sync", "file-sync"]) {
          const tooLarge = { status: 413, body: { error: `${route} payload too large` } };
          expect(yield* post(route, Buffer.from("{"), { length: tooLong })).toEqual(tooLarge);
          expect(yield* post(route, [Buffer.alloc(tooLong - 1), Buffer.alloc(1)])).toEqual(
            tooLarge,
          );
          for (const bad of [Buffer.from("no list"), Buffer.alloc(0), { boxId: "", relPath: "" }]) {
            expect(yield* post(route, bad)).toEqual({
              status: 400,
              body: { error: `invalid ${route} payload` },
            });
          }
        }
        expect((yield* post("private-sync", { ...good, mode: -1 })).status).toBe(400);
        expect(NodeFS.existsSync(NodePath.join(homeDir, "artifacts"))).toBe(false);
        expect(NodeFS.existsSync(NodePath.join(homeDir, "private"))).toBe(false);

        const artifact = NodePath.join(homeDir, "artifacts/AI-802/out.txt");
        // In pieces, without its length first.
        const inPieces = [Buffer.from(JSON.stringify(sent("AI-802/out.txt")))];
        expect(yield* post("artifact-sync", inPieces)).toEqual({
          status: 200,
          body: { ok: true, path: artifact, size: 4 },
        });
        expect(NodeFS.readFileSync(artifact, "utf8")).toBe("test");
        const tokens = NodePath.join(homeDir, "private/AI-807/tokens.json");
        expect(yield* post("private-sync", good)).toEqual({
          status: 200,
          body: { ok: true, path: tokens, size: 4 },
        });
        expect(NodeFS.statSync(tokens).mode & 0o777).toBe(0o700);
        expect(NodeFS.statSync(tokens).mtimeMs).toBe(BASE_TIME_MS);
        const large = Buffer.alloc(2 * 1024 * 1024, 0x61);
        expect((yield* post("private-sync", sent("AI-807/large.bin", large))).body.size).toBe(
          large.byteLength,
        );

        const refused = (operation: string, reason: string) => ({
          error: expect.stringContaining(
            `Session box ${operation} failed (box-1): ${reason}`,
          ) as unknown,
        });
        for (const [route, file, status, body] of [
          [
            "artifact-sync",
            sent("../.env"),
            400,
            refused("artifact-sync", "rejected unsafe artifact path '../.env'"),
          ],
          [
            "artifact-sync",
            { ...sent("AI-802/cut.txt"), sha256: "a".repeat(64) },
            400,
            refused("artifact-sync", "sha256 mismatch (expected aaa"),
          ],
          [
            "artifact-sync",
            sent("AI-802/out.txt/in.txt"),
            500,
            refused("artifact-sync-write", "failed writing artifact file"),
          ],
          [
            "private-sync",
            sent("AI-807/.env"),
            400,
            refused("private-sync", "rejected unsafe private path 'AI-807/.env'"),
          ],
          [
            "private-sync",
            sent("AI-807/over.bin", Buffer.alloc(32 * 1024 * 1024 + 1)),
            413,
            refused("private-sync-too-large", "private file 'AI-807/over.bin' exceeds"),
          ],
          [
            "private-sync",
            sent("AI-807/tokens.json/in.txt"),
            500,
            refused("private-sync-write", "non-directory blocking"),
          ],
        ] as const) {
          expect(yield* post(route, file)).toEqual({ status, body });
        }
      }),
  );

  it.effect.each(BOX_FILE_PORTS)(
    "takes several files of a box in one request and answers for each; a bad list writes nothing: %s (AI-912)",
    (on) =>
      Effect.gen(function* () {
        const { homeDir, readerToken, post: postTo } = yield* startBoxFileRoutes(on);
        const post = (body: Buffer, opts?: { readonly token?: string; readonly length?: number }) =>
          postTo("file-sync", body, opts);
        const fileBody = (
          ...args: Parameters<typeof fileSyncBody> extends [string, ...infer R] ? R : never
        ) => fileSyncBody("box-912", ...args);
        const onMserv = (area: string, rel: string) => NodePath.join(homeDir, area, "AI-912", rel);
        const textOnMserv = (area: string, rel: string) =>
          NodeFS.readFileSync(onMserv(area, rel), "utf8");

        const good = boxFile("artifacts", "AI-912/new.txt", "new");
        const big = { ...withoutBytes(good), area: "private" as const, size: 32 * 1024 * 1024 + 1 };
        for (const [body, status] of [
          [Buffer.from("no list"), 400],
          [Buffer.from("{}\n"), 400],
          [fileBody([good], 2), 400],
          [fileBody([{ ...good, area: "secrets" }]), 400],
          [fileBody([good, { ...good, size: 4 }]), 400],
          [fileBody([good, { ...good, size: 2 }]), 400],
          [Buffer.concat([fileBody([good, withoutBytes(good)]), Buffer.from("x")]), 400],
          [fileBody(Array.from({ length: 33 }, () => good)), 400],
          [fileBody([good, ...Array.from({ length: 500 }, () => withoutBytes(good))]), 400],
        ] as const) {
          expect((yield* post(body)).status).toBe(status);
        }
        const tooLong = 48 * 1024 * 1024 + 1;
        expect((yield* post(fileBody([good]), { length: tooLong })).status).toBe(413);
        expect((yield* post(fileBody([good]), { token: readerToken })).status).toBe(403);
        expect(NodeFS.existsSync(NodePath.join(homeDir, "artifacts"))).toBe(false);

        NodeFS.mkdirSync(NodePath.join(homeDir, "private/AI-912"), { recursive: true });
        NodeFS.mkdirSync(onMserv("private", "open"), { mode: 0o755 });
        NodeFS.writeFileSync(onMserv("private", "open/same.md"), "same", { mode: 0o644 });
        NodeFS.writeFileSync(onMserv("private", "same-size.md"), "mine", { mode: 0o600 });
        NodeFS.writeFileSync(onMserv("private", "blocked"), "a file");
        // Two pieces for the comparison, and a bit.
        const long = "a line of a log\n".repeat((2 * 1024 * 1024) / 16 + 1);
        const answers: ReadonlyArray<readonly [unknown, BoxFile]> = [
          [{ state: "ok" }, good],
          [{ state: "ok" }, boxFile("private", "AI-912/new.txt", "private", { mode: 0o755 })],
          [{ state: "ok" }, boxFile("artifacts", "AI-912/empty.txt", "")],
          [{ state: "have" }, withoutBytes(boxFile("artifacts", "AI-912/empty.txt", ""))],
          [
            {
              state: "refused",
              status: 400,
              error:
                "Session box artifact-sync failed (box-912): rejected unsafe artifact path 'AI-912/.env'",
            },
            boxFile("artifacts", "AI-912/.env", "KEY=1"),
          ],
          [
            { state: "refused", status: 400, error: expect.stringContaining("sha256 mismatch") },
            { ...boxFile("private", "AI-912/cut.md", "half"), sha256: "0".repeat(64) },
          ],
          [{ state: "refused", status: 413, error: expect.stringContaining("byte limit") }, big],
          [
            { state: "refused", status: 500, error: expect.stringContaining("non-directory") },
            boxFile("private", "AI-912/blocked/in.md", "x"),
          ],
          [{ state: "have" }, withoutBytes(boxFile("private", "AI-912/open/same.md", "same"))],
          [{ state: "ok" }, boxFile("artifacts", "AI-912/long.log", long)],
          [{ state: "have" }, withoutBytes(boxFile("artifacts", "AI-912/long.log", long))],
          [{ state: "send" }, withoutBytes(boxFile("artifacts", "AI-912/long.log", `${long}!`))],
          [
            { state: "send" },
            withoutBytes(boxFile("artifacts", "AI-912/long.log", `${long.slice(1)}!`)),
          ],
          [{ state: "send" }, withoutBytes(boxFile("private", "AI-912/same-size.md", "gone"))],
          [{ state: "send" }, withoutBytes(boxFile("private", "AI-912/lacks/new.md", "x"))],
          [{ state: "send" }, withoutBytes(boxFile("artifacts", "AI-912/lacks/new.md", "x"))],
          [{ state: "ok" }, boxFile("private", "AI-912/twice.log", "first line")],
          [{ state: "ok" }, boxFile("private", "AI-912/twice.log", "first line, second line")],
        ];
        expect(yield* post(fileBody(answers.map(([, file]) => file)))).toEqual({
          status: 200,
          body: { ok: true, results: answers.map(([answer]) => answer) },
        });

        expect(textOnMserv("artifacts", "new.txt")).toBe("new");
        expect(textOnMserv("private", "new.txt")).toBe("private");
        expect(textOnMserv("private", "twice.log")).toBe("first line, second line");
        expect(textOnMserv("private", "same-size.md")).toBe("mine");
        expect(NodeFS.readdirSync(onMserv("artifacts", "")).toSorted()).toEqual([
          "empty.txt",
          "long.log",
          "new.txt",
        ]);
        expect(NodeFS.existsSync(onMserv("private", "lacks"))).toBe(false);
        for (const [name, mode] of [
          ["new.txt", 0o700],
          ["open", 0o700],
          ["open/same.md", 0o600],
        ] as const) {
          expect(NodeFS.statSync(onMserv("private", name)).mode & 0o777).toBe(mode);
        }
      }),
  );

  it.effect(
    "persists ~/private/<issue>/ end-to-end across HTTP private-sync, hibernation replacement bootstrap, and pre-bake idle_poweroff 4h reaper pull (AI-807)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const clock = yield* Clock.Clock;
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-priv-int-"))),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const homeDir = NodePath.join(tmp, "home");
        const pair = ensureSessionBoxKeyPair(
          NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem"),
        );

        const agent1 = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-priv-e2e",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: NodePath.join(tmp, "box-1-root"),
            }),
          ),
          (a) => Effect.promise(() => a.close()),
        );
        const agent2 = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-priv-e2e",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: NodePath.join(tmp, "box-2-root"),
            }),
          ),
          (a) => Effect.promise(() => a.close()),
        );
        const agentPrebake = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-priv-prebake-e2e",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: NodePath.join(tmp, "box-prebake-root"),
              omitPrivateSync: true,
              initialBootstrapped: true,
            }),
          ),
          (a) => Effect.promise(() => a.close()),
        );

        let launchIdx = 0;
        const awsTerminated: Array<{ readonly boxId: string; readonly instanceId: string }> = [];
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
          pricingMode: "on-demand",
          ed25519KeyPath: pair.privateKeyPath,
          snapshotDir: NodePath.join(tmp, "snaps"),
          activeIndexPath: NodePath.join(tmp, "session-boxes.active"),
          mockEndpoint: null,
          devboxBin: "/defaults/bin/devbox",
          devPortRange: { lo: 10440, hi: 10445 },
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
          healthPollIntervalMs: 10,
          healthTimeoutMs: 5_000,
          awsDriver: {
            launch: async () => {
              launchIdx += 1;
              const targetAgent = launchIdx === 1 ? agent1 : agent2;
              return {
                instanceId: `i-e2e-${launchIdx}`,
                privateIp: "172.31.1.40",
                directEndpoint: targetAgent.url,
              };
            },
            start: async (input) => ({
              instanceId: input.instanceId,
              privateIp: "172.31.1.41",
              directEndpoint:
                input.boxId === "box-priv-prebake-e2e" ? agentPrebake.url : agent1.url,
            }),
            stop: async () => {},
            terminate: async (input) => {
              awsTerminated.push(input);
            },
            describe: async () => ({ state: "stopped", privateIp: "172.31.1.40" }),
          },
        }).pipe(Layer.provideMerge(storeLayer));

        const layerConfig = ServerConfig.layerTest(tmp, {
          prefix: "t4-sb-priv-int-auth-",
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

        const store = Context.get(services, T4SessionBoxStore.T4SessionBoxStore);
        const mgr = Context.get(services, T4SessionBoxManager.T4SessionBoxManager);
        const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
        const shaOf = (buf: Buffer) => NodeCrypto.createHash("sha256").update(buf).digest("hex");

        // 1. Seed hibernated box -> wake -> sync ~/private via HTTP endpoint.
        yield* store.upsertBox({
          boxId: "box-priv-e2e",
          threadId: "t-priv-e2e",
          projectId: "p-1",
          worktreePath: "/t3/worktrees/ai-807-e2e",
          branch: "feat/ai-807-e2e",
          instanceId: null,
          privateIp: null,
          directEndpoint: null,
          az: null,
          instanceType: null,
          pricingMode: "on-demand",
          state: "hibernated",
          lastActiveAt: nowIso,
          stoppedAt: null,
          hibernatedAt: nowIso,
          terminatedAt: null,
          snapshotPath: null,
          snapshotSha256: null,
          snapshotCreatedAt: null,
          cachedGitStatusJson: null,
          preferredPortLo: null,
          error: null,
          createdAt: nowIso,
          updatedAt: nowIso,
        });
        yield* mgr.ensureBoxReady("box-priv-e2e");

        const tokensBuf = Buffer.from('{"count":42}\n', "utf8");
        const scriptBuf = Buffer.from("#!/bin/sh\necho applied\n", "utf8");
        const syncTokens = yield* call("POST", "/api/t4/internal/private-sync", {
          boxId: "box-priv-e2e",
          relPath: "AI-807/tokens.json",
          sha256: shaOf(tokensBuf),
          contentB64: tokensBuf.toString("base64"),
          mode: 0o644,
          mtimeMs: BASE_TIME_MS,
        });
        expect(syncTokens.status).toBe(200);

        const syncScript = yield* call("POST", "/api/t4/internal/private-sync", {
          boxId: "box-priv-e2e",
          relPath: "AI-807/winco_apply.sh",
          sha256: shaOf(scriptBuf),
          contentB64: scriptBuf.toString("base64"),
          mode: 0o755,
          mtimeMs: BASE_TIME_MS,
        });
        expect(syncScript.status).toBe(200);

        const syncForbidden = yield* call("POST", "/api/t4/internal/private-sync", {
          boxId: "box-priv-e2e",
          relPath: "AI-807/.env",
          sha256: shaOf(tokensBuf),
          contentB64: tokensBuf.toString("base64"),
        });
        expect(syncForbidden.status).toBe(400);

        // 2. Hibernate -> wake on replacement box -> privateBundleB64 hydrates ~/private with strict modes!
        expect(yield* mgr.hibernateBox("box-priv-e2e")).toEqual({ ok: true });
        expect((yield* store.getByBoxId("box-priv-e2e"))?.state).toBe("hibernated");
        yield* mgr.ensureBoxReady("box-priv-e2e");
        expect(agent2.state.bootstraps).toHaveLength(1);
        expect(agent2.state.bootstraps[0]?.privateBundleB64).toBeTruthy();
        const hydratedTokens = NodePath.join(
          agent2.state.fsRoot,
          "home",
          "max",
          "private",
          "AI-807",
          "tokens.json",
        );
        const hydratedScript = NodePath.join(
          agent2.state.fsRoot,
          "home",
          "max",
          "private",
          "AI-807",
          "winco_apply.sh",
        );
        expect(NodeFS.readFileSync(hydratedTokens, "utf8")).toBe('{"count":42}\n');
        expect(NodeFS.lstatSync(hydratedTokens).mode & 0o777).toBe(0o600);
        expect(NodeFS.readFileSync(hydratedScript, "utf8")).toBe("#!/bin/sh\necho applied\n");
        expect(NodeFS.lstatSync(hydratedScript).mode & 0o777).toBe(0o700);
        expect(NodeFS.lstatSync(NodePath.dirname(hydratedTokens)).mode & 0o777).toBe(0o700);

        // 3. Pre-bake box receives idle_poweroff via HTTP box-event -> 4h reaper wakes without /bootstrap,
        //    pulls unsynced ~/private file onto mserv, and hibernates!
        const prebakeSnapPath = NodePath.join(cfg.snapshotDir, "box-priv-prebake-e2e.tar.zst");
        NodeFS.mkdirSync(cfg.snapshotDir, { recursive: true });
        const prebakeSnap = Buffer.from("prebake-snap", "utf8");
        NodeFS.writeFileSync(prebakeSnapPath, prebakeSnap);
        agentPrebake.writePrivateFile("AI-807/local-only.json", '{"rescued":true}\n', {
          mode: 0o644,
          mtimeMs: BASE_TIME_MS,
        });
        yield* store.upsertBox({
          boxId: "box-priv-prebake-e2e",
          threadId: "t-priv-prebake-e2e",
          projectId: "p-1",
          worktreePath: "/t3/worktrees/ai-807-prebake",
          branch: "feat/ai-807-prebake",
          instanceId: "i-prebake-e2e",
          privateIp: "172.31.1.41",
          directEndpoint: agentPrebake.url,
          az: null,
          instanceType: null,
          pricingMode: "spot-first",
          state: "running",
          lastActiveAt: nowIso,
          stoppedAt: null,
          hibernatedAt: null,
          terminatedAt: null,
          snapshotPath: prebakeSnapPath,
          snapshotSha256: shaOf(prebakeSnap),
          snapshotCreatedAt: nowIso,
          cachedGitStatusJson: null,
          preferredPortLo: null,
          error: null,
          createdAt: nowIso,
          updatedAt: nowIso,
        });

        const idleEv = yield* call("POST", "/api/t4/internal/box-event", {
          boxId: "box-priv-prebake-e2e",
          event: "idle_poweroff",
        });
        expect(idleEv.status).toBe(202);
        yield* mgr.drainBoxEvents();
        expect((yield* store.getByBoxId("box-priv-prebake-e2e"))?.state).toBe("stopped");

        const reaped = yield* mgr.reap({ nowMs: BASE_TIME_MS + 5 * 3_600_000 });
        // Its machine has to start first, so the copy runs beside the sweep instead of holding it up.
        expect(reaped.skipped).toContainEqual({
          boxId: "box-priv-prebake-e2e",
          reason: "private_pull_started",
        });
        // The background copy holds the box's lock, so this returns once it is through.
        expect(yield* mgr.hibernateBox("box-priv-prebake-e2e")).toEqual({ ok: true });
        expect((yield* store.getByBoxId("box-priv-prebake-e2e"))?.state).toBe("hibernated");
        expect(agentPrebake.state.bootstraps).toHaveLength(0);
        const rescuedPath = NodePath.join(homeDir, "private", "AI-807", "local-only.json");
        expect(NodeFS.readFileSync(rescuedPath, "utf8")).toBe('{"rescued":true}\n');
        expect(NodeFS.lstatSync(rescuedPath).mode & 0o777).toBe(0o600);
        expect(NodeFS.lstatSync(NodePath.dirname(rescuedPath)).mode & 0o777).toBe(0o700);
        expect(awsTerminated.filter((call) => call.boxId === "box-priv-prebake-e2e")).toEqual([
          { boxId: "box-priv-prebake-e2e", instanceId: "i-prebake-e2e" },
        ]);
      }),
  );

  it.effect(
    "brokers POST /api/t4/internal/devbox-job and GET /api/t4/internal/devbox-job/:jobId/fetch end-to-end through T4Http and T4SessionBoxManager with server-side field override, auth, streaming, and symlink protection (AI-766)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const clock = yield* Clock.Clock;
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-job-int-"))),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const homeDir = NodePath.join(tmp, "home");
        const devboxStateDir = NodePath.join(tmp, "devbox-state");
        const jobsDir = NodePath.join(devboxStateDir, "jobs");
        NodeFS.mkdirSync(jobsDir, { recursive: true });
        const keyPath = NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem");
        ensureSessionBoxKeyPair(keyPath);

        const driverCalls: Array<T4SessionBoxManager.DevboxJobDriverInput> = [];
        let nextDriverResp: T4SessionBoxManager.DevboxJobDriverResult = {
          ok: true,
          state: "queued",
          activeJobs: 6,
          maxJobs: 6,
        };

        const cfg: SessionBoxConfig = {
          enabled: true,
          client: "usa-rs",
          projects: ["usa-rs"],
          idleMinutes: 10,
          deleteStoppedAfterHours: 4,
          snapshotRetentionDays: 30,
          maxRunning: 5,
          maxSnapshotBytes: 500 * 1024 * 1024,
          pricingMode: "on-demand",
          instanceType: "r8i.large",
          relayIp: "172.31.0.5",
          sgId: "sg-job-int",
          relayProxyUrl: null,
          previewProxyUrl: null,
          devPortRange: null,
          mopePublicHost: null,
          relayAz: null,
          relayAzId: null,
          ed25519KeyPath: keyPath,
          snapshotDir: NodePath.join(tmp, "snapshots"),
          worktreesDir: "/t3/worktrees",
          activeIndexPath: NodePath.join(tmp, "active"),
          devboxBin: "devbox",
          mockEndpoint: null,
        };

        const t4SqlLayer = T4Sql.layerMemory;
        const storeLayer = T4SessionBoxStore.layerWithOptions({
          activeIndexPath: cfg.activeIndexPath,
        }).pipe(Layer.provide(t4SqlLayer));
        const managerLayer = T4SessionBoxManager.layerWithOptions({
          config: () => cfg,
          homeDir,
          env: { HOME: homeDir, T4_DEVBOX_STATE: devboxStateDir },
          devboxJobDriver: async (input) => {
            driverCalls.push(input);
            return nextDriverResp;
          },
        }).pipe(Layer.provideMerge(storeLayer));

        const layerNode = Layer.mergeAll(NodeServices.layer, NodeCryptoLayer.layer);
        const layerConfig = ServerConfig.layerTest(tmp, {
          prefix: "t4-sb-job-int-auth-",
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
          Layer.mergeAll(layerNode, Layer.succeed(Clock.Clock, clock), managerLayer, layerAuth),
        );
        const auth = Context.get(services, EnvironmentAuth.EnvironmentAuth);
        const operateSession = yield* auth.issueSession({
          scopes: [AuthOrchestrationOperateScope],
        });
        const readOnlySession = yield* auth.issueSession({
          scopes: [AuthOrchestrationReadScope],
        });

        const store = Context.get(services, T4SessionBoxStore.T4SessionBoxStore);
        const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
        yield* store.upsertBox({
          boxId: "box-int-1",
          threadId: "t-int-owner",
          projectId: "p-usa-rs",
          worktreePath: "/t3/worktrees/usa-3583",
          branch: "feat/usa-3583",
          instanceId: "i-int-1",
          privateIp: "172.31.1.10",
          directEndpoint: null,
          az: null,
          instanceType: "r8i.large",
          pricingMode: "on-demand",
          state: "running",
          lastActiveAt: nowIso,
          stoppedAt: null,
          hibernatedAt: null,
          terminatedAt: null,
          snapshotPath: null,
          snapshotSha256: null,
          snapshotCreatedAt: null,
          cachedGitStatusJson: null,
          preferredPortLo: null,
          sessionMetadataJson: JSON.stringify({ repoName: "usa-rs" }),
          attachedThreadsJson: null,
          error: null,
          createdAt: nowIso,
          updatedAt: nowIso,
        });
        yield* store.upsertBox({
          boxId: "box-int-replacement",
          threadId: "t-int-owner",
          projectId: "p-usa-rs",
          worktreePath: "/t3/worktrees/usa-3583",
          branch: "feat/usa-3583",
          instanceId: "i-int-2",
          privateIp: "172.31.1.11",
          directEndpoint: null,
          az: null,
          instanceType: "r8i.large",
          pricingMode: "on-demand",
          state: "running",
          lastActiveAt: nowIso,
          stoppedAt: null,
          hibernatedAt: null,
          terminatedAt: null,
          snapshotPath: null,
          snapshotSha256: null,
          snapshotCreatedAt: null,
          cachedGitStatusJson: null,
          preferredPortLo: null,
          sessionMetadataJson: JSON.stringify({ repoName: "usa-rs" }),
          attachedThreadsJson: null,
          error: null,
          createdAt: nowIso,
          updatedAt: nowIso,
        });
        yield* store.upsertBox({
          boxId: "box-int-other",
          threadId: "t-int-other",
          projectId: "p-usa-rs",
          worktreePath: "/t3/worktrees/other",
          branch: "feat/other",
          instanceId: "i-int-3",
          privateIp: "172.31.1.12",
          directEndpoint: null,
          az: null,
          instanceType: "r8i.large",
          pricingMode: "on-demand",
          state: "running",
          lastActiveAt: nowIso,
          stoppedAt: null,
          hibernatedAt: null,
          terminatedAt: null,
          snapshotPath: null,
          snapshotSha256: null,
          snapshotCreatedAt: null,
          cachedGitStatusJson: null,
          preferredPortLo: null,
          sessionMetadataJson: JSON.stringify({ repoName: "usa-rs" }),
          attachedThreadsJson: null,
          error: null,
          createdAt: nowIso,
          updatedAt: nowIso,
        });

        const send = (path: string, init?: RequestInit) =>
          Effect.promise(() =>
            handler(
              new Request(`http://t4.local${path}`, init),
              Context.makeUnsafe(services.mapUnsafe),
            ),
          );

        const validKey =
          "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl job@box";

        // 1. Auth enforcement & server-side override on spoofed payload.
        const unauth = yield* send("/api/t4/internal/devbox-job", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ boxId: "box-int-1", action: "list" }),
        });
        expect(unauth.status).toBe(401);

        const readOnly = yield* send("/api/t4/internal/devbox-job", {
          method: "POST",
          headers: {
            authorization: `Bearer ${readOnlySession.token}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ boxId: "box-int-1", action: "list" }),
        });
        expect(readOnly.status).toBe(403);

        const startRes = yield* send("/api/t4/internal/devbox-job", {
          method: "POST",
          headers: {
            authorization: `Bearer ${operateSession.token}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({
            boxId: "box-int-1",
            action: "start",
            sshPublicKey: validKey,
            cpus: 32,
            threadId: "spoofed-thread",
            worktree: "/etc/passwd",
            repo: "spoofed-repo",
            client: "spoofed-client",
          }),
        });
        expect(startRes.status).toBe(200);
        expect(yield* Effect.promise(() => startRes.json())).toEqual({
          ok: true,
          state: "queued",
          activeJobs: 6,
          maxJobs: 6,
        });
        expect(driverCalls[0]?.payload).toMatchObject({
          boxId: "box-int-1",
          threadId: "t-int-owner",
          worktree: "/t3/worktrees/usa-3583",
          repo: "usa-rs",
          client: "usa-rs",
          cpus: 32,
          sshPublicKey: validKey,
        });

        // Bad sshPublicKey rejected 400.
        const badKeyRes = yield* send("/api/t4/internal/devbox-job", {
          method: "POST",
          headers: {
            authorization: `Bearer ${operateSession.token}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({
            boxId: "box-int-1",
            action: "start",
            sshPublicKey: `${validKey}\ncommand="evil"`,
          }),
        });
        expect(badKeyRes.status).toBe(400);

        // 2. GET fetch streams .tar.zst over HTTP, supports same-thread replacement box, marks fetched_by_box,
        //    and blocks cross-thread / symlink / traversal attempts.
        const jobId = "fedcba987654";
        const metaPath = NodePath.join(jobsDir, `${jobId}.json`);
        const archiveBytes = Buffer.alloc(150_000, 0x5a);
        NodeFS.writeFileSync(
          metaPath,
          JSON.stringify({ key: jobId, session_box_id: "box-int-1", thread: "t-int-owner" }),
          "utf8",
        );
        NodeFS.writeFileSync(NodePath.join(jobsDir, `${jobId}.fetched.tar.zst`), archiveBytes);

        const crossThreadRes = yield* send(
          `/api/t4/internal/devbox-job/${jobId}/fetch?boxId=box-int-other`,
          { headers: { authorization: `Bearer ${operateSession.token}` } },
        );
        expect(crossThreadRes.status).toBe(403);

        const fetchRes = yield* send(
          `/api/t4/internal/devbox-job/${jobId}/fetch?boxId=box-int-replacement`,
          { headers: { authorization: `Bearer ${operateSession.token}` } },
        );
        expect(fetchRes.status).toBe(200);
        expect(fetchRes.headers.get("content-type")).toBe("application/octet-stream");
        expect(fetchRes.headers.get("content-length")).toBe(String(archiveBytes.byteLength));
        expect(fetchRes.headers.get("x-job-archive-format")).toBe("zstd");
        const received = Buffer.from(yield* Effect.promise(() => fetchRes.arrayBuffer()));
        expect(received).toEqual(archiveBytes);

        const markedMeta = JSON.parse(NodeFS.readFileSync(metaPath, "utf8")) as Record<
          string,
          unknown
        >;
        expect(markedMeta.fetched_by_box).toBe(true);
        expect(markedMeta.fetched_by_box_at).toBe(BASE_TIME_MS / 1000);

        // Symlink and traversal rejection over HTTP.
        const symJobId = "0123456789ab";
        const secretPath = NodePath.join(tmp, "secret.bin");
        NodeFS.writeFileSync(secretPath, "SECRET", "utf8");
        NodeFS.writeFileSync(
          NodePath.join(jobsDir, `${symJobId}.json`),
          JSON.stringify({ key: symJobId, session_box_id: "box-int-1", thread: "t-int-owner" }),
          "utf8",
        );
        NodeFS.symlinkSync(secretPath, NodePath.join(jobsDir, `${symJobId}.fetched.tar.zst`));
        const symHttpRes = yield* send(
          `/api/t4/internal/devbox-job/${symJobId}/fetch?boxId=box-int-1`,
          { headers: { authorization: `Bearer ${operateSession.token}` } },
        );
        expect(symHttpRes.status).toBe(403);

        const travRes = yield* send(
          `/api/t4/internal/devbox-job/..%2Fsecret/fetch?boxId=box-int-1`,
          { headers: { authorization: `Bearer ${operateSession.token}` } },
        );
        expect(travRes.status).toBe(400);

        nextDriverResp = { ok: true, log: "ok" };
        const logRes = yield* send("/api/t4/internal/devbox-job", {
          method: "POST",
          headers: {
            authorization: `Bearer ${operateSession.token}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({
            boxId: "box-int-1",
            action: "log",
            jobId,
            offset: 0,
            maxBytes: 1024,
          }),
        });
        expect(logRes.status).toBe(200);
      }),
  );

  it.effect(
    "T4Jobs wires t4-session-box-infra-recovery to terminate empty pre-worktree boxes and call ThreadLaunchService.retryPreparation instead of deliver for workspace_preparation_failed threads (AI-766)",
    () =>
      Effect.gen(function* () {
        const baseMs = Date.parse("2026-12-31T16:30:00.000Z");
        yield* TestClock.setTime(baseMs);
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-setup-job-"))),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const homeDir = NodePath.join(tmp, "home");
        const keyPath = NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem");
        ensureSessionBoxKeyPair(keyPath);

        const cfg: SessionBoxConfig = {
          enabled: true,
          client: "usa-rs",
          projects: ["usa-rs"],
          idleMinutes: 10,
          deleteStoppedAfterHours: 4,
          snapshotRetentionDays: 30,
          maxRunning: 5,
          maxSnapshotBytes: 500 * 1024 * 1024,
          pricingMode: "on-demand",
          instanceType: "r8i.large",
          relayIp: "172.31.0.5",
          sgId: "sg-setup-job",
          relayProxyUrl: null,
          previewProxyUrl: null,
          devPortRange: null,
          mopePublicHost: null,
          relayAz: null,
          relayAzId: null,
          ed25519KeyPath: keyPath,
          snapshotDir: NodePath.join(tmp, "snapshots"),
          worktreesDir: "/t3/worktrees",
          activeIndexPath: NodePath.join(tmp, "active"),
          devboxBin: "devbox",
          mockEndpoint: null,
        };

        const threadId = ThreadId.make("t-jobs-setup-fail");
        const projectId = ProjectId.make("p-jobs-setup-fail");
        const runId = RunId.make("run:thread:t-jobs-setup-fail:ordinal:1");
        const failedAt = DateTime.makeUnsafe(baseMs - 20_000);
        const setupFailedShell = {
          ...liveThreadShell(threadId),
          projectId,
          status: "failed" as const,
          activeRunId: null,
          latestRunId: runId,
          latestRunCompletedAt: failedAt,
          latestRunStopRequested: false,
          lastError: "Workspace preparation failed",
          lastErrorClass: null,
          worktreePath: null,
          updatedAt: failedAt,
        };

        const terminatedAws: Array<{ readonly boxId: string; readonly instanceId: string }> = [];
        const delivered: Array<T4Delivery.T4DeliverInput> = [];
        const retryPrepCalls: Array<ThreadLaunchService.ThreadLaunchPreparationInput> = [];
        const registeredJobs = new Map<string, Effect.Effect<void>>();

        const clock = yield* Clock.Clock;
        const layerNode = Layer.mergeAll(NodeServices.layer, NodeCryptoLayer.layer);
        const t4SqlLayer = T4Sql.layerMemory;
        const storeLayer = T4SessionBoxStore.layerWithOptions({
          activeIndexPath: cfg.activeIndexPath,
        }).pipe(Layer.provide(t4SqlLayer));
        const managerLayer = T4SessionBoxManager.layerWithOptions({
          config: () => cfg,
          homeDir,
          awsDriver: {
            launch: async () => ({ instanceId: "i-unused", privateIp: "127.0.0.1" }),
            start: async () => ({ instanceId: "i-unused", privateIp: "127.0.0.1" }),
            stop: async () => {},
            terminate: async (input) => {
              terminatedAws.push(input);
            },
            describe: async () => ({ state: "stopped", privateIp: null }),
          },
        }).pipe(Layer.provideMerge(storeLayer));

        const schedulerLayer = Layer.succeed(
          Scheduler.Scheduler,
          Scheduler.Scheduler.of({
            register: <E, R>(name: string, runDueWork: Effect.Effect<void, E, R>) =>
              Effect.gen(function* () {
                const ctx = yield* Effect.context<R>();
                registeredJobs.set(
                  name,
                  runDueWork.pipe(Effect.provideContext(ctx), Effect.ignore),
                );
              }),
          }),
        );
        const t4StoreLayer = T4Store.layer.pipe(
          Layer.provide(t4SqlLayer),
          Layer.provide(layerNode),
        );
        const threadsLayer = Layer.succeed(ThreadManagementService.ThreadManagementService, {
          getThreadShell: (id: ThreadId) =>
            Effect.succeed(id === threadId ? setupFailedShell : null),
          getProjectThreadRecords: () =>
            Effect.succeed({
              turnItems: [
                {
                  type: "error",
                  id: TurnItemId.make("item-err-cancelled"),
                  threadId,
                  runId,
                  nodeId: null,
                  providerThreadId: null,
                  providerTurnId: null,
                  nativeItemRef: null,
                  parentItemId: null,
                  ordinal: 2,
                  status: "cancelled",
                  title: "Workspace preparation failed",
                  startedAt: failedAt,
                  completedAt: failedAt,
                  updatedAt: failedAt,
                  failure: {
                    class: "unknown",
                    message: "old cancelled failure",
                    code: "OLD_CANCELLED",
                    retryable: false,
                  },
                },
                {
                  type: "error",
                  id: TurnItemId.make("item-err-active"),
                  threadId,
                  runId,
                  nodeId: null,
                  providerThreadId: null,
                  providerTurnId: null,
                  nativeItemRef: null,
                  parentItemId: null,
                  ordinal: 3,
                  status: "failed",
                  title: "Workspace preparation failed",
                  startedAt: failedAt,
                  completedAt: failedAt,
                  updatedAt: failedAt,
                  failure: {
                    class: "unknown",
                    message:
                      "Session box launch failed (box-setup-job-1): VolumeInitializationLimitExceeded",
                    code: ORCHESTRATION_V2_WORKSPACE_PREPARATION_FAILURE_CODE,
                    retryable: true,
                  },
                },
              ],
            }),
          streamDomainEvents: Stream.empty,
        } as unknown as ThreadManagementService.ThreadManagementService["Service"]);
        const deliveryLayer = Layer.succeed(
          T4Delivery.T4Delivery,
          T4Delivery.T4Delivery.of({
            deliver: (input) =>
              Effect.sync(() => {
                delivered.push(input);
                return {
                  messageId: MessageId.make("msg-unused"),
                  delivery: "started",
                  how: "delivered",
                };
              }),
            decorate: () => Effect.succeed(""),
          }),
        );
        const launchLayer = Layer.succeed(ThreadLaunchService.ThreadLaunchService, {
          retryPreparation: (input: ThreadLaunchService.ThreadLaunchPreparationInput) =>
            Effect.sync(() => {
              retryPrepCalls.push(input);
              return { sequence: 1 };
            }),
        } as unknown as ThreadLaunchService.ThreadLaunchService["Service"]);
        const stubSettle = Layer.succeed(T4Settle.T4Settle, {
          sweep: Effect.void,
        } as unknown as T4Settle.T4Settle["Service"]);
        const stubRunWatch = Layer.succeed(T4RunWatch.T4RunWatch, {
          sweep: Effect.void,
          watches: Effect.succeed([]),
        } as unknown as T4RunWatch.T4RunWatch["Service"]);
        const stubReplyWatch = Layer.succeed(T4ReplyWatch.T4ReplyWatch, {
          sweep: Effect.void,
          watches: Effect.succeed([]),
        } as unknown as T4ReplyWatch.T4ReplyWatch["Service"]);
        const stubLedger = Layer.succeed(T4Ledger.T4Ledger, {
          world: () => Effect.succeed({ byId: new Map(), threads: [] }),
        } as unknown as T4Ledger.T4Ledger["Service"]);
        const stubConfig = Layer.succeed(T4Config.T4ServerConfig, {
          dataDir: tmp,
        } as unknown as T4Config.T4ServerConfig["Service"]);
        const stubScheduled = Layer.succeed(ScheduledTaskService.ScheduledTaskService, {
          list: () => Effect.succeed({ tasks: [] }),
        } as unknown as ScheduledTaskService.ScheduledTaskService["Service"]);
        const stubProject = Layer.succeed(ProjectService.ProjectService, {
          listProjects: () => Effect.succeed([]),
        } as unknown as ProjectService.ProjectService["Service"]);
        const stubProcessRunner = Layer.succeed(
          ProcessRunner.ProcessRunner,
          ProcessRunner.ProcessRunner.of({
            run: () =>
              Effect.succeed({
                code: ChildProcessSpawner.ExitCode(0),
                stdout: "",
                stderr: "",
                timedOut: false,
                stdoutTruncated: false,
                stderrTruncated: false,
                stdoutInvalidUtf8: false,
                stderrInvalidUtf8: false,
              }),
          }),
        );
        const stubServerConfig = ServerConfig.layerTest(tmp, { prefix: "t4-sb-setup-cfg-" }).pipe(
          Layer.provide(layerNode),
        );

        const stubProviderSessions = Layer.succeed(
          ProviderSessionManager.ProviderSessionManagerV2,
          {} as unknown as ProviderSessionManager.ProviderSessionManagerV2["Service"],
        );

        const stubProjections = Layer.succeed(ProjectionStore.ProjectionStoreV2, {
          listFailedThreadIds: (ids: ReadonlyArray<ThreadId>) =>
            Effect.succeed(ids.filter((id) => id === threadId)),
        } as unknown as ProjectionStore.ProjectionStoreV2["Service"]);

        const deps = Layer.mergeAll(
          schedulerLayer,
          stubProviderSessions,
          stubProjections,
          managerLayer,
          t4StoreLayer,
          threadsLayer,
          deliveryLayer,
          launchLayer,
          stubSettle,
          stubRunWatch,
          stubReplyWatch,
          stubLedger,
          stubConfig,
          stubScheduled,
          stubProject,
          stubProcessRunner,
          stubServerConfig,
          ServerSettings.layerTest(),
          layerNode,
          T4PlanBriefGate.layer,
          Layer.succeed(Clock.Clock, clock),
        );
        const fullLayer = Layer.merge(deps, T4Jobs.layer.pipe(Layer.provide(deps)));
        const services = yield* Layer.build(fullLayer);
        const store = Context.get(services, T4SessionBoxStore.T4SessionBoxStore);
        const nowIso = DateTime.formatIso(DateTime.makeUnsafe(baseMs));
        yield* store.upsertBox({
          boxId: "box-setup-job-1",
          threadId,
          projectId,
          worktreePath: "/t3/worktrees/usa-setup-job",
          branch: "feat/usa-setup-job",
          instanceId: "i-setup-job-1",
          privateIp: null,
          directEndpoint: null,
          az: null,
          instanceType: "r8i.large",
          pricingMode: "on-demand",
          state: "error",
          lastActiveAt: nowIso,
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
          error: "VolumeInitializationLimitExceeded",
          createdAt: nowIso,
          updatedAt: nowIso,
        });

        const infraJob = registeredJobs.get("t4-session-box-infra-recovery");
        expect(infraJob).toBeDefined();
        yield* infraJob!;

        expect(terminatedAws).toEqual([{ boxId: "box-setup-job-1", instanceId: "i-setup-job-1" }]);
        expect((yield* store.getByBoxId("box-setup-job-1"))?.state).toBe("terminated");
        expect(retryPrepCalls).toHaveLength(1);
        expect(retryPrepCalls[0]?.threadId).toBe(threadId);
        expect(retryPrepCalls[0]?.runId).toBe(runId);
        expect(retryPrepCalls[0]?.commandId).toMatch(/^cmd:box-setup-recovery:/);
        expect(delivered).toHaveLength(0);
      }),
  );
});

describe("a finished session that is opened again (AI-956)", () => {
  const boxId = "box-reopen";
  const threadId = ThreadId.make("thread:reopen");
  const projectId = ProjectId.make("project:reopen");
  const providerInstanceId = ProviderInstanceId.make("codex");
  const modelSelection = { instanceId: providerInstanceId, model: "gpt-6" };

  /** A session that ran one turn on its own Session Box and was then finished. */
  const makeFinishedSession = Effect.gen(function* () {
    yield* TestClock.setTime(BASE_TIME_MS);
    const tmp = yield* Effect.acquireRelease(
      Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-reopen-"))),
      (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
    );
    const homeDir = NodePath.join(tmp, "home");
    const worktreePath = NodePath.join(tmp, "worktrees", "reopen");
    const pair = ensureSessionBoxKeyPair(
      NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem"),
    );
    const agent = yield* Effect.acquireRelease(
      Effect.promise(() =>
        startMockSessionAgent({
          boxId,
          client: "usa-rs",
          publicKey: pair.publicKey,
          fsRoot: NodePath.join(tmp, "box-root"),
        }),
      ),
      (started) => Effect.promise(() => started.close()),
    );
    const launches: Array<string> = [];
    const hooks = { onDelete: async () => {}, onLaunch: async () => {}, onWait: () => {} };
    const config = { projects: ["usa-rs"] };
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
      pricingMode: "on-demand",
      ed25519KeyPath: pair.privateKeyPath,
      snapshotDir: NodePath.join(tmp, "snaps"),
      activeIndexPath: NodePath.join(tmp, "session-boxes.active"),
      mockEndpoint: agent.url,
      devboxBin: "/defaults/bin/devbox",
      devPortRange: null,
      mopePublicHost: null,
      worktreesDir: "/t3/worktrees",
    };
    const layerManager = T4SessionBoxManager.layerWithOptions({
      config: () => ({ ...cfg, ...config }),
      env: {},
      homeDir,
      awsDriver: {
        launch: async (input) => {
          launches.push(input.boxId);
          await hooks.onLaunch();
          return {
            instanceId: `i-${launches.length}`,
            privateIp: "127.0.0.1",
            directEndpoint: agent.url,
          };
        },
        start: async (input) => ({ instanceId: input.instanceId, privateIp: "127.0.0.1" }),
        stop: async () => {},
        terminate: async () => {
          await hooks.onDelete();
          agent.simulateReboot();
        },
        describe: async () => ({ state: "running", privateIp: "127.0.0.1" }),
      },
      healthPollIntervalMs: 10,
      healthTimeoutMs: 5_000,
    }).pipe(
      Layer.provideMerge(
        T4SessionBoxStore.layerWithOptions({ activeIndexPath: cfg.activeIndexPath }).pipe(
          Layer.provide(T4Sql.layerMemory),
        ),
      ),
    );

    const capturedTurns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
    const connections: Array<string> = [];
    const conversations: Array<string> = [];
    const codex = makeCapturingCodexAdapter(capturedTurns, { response: "ok", modelSelection });
    const layerDatabase = SqlitePersistence.layerMemory;
    const layerSettings = ServerSettings.layerTest();
    const layerRuntime = ProviderReplayHarness.layerWithRegistry(
      { name: "t4-sb-reopen" },
      ProviderAdapterRegistry.layerFromAdapters([
        {
          ...codex,
          openSession: (input) =>
            codex.openSession(input).pipe(
              Effect.map((session) => {
                connections.push(input.providerSessionId);
                return {
                  ...session,
                  ensureThread: (thread) =>
                    session
                      .ensureThread(thread)
                      .pipe(Effect.tap(() => Effect.sync(() => conversations.push("new")))),
                  resumeThread: (thread) =>
                    session
                      .resumeThread(thread)
                      .pipe(
                        Effect.tap(({ nativeThreadRef }) =>
                          Effect.sync(() => conversations.push(`${nativeThreadRef?.nativeId}`)),
                        ),
                      ),
                } satisfies ProviderAdapter.ProviderAdapterSessionRuntime;
              }),
            ),
        },
      ]),
      { databaseLayer: layerDatabase },
    );
    const layerReceipts = CommandReceiptStore.layer.pipe(Layer.provide(layerDatabase));
    const managerContext = yield* Layer.build(layerManager);
    const boxes = Context.get(managerContext, T4SessionBoxManager.T4SessionBoxManager);
    const store = Context.get(managerContext, T4SessionBoxStore.T4SessionBoxStore);
    const onBoxes = Effect.provideService(T4SessionBoxManager.T4SessionBoxManager, {
      ...boxes,
      ensureBoxReady: (...args) =>
        Effect.suspend(() => {
          hooks.onWait();
          return boxes.ensureBoxReady(...args);
        }),
    });
    const context = yield* Layer.build(
      Layer.mergeAll(
        layerRuntime,
        ProjectStore.layer.pipe(Layer.provide(layerDatabase)),
        Layer.fresh(ThreadManagementService.layerWithLegacyImporter).pipe(
          Layer.provide(Layer.mergeAll(layerRuntime, layerReceipts, layerSettings)),
        ),
      ).pipe(Layer.provideMerge(NodeCryptoLayer.layer)),
    ).pipe(onBoxes);
    const orchestrator = Context.get(context, Orchestrator.OrchestratorV2);
    const projections = Context.get(context, ProjectionStore.ProjectionStoreV2);
    const sessions = Context.get(context, ProviderSessionManager.ProviderSessionManagerV2);
    const threads = Context.get(context, ThreadManagementService.ThreadManagementService);

    const at = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
    yield* Context.get(context, ProjectStore.ProjectStoreV2).apply({
      aggregateKind: "project",
      aggregateId: projectId,
      sequence: 1,
      occurredAt: at,
      eventId: EventId.make("event:reopen:project"),
      commandId: null,
      causationEventId: null,
      correlationId: null,
      metadata: {},
      type: "project.created",
      payload: {
        projectId,
        title: "usa-rs",
        workspaceRoot: NodePath.join(tmp, "project"),
        defaultModelSelection: null,
        scripts: [],
        createdAt: at,
        updatedAt: at,
      },
    });
    const createThread = (id: ThreadId) =>
      orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make(`${id}:create`),
        threadId: id,
        projectId,
        title: id,
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: "fix/reopen",
        worktreePath,
        createdBy: "user",
        creationSource: "web",
      });
    yield* createThread(threadId);
    yield* store.upsertBox({
      boxId,
      threadId,
      projectId,
      worktreePath,
      branch: "fix/reopen",
      instanceId: "i-first",
      privateIp: "127.0.0.1",
      directEndpoint: agent.url,
      az: null,
      instanceType: null,
      pricingMode: "on-demand",
      state: "running",
      lastActiveAt: at,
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
      createdAt: at,
      updatedAt: at,
    });

    /** A turn that no send came before, as a wake or the answer to a card starts one. */
    const startTurn = (text: string) =>
      orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`reopen:${text}`),
        threadId,
        messageId: MessageId.make(`reopen:${text}`),
        text,
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        modelSelection,
        createdBy: "user",
        creationSource: "web",
      });
    const send = (text: string) =>
      threads
        .sendToThread({
          projectId,
          threadId,
          commandId: CommandId.make(`reopen:${text}`),
          messageId: MessageId.make(`reopen:${text}`),
          text,
          attachments: [],
          mode: "queue",
          createdBy: "agent",
          creationSource: "mcp",
        })
        .pipe(onBoxes);
    const turnsEnd = threads
      .waitForThread({ projectId, threadId, timeoutMs: 60_000 })
      .pipe(
        Effect.tap(({ run }) =>
          Effect.sync(() => expect(run).toMatchObject({ status: "completed" })),
        ),
      );
    const finish = Effect.gen(function* () {
      yield* TestClock.adjust("1 minute");
      yield* sessions.releaseIdleOnBox(boxId).pipe(onBoxes);
      expect(yield* boxes.terminateBox(boxId)).toEqual({ ok: true });
      yield* TestClock.adjust("1 minute");
    });

    agent.state.bootstrapped = true;
    yield* startTurn("first");
    yield* turnsEnd;
    yield* finish;
    agent.state.bootstraps.length = 0;
    expect((yield* store.getByBoxId(boxId))?.state).toBe("terminated");
    expect(conversations).toEqual(["new"]);
    return {
      agent,
      boxes,
      capturedTurns,
      config,
      connections,
      conversations,
      createThread,
      finish,
      hooks,
      launches,
      orchestrator,
      projections,
      send,
      startTurn,
      store,
      turnsEnd,
      worktreePath,
      box: store.getByBoxId(boxId).pipe(Effect.map((box) => box!)),
    };
  });

  it.effect("goes on in its own Session Box and conversation, as often as it is finished", () =>
    Effect.gen(function* () {
      const session = yield* makeFinishedSession;
      for (const round of [1, 2]) {
        const copy = NodeFS.readFileSync((yield* session.box).snapshotPath!, "utf8");
        session.agent.state.snapshotPayloadText = `the work after round ${round}`;

        yield* session.startTurn(`round ${round}`);
        yield* session.turnsEnd;

        expect(yield* session.box).toMatchObject({
          threadId,
          state: "running",
          terminatedAt: null,
        });
        expect(session.launches).toEqual(Array.from({ length: round }, () => boxId));
        expect(session.agent.state.bootstraps).toHaveLength(round);
        expect(
          Buffer.from(session.agent.state.bootstraps.at(-1)!.snapshotB64!, "base64").toString(),
        ).toBe(copy);
        expect(connectionBoxId(session.connections.at(-1)!)).toBe(boxId);
        expect(session.conversations).toEqual([
          "new",
          ...Array.from({ length: round }, () => `codex:${threadId}`),
        ]);
        expect(NodeFS.existsSync(session.worktreePath)).toBe(false);

        yield* session.finish;
        const ended = yield* session.box;
        expect(ended.state).toBe("terminated");
        expect(NodeFS.readFileSync(ended.snapshotPath!, "utf8")).toBe(
          `the work after round ${round}`,
        );
      }
    }),
  );

  it.effect("takes two messages at once while its machine starts, and starts one machine", () =>
    Effect.gen(function* () {
      const session = yield* makeFinishedSession;
      const launched = Promise.withResolvers<void>();
      session.hooks.onLaunch = () => launched.promise;
      yield* Effect.all([session.send("one"), session.send("two")], { concurrency: "unbounded" });
      expect(yield* Ref.get(session.capturedTurns)).toHaveLength(1);

      launched.resolve();
      yield* session.turnsEnd;
      expect(session.launches).toEqual([boxId]);
      const texts = (yield* Ref.get(session.capturedTurns)).map(({ text }) => text).join("\n");
      expect(texts).toContain("one");
      expect(texts).toContain("two");
    }),
  );

  it.effect("starts on its box when the message comes while the box is being ended", () =>
    Effect.gen(function* () {
      const session = yield* makeFinishedSession;
      yield* session.startTurn("again");
      yield* session.turnsEnd;

      const deleting = Promise.withResolvers<void>();
      const waited = Promise.withResolvers<void>();
      session.hooks.onDelete = () => {
        deleting.resolve();
        return waited.promise;
      };
      const finishing = yield* session.boxes.terminateBox(boxId).pipe(Effect.forkChild);
      yield* Effect.promise(() => deleting.promise);
      session.hooks.onWait = () => waited.resolve();
      yield* session.startTurn("during the end");
      yield* session.turnsEnd;
      expect(yield* Fiber.join(finishing)).toEqual({ ok: true });

      expect(session.launches).toEqual([boxId, boxId]);
      expect((yield* session.box).state).toBe("running");
      expect((yield* Ref.get(session.capturedTurns)).at(-1)!.text).toContain("during the end");
      expect(NodeFS.existsSync(session.worktreePath)).toBe(false);
    }),
  );

  it.effect.each([
    "its own turn ran here since, and the box was ended once more",
    "a fork's turn ran here since, now archived",
    "the box has no copy",
    "the copy's file is gone",
    "the copy is damaged",
    "the project no longer uses Session Boxes",
  ] as const)("goes on here when %s", (reason) =>
    Effect.gen(function* () {
      const session = yield* makeFinishedSession;
      const { snapshotPath } = yield* session.box;
      const now = yield* DateTime.now;
      const ranHere = (id: ThreadId) =>
        session.projections.apply({
          type: "run.created",
          id: EventId.make(`event:reopen:${id}:here`),
          threadId: id,
          occurredAt: now,
          payload: makeRun(id, RunId.make(`run:reopen:${id}:here`), now, {
            ordinal: 2,
            providerInstanceId,
            modelSelection,
          }),
        });
      switch (reason) {
        case "its own turn ran here since, and the box was ended once more":
          yield* ranHere(threadId);
          yield* TestClock.adjust("1 minute");
          expect(yield* session.boxes.terminateBox(boxId)).toEqual({ ok: true });
          break;
        case "a fork's turn ran here since, now archived": {
          const fork = ThreadId.make("thread:reopen:fork");
          yield* session.createThread(fork);
          yield* ranHere(fork);
          yield* session.orchestrator.dispatch({
            type: "thread.archive",
            commandId: CommandId.make("reopen:fork:archive"),
            threadId: fork,
          });
          break;
        }
        case "the box has no copy":
          yield* session.store.updateBox(boxId, {
            snapshotPath: null,
            snapshotSha256: null,
            updatedAt: DateTime.formatIso(now),
          });
          break;
        case "the copy's file is gone":
          NodeFS.rmSync(snapshotPath!);
          break;
        case "the copy is damaged":
          NodeFS.appendFileSync(snapshotPath!, "x");
          break;
        case "the project no longer uses Session Boxes":
          session.config.projects = [];
          break;
      }
      NodeFS.mkdirSync(session.worktreePath, { recursive: true });

      yield* session.startTurn("again");
      yield* session.turnsEnd;

      expect((yield* session.box).state).toBe("terminated");
      expect(session.launches).toEqual([]);
      expect((yield* Ref.get(session.capturedTurns)).at(-1)!.text).toContain("again");
      expect(connectionBoxId(session.connections.at(-1)!)).toBeNull();
    }),
  );
});
