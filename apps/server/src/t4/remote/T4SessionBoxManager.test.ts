// oxlint-disable effecttsgo/node-builtin-import -- temp dirs & files for live Session Box manager tests.
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import type * as NodeNet from "node:net";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeTimersPromises from "node:timers/promises";

import * as PlatformNodeCrypto from "@effect/platform-node/NodeCrypto";
import * as PlatformNodeServices from "@effect/platform-node/NodeServices";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import { pullRequestWatchTaskId } from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import { describe, expect, it, vi } from "@effect/vitest";
import {
  ORCHESTRATION_V2_WORKSPACE_PREPARATION_FAILURE_CODE,
  RunId,
  RuntimeRequestId,
  ThreadId,
} from "@t3tools/contracts";

import * as ServerConfig from "../../config.ts";
import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import * as ProviderSessionManager from "../../orchestration-v2/ProviderSessionManager.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as ServerSettings from "../../serverSettings.ts";
import { useLauncher } from "../launchProcess.testkit.ts";
import { RESTART_QUESTION_NOTE } from "../questionsAsMessages.ts";
import * as T4Jobs from "../T4Jobs.ts";
import * as T4Sql from "../T4Sql.ts";
import * as T4Store from "../T4Store.ts";
import { isSessionBoxThreadActive } from "../T4Threads.ts";
import {
  ensureSessionBoxKeyPair,
  isProjectOptedIn,
  loadSessionBoxConfig,
  type SessionBoxConfig,
} from "./sessionBoxConfig.ts";
import type { BoxFile } from "./sessionBoxFileSync.ts";
import { sendArtifact, sendFiles, sendPrivate, untilInTurn } from "./sessionBoxFiles.testkit.ts";
import { withCopySlot } from "./sessionBoxFileWrites.ts";
import * as T4SessionBoxManager from "./T4SessionBoxManager.ts";
import * as T4SessionBoxStore from "./T4SessionBoxStore.ts";
import {
  boxFile,
  startMockRelayConnectProxy,
  startMockSessionAgent,
  withoutBytes,
  type StartedMockSessionAgent,
} from "./SessionBoxMockAgent.testkit.ts";

interface RecordedAwsCall {
  readonly op: "launch" | "start" | "stop" | "restart" | "terminate" | "describe";
  readonly boxId: string;
  readonly instanceId?: string;
  readonly pricingMode?: string;
}

const BASE_TIME_MS = Date.parse("2026-12-29T12:00:00.000Z");

function makeFixture() {
  const tmp = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-mgr-"));
  const homeDir = NodePath.join(tmp, "home");
  const keyPath = NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem");
  const activeIndexPath = NodePath.join(homeDir, ".cache", "t4-devbox", "session-boxes.active");
  const legacyActivePath = NodePath.join(homeDir, ".cache", "t4-devbox", "active");
  const snapshotDir = NodePath.join(homeDir, ".cache", "t4-session-boxes", "snapshots");
  NodeFS.mkdirSync(NodePath.dirname(legacyActivePath), { recursive: true });
  NodeFS.writeFileSync(legacyActivePath, "legacy-devbox-line\n", "utf8");

  const pair = ensureSessionBoxKeyPair(keyPath);
  const awsCalls: Array<RecordedAwsCall> = [];
  const proxyRegisters: Array<{ readonly boxId: string; readonly ports: ReadonlyArray<number> }> =
    [];
  const proxyUnregisters: Array<string> = [];
  const agentByBoxId = new Map<string, StartedMockSessionAgent>();
  let defaultAgent: StartedMockSessionAgent | null = null;
  let instanceCounter = 0;

  const awsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
    launch: async (input) => {
      awsCalls.push({ op: "launch", boxId: input.boxId, pricingMode: input.pricingMode });
      instanceCounter += 1;
      const agent = agentByBoxId.get(input.boxId) ?? defaultAgent;
      return {
        instanceId: `i-launch-${instanceCounter}`,
        privateIp: "172.31.10.20",
        az: "us-west-2a",
        instanceType: "r8i.large",
        directEndpoint: agent?.url ?? null,
      };
    },
    start: async (input) => {
      awsCalls.push({ op: "start", boxId: input.boxId, instanceId: input.instanceId });
      const agent = agentByBoxId.get(input.boxId) ?? defaultAgent;
      return {
        instanceId: input.instanceId,
        privateIp: "172.31.10.20",
        directEndpoint: agent?.url ?? null,
      };
    },
    stop: async (input) => {
      awsCalls.push({ op: "stop", boxId: input.boxId, instanceId: input.instanceId });
    },
    terminate: async (input) => {
      awsCalls.push({ op: "terminate", boxId: input.boxId, instanceId: input.instanceId });
    },
    describe: async (input) => {
      awsCalls.push({ op: "describe", boxId: input.boxId, instanceId: input.instanceId });
      return { state: "running", privateIp: "172.31.10.20" };
    },
  };

  // What the relay holds in memory: port -> box and address.
  const proxyRoutes = new Map<number, { readonly boxId: string; readonly targetHost: string }>();
  const proxyRefuses = new Set<string>();
  const previewProxyDriver: T4SessionBoxManager.PreviewProxyDriver = {
    register: async (input) => {
      if (proxyRefuses.has(input.boxId)) throw new Error("HTTP 409");
      proxyRegisters.push({ boxId: input.boxId, ports: input.ports });
      for (const port of input.ports) {
        proxyRoutes.set(port, { boxId: input.boxId, targetHost: input.privateIp });
      }
    },
    unregister: async (input) => {
      proxyUnregisters.push(input.boxId);
      for (const [port, { boxId }] of proxyRoutes) {
        if (boxId === input.boxId) proxyRoutes.delete(port);
      }
    },
    listRoutes: async () => [...proxyRoutes].map(([port, route]) => ({ port, ...route })),
  };

  const baseConfig: SessionBoxConfig = {
    enabled: true,
    client: "usa-rs",
    projects: ["usa-rs"],
    relayProxyUrl: null,
    previewProxyUrl: "http://t4-relay-link-usa-rs:7052",
    relayIp: "172.31.0.5",
    idleMinutes: 10,
    deleteStoppedAfterHours: 4,
    snapshotRetentionDays: 30,
    maxRunning: 150,
    maxSnapshotBytes: 524_288_000,
    instanceType: "r8i.large",
    pricingMode: "spot-first",
    ed25519KeyPath: keyPath,
    snapshotDir,
    activeIndexPath,
    mockEndpoint: null,
    devboxBin: "/defaults/bin/devbox",
    devPortRange: { lo: 10400, hi: 10409 },
    mopePublicHost: "100.115.75.17",
    worktreesDir: "/t3/worktrees",
  };

  return {
    tmp,
    homeDir,
    keyPath,
    activeIndexPath,
    legacyActivePath,
    snapshotDir,
    pair,
    awsCalls,
    proxyRegisters,
    proxyUnregisters,
    proxyRoutes,
    proxyRefuses,
    agentByBoxId,
    setDefaultAgent: (agent: StartedMockSessionAgent) => {
      defaultAgent = agent;
    },
    awsDriver,
    previewProxyDriver,
    baseConfig,
    cleanup: () => NodeFS.rmSync(tmp, { recursive: true, force: true }),
  };
}

function makeBoxRow(
  overrides: Partial<T4SessionBoxStore.T4SessionBoxRow> & {
    readonly boxId: string;
    readonly threadId: string;
    readonly worktreePath: string;
    readonly state: T4SessionBoxStore.SessionBoxState;
    readonly lastActiveAt: string;
    readonly createdAt: string;
    readonly updatedAt: string;
  },
): T4SessionBoxStore.T4SessionBoxRow {
  return {
    projectId: "p-1",
    branch: "main",
    instanceId: null,
    privateIp: null,
    directEndpoint: null,
    az: null,
    instanceType: null,
    pricingMode: "spot-first",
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
    ...overrides,
  };
}

/** Answers for these shells as `ProjectionStore.listFailedThreadIds` does. */
const failedAmong =
  (shells: ReadonlyMap<string, { readonly status: string }>) =>
  (threadIds: ReadonlyArray<string>) =>
    Effect.succeed(threadIds.filter((threadId) => shells.get(threadId)?.status === "failed"));

function buildManagerLayer(
  fixture: ReturnType<typeof makeFixture>,
  overrides: {
    readonly config?: Partial<SessionBoxConfig>;
    readonly env?: NodeJS.ProcessEnv;
    readonly awsDriver?: T4SessionBoxManager.SessionBoxAwsDriver;
    readonly devboxJobDriver?: T4SessionBoxManager.SessionBoxDevboxJobDriver;
    readonly previewProxyDriver?: T4SessionBoxManager.PreviewProxyDriver;
    readonly clientDir?: string;
    readonly healthPollIntervalMs?: number;
    readonly healthTimeoutMs?: number;
    readonly runningHealthRecheckMs?: number;
    readonly answerTimeoutMs?: number;
    readonly maxArtifactsBundleBytes?: number;
    readonly maxPrivateBundleBytes?: number;
    readonly maxArtifactsRestoreBytes?: number;
    readonly maxBootstrapBodyBytes?: number;
    readonly homePullTimeoutMs?: number;
    readonly homePullBackoffMs?: number;
    readonly stopConcurrency?: number;
    readonly boxFiles?: T4SessionBoxManager.T4SessionBoxManagerOptions["boxFiles"];
    readonly sql?: typeof T4Sql.layerMemory;
  } = {},
) {
  const cfg: SessionBoxConfig = { ...fixture.baseConfig, ...overrides.config };
  const storeLayer = T4SessionBoxStore.layerWithOptions({
    activeIndexPath: cfg.activeIndexPath,
  }).pipe(Layer.provide(overrides.sql ?? T4Sql.layerMemory));
  return T4SessionBoxManager.layerWithOptions({
    config: () => cfg,
    env: {
      T4_SECRETS_DIR: NodePath.join(fixture.tmp, "missing-secrets"),
      T4_CLIENT_DIR: NodePath.join(fixture.tmp, "missing-client"),
      T4_DEFAULTS_DIR: NodePath.join(fixture.tmp, "missing-defaults"),
      ...overrides.env,
    },
    awsDriver: overrides.awsDriver ?? fixture.awsDriver,
    ...(overrides.devboxJobDriver !== undefined
      ? { devboxJobDriver: overrides.devboxJobDriver }
      : {}),
    previewProxyDriver: overrides.previewProxyDriver ?? fixture.previewProxyDriver,
    homeDir: fixture.homeDir,
    ...(overrides.clientDir !== undefined ? { clientDir: overrides.clientDir } : {}),
    healthPollIntervalMs: overrides.healthPollIntervalMs ?? 25,
    healthTimeoutMs: overrides.healthTimeoutMs ?? 5_000,
    ...(overrides.runningHealthRecheckMs !== undefined
      ? { runningHealthRecheckMs: overrides.runningHealthRecheckMs }
      : {}),
    ...(overrides.answerTimeoutMs !== undefined
      ? { answerTimeoutMs: overrides.answerTimeoutMs }
      : {}),
    ...(overrides.maxArtifactsBundleBytes !== undefined
      ? { maxArtifactsBundleBytes: overrides.maxArtifactsBundleBytes }
      : {}),
    ...(overrides.maxPrivateBundleBytes !== undefined
      ? { maxPrivateBundleBytes: overrides.maxPrivateBundleBytes }
      : {}),
    ...(overrides.maxArtifactsRestoreBytes !== undefined
      ? { maxArtifactsRestoreBytes: overrides.maxArtifactsRestoreBytes }
      : {}),
    ...(overrides.maxBootstrapBodyBytes !== undefined
      ? { maxBootstrapBodyBytes: overrides.maxBootstrapBodyBytes }
      : {}),
    ...(overrides.homePullTimeoutMs !== undefined
      ? { homePullTimeoutMs: overrides.homePullTimeoutMs }
      : {}),
    ...(overrides.homePullBackoffMs !== undefined
      ? { homePullBackoffMs: overrides.homePullBackoffMs }
      : {}),
    ...(overrides.boxFiles !== undefined ? { boxFiles: overrides.boxFiles } : {}),
    ...(overrides.stopConcurrency !== undefined
      ? { stopConcurrency: overrides.stopConcurrency }
      : {}),
    slotPollIntervalMs: 25,
    slotWaitTimeoutMs: 2_000,
  }).pipe(Layer.provideMerge(storeLayer));
}

const homeListPath = (f: ReturnType<typeof makeFixture>, boxId: string) =>
  NodePath.join(f.homeDir, ".cache/t4-session-boxes/home-files", `${boxId}.json.gz`);

/** Repeats `check` until it is true, for work the manager does in the background with real I/O. */
const eventually = <E, R>(check: Effect.Effect<boolean, E, R>) =>
  check.pipe(
    // oxlint-disable-next-line t3code/no-real-time-wait-in-tests -- gives real file and HTTP I/O a turn; nothing is timed.
    Effect.tap(() => Effect.promise(() => new Promise((resolve) => setImmediate(resolve)))),
    Effect.repeat({ until: (done) => done }),
  );

describe("t4 Session Box config, lifecycle, sync, ports & fail-closed reaper", () => {
  const { startedHere } = useLauncher();

  it("loads devbox.json sessionBoxes config + env overrides and keeps opt-in off by default", () => {
    const tmp = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-cfg-"));
    try {
      const devboxJson = NodePath.join(tmp, "devbox.json");
      NodeFS.writeFileSync(
        devboxJson,
        JSON.stringify({
          sessionBoxes: {
            projects: ["usa-rs"],
            idleMinutes: 12,
            deleteStoppedAfterHours: 6,
            relayProxyUrl: "http://t4-relay-link-usa-rs:7050",
          },
        }),
      );

      // Default (no devbox.json, no env): opt-in is OFF.
      const offCfg = loadSessionBoxConfig({
        HOME: tmp,
        T4_SESSION_BOX_DEVBOX_CONFIG: NodePath.join(tmp, "missing.json"),
      });
      expect(offCfg.enabled).toBe(false);
      expect(offCfg.maxSnapshotBytes).toBe(2_147_483_648);
      expect(
        isProjectOptedIn(offCfg, { id: "p1", title: "usa-rs", workspaceRoot: "/srv/Code/usa-rs" }),
      ).toBe(false);

      // devbox.json + env override (including T4_SESSION_PREVIEW_PORT_RANGE precedence over DEV_PORT_RANGE).
      const cfg = loadSessionBoxConfig({
        HOME: tmp,
        T4_SESSION_BOX_DEVBOX_CONFIG: devboxJson,
        T4_SESSION_BOX_IDLE_MINUTES: "10",
        T4_CLIENT: "usa-rs",
        DEV_PORT_RANGE: "10400-10599",
        T4_SESSION_PREVIEW_PORT_RANGE: "12000-12199",
      });
      expect(cfg.enabled).toBe(true);
      expect(cfg.idleMinutes).toBe(10);
      expect(cfg.deleteStoppedAfterHours).toBe(6);
      expect(cfg.previewProxyUrl).toBe("http://t4-relay-link-usa-rs:7052");
      expect(cfg.devPortRange).toEqual({ lo: 12000, hi: 12199 });
      expect(
        isProjectOptedIn(cfg, { id: "p1", title: "USA-RS", workspaceRoot: "/srv/Code/usa-rs" }),
      ).toBe(true);
      expect(
        isProjectOptedIn(cfg, { id: "p2", title: "other", workspaceRoot: "/srv/Code/other" }),
      ).toBe(false);

      // Falls back to DEV_PORT_RANGE when T4_SESSION_PREVIEW_PORT_RANGE is unset.
      const fallbackCfg = loadSessionBoxConfig({
        HOME: tmp,
        T4_SESSION_BOX_DEVBOX_CONFIG: devboxJson,
        DEV_PORT_RANGE: "10400-10599",
      });
      expect(fallbackCfg.devPortRange).toEqual({ lo: 10400, hi: 10599 });
    } finally {
      NodeFS.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it.effect(
    "mirrors active boxes to session-boxes.active atomically without touching legacy active",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-idx",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-idx"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const layer = buildManagerLayer(f);
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const now = "2026-12-29T10:00:00.000Z";
          yield* store.upsertBox({
            boxId: "box-idx",
            threadId: "t-1",
            projectId: "p-1",
            worktreePath: "/t3/worktrees/usa-6001",
            branch: "feat/usa-6001",
            instanceId: "i-1",
            privateIp: "172.31.1.1",
            directEndpoint: agent.url,
            az: "us-west-2a",
            instanceType: "r8i.large",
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
          expect(NodeFS.readFileSync(f.activeIndexPath, "utf8")).toBe(
            "/t3/worktrees/usa-6001\tbox-idx\trunning\n",
          );
          // Legacy `active` file MUST NEVER be modified!
          expect(NodeFS.readFileSync(f.legacyActivePath, "utf8")).toBe("legacy-devbox-line\n");

          // Path lookup resolves both exact worktree and subdirectories inside it.
          const sub = yield* store.findOwningBoxByPath("/t3/worktrees/usa-6001/backend/app");
          expect(sub?.boxId).toBe("box-idx");

          // Terminating removes the box from session-boxes.active.
          yield* store.updateBox("box-idx", {
            state: "terminated",
            terminatedAt: now,
            updatedAt: now,
          });
          expect(NodeFS.readFileSync(f.activeIndexPath, "utf8")).toBe("");
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect("keeps every change when box updates overlap, and the newest list in the index", () =>
    Effect.gen(function* () {
      const f = yield* Effect.acquireRelease(
        Effect.sync(() => makeFixture()),
        (fixture) => Effect.sync(() => fixture.cleanup()),
      );
      const now = "2026-12-31T10:00:00.000Z";
      const boxIds = Array.from({ length: 6 }, (_, index) => `box-${index}`);
      yield* Effect.gen(function* () {
        const store = yield* T4SessionBoxStore.T4SessionBoxStore;
        for (const boxId of boxIds) {
          yield* store.upsertBox(
            makeBoxRow({
              boxId,
              threadId: `t-${boxId}`,
              worktreePath: `/t3/worktrees/${boxId}`,
              state: "running",
              lastActiveAt: now,
              createdAt: now,
              updatedAt: now,
            }),
          );
        }
        yield* Effect.all(
          boxIds.flatMap((boxId) => [
            store.updateBox(boxId, { state: "stopped", updatedAt: now }),
            store.updateBox(boxId, { privateIp: "172.31.1.9", updatedAt: now }),
            store.updateBox(boxId, { preferredPortLo: 20_100, updatedAt: now }),
            store.syncActiveIndex(),
          ]),
          { concurrency: "unbounded" },
        );
        const rows = yield* store.listAll();
        expect(rows.map((row) => [row.state, row.privateIp, row.preferredPortLo])).toEqual(
          boxIds.map(() => ["stopped", "172.31.1.9", 20_100]),
        );
        expect(NodeFS.readFileSync(f.activeIndexPath, "utf8")).toBe(
          boxIds.map((boxId) => `/t3/worktrees/${boxId}\t${boxId}\tstopped\n`).join(""),
        );

        // A slow write of an older list must not land after a newer one.
        const started = Promise.withResolvers<void>();
        const slowDisk = Promise.withResolvers<void>();
        const rename = NodeFS.promises.rename;
        const renames = yield* Effect.acquireRelease(
          Effect.sync(() =>
            vi.spyOn(NodeFS.promises, "rename").mockImplementationOnce(async (from, to) => {
              started.resolve();
              await slowDisk.promise;
              await rename(from, to);
            }),
          ),
          (spy) => Effect.sync(() => spy.mockRestore()),
        );
        const older = yield* Effect.forkChild(
          store.updateBox("box-1", { state: "hibernated", updatedAt: now }),
        );
        yield* Effect.promise(() => started.promise);
        // A box that is only used waits for no file, or a server that stops waits for them all (AI-834).
        yield* store.updateBox("box-1", { lastActiveAt: now, updatedAt: now });
        const newer = yield* Effect.forkChild(store.deleteBox("box-0"));
        const queued = yield* Effect.forEach(Array.from({ length: 20 }), () =>
          Effect.forkChild(store.syncActiveIndex()),
        );
        // Room for the newer write to land first if nothing orders the two.
        yield* Effect.promise(
          // oxlint-disable-next-line t3code/no-real-time-wait-in-tests -- turns of the event loop for real file I/O; nothing is timed
          () => new Promise<void>((resolve) => setImmediate(resolve)),
        ).pipe(Effect.repeat({ times: 200 }));
        slowDisk.resolve();
        yield* Fiber.join(older);
        yield* Fiber.join(newer);
        yield* Effect.forEach(queued, Fiber.join);
        expect(NodeFS.readFileSync(f.activeIndexPath, "utf8")).not.toContain("box-0");
        // Everyone who queued behind the slow write shares the next one.
        expect(renames).toHaveBeenCalledTimes(2);
      }).pipe(
        Effect.provide(
          T4SessionBoxStore.layerWithOptions({ activeIndexPath: f.activeIndexPath }).pipe(
            // A real file: only there do other callers run between two statements.
            Layer.provide(T4Sql.layer),
            Layer.provide(ServerConfig.layerTest("/work", NodePath.join(f.tmp, "t3"))),
            Layer.provide(PlatformNodeServices.layer),
          ),
        ),
      );
    }),
  );

  it.effect(
    "broadcasts newer Codex auth.json monotonically across running boxes and detects mserv sign-outs",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agentA = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-a",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-a"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentB = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-b",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-b"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const codexRoot = NodePath.join(f.homeDir, ".codex");
        const fleetHome = NodePath.join(codexRoot, "t4-accounts", "homes", "fleet-1");
        const fleetFile = NodePath.join(codexRoot, "t4-accounts", "fleet.json");
        NodeFS.mkdirSync(fleetHome, { recursive: true });
        NodeFS.writeFileSync(
          fleetFile,
          JSON.stringify({ accounts: [{ key: "fleet-1", home: fleetHome }] }),
        );
        const initialAuth = JSON.stringify({
          tokens: { access_token: "tok-v1" },
          last_refresh: "2026-12-29T10:00:00.000Z",
        });
        NodeFS.writeFileSync(NodePath.join(fleetHome, "auth.json"), initialAuth, { mode: 0o600 });

        const layer = buildManagerLayer(f, {
          env: {
            T4_CODEX_SHARED_HOME: codexRoot,
            T4_CODEX_ACCOUNTS_FILE: fleetFile,
          },
        });

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const now = "2026-12-29T10:00:00.000Z";
          for (const [id, tid, agent] of [
            ["box-a", "thread-a", agentA],
            ["box-b", "thread-b", agentB],
          ] as const) {
            yield* store.upsertBox({
              boxId: id,
              threadId: tid,
              projectId: "p-1",
              worktreePath: `/t3/worktrees/${id}`,
              branch: "main",
              instanceId: `i-${id}`,
              privateIp: "172.31.1.2",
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
          }

          // The first pass after a start sends the current login to both running boxes.
          expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(2);
          for (const agent of [agentA, agentB]) {
            expect(agent.state.secretSyncs).toHaveLength(1);
            expect(agent.state.secretSyncs[0]?.codexAccounts?.["fleet-1"]?.authJson).toBe(
              initialAuth,
            );
          }

          // Box A sends strictly newer auth.json -> accepted and broadcast ONLY to Box B.
          const newerAuth = JSON.stringify({
            tokens: { access_token: "tok-v2" },
            last_refresh: "2026-12-29T10:05:00.000Z",
          });
          const resNewer = yield* mgr.syncCodexAuthFromBox({
            accountKey: "fleet-1",
            authJson: newerAuth,
            lastRefresh: "2026-12-29T10:05:00.000Z",
            boxId: "box-a",
          });
          expect(resNewer).toEqual({ ok: true, accepted: true, broadcastCount: 1 });
          expect(NodeFS.readFileSync(NodePath.join(fleetHome, "auth.json"), "utf8")).toBe(
            newerAuth,
          );
          expect(agentA.state.secretSyncs).toHaveLength(1);
          expect(agentB.state.secretSyncs).toHaveLength(2);
          expect(agentB.state.secretSyncs[1]?.codexAccounts?.["fleet-1"]?.authJson).toBe(newerAuth);

          // Box B sends older auth.json -> rejected monotonically, zero broadcasts.
          const olderAuth = JSON.stringify({
            tokens: { access_token: "tok-stale" },
            last_refresh: "2026-12-29T10:01:00.000Z",
          });
          const resOlder = yield* mgr.syncCodexAuthFromBox({
            accountKey: "fleet-1",
            authJson: olderAuth,
            lastRefresh: "2026-12-29T10:01:00.000Z",
            boxId: "box-b",
          });
          expect(resOlder).toEqual({ ok: true, accepted: false, broadcastCount: 0 });
          expect(NodeFS.readFileSync(NodePath.join(fleetHome, "auth.json"), "utf8")).toBe(
            newerAuth,
          );

          // Sign-out on mserv removes auth.json -> credential watcher broadcasts `authJson: null` to BOTH running boxes.
          NodeFS.unlinkSync(NodePath.join(fleetHome, "auth.json"));
          const signoutCount = yield* mgr.pollCredentialChangesAndBroadcast();
          expect(signoutCount).toBe(2);
          expect(agentA.state.secretSyncs.at(-1)?.codexAccounts?.["fleet-1"]?.authJson).toBeNull();
          expect(agentB.state.secretSyncs.at(-1)?.codexAccounts?.["fleet-1"]?.authJson).toBeNull();
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "performs concurrent-safe 3-way git merge-file & conflict append fallback on design-preferences.md",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agentA = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-a",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-ma"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentB = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-b",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-mb"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const prefRel = ".config/t4/design-preferences.md";
        const prefFull = NodePath.join(f.homeDir, prefRel);
        NodeFS.mkdirSync(NodePath.dirname(prefFull), { recursive: true });
        const baseText = "# Preferences\n\n## Colors\n- Neutral slate\n\n## Spacing\n- Compact\n";
        NodeFS.writeFileSync(prefFull, baseText, "utf8");
        const baseSha = NodeCrypto.createHash("sha256").update(baseText).digest("hex");

        const layer = buildManagerLayer(f);
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const now = "2026-12-29T10:00:00.000Z";
          // Register Box A + Box B as running.
          for (const [id, agent] of [
            ["box-a", agentA],
            ["box-b", agentB],
          ] as const) {
            yield* store.upsertBox({
              boxId: id,
              threadId: `t-${id}`,
              projectId: "p-1",
              worktreePath: `/t3/worktrees/${id}`,
              branch: "main",
              instanceId: `i-${id}`,
              privateIp: "172.31.1.2",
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
          }

          // Seed base revision cache by writing initial revision from box-a matching baseSha.
          const editA =
            "# Preferences\n\n## Colors\n- Neutral slate\n- Dark accent\n\n## Spacing\n- Compact\n";
          const resA = yield* mgr.syncSharedHomeFromBox({
            boxId: "box-a",
            relPath: prefRel,
            baseSha256: baseSha,
            contentB64: Buffer.from(editA, "utf8").toString("base64"),
          });
          expect(resA.ok).toBe(true);
          expect(resA.merged).toBe(false);

          // Box B edits Spacing section based on baseSha (concurrent!) -> merges cleanly with Box A's Colors edit!
          const editB =
            "# Preferences\n\n## Colors\n- Neutral slate\n\n## Spacing\n- Compact\n- 8px grid\n";
          const resB = yield* mgr.syncSharedHomeFromBox({
            boxId: "box-b",
            relPath: prefRel,
            baseSha256: baseSha,
            contentB64: Buffer.from(editB, "utf8").toString("base64"),
          });
          expect(resB.ok).toBe(true);
          expect(resB.merged).toBe(true);
          const merged = NodeFS.readFileSync(prefFull, "utf8");
          expect(merged).toContain("Dark accent");
          expect(merged).toContain("8px grid");

          // Rejects disallowed paths outside the 4 allowlisted shared-home paths.
          const refused = yield* Effect.result(
            mgr.syncSharedHomeFromBox({
              boxId: "box-a",
              relPath: ".ssh/authorized_keys",
              contentB64: Buffer.from("bad", "utf8").toString("base64"),
            }),
          );
          expect(refused._tag).toBe("Failure");
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "leases and releases authoritative contiguous preview ports, reusing preferredLo and avoiding local reservations",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const reservationsFile = NodePath.join(f.tmp, "reservations.json");
        // Local worktree already holds 10400-10401.
        NodeFS.writeFileSync(reservationsFile, JSON.stringify({ wt1: [10400, 10401] }));

        const layer = buildManagerLayer(f, {
          env: { T4_PREVIEW_PORTS_RESERVATIONS_FILE: reservationsFile },
        });

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const now = "2026-12-29T10:00:00.000Z";
          yield* store.upsertBox({
            boxId: "box-p1",
            threadId: "t-p1",
            projectId: "p-1",
            worktreePath: "/t3/worktrees/p1",
            branch: "main",
            instanceId: "i-p1",
            privateIp: "172.31.1.11",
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

          // Skips locally reserved 10400-10401 and leases 10402-10403.
          const lease1 = yield* mgr.leasePreviewPorts({ boxId: "box-p1", threadId: "t-p1" });
          expect(lease1).toEqual({ ok: true, lo: 10402, hi: 10403, range: "10402-10403" });
          expect(f.proxyRegisters).toEqual([{ boxId: "box-p1", ports: [10402, 10403] }]);

          // Second box gets next contiguous pair 10404-10405.
          const lease2 = yield* mgr.leasePreviewPorts({ boxId: "box-p2", threadId: "t-p2" });
          expect(lease2).toEqual({ ok: true, lo: 10404, hi: 10405, range: "10404-10405" });

          // Releasing box-p1 frees 10402-10403 and unregisters with preview-proxy.
          const rel = yield* mgr.releasePreviewPorts("box-p1");
          expect(rel).toEqual({ ok: true, released: 1 });
          expect(f.proxyUnregisters).toEqual(["box-p1"]);

          // On wake, box-p1 re-leases its remembered preferred_port_lo (10402-10403)!
          const leaseAgain = yield* mgr.leasePreviewPorts({ boxId: "box-p1", threadId: "t-p1" });
          expect(leaseAgain).toEqual({ ok: true, lo: 10402, hi: 10403, range: "10402-10403" });
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "enforces fail-closed 4-state reap: 413 snapshot_too_large & stale/corrupt snapshots NEVER delete EBS",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agentOk = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-ok",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-ok"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentHuge = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-huge",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-huge"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        agentHuge.state.snapshotTooLarge = true;

        const layer = buildManagerLayer(f);
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const t0 = Date.parse("2026-12-29T10:00:00.000Z");
          const iso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));

          for (const [id, agent] of [
            ["box-ok", agentOk],
            ["box-huge", agentHuge],
          ] as const) {
            yield* store.upsertBox({
              boxId: id,
              threadId: `thread-${id}`,
              projectId: "p-1",
              worktreePath: `/t3/worktrees/${id}`,
              branch: "main",
              instanceId: `i-${id}`,
              privateIp: "172.31.1.5",
              directEndpoint: agent.url,
              az: null,
              instanceType: null,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: iso(t0),
              stoppedAt: null,
              hibernatedAt: null,
              terminatedAt: null,
              snapshotPath: null,
              snapshotSha256: null,
              snapshotCreatedAt: null,
              cachedGitStatusJson: null,
              preferredPortLo: null,
              error: null,
              createdAt: iso(t0),
              updatedAt: iso(t0),
            });
          }

          // State 1 -> State 2 after +15m idle (> 10m).
          const r1 = yield* mgr.reap({ nowMs: t0 + 15 * 60_000 });
          expect(r1.stopped).toContain("box-ok");
          expect(r1.stopped).toContain("box-huge");

          const okAfterStop = yield* store.getByBoxId("box-ok");
          const hugeAfterStop = yield* store.getByBoxId("box-huge");
          expect(okAfterStop?.state).toBe("stopped");
          expect(okAfterStop?.snapshotPath).not.toBeNull();
          expect(okAfterStop?.snapshotSha256).not.toBeNull();
          expect(hugeAfterStop?.state).toBe("stopped");
          expect(hugeAfterStop?.error).toContain("snapshot_too_large");

          // Also insert a stopped box with a STALE snapshot (snapshotCreatedAt < lastActiveAt).
          const staleSnapPath = NodePath.join(f.snapshotDir, "box-stale.tar.zst");
          NodeFS.mkdirSync(f.snapshotDir, { recursive: true });
          NodeFS.writeFileSync(staleSnapPath, "old-bytes");
          yield* store.upsertBox({
            boxId: "box-stale",
            threadId: "thread-stale",
            projectId: "p-1",
            worktreePath: "/t3/worktrees/box-stale",
            branch: "main",
            instanceId: "i-stale",
            privateIp: "172.31.1.9",
            directEndpoint: null,
            az: null,
            instanceType: null,
            pricingMode: "spot-first",
            state: "stopped",
            lastActiveAt: iso(t0 + 10 * 60_000),
            stoppedAt: iso(t0 + 15 * 60_000),
            hibernatedAt: null,
            terminatedAt: null,
            snapshotPath: staleSnapPath,
            snapshotSha256: NodeCrypto.createHash("sha256").update("old-bytes").digest("hex"),
            snapshotCreatedAt: iso(t0 + 5 * 60_000), // STALE!
            cachedGitStatusJson: null,
            preferredPortLo: null,
            error: null,
            createdAt: iso(t0),
            updatedAt: iso(t0 + 15 * 60_000),
          });

          // Force stoppedAt on box-ok & box-huge to 5h ago so State 2 -> State 3 triggers.
          const fiveHoursAgo = iso(t0 - 5 * 3_600_000);
          const nowT2 = t0 + 5 * 3_600_000;
          yield* store.updateBox("box-ok", {
            stoppedAt: fiveHoursAgo,
            snapshotCreatedAt: iso(t0 + 15 * 60_000),
            updatedAt: fiveHoursAgo,
          });
          yield* store.updateBox("box-huge", { stoppedAt: fiveHoursAgo, updatedAt: fiveHoursAgo });

          const r2 = yield* mgr.reap({ nowMs: nowT2 });
          // box-ok verified snapshot -> Hibernated (EBS terminated).
          expect(r2.hibernated).toEqual(["box-ok"]);
          // box-huge (413) & box-stale (stale snapshot) -> REFUSED! Stay Stopped!
          expect(r2.skipped).toEqual(
            expect.arrayContaining([
              { boxId: "box-huge", reason: "snapshot_too_large" },
              { boxId: "box-stale", reason: "stale_snapshot" },
            ]),
          );
          expect((yield* store.getByBoxId("box-ok"))?.state).toBe("hibernated");
          expect((yield* store.getByBoxId("box-huge"))?.state).toBe("stopped");
          expect((yield* store.getByBoxId("box-stale"))?.state).toBe("stopped");
          expect(f.awsCalls.filter((c) => c.op === "terminate").map((c) => c.boxId)).toEqual([
            "box-ok",
          ]);

          // State 4 terminate + 30-day snapshot pruning.
          yield* mgr.terminateBox("box-ok");
          const okSnapPath = (yield* store.getByBoxId("box-ok"))?.snapshotPath;
          expect(okSnapPath).not.toBeNull();
          expect(NodeFS.existsSync(okSnapPath!)).toBe(true);
          expect(NodeFS.existsSync(homeListPath(f, "box-ok"))).toBe(true);
          const nowMs = yield* Clock.currentTimeMillis;
          const r3 = yield* mgr.reap({ nowMs: nowMs + 31 * 24 * 3_600_000 });
          expect(r3.prunedSnapshots).toBe(1);
          expect(NodeFS.existsSync(okSnapPath!)).toBe(false);
          expect(NodeFS.existsSync(homeListPath(f, "box-ok"))).toBe(false);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "collects remote /tmp and worktree-embedded card images via /media/collect and stages inbound attachments",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-media",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-media"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const durableDir = NodePath.join(f.tmp, "durable-images");
        const layer = buildManagerLayer(f, {
          env: { T4_DURABLE_IMAGES_DIR: durableDir },
        });

        // Seed remote /tmp and worktree images on the mock box.
        const tmpShot = NodePath.join(agent.state.fsRoot, "tmp", "shot.png");
        const wtChart = NodePath.join(agent.state.fsRoot, "t3", "worktrees", "m1", "out.png");
        NodeFS.mkdirSync(NodePath.dirname(tmpShot), { recursive: true });
        NodeFS.mkdirSync(NodePath.dirname(wtChart), { recursive: true });
        NodeFS.writeFileSync(tmpShot, Buffer.from("png-bytes-tmp"));
        NodeFS.writeFileSync(wtChart, Buffer.from("png-bytes-worktree"));

        // Seed inbound local attachment on mserv.
        const localAttach = NodePath.join(f.tmp, "inbound-spec.pdf");
        NodeFS.writeFileSync(localAttach, "pdf-payload");

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const now = "2026-12-29T10:00:00.000Z";
          yield* store.upsertBox({
            boxId: "box-media",
            threadId: "thread-media",
            projectId: "p-1",
            worktreePath: "/t3/worktrees/m1",
            branch: "main",
            instanceId: "i-m",
            privateIp: "172.31.1.7",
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

          // Inbound attachment staging.
          const staged = yield* mgr.stageInboundAttachments("thread-media", [localAttach]);
          const remotePath = staged.get(localAttach);
          expect(remotePath).toBe("/tmp/t3-attachments/box-media/inbound-spec.pdf");
          const readBack = yield* mgr.fsRead((yield* store.getByBoxId("box-media"))!, {
            path: remotePath!,
          });
          expect(readBack?.bytes.toString("utf8")).toBe("pdf-payload");

          // Outbound card media collect (/tmp + worktree-embedded image rewritten into durableDir).
          const markdown =
            "Check ![tmp](/tmp/shot.png) and ![chart](/t3/worktrees/m1/out.png) done.";
          const rewritten = yield* mgr.collectAndPersistRemoteMedia("thread-media", markdown);
          expect(rewritten).not.toContain("/tmp/shot.png");
          expect(rewritten).not.toContain("/t3/worktrees/m1/out.png");
          expect(rewritten).toContain(durableDir);
          const files = NodeFS.readdirSync(durableDir);
          expect(files.some((n) => n.endsWith("-shot.png"))).toBe(true);
          expect(files.some((n) => n.endsWith("-out.png"))).toBe(true);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "refcounts attached child threads on shared worktrees and enforces maxRunning via idle sweep",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agent1 = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-parent",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-p"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agent2 = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-new",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-n"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-parent", agent1);
        f.agentByBoxId.set("box-new", agent2);
        f.setDefaultAgent(agent2);

        const layer = buildManagerLayer(f, { config: { maxRunning: 1, idleMinutes: 10 } });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowMs = yield* Clock.currentTimeMillis;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(nowMs));
          const oldIso = DateTime.formatIso(DateTime.makeUnsafe(nowMs - 30 * 60_000));
          yield* store.upsertBox({
            boxId: "box-parent",
            threadId: "t-parent",
            projectId: "p-1",
            worktreePath: "/t3/worktrees/shared-wt",
            branch: "feat/shared",
            instanceId: "i-parent",
            privateIp: "172.31.1.20",
            directEndpoint: agent1.url,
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

          // Child thread attaches to parent's worktree -> resolves parent box & prevents idle stop while active!
          const attached = yield* mgr.attachThreadToWorktree({
            threadId: "t-child",
            worktreePath: "/t3/worktrees/shared-wt",
          });
          expect(attached?.boxId).toBe("box-parent");
          expect((yield* mgr.getBoxForThread("t-child"))?.boxId).toBe("box-parent");

          const reapWhileChildBusy = yield* mgr.reap({
            isThreadActive: (tid) => Effect.succeed(tid === "t-child"),
          });
          expect(reapWhileChildBusy.stopped).toEqual([]);
          expect(reapWhileChildBusy.skipped).toContainEqual({
            boxId: "box-parent",
            reason: "child_thread_active",
          });

          // Detach child -> now box-parent is idle; provisioning a new box at maxRunning=1 triggers
          // an idle sweep that stops box-parent and lets the new box boot cleanly!
          yield* mgr.detachThread("t-child");
          const ready = yield* mgr.ensureBoxReady("box-new").pipe(
            Effect.catch(() =>
              store
                .upsertBox({
                  boxId: "box-new",
                  threadId: "t-new",
                  projectId: "p-1",
                  worktreePath: "/t3/worktrees/new-wt",
                  branch: "feat/new",
                  instanceId: null,
                  privateIp: null,
                  directEndpoint: agent2.url,
                  az: null,
                  instanceType: null,
                  pricingMode: "spot-first",
                  state: "provisioning",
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
                })
                .pipe(Effect.andThen(mgr.ensureBoxReady("box-new"))),
            ),
          );
          expect(ready.box.state).toBe("running");
          expect((yield* store.getByBoxId("box-parent"))?.state).toBe("stopped");
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "wakes a hibernation-eligible stopped box at maxRunning cap without deadlocking reap",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agentIdle = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-idle",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-idle"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentStopped = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-old-stopped",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-old-stopped"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-idle", agentIdle);
        f.agentByBoxId.set("box-old-stopped", agentStopped);

        NodeFS.mkdirSync(f.snapshotDir, { recursive: true });
        const snapPath = NodePath.join(f.snapshotDir, "box-old-stopped.tar.zst");
        const snapBytes = Buffer.from("fresh-valid-snapshot", "utf8");
        NodeFS.writeFileSync(snapPath, snapBytes);
        const snapSha = NodeCrypto.createHash("sha256").update(snapBytes).digest("hex");

        const layer = buildManagerLayer(f, {
          config: { maxRunning: 1, idleMinutes: 10, deleteStoppedAfterHours: 4 },
        });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowMs = yield* Clock.currentTimeMillis;
          const iso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-idle",
              threadId: "t-idle",
              worktreePath: "/t3/worktrees/idle",
              instanceId: "i-idle",
              privateIp: "172.31.1.10",
              directEndpoint: agentIdle.url,
              state: "running",
              lastActiveAt: iso(nowMs - 20 * 60_000),
              createdAt: iso(nowMs - 60 * 60_000),
              updatedAt: iso(nowMs - 20 * 60_000),
            }),
          );
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-old-stopped",
              threadId: "t-old-stopped",
              worktreePath: "/t3/worktrees/old-stopped",
              instanceId: "i-old-stopped",
              privateIp: "172.31.1.11",
              directEndpoint: agentStopped.url,
              state: "stopped",
              lastActiveAt: iso(nowMs - 6 * 3_600_000),
              stoppedAt: iso(nowMs - 5 * 3_600_000),
              snapshotPath: snapPath,
              snapshotSha256: snapSha,
              snapshotCreatedAt: iso(nowMs - 5 * 3_600_000),
              createdAt: iso(nowMs - 7 * 3_600_000),
              updatedAt: iso(nowMs - 5 * 3_600_000),
            }),
          );

          const ready = yield* mgr.ensureBoxReady("box-old-stopped");
          expect(ready.box.boxId).toBe("box-old-stopped");
          expect(ready.box.state).toBe("running");
          expect((yield* store.getByBoxId("box-old-stopped"))?.state).toBe("running");
          expect((yield* store.getByBoxId("box-idle"))?.state).toBe("stopped");
          expect(f.awsCalls.filter((c) => c.op === "stop").map((c) => c.boxId)).toEqual([
            "box-idle",
          ]);
          expect(f.awsCalls.filter((c) => c.op === "start").map((c) => c.boxId)).toEqual([
            "box-old-stopped",
          ]);
          expect(f.awsCalls.filter((c) => c.op === "terminate")).toEqual([]);

          const followUpReap = yield* mgr.reap();
          expect(followUpReap.ok).toBe(true);
          expect(followUpReap.stopped).toEqual([]);
          expect(followUpReap.hibernated).toEqual([]);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "aborts non-forced stopBox on activity during snapshot export and blocks ensureBoxReady until stopping clears",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );

        let markExportEntered!: () => void;
        const exportEntered = new Promise<void>((resolve) => {
          markExportEntered = resolve;
        });
        let releaseExport!: () => void;
        const exportGate = new Promise<void>((resolve) => {
          releaseExport = resolve;
        });

        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-race",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-race"),
              onBeforeSnapshotExport: async () => {
                markExportEntered();
                await exportGate;
              },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        yield* Effect.addFinalizer(() => Effect.sync(() => releaseExport()));
        f.agentByBoxId.set("box-race", agent);

        const layer = buildManagerLayer(f);
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowMs = yield* Clock.currentTimeMillis;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(nowMs));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-race",
              threadId: "t-race",
              worktreePath: "/t3/worktrees/race",
              instanceId: "i-race",
              privateIp: "172.31.1.22",
              directEndpoint: agent.url,
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          const stopFiber = yield* Effect.forkChild(mgr.stopBox("box-race"));
          yield* Effect.promise(() => exportEntered);

          const ensureFiber = yield* Effect.forkChild(mgr.ensureBoxReady("box-race"), {
            startImmediately: true,
          });
          for (let i = 0; i < 5; i++) {
            yield* Effect.yieldNow;
          }
          expect(ensureFiber.pollUnsafe()).toBeUndefined();

          const stopOutcome = yield* mgr.withActiveRef(
            "box-race",
            Effect.gen(function* () {
              yield* TestClock.adjust("1 minute");
              yield* mgr.touchActivity("box-race");
              releaseExport();
              return yield* Fiber.join(stopFiber);
            }),
          );

          expect(stopOutcome).toEqual({ ok: false, reason: "activity_during_export" });
          expect(f.awsCalls.filter((c) => c.op === "stop")).toEqual([]);

          const ready = yield* Fiber.join(ensureFiber);
          expect(ready.box.boxId).toBe("box-race");
          expect(ready.box.state).toBe("running");
          expect((yield* store.getByBoxId("box-race"))?.state).toBe("running");
          expect(agent.state.snapshotExports).toHaveLength(1);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "recovers provisioning boxes fail-closed across pending, stopping, unknown, and throwing describe states",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agentPending = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-prov-pending",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-prov-pending"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentStopping = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-prov-stopping",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-prov-stopping"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-prov-pending", agentPending);
        f.agentByBoxId.set("box-prov-stopping", agentStopping);

        const describeStates = new Map<string, string | Error>([
          ["box-prov-pending", "pending"],
          ["box-prov-stopping", "stopping"],
          ["box-prov-unknown", "unknown"],
          ["box-prov-throw", new Error("ec2 describe throttled")],
        ]);

        const customAwsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          ...f.awsDriver,
          describe: async (input) => {
            f.awsCalls.push({ op: "describe", boxId: input.boxId, instanceId: input.instanceId });
            const outcome = describeStates.get(input.boxId);
            if (outcome instanceof Error) throw outcome;
            return { state: outcome ?? "unknown", privateIp: "172.31.10.20" };
          },
        };

        const layer = buildManagerLayer(f, { awsDriver: customAwsDriver });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          for (const [boxId, endpoint] of [
            ["box-prov-pending", agentPending.url],
            ["box-prov-stopping", agentStopping.url],
            ["box-prov-unknown", null],
            ["box-prov-throw", null],
          ] as const) {
            yield* store.upsertBox(
              makeBoxRow({
                boxId,
                threadId: `t-${boxId}`,
                worktreePath: `/t3/worktrees/${boxId}`,
                instanceId: "i-existing",
                privateIp: "172.31.10.20",
                directEndpoint: endpoint,
                state: "provisioning",
                lastActiveAt: nowIso,
                createdAt: nowIso,
                updatedAt: nowIso,
              }),
            );
          }

          const readyPending = yield* mgr.ensureBoxReady("box-prov-pending");
          expect(readyPending.box.state).toBe("running");
          expect(readyPending.box.instanceId).toBe("i-existing");
          const pendingCalls = f.awsCalls.filter((c) => c.boxId === "box-prov-pending");
          expect(pendingCalls.filter((c) => c.op === "start")).toEqual([
            { op: "start", boxId: "box-prov-pending", instanceId: "i-existing" },
          ]);
          expect(pendingCalls.filter((c) => c.op === "terminate" || c.op === "launch")).toEqual([]);

          const readyStopping = yield* mgr.ensureBoxReady("box-prov-stopping");
          expect(readyStopping.box.state).toBe("running");
          expect(readyStopping.box.instanceId).toBe("i-existing");
          const stoppingCalls = f.awsCalls.filter((c) => c.boxId === "box-prov-stopping");
          expect(stoppingCalls.filter((c) => c.op === "start")).toEqual([
            { op: "start", boxId: "box-prov-stopping", instanceId: "i-existing" },
          ]);
          expect(stoppingCalls.filter((c) => c.op === "terminate" || c.op === "launch")).toEqual(
            [],
          );

          const unknownRes = yield* Effect.result(mgr.ensureBoxReady("box-prov-unknown"));
          expect(unknownRes._tag).toBe("Failure");
          if (unknownRes._tag === "Failure") {
            expect(unknownRes.failure).toBeInstanceOf(T4SessionBoxManager.T4SessionBoxError);
            expect(unknownRes.failure.operation).toBe("describe");
          }
          const unknownRow = yield* store.getByBoxId("box-prov-unknown");
          expect(unknownRow?.instanceId).toBe("i-existing");
          expect(unknownRow?.state).toBe("provisioning");
          expect(
            f.awsCalls.filter(
              (c) =>
                c.boxId === "box-prov-unknown" &&
                (c.op === "terminate" || c.op === "launch" || c.op === "start"),
            ),
          ).toEqual([]);

          const throwRes = yield* Effect.result(mgr.ensureBoxReady("box-prov-throw"));
          expect(throwRes._tag).toBe("Failure");
          if (throwRes._tag === "Failure") {
            expect(throwRes.failure).toBeInstanceOf(T4SessionBoxManager.T4SessionBoxError);
            expect(throwRes.failure.operation).toBe("describe");
            expect(throwRes.failure.reason).toContain("ec2 describe throttled");
          }
          const throwRow = yield* store.getByBoxId("box-prov-throw");
          expect(throwRow?.instanceId).toBe("i-existing");
          expect(throwRow?.state).toBe("provisioning");
          expect(
            f.awsCalls.filter(
              (c) =>
                c.boxId === "box-prov-throw" &&
                (c.op === "terminate" || c.op === "launch" || c.op === "start"),
            ),
          ).toEqual([]);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "refuses terminateBox EBS deletion on 413 snapshot_too_large, stops box, releases ports, and stays fail-closed on retry",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-413",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-413"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        agent.state.snapshotTooLarge = true;

        const layer = buildManagerLayer(f);
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-413",
              threadId: "t-413",
              worktreePath: "/t3/worktrees/box-413",
              instanceId: "i-413",
              privateIp: "172.31.1.41",
              directEndpoint: agent.url,
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          const leased = yield* mgr.leasePreviewPorts({ boxId: "box-413", threadId: "t-413" });
          expect(leased.ok).toBe(true);
          expect(yield* store.listPreviewPorts()).toHaveLength(1);

          const first = yield* mgr.terminateBox("box-413");
          expect(first).toEqual({ ok: false, reason: "snapshot_too_large" });
          expect(f.awsCalls.filter((c) => c.op === "stop")).toEqual([
            { op: "stop", boxId: "box-413", instanceId: "i-413" },
          ]);
          expect(f.awsCalls.filter((c) => c.op === "terminate")).toEqual([]);
          expect(yield* store.listPreviewPorts()).toEqual([]);
          expect(f.proxyUnregisters).toEqual(["box-413"]);

          const afterFirst = yield* store.getByBoxId("box-413");
          expect(afterFirst?.state).toBe("stopped");
          expect(afterFirst?.instanceId).toBe("i-413");
          expect(afterFirst?.error).toContain("snapshot_too_large");

          const second = yield* mgr.terminateBox("box-413");
          expect(second).toEqual({ ok: false, reason: "snapshot_too_large" });
          expect(f.awsCalls.filter((c) => c.op === "terminate")).toEqual([]);
          expect((yield* store.getByBoxId("box-413"))?.state).toBe("stopped");
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "persists session metadata in SQLite across manager restart and forwards normalized fields to /snapshot/export",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-meta",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-meta"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );

        const storeLayer = T4SessionBoxStore.layerWithOptions({
          activeIndexPath: f.baseConfig.activeIndexPath,
        }).pipe(Layer.provide(T4Sql.layerMemory));

        const makeMgrLayer = () =>
          T4SessionBoxManager.layerWithOptions({
            config: () => f.baseConfig,
            env: {},
            awsDriver: f.awsDriver,
            previewProxyDriver: f.previewProxyDriver,
            homeDir: f.homeDir,
            healthPollIntervalMs: 25,
            healthTimeoutMs: 5_000,
          });

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-meta",
              threadId: "thread-meta",
              worktreePath: "/t3/worktrees/usa-7700",
              attachedThreadsJson: JSON.stringify([
                "helper-claude",
                "helper-closed",
                "helper-codex",
              ]),
              instanceId: "i-meta",
              privateIp: "172.31.1.55",
              directEndpoint: agent.url,
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          yield* Effect.gen(function* () {
            const mgr1 = yield* T4SessionBoxManager.T4SessionBoxManager;
            yield* mgr1.setSessionMetadata("thread-meta", {
              provider: "claudeAgent",
              nativeSessionId: "sess-persist-1",
              antigravityProfileDir: "/agy/prof",
            });
          }).pipe(Effect.provide(makeMgrLayer()));

          // Fresh manager instance over the same SQLite store starts with empty in-memory maps.
          yield* Effect.gen(function* () {
            const mgr2 = yield* T4SessionBoxManager.T4SessionBoxManager;
            // t4 fork (AI-914): the box's open helpers, last used first.
            mgr2.setConversationReader(({ threadId, worktreePath }) =>
              Effect.succeed(
                threadId === "thread-meta" && worktreePath === "/t3/worktrees/usa-7700"
                  ? (["claudeAgent", "codex"] as const).map((driver, index) => ({
                      driver,
                      nativeSessionId: `native-helper-${driver}`,
                      antigravityProfileDir: null,
                      usedAtMs: index,
                    }))
                  : [],
              ),
            );
            const res = yield* mgr2.stopBox("box-meta", { force: true });
            expect(res).toEqual({ ok: true });
          }).pipe(Effect.provide(makeMgrLayer()));

          expect(agent.state.snapshotExports).toEqual([
            {
              worktreePath: "/t3/worktrees/usa-7700",
              threadId: "thread-meta",
              provider: "claude",
              nativeSessionId: "sess-persist-1",
              claudeProjectSlug: "-t3-worktrees-usa-7700",
              antigravityProfileDir: "/agy/prof",
              helperConversations: [
                {
                  provider: "codex",
                  nativeSessionId: "native-helper-codex",
                  antigravityProfileDir: null,
                },
                {
                  provider: "claude",
                  nativeSessionId: "native-helper-claudeAgent",
                  antigravityProfileDir: null,
                },
              ],
              maxBytes: f.baseConfig.maxSnapshotBytes,
            },
          ]);
        }).pipe(Effect.provide(storeLayer));
      }),
  );

  it.effect(
    "invokes exact devbox CLI flags for all 6 AWS commands without --json and registers per-port preview-proxy routes",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const logPath = NodePath.join(f.tmp, "devbox-argv.jsonl");
        const mockDevboxBin = NodePath.join(f.tmp, "mock-devbox.cjs");
        const mockScript = `#!/usr/bin/env node
const fs = require("node:fs");
const args = process.argv.slice(2);
fs.appendFileSync(${JSON.stringify(logPath)}, JSON.stringify(args) + "\\n", "utf8");
const op = args[1];
if (op === "launch") {
  process.stdout.write(JSON.stringify({ instanceId: "i-cli-1", privateIp: "172.31.22.33", az: "us-west-2a", instanceType: "r8i.large" }));
} else if (op === "start") {
  process.stdout.write(JSON.stringify({ instanceId: "i-cli-1", privateIp: "172.31.22.34", az: "us-west-2a" }));
} else if (op === "describe") {
  process.stdout.write(JSON.stringify({ state: "running", privateIp: "172.31.22.34" }));
} else if (op === "gc") {
  process.stdout.write(JSON.stringify({ cleaned: 2 }));
} else {
  process.stdout.write(JSON.stringify({ ok: true }));
}
`;
        NodeFS.writeFileSync(mockDevboxBin, mockScript, { mode: 0o755 });
        NodeFS.chmodSync(mockDevboxBin, 0o755);

        const cfg: SessionBoxConfig = {
          ...f.baseConfig,
          mockEndpoint: null,
          devboxBin: mockDevboxBin,
          sgId: "sg-0123456789abcdef0",
        };
        const driver = T4SessionBoxManager.createDefaultAwsDriver(() => cfg);

        const launched = yield* Effect.promise(() =>
          driver.launch({
            boxId: "box-cli",
            threadId: "t-cli",
            repo: "usa-rs",
            client: "usa-rs",
            projectId: "p-1",
            worktreePath: "/t3/worktrees/cli",
            branch: "main",
            pricingMode: "spot-first",
            instanceType: "r8i.large",
            relayIp: "172.31.0.5",
            publicKeyB64: f.pair.publicKeyB64,
            ed25519PubFile: f.pair.publicKeyPath,
          }),
        );
        expect(launched).toEqual({
          instanceId: "i-cli-1",
          privateIp: "172.31.22.33",
          az: "us-west-2a",
          instanceType: "r8i.large",
          directEndpoint: null,
        });

        const started = yield* Effect.promise(() =>
          driver.start({ boxId: "box-cli", instanceId: "i-cli-1" }),
        );
        expect(started).toEqual({
          instanceId: "i-cli-1",
          privateIp: "172.31.22.34",
          az: "us-west-2a",
          directEndpoint: null,
        });

        yield* Effect.promise(() => driver.stop({ boxId: "box-cli", instanceId: "i-cli-1" }));
        yield* Effect.promise(() => driver.terminate({ boxId: "box-cli", instanceId: "i-cli-1" }));

        const described = yield* Effect.promise(() =>
          driver.describe({ boxId: "box-cli", instanceId: "i-cli-1" }),
        );
        expect(described).toEqual({ state: "running", privateIp: "172.31.22.34" });

        const gcRes = yield* Effect.promise(() =>
          driver.gc!({ knownInstanceIds: ["i-cli-1", "i-cli-2"], ttlHours: 6 }),
        );
        expect(gcRes).toEqual({ cleaned: 2 });
        expect(startedHere(mockDevboxBin)).toEqual([]);

        const loggedArgvs = NodeFS.readFileSync(logPath, "utf8")
          .trim()
          .split("\n")
          .map((line) => JSON.parse(line) as Array<string>);
        expect(loggedArgvs).toHaveLength(6);
        for (const argv of loggedArgvs) {
          expect(argv).not.toContain("--json");
        }
        expect(loggedArgvs[0]).toEqual([
          "session-box-aws",
          "launch",
          "--box-id",
          "box-cli",
          "--thread-id",
          "t-cli",
          "--repo",
          "usa-rs",
          "--relay-ip",
          "172.31.0.5",
          "--ed25519-pub-file",
          f.pair.publicKeyPath,
          "--sg-id",
          "sg-0123456789abcdef0",
          "--pricing",
          "spot-first",
          "--instance-type",
          "r8i.large",
          "--mope-public-host",
          "100.115.75.17",
        ]);
        expect(loggedArgvs[1]).toEqual(["session-box-aws", "start", "--instance-id", "i-cli-1"]);
        expect(loggedArgvs[2]).toEqual(["session-box-aws", "stop", "--instance-id", "i-cli-1"]);
        expect(loggedArgvs[3]).toEqual([
          "session-box-aws",
          "terminate",
          "--instance-id",
          "i-cli-1",
        ]);
        expect(loggedArgvs[4]).toEqual(["session-box-aws", "describe", "--instance-id", "i-cli-1"]);
        expect(loggedArgvs[5]).toEqual([
          "session-box-aws",
          "gc",
          "--known-ids",
          JSON.stringify(["i-cli-1", "i-cli-2"]),
          "--ttl-hours",
          "6",
        ]);

        const proxyRequests: Array<{
          readonly method: string | undefined;
          readonly path: string | undefined;
          readonly body: unknown;
        }> = [];
        const proxyServer = yield* Effect.acquireRelease(
          Effect.promise(async () => {
            const server = NodeHttp.createServer((req, res) => {
              const chunks: Array<Buffer> = [];
              req.on("data", (chunk: Buffer) => chunks.push(chunk));
              req.on("end", () => {
                proxyRequests.push({
                  method: req.method,
                  path: req.url,
                  body: JSON.parse(Buffer.concat(chunks).toString("utf8")),
                });
                res.writeHead(200, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ ok: true }));
              });
            });
            await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
            const addr = server.address() as NodeNet.AddressInfo;
            return {
              url: `http://127.0.0.1:${addr.port}`,
              close: async () => {
                server.closeAllConnections();
                await new Promise<void>((resolve) => server.close(() => resolve()));
              },
            };
          }),
          (started) => Effect.promise(() => started.close()),
        );

        yield* Effect.promise(() =>
          T4SessionBoxManager.defaultPreviewProxyDriver.register({
            previewProxyUrl: proxyServer.url,
            boxId: "box-cli",
            privateIp: "172.31.22.34",
            ports: [10400, 10401],
          }),
        );
        expect(proxyRequests).toEqual([
          {
            method: "POST",
            path: "/routes/register",
            body: {
              port: 10400,
              targetHost: "172.31.22.34",
              targetPort: 10400,
              boxId: "box-cli",
            },
          },
          {
            method: "POST",
            path: "/routes/register",
            body: {
              port: 10401,
              targetHost: "172.31.22.34",
              targetPort: 10401,
              boxId: "box-cli",
            },
          },
        ]);
      }),
  );

  it.effect(
    "keeps lastActiveAt unchanged on background non-waking/no-touch calls until foreground ensureBoxReady",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-bg",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-bg"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );

        const layer = buildManagerLayer(f);
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const t0Ms = yield* Clock.currentTimeMillis;
          const t0Iso = DateTime.formatIso(DateTime.makeUnsafe(t0Ms));
          const t5Iso = DateTime.formatIso(DateTime.makeUnsafe(t0Ms + 5 * 60_000));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-bg",
              threadId: "t-bg",
              worktreePath: "/t3/worktrees/bg",
              instanceId: "i-bg",
              privateIp: "172.31.1.90",
              directEndpoint: agent.url,
              state: "running",
              lastActiveAt: t0Iso,
              createdAt: t0Iso,
              updatedAt: t0Iso,
            }),
          );

          yield* TestClock.adjust("5 minutes");

          const bgCmd = yield* mgr.runCommand("box-bg", {
            command: "sh",
            args: ["-c", "echo bg-ok"],
            cwd: "/t3/worktrees/bg",
            cgroup: "work",
            wakeIfStopped: false,
          });
          expect(bgCmd?.code).toBe(0);
          expect(bgCmd?.stdout.trim()).toBe("bg-ok");
          expect((yield* store.getByBoxId("box-bg"))?.lastActiveAt).toBe(t0Iso);

          const readyNoTouch = yield* mgr.ensureBoxReady("box-bg", { touchActivity: false });
          expect(readyNoTouch.box.boxId).toBe("box-bg");
          expect((yield* store.getByBoxId("box-bg"))?.lastActiveAt).toBe(t0Iso);

          const handleOut = yield* Effect.scoped(
            Effect.gen(function* () {
              const handle = yield* mgr.spawnEffectHandle(readyNoTouch, {
                command: "sh",
                args: ["-c", "echo handle-bg"],
                cwd: "/t3/worktrees/bg",
                cgroup: "work",
                touchActivity: false,
              });
              const chunks = yield* Stream.runCollect(handle.stdout);
              const code = yield* handle.exitCode;
              return {
                text: Buffer.concat([...chunks])
                  .toString("utf8")
                  .trim(),
                code,
              };
            }),
          );
          expect(handleOut).toEqual({ text: "handle-bg", code: 0 });
          expect((yield* store.getByBoxId("box-bg"))?.lastActiveAt).toBe(t0Iso);

          yield* mgr.ensureBoxReady("box-bg");
          expect((yield* store.getByBoxId("box-bg"))?.lastActiveAt).toBe(t5Iso);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "stops a box after its last work, not after its idle agent closes, for every way an agent closes (AI-825)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-idle-agent",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-idle-agent"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const cwd = "/t3/worktrees/idle-agent";
        NodeFS.mkdirSync(NodePath.join(agent.state.fsRoot, cwd), { recursive: true });

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const working = new Set<string>();
          const isThreadActive = (threadId: string) => Effect.sync(() => working.has(threadId));
          mgr.setThreadActivityChecker(isThreadActive);
          const at = (minutes: number) =>
            DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS + minutes * 60_000));
          const lastActiveAt = store
            .getByBoxId("box-idle-agent")
            .pipe(Effect.map((box) => box?.lastActiveAt));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-idle-agent",
              threadId: "t-idle-agent",
              worktreePath: cwd,
              instanceId: "i-idle-agent",
              privateIp: "172.31.2.60",
              directEndpoint: agent.url,
              state: "running",
              lastActiveAt: at(0),
              createdAt: at(0),
              updatedAt: at(0),
            }),
          );
          const ready = yield* mgr.ensureBoxReady("box-idle-agent");

          const waitForInput = { command: "sh", args: ["-c", "echo ready; read line"], cwd };
          const claude = mgr.spawnNodeChildProcess(ready, { ...waitForInput, cgroup: "ai-cli" });
          yield* Effect.promise(() => new Promise((resolve) => claude.once("spawn", resolve)));
          const codexScope = yield* Scope.make();
          yield* mgr
            .spawnEffectHandle(ready, { ...waitForInput, cgroup: "ai-cli" })
            .pipe(Scope.provide(codexScope));
          const antigravityScope = yield* Scope.make();
          const antigravity = yield* mgr
            .spawnEffectHandle(ready, { ...waitForInput, cgroup: "ai-cli" })
            .pipe(Scope.provide(antigravityScope));

          // A long command of T3's own that ends by itself counts when it ends.
          yield* Effect.scoped(
            Effect.gen(function* () {
              const command = yield* mgr.spawnEffectHandle(ready, {
                ...waitForInput,
                cgroup: "work",
              });
              yield* TestClock.adjust("5 minutes");
              yield* Stream.run(Stream.make(Buffer.from("done\n")), command.stdin);
              expect(yield* command.exitCode).toBe(0);
            }),
          );
          expect(yield* lastActiveAt).toBe(at(5));

          // A turn that runs 25 minutes, then one on a child thread that shares the box.
          working.add("t-idle-agent");
          yield* TestClock.adjust("25 minutes");
          yield* mgr.markWorkingBoxes(isThreadActive);
          expect(yield* lastActiveAt).toBe(at(30));
          working.clear();
          yield* mgr.attachThreadToWorktree({ threadId: "t-idle-agent-child", worktreePath: cwd });
          working.add("t-idle-agent-child");
          yield* TestClock.adjust("10 minutes");
          yield* mgr.markWorkingBoxes(isThreadActive);
          expect(yield* lastActiveAt).toBe(at(40));
          working.clear();

          // The agents close early, as after a stop: the box still gets its idle time.
          yield* TestClock.adjust("1 minute");
          const claudeClosed = new Promise((resolve) => claude.once("close", resolve));
          claude.stdin.end();
          yield* Effect.promise(() => claudeClosed);
          expect(yield* lastActiveAt).toBe(at(40));
          yield* Scope.close(codexScope, Exit.void);
          expect(yield* lastActiveAt).toBe(at(40));
          yield* antigravity.kill();
          yield* Effect.exit(antigravity.exitCode);
          yield* Scope.close(antigravityScope, Exit.void);
          expect(yield* lastActiveAt).toBe(at(40));
          expect((yield* mgr.reap()).stopped).toEqual([]);

          yield* TestClock.adjust("9 minutes");
          yield* mgr.markWorkingBoxes(isThreadActive);
          expect((yield* mgr.reap()).stopped).toEqual(["box-idle-agent"]);
        }).pipe(Effect.provide(buildManagerLayer(f)));
      }),
  );

  /** AI-839: a running box whose thread went quiet at BASE_TIME_MS, and a sweep a minute later. */
  const withIdleBox = <E>(
    body: (input: {
      readonly agent: StartedMockSessionAgent;
      readonly mgr: T4SessionBoxManager.T4SessionBoxManager["Service"];
      readonly box: Effect.Effect<T4SessionBoxStore.T4SessionBoxRow | null>;
      readonly sweepAfterMinute: Effect.Effect<{
        readonly stopped: ReadonlyArray<string>;
        readonly reason: string | undefined;
      }>;
      readonly awsStops: () => number;
    }) => Effect.Effect<void, E, Scope.Scope>,
    onExport?: (agent: StartedMockSessionAgent) => void,
  ) =>
    Effect.gen(function* () {
      yield* TestClock.setTime(BASE_TIME_MS);
      const f = yield* Effect.acquireRelease(
        Effect.sync(() => makeFixture()),
        (fixture) => Effect.sync(() => fixture.cleanup()),
      );
      const agent: StartedMockSessionAgent = yield* Effect.acquireRelease(
        Effect.promise(() =>
          startMockSessionAgent({
            boxId: "box-job",
            client: "usa-rs",
            publicKey: f.pair.publicKey,
            fsRoot: NodePath.join(f.tmp, "agent-job"),
            trackLiveProcs: true,
            onBeforeSnapshotExport: async () => onExport?.(agent),
          }),
        ),
        (started) => Effect.promise(() => started.close()),
      );
      yield* Effect.gen(function* () {
        const store = yield* T4SessionBoxStore.T4SessionBoxStore;
        const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
        mgr.setThreadActivityChecker(() => Effect.succeed(false));
        const startedAt = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
        yield* store.upsertBox(
          makeBoxRow({
            boxId: "box-job",
            threadId: "t-job",
            worktreePath: "/t3/worktrees/job",
            instanceId: "i-job",
            privateIp: "172.31.2.61",
            directEndpoint: agent.url,
            state: "running",
            lastActiveAt: startedAt,
            createdAt: startedAt,
            updatedAt: startedAt,
          }),
        );
        yield* mgr.ensureBoxReady("box-job");
        yield* body({
          agent,
          mgr,
          box: store.getByBoxId("box-job").pipe(Effect.orDie),
          sweepAfterMinute: TestClock.adjust("1 minute").pipe(
            Effect.andThen(mgr.reap()),
            Effect.map(({ stopped, skipped }) => ({ stopped, reason: skipped[0]?.reason })),
          ),
          awsStops: () => f.awsCalls.filter((call) => call.op === "stop").length,
        });
      }).pipe(Effect.provide(buildManagerLayer(f)));
    });

  it.effect(
    "keeps an idle box while a job runs on it, and stops it at the first sweep after the job (AI-839)",
    () => {
      const kept: Array<string> = [];
      return withIdleBox(({ agent, mgr, box, sweepAfterMinute }) =>
        Effect.gen(function* () {
          const ready = yield* mgr.ensureBoxReady("box-job");
          const terminal = yield* mgr.spawnPtyProcess(ready, {
            shell: "/bin/sh",
            args: ["-c", "read -r line"],
            cwd: "/t3/worktrees/job",
            cols: 80,
            rows: 24,
            env: {},
          });
          let terminalClosed = false;
          terminal.onExit(() => {
            terminalClosed = true;
          });
          const quietSince = (yield* box)?.lastActiveAt;
          yield* TestClock.adjust("10 minutes");

          // As Docker reports them. `docker compose build` puts the first three on the image itself.
          const built = {
            "com.docker.compose.project": "app",
            "com.docker.compose.service": "web",
            "com.docker.compose.version": "5.8.1",
          };
          const stack = {
            name: "app-web-1",
            labels: { ...built, "com.docker.compose.oneoff": "False" },
          };
          const composeRun = {
            name: "app-web-run-1",
            labels: { ...built, "com.docker.compose.oneoff": "True" },
          };
          const cases: ReadonlyArray<readonly [StartedMockSessionAgent["state"]["work"], string]> =
            [
              [{ containers: [stack, { name: "usa6316", labels: built }] }, "job_running:usa6316"],
              [{ containers: [stack, { name: "usa6316" }] }, "job_running:usa6316"],
              [{ containers: [stack, composeRun] }, "job_running:app-web-run-1"],
              [{ containers: ["a", "b", "c", "d"].map((name) => ({ name })) }, "job_running:a,b,c"],
              [{ load5: 0.6 }, "busy:0.60"],
              [{ dockerExit: 124 }, "work_unknown"],
              [{ failure: "cut" }, "work_unknown"],
              [{ failure: "refused" }, "work_unknown"],
            ];
          for (const [work, reason] of cases) {
            agent.state.work = work;
            expect(yield* sweepAfterMinute).toEqual({ stopped: [], reason });
          }
          expect(kept).toEqual(["job_running:usa6316"]);
          yield* TestClock.adjust("1 hour");
          expect((yield* sweepAfterMinute).reason).toBe("work_unknown");
          expect(kept).toEqual(["job_running:usa6316", "work_unknown"]);

          expect(terminalClosed).toBe(false);
          expect(agent.state.snapshotExports).toEqual([]);
          expect((yield* box)?.lastActiveAt).toBe(quietSince);

          agent.state.work = { containers: [stack], load5: 0.59 };
          expect((yield* sweepAfterMinute).stopped).toEqual(["box-job"]);
          expect(terminalClosed).toBe(true);
        }),
      ).pipe(
        Effect.provide(
          Logger.layer([
            Logger.make(({ message }) => {
              const [text, details] = Array.isArray(message) ? message : [message];
              if (String(text).startsWith("t4 session box kept on")) kept.push(details.reason);
            }),
          ]),
        ),
      );
    },
  );

  it.effect("does not stop an idle box when a job starts while its files are saved (AI-839)", () =>
    withIdleBox(
      ({ box, sweepAfterMinute, awsStops }) =>
        Effect.gen(function* () {
          yield* TestClock.adjust("10 minutes");
          expect(yield* sweepAfterMinute).toEqual({ stopped: [], reason: "job_running:late" });
          expect((yield* box)?.state).toBe("running");
          expect(awsStops()).toBe(0);
        }),
      (agent) => {
        agent.state.work = { containers: [{ name: "late" }] };
      },
    ),
  );

  it.effect("asks a box that sends its files although its health check failed (AI-839)", () =>
    withIdleBox(({ agent, sweepAfterMinute, awsStops }) =>
      Effect.gen(function* () {
        agent.state.work = { containers: [{ name: "usa6316" }] };
        agent.state.failHealth = true;
        yield* TestClock.adjust("10 minutes");
        expect(yield* sweepAfterMinute).toEqual({ stopped: [], reason: "job_running:usa6316" });
        expect(awsStops()).toBe(0);
      }),
    ),
  );

  it.effect.each(["a forced stop", "a box that cannot be reached", "a box that rebooted"] as const)(
    "a job does not hold up %s (AI-839)",
    (name) =>
      withIdleBox(({ agent, mgr, sweepAfterMinute, awsStops }) =>
        Effect.gen(function* () {
          agent.state.work = { containers: [{ name: "usa6316" }] };
          yield* TestClock.adjust("10 minutes");
          if (name === "a forced stop") {
            expect(yield* mgr.stopBox("box-job", { force: true })).toEqual({ ok: true });
          } else {
            if (name === "a box that rebooted") agent.simulateReboot();
            else yield* Effect.promise(() => agent.close());
            expect((yield* sweepAfterMinute).stopped).toEqual(["box-job"]);
          }
          expect(awsStops()).toBe(1);
        }),
      ),
  );

  it.effect(
    "waits for kernel flock on reservations.lock before leasing preview ports and preserves the lock file",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const lockPath = NodePath.join(f.tmp, "reservations.lock");
        const markerPath = NodePath.join(f.tmp, "flock.marker");
        const reservationsFile = NodePath.join(f.tmp, "reservations.json");

        const holderScript = [
          "import fcntl, json, sys, time",
          "lock_path, marker_path, res_path = sys.argv[1], sys.argv[2], sys.argv[3]",
          "with open(lock_path, 'a+') as f:",
          "  fcntl.flock(f, fcntl.LOCK_EX)",
          "  with open(marker_path, 'w') as m:",
          "    m.write('locked\\n')",
          "  sys.stdout.write('LOCKED\\n')",
          "  sys.stdout.flush()",
          "  time.sleep(0.15)",
          "  with open(res_path, 'w') as r:",
          "    json.dump({'version': 1, 'reservations': {'local-wt': {'base': 10400, 'count': 2}}}, r)",
          "  fcntl.flock(f, fcntl.LOCK_UN)",
        ].join("\n");

        const holder = yield* Effect.acquireRelease(
          Effect.sync(() => {
            const child = NodeChildProcess.spawn(
              "python3",
              ["-u", "-c", holderScript, lockPath, markerPath, reservationsFile],
              { stdio: ["ignore", "pipe", "pipe"] },
            );
            const locked = new Promise<void>((resolve, reject) => {
              let out = "";
              let err = "";
              child.stdout.on("data", (chunk: Buffer) => {
                out += chunk.toString("utf8");
                if (out.includes("LOCKED\n")) resolve();
              });
              child.stderr.on("data", (chunk: Buffer) => {
                err += chunk.toString("utf8");
              });
              child.once("error", reject);
              child.once("close", (code) => {
                if (!out.includes("LOCKED\n")) {
                  reject(new Error(`flock holder exited early (code=${code ?? "null"}): ${err}`));
                }
              });
            });
            const exited = new Promise<number | null>((resolve, reject) => {
              child.once("error", reject);
              child.once("close", (code) => resolve(code));
            });
            return { child, locked, exited };
          }),
          ({ child }) =>
            Effect.sync(() => {
              if (child.exitCode === null && child.signalCode === null) {
                child.kill("SIGKILL");
              }
            }),
        );

        const layer = buildManagerLayer(f, {
          env: { T4_PREVIEW_PORTS_RESERVATIONS_FILE: reservationsFile },
        });
        yield* Effect.gen(function* () {
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;

          yield* Effect.promise(() => holder.locked);
          expect(NodeFS.existsSync(markerPath)).toBe(true);
          expect(NodeFS.existsSync(reservationsFile)).toBe(false);

          const lease = yield* mgr.leasePreviewPorts({
            boxId: "box-flock",
            threadId: "t-flock",
          });
          expect(yield* Effect.promise(() => holder.exited)).toBe(0);
          expect(lease).toEqual({ ok: true, lo: 10402, hi: 10403, range: "10402-10403" });
          expect(NodeFS.existsSync(lockPath)).toBe(true);
          expect(startedHere("for p in sys.argv[1:]")).toEqual([]);
          // T3's own holder is gone, so the lock is free.
          NodeChildProcess.execFileSync("flock", ["--nonblock", lockPath, "true"]);

          const saved = JSON.parse(NodeFS.readFileSync(reservationsFile, "utf8")) as {
            readonly version: number;
            readonly reservations: Record<string, unknown>;
          };
          expect(saved.reservations["local-wt"]).toEqual({ base: 10400, count: 2 });
          expect(saved.reservations["session-box:box-flock"]).toMatchObject({
            boxId: "box-flock",
            threadId: "t-flock",
            ports: { lo: 10402, hi: 10403 },
          });
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "re-hydrates snapshot on interrupted hibernated wake across pending and running recovery and clears pendingSnapshotHydration after running",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agentPending = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-n1-pending",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-n1-pending"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentRunning = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-n1-running",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-n1-running"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentHib = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-n1-hib",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-n1-hib"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-n1-pending", agentPending);
        f.agentByBoxId.set("box-n1-running", agentRunning);
        f.agentByBoxId.set("box-n1-hib", agentHib);

        NodeFS.mkdirSync(f.snapshotDir, { recursive: true });
        const snapBytes = Buffer.from("n1-verified-hibernated-snapshot", "utf8");
        const snapB64 = snapBytes.toString("base64");
        const snapSha = NodeCrypto.createHash("sha256").update(snapBytes).digest("hex");
        const snapPath = NodePath.join(f.snapshotDir, "box-n1.tar.zst");
        NodeFS.writeFileSync(snapPath, snapBytes);

        const describeStates = new Map<string, string>([
          ["box-n1-pending", "pending"],
          ["box-n1-running", "running"],
        ]);
        const customAwsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          ...f.awsDriver,
          describe: async (input) => {
            f.awsCalls.push({ op: "describe", boxId: input.boxId, instanceId: input.instanceId });
            return {
              state: describeStates.get(input.boxId) ?? "running",
              privateIp: "172.31.10.20",
            };
          },
        };

        const layer = buildManagerLayer(f, { awsDriver: customAwsDriver });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          // Interrupted wake left in provisioning with pendingSnapshotHydration=true (describe -> pending).
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-n1-pending",
              threadId: "t-n1-pending",
              worktreePath: "/t3/worktrees/n1-pending",
              instanceId: "i-interrupted-pending",
              privateIp: "172.31.10.20",
              directEndpoint: agentPending.url,
              state: "provisioning",
              snapshotPath: snapPath,
              snapshotSha256: snapSha,
              snapshotCreatedAt: nowIso,
              sessionMetadataJson: JSON.stringify({
                provider: "claude",
                repoName: "usa-rs",
                pendingSnapshotHydration: true,
              }),
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          // Calling setSessionMetadata while pendingSnapshotHydration is true must preserve it.
          yield* mgr.setSessionMetadata("t-n1-pending", { nativeSessionId: "sess-keep" });
          const metaBeforeWake = JSON.parse(
            (yield* store.getByBoxId("box-n1-pending"))?.sessionMetadataJson ?? "{}",
          ) as { pendingSnapshotHydration?: boolean; repoName?: string };
          expect(metaBeforeWake.pendingSnapshotHydration).toBe(true);
          expect(metaBeforeWake.repoName).toBe("usa-rs");

          const readyPending = yield* mgr.ensureBoxReady("box-n1-pending");
          expect(readyPending.box.state).toBe("running");
          expect(agentPending.state.bootstraps).toHaveLength(1);
          expect(agentPending.state.bootstraps[0]?.snapshotB64).toBe(snapB64);
          const pendingMetaAfter = JSON.parse(
            (yield* store.getByBoxId("box-n1-pending"))?.sessionMetadataJson ?? "{}",
          ) as { pendingSnapshotHydration?: boolean; repoName?: string; provider?: string };
          expect(pendingMetaAfter.pendingSnapshotHydration).toBe(false);
          expect(pendingMetaAfter.repoName).toBe("usa-rs");
          expect(pendingMetaAfter.provider).toBe("claude");

          // Interrupted wake left in provisioning with pendingSnapshotHydration=true (describe -> running).
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-n1-running",
              threadId: "t-n1-running",
              worktreePath: "/t3/worktrees/n1-running",
              instanceId: "i-interrupted-running",
              privateIp: "172.31.10.20",
              directEndpoint: agentRunning.url,
              state: "provisioning",
              snapshotPath: snapPath,
              snapshotSha256: snapSha,
              snapshotCreatedAt: nowIso,
              sessionMetadataJson: JSON.stringify({
                provider: "codex",
                repoName: "usa-rs",
                pendingSnapshotHydration: true,
              }),
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          const readyRunning = yield* mgr.ensureBoxReady("box-n1-running");
          expect(readyRunning.box.state).toBe("running");
          expect(agentRunning.state.bootstraps).toHaveLength(1);
          expect(agentRunning.state.bootstraps[0]?.snapshotB64).toBe(snapB64);
          expect(
            f.awsCalls.filter(
              (c) => c.boxId === "box-n1-running" && (c.op === "launch" || c.op === "start"),
            ),
          ).toEqual([]);
          const runningMetaAfter = JSON.parse(
            (yield* store.getByBoxId("box-n1-running"))?.sessionMetadataJson ?? "{}",
          ) as { pendingSnapshotHydration?: boolean };
          expect(runningMetaAfter.pendingSnapshotHydration).toBe(false);

          // Fresh hibernated wake writes pendingSnapshotHydration=true while launching and clears it once running.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-n1-hib",
              threadId: "t-n1-hib",
              worktreePath: "/t3/worktrees/n1-hib",
              instanceId: null,
              privateIp: null,
              directEndpoint: null,
              state: "hibernated",
              hibernatedAt: nowIso,
              snapshotPath: snapPath,
              snapshotSha256: snapSha,
              snapshotCreatedAt: nowIso,
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          const readyHib = yield* mgr.ensureBoxReady("box-n1-hib");
          expect(readyHib.box.state).toBe("running");
          expect(agentHib.state.bootstraps).toHaveLength(1);
          expect(agentHib.state.bootstraps[0]?.snapshotB64).toBe(snapB64);
          const hibMetaAfter = JSON.parse(
            (yield* store.getByBoxId("box-n1-hib"))?.sessionMetadataJson ?? "{}",
          ) as { pendingSnapshotHydration?: boolean };
          expect(hibMetaAfter.pendingSnapshotHydration).toBe(false);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "refuses terminateBox on non-413 snapshot export failure and on stopped boxes without a verified snapshot unless forced",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agent500 = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-500",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-500"),
              onBeforeSnapshotExport: async () => {
                throw new Error("internal export failure");
              },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );

        const layer = buildManagerLayer(f);
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          // (a) Running box whose snapshot export returns HTTP 500 -> refuses termination, stops EC2, keeps EBS.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-500",
              threadId: "t-500",
              worktreePath: "/t3/worktrees/box-500",
              instanceId: "i-500",
              privateIp: "172.31.1.50",
              directEndpoint: agent500.url,
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* mgr.leasePreviewPorts({ boxId: "box-500", threadId: "t-500" });

          const fail500 = yield* mgr.terminateBox("box-500");
          expect(fail500).toEqual({ ok: false, reason: "snapshot_export_failed" });
          expect(f.awsCalls.filter((c) => c.op === "stop")).toEqual([
            { op: "stop", boxId: "box-500", instanceId: "i-500" },
          ]);
          expect(f.awsCalls.filter((c) => c.op === "terminate")).toEqual([]);
          expect(yield* store.listPreviewPorts()).toEqual([]);
          expect(f.proxyUnregisters).toEqual(["box-500"]);

          const after500 = yield* store.getByBoxId("box-500");
          expect(after500?.state).toBe("stopped");
          expect(after500?.instanceId).toBe("i-500");
          expect(after500?.error).toBe("snapshot_export_failed");

          // Retry without force stays fail-closed.
          const retry500 = yield* mgr.terminateBox("box-500");
          expect(retry500).toEqual({ ok: false, reason: "snapshot_export_failed" });
          expect(f.awsCalls.filter((c) => c.op === "terminate")).toEqual([]);

          // (b) Stopped box with instanceId and snapshotPath: null -> refuses termination with missing_snapshot.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-stopped-nosnap",
              threadId: "t-stopped-nosnap",
              worktreePath: "/t3/worktrees/stopped-nosnap",
              instanceId: "i-stopped-nosnap",
              privateIp: null,
              directEndpoint: null,
              state: "stopped",
              stoppedAt: nowIso,
              snapshotPath: null,
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          const noSnapRes = yield* mgr.terminateBox("box-stopped-nosnap");
          expect(noSnapRes).toEqual({ ok: false, reason: "missing_snapshot" });
          expect(f.awsCalls.filter((c) => c.op === "terminate")).toEqual([]);
          expect((yield* store.getByBoxId("box-stopped-nosnap"))?.state).toBe("stopped");

          // (c) Provisioning box left by an interrupted wake (error cleared, no verified snapshot) -> stops EC2, refuses delete.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-prov-nosnap",
              threadId: "t-prov-nosnap",
              worktreePath: "/t3/worktrees/prov-nosnap",
              instanceId: "i-prov-nosnap",
              privateIp: "172.31.1.51",
              directEndpoint: null,
              state: "provisioning",
              stoppedAt: null,
              snapshotPath: null,
              error: null,
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const provRes = yield* mgr.terminateBox("box-prov-nosnap");
          expect(provRes).toEqual({ ok: false, reason: "missing_snapshot" });
          expect(f.awsCalls.filter((c) => c.op === "terminate")).toEqual([]);
          expect(
            f.awsCalls.filter((c) => c.op === "stop" && c.boxId === "box-prov-nosnap"),
          ).toEqual([{ op: "stop", boxId: "box-prov-nosnap", instanceId: "i-prov-nosnap" }]);
          const afterProv = yield* store.getByBoxId("box-prov-nosnap");
          expect(afterProv?.state).toBe("stopped");
          expect(afterProv?.instanceId).toBe("i-prov-nosnap");
          expect(afterProv?.error).toBe("missing_snapshot");

          // (d) Explicit force: true overrides fail-closed guard and terminates EC2.
          const forcedRes = yield* mgr.terminateBox("box-stopped-nosnap", { force: true });
          expect(forcedRes).toEqual({ ok: true });
          expect(f.awsCalls.filter((c) => c.op === "terminate")).toEqual([
            { op: "terminate", boxId: "box-stopped-nosnap", instanceId: "i-stopped-nosnap" },
          ]);
          const afterForce = yield* store.getByBoxId("box-stopped-nosnap");
          expect(afterForce?.state).toBe("terminated");
          expect(afterForce?.instanceId).toBeNull();
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "preserves instanceId on failed spot_reclaim emergency export so subsequent wake starts the existing instance",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agentSpotFail = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-spot-keep",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-spot-fail"),
              onBeforeSnapshotExport: async () => {
                throw new Error("reclaim timeout");
              },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentSpotWake = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-spot-keep",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-spot-wake"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-spot-keep", agentSpotWake);

        const layer = buildManagerLayer(f);
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-spot-keep",
              threadId: "t-spot-keep",
              worktreePath: "/t3/worktrees/spot-keep",
              instanceId: "i-spot-keep",
              privateIp: "172.31.1.77",
              directEndpoint: agentSpotFail.url,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          const ev = yield* mgr.recordBoxEvent({
            boxId: "box-spot-keep",
            event: "spot_reclaim",
            detail: "2m spot interruption",
          });
          expect(ev.ok).toBe(true);
          expect(ev.box?.state).toBe("stopped");
          expect(ev.box?.pricingMode).toBe("on-demand");
          expect(ev.box?.instanceId).toBe("i-spot-keep");
          expect(ev.box?.privateIp).toBeNull();
          expect(ev.box?.directEndpoint).toBeNull();
          expect(ev.box?.error).toBe("spot_reclaim_snapshot_failed");

          // Subsequent wake starts the preserved EC2 instance instead of launching an empty box.
          const woken = yield* mgr.ensureBoxReady("box-spot-keep");
          expect(woken.box.state).toBe("running");
          expect(woken.box.instanceId).toBe("i-spot-keep");
          expect(f.awsCalls.filter((c) => c.op === "start")).toEqual([
            { op: "start", boxId: "box-spot-keep", instanceId: "i-spot-keep" },
          ]);
          expect(f.awsCalls.filter((c) => c.op === "launch")).toEqual([]);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "clears stale provider metadata on provider switch and on explicit null nativeSessionId",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agentSwitch = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-switch",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-switch"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentClaudeNr = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-claude-nr",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-claude-nr"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );

        const layer = buildManagerLayer(f);
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-switch",
              threadId: "thread-switch",
              worktreePath: "/t3/worktrees/usa-8800",
              instanceId: "i-switch",
              privateIp: "172.31.1.88",
              directEndpoint: agentSwitch.url,
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          yield* mgr.setSessionMetadata("thread-switch", {
            provider: "claude",
            nativeSessionId: "claude-sess-1",
            claudeProjectSlug: "-slug",
            antigravityProfileDir: "/agy/old",
            repoName: "usa-rs",
          });
          // Switching provider resets provider-specific fields while keeping repoName.
          yield* mgr.setSessionMetadata("thread-switch", { provider: "codex" });
          const stopSwitch = yield* mgr.stopBox("box-switch", { force: true });
          expect(stopSwitch).toEqual({ ok: true });
          expect(agentSwitch.state.snapshotExports).toEqual([
            {
              worktreePath: "/t3/worktrees/usa-8800",
              threadId: "thread-switch",
              provider: "codex",
              nativeSessionId: null,
              claudeProjectSlug: "-t3-worktrees-usa-8800",
              antigravityProfileDir: null,
              maxBytes: f.baseConfig.maxSnapshotBytes,
            },
          ]);
          const switchMeta = JSON.parse(
            (yield* store.getByBoxId("box-switch"))?.sessionMetadataJson ?? "{}",
          ) as { repoName?: string | null; nativeSessionId?: string | null };
          expect(switchMeta.repoName).toBe("usa-rs");
          expect(switchMeta.nativeSessionId).toBeNull();

          // Claude non-resume (explicit nativeSessionId: null) clears prior nativeSessionId.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-claude-nr",
              threadId: "thread-claude-nr",
              worktreePath: "/t3/worktrees/usa-8801",
              instanceId: "i-claude-nr",
              privateIp: "172.31.1.89",
              directEndpoint: agentClaudeNr.url,
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          yield* mgr.setSessionMetadata("thread-claude-nr", {
            provider: "claude",
            nativeSessionId: "claude-old-2",
            claudeProjectSlug: "-custom-slug",
          });
          yield* mgr.setSessionMetadata("thread-claude-nr", {
            provider: "claude",
            nativeSessionId: null,
          });
          const stopNr = yield* mgr.stopBox("box-claude-nr", { force: true });
          expect(stopNr).toEqual({ ok: true });
          expect(agentClaudeNr.state.snapshotExports).toEqual([
            {
              worktreePath: "/t3/worktrees/usa-8801",
              threadId: "thread-claude-nr",
              provider: "claude",
              nativeSessionId: null,
              claudeProjectSlug: "-custom-slug",
              antigravityProfileDir: null,
              maxBytes: f.baseConfig.maxSnapshotBytes,
            },
          ]);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "supports worktreePath fallback for unattached child media/attachments, relayPrivateIp config, and ai-proxy.token sync",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );

        // 1. loadSessionBoxConfig prefers relayPrivateIp over relayIp, with env override winning both.
        const devboxCfgFile = NodePath.join(f.tmp, "devbox-relay.json");
        NodeFS.writeFileSync(
          devboxCfgFile,
          JSON.stringify({
            sessionBoxes: {
              projects: ["usa-rs"],
              relayPrivateIp: "10.0.1.10",
              relayIp: "10.0.1.99",
            },
          }),
        );
        expect(
          loadSessionBoxConfig({ HOME: f.homeDir, T4_SESSION_BOX_DEVBOX_CONFIG: devboxCfgFile })
            .relayIp,
        ).toBe("10.0.1.10");
        expect(
          loadSessionBoxConfig({
            HOME: f.homeDir,
            T4_SESSION_BOX_DEVBOX_CONFIG: devboxCfgFile,
            T4_SESSION_BOX_RELAY_IP: "10.0.2.20",
          }).relayIp,
        ).toBe("10.0.2.20");

        // 2. Unattached child worktreePath fallback + ai-proxy.token bootstrap & credential watch sync.
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-align",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-align"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-align", agent);

        const aiProxyTokenFile = NodePath.join(f.tmp, "ai-proxy.token");
        NodeFS.writeFileSync(aiProxyTokenFile, "ai-proxy-tok-v1\n", { mode: 0o600 });

        const durableDir = NodePath.join(f.tmp, "durable-child-images");
        const localAttach = NodePath.join(f.tmp, "child-spec.txt");
        NodeFS.writeFileSync(localAttach, "child-attachment-body");
        const remoteShot = NodePath.join(agent.state.fsRoot, "tmp", "child-shot.png");
        NodeFS.mkdirSync(NodePath.dirname(remoteShot), { recursive: true });
        NodeFS.writeFileSync(remoteShot, Buffer.from("png-child-shot"));

        const layer = buildManagerLayer(f, {
          env: {
            T4_DURABLE_IMAGES_DIR: durableDir,
            T4_AI_PROXY_TOKEN_FILE: aiProxyTokenFile,
          },
        });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-align",
              threadId: "t-align-parent",
              worktreePath: "/t3/worktrees/align-wt",
              instanceId: "i-align",
              privateIp: "172.31.1.95",
              directEndpoint: agent.url,
              state: "stopped",
              stoppedAt: nowIso,
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          // Waking via ensureBoxReady pushes ai-proxy.token in /bootstrap secrets.
          const ready = yield* mgr.ensureBoxReady("box-align");
          expect(ready.box.state).toBe("running");
          expect(agent.state.bootstraps.at(-1)?.secrets?.["ai-proxy.token"]).toBe(
            "ai-proxy-tok-v1",
          );

          // Credential watcher broadcasts the current token on its first pass, then rotations
          // and removals, as envFiles["ai-proxy.token"].
          expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(1);
          expect(agent.state.secretSyncs.at(-1)?.envFiles?.["ai-proxy.token"]).toBe(
            "ai-proxy-tok-v1",
          );
          NodeFS.writeFileSync(aiProxyTokenFile, "ai-proxy-tok-v2\n", { mode: 0o600 });
          expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(1);
          expect(agent.state.secretSyncs.at(-1)?.envFiles?.["ai-proxy.token"]).toBe(
            "ai-proxy-tok-v2",
          );
          NodeFS.unlinkSync(aiProxyTokenFile);
          expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(1);
          expect(agent.state.secretSyncs.at(-1)?.envFiles?.["ai-proxy.token"]).toBeNull();

          // Unattached child thread misses without worktreePath, succeeds with parent worktreePath fallback.
          const noFallback = yield* mgr.stageInboundAttachments("t-unattached-child", [
            localAttach,
          ]);
          expect(noFallback.size).toBe(0);

          const withFallback = yield* mgr.stageInboundAttachments(
            "t-unattached-child",
            [localAttach],
            "/t3/worktrees/align-wt",
          );
          expect(withFallback.get(localAttach)).toBe(
            "/tmp/t3-attachments/box-align/child-spec.txt",
          );

          const md = "Child reply ![shot](/tmp/child-shot.png) end.";
          expect(yield* mgr.collectAndPersistRemoteMedia("t-unattached-child", md)).toBe(md);
          const rewritten = yield* mgr.collectAndPersistRemoteMedia(
            "t-unattached-child",
            md,
            "/t3/worktrees/align-wt",
          );
          expect(rewritten).not.toContain("/tmp/child-shot.png");
          expect(rewritten).toContain(durableDir);
          expect(NodeFS.readdirSync(durableDir).some((n) => n.endsWith("-child-shot.png"))).toBe(
            true,
          );
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "ignores exiting process onDone and touchActivity during snapshot export so terminateBox and hibernateBox avoid stale_snapshot",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );

        let markTermEntered!: () => void;
        const termExportEntered = new Promise<void>((resolve) => {
          markTermEntered = resolve;
        });
        let releaseTermExport!: () => void;
        const termExportGate = new Promise<void>((resolve) => {
          releaseTermExport = resolve;
        });

        let markHibEntered!: () => void;
        const hibExportEntered = new Promise<void>((resolve) => {
          markHibEntered = resolve;
        });
        let releaseHibExport!: () => void;
        const hibExportGate = new Promise<void>((resolve) => {
          releaseHibExport = resolve;
        });

        const agentTerm = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-ondone-term",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-ondone-term"),
              onBeforeSnapshotExport: async () => {
                markTermEntered();
                await termExportGate;
              },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentHib = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-ondone-hib",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-ondone-hib"),
              onBeforeSnapshotExport: async () => {
                markHibEntered();
                await hibExportGate;
              },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => {
            releaseTermExport();
            releaseHibExport();
          }),
        );
        NodeFS.mkdirSync(NodePath.join(agentTerm.state.fsRoot, "t3", "worktrees", "ondone-term"), {
          recursive: true,
        });
        NodeFS.mkdirSync(NodePath.join(agentHib.state.fsRoot, "t3", "worktrees", "ondone-hib"), {
          recursive: true,
        });

        const layer = buildManagerLayer(f);
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          mgr.setThreadActivityChecker(() => Effect.succeed(false));
          const t0Iso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          // 1. terminateBox: exiting child process fires onDone -> touchActivityFireAndForget during snapshot export.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-ondone-term",
              threadId: "t-ondone-term",
              worktreePath: "/t3/worktrees/ondone-term",
              instanceId: "i-ondone-term",
              privateIp: "172.31.1.81",
              directEndpoint: agentTerm.url,
              state: "running",
              lastActiveAt: t0Iso,
              createdAt: t0Iso,
              updatedAt: t0Iso,
            }),
          );
          const readyTerm = yield* mgr.ensureBoxReady("box-ondone-term");
          const termChild = mgr.spawnNodeChildProcess(readyTerm, {
            command: "sh",
            args: ["-c", "echo ready; cat >/dev/null"],
            cwd: "/t3/worktrees/ondone-term",
            cgroup: "work",
          });
          yield* Effect.promise(
            () =>
              new Promise<void>((resolve, reject) => {
                termChild.stdout.on("data", (chunk: Buffer) => {
                  if (chunk.toString("utf8").includes("ready")) resolve();
                });
                termChild.once("error", reject);
                termChild.once("close", () => resolve());
              }),
          );

          const termFiber = yield* Effect.forkChild(mgr.terminateBox("box-ondone-term"));
          yield* Effect.promise(() => termExportEntered);

          yield* TestClock.adjust("10 seconds");
          const t10Iso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS + 10_000));
          const termChildClosed = new Promise<void>((resolve) => {
            termChild.once("close", () => resolve());
          });
          termChild.stdin.end();
          yield* Effect.promise(() => termChildClosed);
          yield* mgr.touchActivity("box-ondone-term");

          releaseTermExport();
          const termRes = yield* Fiber.join(termFiber);
          expect(termRes).toEqual({ ok: true });

          const afterTerm = yield* store.getByBoxId("box-ondone-term");
          expect(afterTerm?.state).toBe("terminated");
          expect(afterTerm?.error).toBeNull();
          expect(afterTerm?.lastActiveAt).toBe(t0Iso);
          expect(afterTerm?.snapshotCreatedAt).toBe(t10Iso);
          expect(f.awsCalls).toContainEqual({
            op: "terminate",
            boxId: "box-ondone-term",
            instanceId: "i-ondone-term",
          });

          // 2. hibernateBox: exiting child process + direct touchActivity during export & after stop never cause stale_snapshot.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-ondone-hib",
              threadId: "t-ondone-hib",
              worktreePath: "/t3/worktrees/ondone-hib",
              instanceId: "i-ondone-hib",
              privateIp: "172.31.1.82",
              directEndpoint: agentHib.url,
              state: "running",
              lastActiveAt: t10Iso,
              createdAt: t10Iso,
              updatedAt: t10Iso,
            }),
          );
          const readyHib = yield* mgr.ensureBoxReady("box-ondone-hib");
          const hibChild = mgr.spawnNodeChildProcess(readyHib, {
            command: "sh",
            args: ["-c", "echo ready; cat >/dev/null"],
            cwd: "/t3/worktrees/ondone-hib",
            cgroup: "work",
          });
          yield* Effect.promise(
            () =>
              new Promise<void>((resolve, reject) => {
                hibChild.stdout.on("data", (chunk: Buffer) => {
                  if (chunk.toString("utf8").includes("ready")) resolve();
                });
                hibChild.once("error", reject);
                hibChild.once("close", () => resolve());
              }),
          );

          const hibFiber = yield* Effect.forkChild(mgr.hibernateBox("box-ondone-hib"));
          yield* Effect.promise(() => hibExportEntered);

          yield* TestClock.adjust("10 seconds");
          const t20Iso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS + 20_000));
          const hibChildClosed = new Promise<void>((resolve) => {
            hibChild.once("close", () => resolve());
          });
          hibChild.stdin.end();
          yield* Effect.promise(() => hibChildClosed);
          yield* mgr.touchActivity("box-ondone-hib");

          releaseHibExport();
          const hibRes = yield* Fiber.join(hibFiber);
          expect(hibRes).toEqual({ ok: true });

          const afterHib = yield* store.getByBoxId("box-ondone-hib");
          expect(afterHib?.state).toBe("hibernated");
          expect(afterHib?.error).toBeNull();
          expect(afterHib?.lastActiveAt).toBe(t10Iso);
          expect(afterHib?.snapshotCreatedAt).toBe(t20Iso);

          // 3. touchActivity on a stopped box is a no-op.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-stopped-notouch",
              threadId: "t-stopped-notouch",
              worktreePath: "/t3/worktrees/stopped-notouch",
              instanceId: "i-stopped-notouch",
              privateIp: null,
              directEndpoint: null,
              state: "stopped",
              stoppedAt: t20Iso,
              lastActiveAt: t10Iso,
              createdAt: t10Iso,
              updatedAt: t20Iso,
            }),
          );
          yield* TestClock.adjust("1 minute");
          yield* mgr.touchActivity("box-stopped-notouch");
          expect((yield* store.getByBoxId("box-stopped-notouch"))?.lastActiveAt).toBe(t10Iso);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "keeps lastActiveAt unchanged on heartbeat events so idle reap still stops the box",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-hb",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-hb"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );

        const layer = buildManagerLayer(f);
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          mgr.setThreadActivityChecker(() => Effect.succeed(false));
          const t0Iso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-hb",
              threadId: "t-hb",
              worktreePath: "/t3/worktrees/box-hb",
              instanceId: "i-hb",
              privateIp: "172.31.1.85",
              directEndpoint: agent.url,
              state: "running",
              lastActiveAt: t0Iso,
              createdAt: t0Iso,
              updatedAt: t0Iso,
            }),
          );

          yield* TestClock.adjust("5 minutes");
          const t5Iso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS + 5 * 60_000));
          const ev1 = yield* mgr.recordBoxEvent({ boxId: "box-hb", event: "heartbeat" });
          expect(ev1.ok).toBe(true);
          expect(ev1.box?.lastActiveAt).toBe(t0Iso);
          expect(ev1.box?.updatedAt).toBe(t5Iso);

          yield* TestClock.adjust("10 minutes");
          const t15Ms = BASE_TIME_MS + 15 * 60_000;
          const t15Iso = DateTime.formatIso(DateTime.makeUnsafe(t15Ms));
          const ev2 = yield* mgr.recordBoxEvent({ boxId: "box-hb", event: "heartbeat" });
          expect(ev2.box?.lastActiveAt).toBe(t0Iso);
          expect(ev2.box?.updatedAt).toBe(t15Iso);

          const reaped = yield* mgr.reap({ nowMs: t15Ms });
          expect(reaped.stopped).toContain("box-hb");
          expect((yield* store.getByBoxId("box-hb"))?.state).toBe("stopped");
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "marks snapshots stale when a turn is active during export and aborts idle stop if a new process spawns during export",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );

        let currentGate: { readonly entered: () => void; readonly wait: Promise<void> } | null =
          null;
        const armGate = () => {
          let entered!: () => void;
          let release!: () => void;
          const enteredP = new Promise<void>((resolve) => {
            entered = resolve;
          });
          const wait = new Promise<void>((resolve) => {
            release = resolve;
          });
          currentGate = { entered, wait };
          return { enteredP, release };
        };

        const makeAgent = (boxId: string, dirName: string) =>
          startMockSessionAgent({
            boxId,
            client: "usa-rs",
            publicKey: f.pair.publicKey,
            fsRoot: NodePath.join(f.tmp, dirName),
            onBeforeSnapshotExport: async () => {
              const g = currentGate;
              if (g !== null) {
                g.entered();
                await g.wait;
              }
            },
          });

        const agentStop = yield* Effect.acquireRelease(
          Effect.promise(() => makeAgent("box-active-stop", "agent-active-stop")),
          (started) => Effect.promise(() => started.close()),
        );
        const agentTerm = yield* Effect.acquireRelease(
          Effect.promise(() => makeAgent("box-active-term", "agent-active-term")),
          (started) => Effect.promise(() => started.close()),
        );
        const agentSpawn = yield* Effect.acquireRelease(
          Effect.promise(() => makeAgent("box-spawn-race", "agent-spawn-race")),
          (started) => Effect.promise(() => started.close()),
        );
        NodeFS.mkdirSync(NodePath.join(agentStop.state.fsRoot, "t3", "worktrees", "active-stop"), {
          recursive: true,
        });
        NodeFS.mkdirSync(NodePath.join(agentTerm.state.fsRoot, "t3", "worktrees", "active-term"), {
          recursive: true,
        });
        NodeFS.mkdirSync(NodePath.join(agentSpawn.state.fsRoot, "t3", "worktrees", "spawn-race"), {
          recursive: true,
        });

        const layer = buildManagerLayer(f);
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const t0Iso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
          const activeThreads = new Set<string>(["t-active-stop", "t-active-term"]);
          mgr.setThreadActivityChecker((tid) => Effect.sync(() => activeThreads.has(tid)));

          const spawnCat = (ready: T4SessionBoxManager.ReadySessionBox, cwd: string) =>
            Effect.promise(
              () =>
                new Promise<ReturnType<typeof mgr.spawnNodeChildProcess>>((resolve, reject) => {
                  const child = mgr.spawnNodeChildProcess(ready, {
                    command: "sh",
                    args: ["-c", "echo ready; cat >/dev/null"],
                    cwd,
                    cgroup: "ai-cli",
                  });
                  child.stdout.on("data", (chunk: Buffer) => {
                    if (chunk.toString("utf8").includes("ready")) resolve(child);
                  });
                  child.once("error", reject);
                }),
            );

          // 1. Forced stop while turn is active -> snapshot marked stale, so 5h reap preserves EBS.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-active-stop",
              threadId: "t-active-stop",
              worktreePath: "/t3/worktrees/active-stop",
              instanceId: "i-active-stop",
              privateIp: "172.31.1.91",
              directEndpoint: agentStop.url,
              state: "running",
              lastActiveAt: t0Iso,
              createdAt: t0Iso,
              updatedAt: t0Iso,
            }),
          );
          const readyStop = yield* mgr.ensureBoxReady("box-active-stop");
          const stopChild = yield* spawnCat(readyStop, "/t3/worktrees/active-stop");
          const g1 = armGate();
          yield* Effect.addFinalizer(() => Effect.sync(() => g1.release()));
          const stopFiber = yield* Effect.forkChild(
            mgr.stopBox("box-active-stop", { force: true }),
          );
          yield* Effect.promise(() => g1.enteredP);
          yield* TestClock.adjust("8 seconds");
          g1.release();
          expect(yield* Fiber.join(stopFiber)).toEqual({ ok: true });
          const stopChildClosed = new Promise<void>((resolve) => {
            stopChild.once("close", () => resolve());
          });
          stopChild.stdin.end();
          yield* Effect.promise(() => stopChildClosed);
          currentGate = null;

          activeThreads.delete("t-active-stop");
          yield* TestClock.adjust("5 hours");
          const reapAfterActiveStop = yield* mgr.reap();
          expect(reapAfterActiveStop.hibernated).not.toContain("box-active-stop");
          expect(reapAfterActiveStop.skipped).toContainEqual({
            boxId: "box-active-stop",
            reason: "stale_snapshot",
          });
          expect((yield* store.getByBoxId("box-active-stop"))?.state).toBe("stopped");
          expect(
            f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-active-stop"),
          ).toBe(false);

          // 2. Unforced terminate while turn is active (even if CLI exits mid-export) -> refuses EBS delete.
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(yield* Clock.currentTimeMillis));
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-active-term",
              threadId: "t-active-term",
              worktreePath: "/t3/worktrees/active-term",
              instanceId: "i-active-term",
              privateIp: "172.31.1.92",
              directEndpoint: agentTerm.url,
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const readyTerm = yield* mgr.ensureBoxReady("box-active-term");
          const termChild = yield* spawnCat(readyTerm, "/t3/worktrees/active-term");
          const g2 = armGate();
          yield* Effect.addFinalizer(() => Effect.sync(() => g2.release()));
          const termFiber = yield* Effect.forkChild(mgr.terminateBox("box-active-term"));
          yield* Effect.promise(() => g2.enteredP);
          yield* TestClock.adjust("8 seconds");
          const termChildClosed = new Promise<void>((resolve) => {
            termChild.once("close", () => resolve());
          });
          termChild.stdin.end();
          yield* Effect.promise(() => termChildClosed);
          g2.release();
          expect(yield* Fiber.join(termFiber)).toEqual({ ok: false, reason: "stale_snapshot" });
          const afterActiveTerm = yield* store.getByBoxId("box-active-term");
          expect(afterActiveTerm?.state).toBe("stopped");
          expect(afterActiveTerm?.instanceId).toBe("i-active-term");
          expect(
            f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-active-term"),
          ).toBe(false);

          // 3. Idle non-forced stop aborts if a pre-held handle spawns and exits a process during export.
          const nowIso2 = DateTime.formatIso(DateTime.makeUnsafe(yield* Clock.currentTimeMillis));
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-spawn-race",
              threadId: "t-spawn-race",
              worktreePath: "/t3/worktrees/spawn-race",
              instanceId: "i-spawn-race",
              privateIp: "172.31.1.93",
              directEndpoint: agentSpawn.url,
              state: "running",
              lastActiveAt: nowIso2,
              createdAt: nowIso2,
              updatedAt: nowIso2,
            }),
          );
          const readySpawn = yield* mgr.ensureBoxReady("box-spawn-race");
          const g3 = armGate();
          yield* Effect.addFinalizer(() => Effect.sync(() => g3.release()));
          const idleStopFiber = yield* Effect.forkChild(mgr.stopBox("box-spawn-race"));
          yield* Effect.promise(() => g3.enteredP);
          yield* TestClock.adjust("8 seconds");
          const lateChild = yield* spawnCat(readySpawn, "/t3/worktrees/spawn-race");
          const lateChildClosed = new Promise<void>((resolve) => {
            lateChild.once("close", () => resolve());
          });
          lateChild.stdin.end();
          yield* Effect.promise(() => lateChildClosed);
          g3.release();
          expect(yield* Fiber.join(idleStopFiber)).toEqual({
            ok: false,
            reason: "activity_during_export",
          });
          expect((yield* store.getByBoxId("box-spawn-race"))?.state).toBe("running");
          expect(f.awsCalls.some((c) => c.op === "stop" && c.boxId === "box-spawn-race")).toBe(
            false,
          );

          // 4. spot_reclaim while a turn is active still hibernates on a verified emergency snapshot
          //    and wakes onto a fresh on-demand instance instead of stranding on the reclaimed spot id.
          const agentSpotActive = yield* Effect.acquireRelease(
            Effect.promise(() => makeAgent("box-spot-active", "agent-spot-active")),
            (started) => Effect.promise(() => started.close()),
          );
          NodeFS.mkdirSync(
            NodePath.join(agentSpotActive.state.fsRoot, "t3", "worktrees", "spot-active"),
            { recursive: true },
          );
          f.agentByBoxId.set("box-spot-active", agentSpotActive);
          activeThreads.add("t-spot-active");
          const nowIso3 = DateTime.formatIso(DateTime.makeUnsafe(yield* Clock.currentTimeMillis));
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-spot-active",
              threadId: "t-spot-active",
              worktreePath: "/t3/worktrees/spot-active",
              instanceId: "i-spot-active",
              privateIp: "172.31.1.94",
              directEndpoint: agentSpotActive.url,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: nowIso3,
              createdAt: nowIso3,
              updatedAt: nowIso3,
            }),
          );
          const readySpot = yield* mgr.ensureBoxReady("box-spot-active");
          const spotChild = yield* spawnCat(readySpot, "/t3/worktrees/spot-active");
          const g4 = armGate();
          yield* Effect.addFinalizer(() => Effect.sync(() => g4.release()));
          const reclaimFiber = yield* Effect.forkChild(
            mgr.recordBoxEvent({
              boxId: "box-spot-active",
              event: "spot_reclaim",
              detail: "2m spot interruption",
            }),
          );
          yield* Effect.promise(() => g4.enteredP);
          yield* TestClock.adjust("5 seconds");
          const spotChildClosed = new Promise<void>((resolve) => {
            spotChild.once("close", () => resolve());
          });
          spotChild.stdin.end();
          yield* Effect.promise(() => spotChildClosed);
          g4.release();
          const reclaimRes = yield* Fiber.join(reclaimFiber);
          currentGate = null;

          expect(reclaimRes.ok).toBe(true);
          expect(reclaimRes.box?.state).toBe("hibernated");
          expect(reclaimRes.box?.pricingMode).toBe("on-demand");
          expect(reclaimRes.box?.instanceId).toBeNull();
          expect(reclaimRes.box?.error).toBe("spot_reclaim: 2m spot interruption");

          const wokenSpot = yield* mgr.ensureBoxReady("box-spot-active");
          expect(wokenSpot.box.state).toBe("running");
          expect(wokenSpot.box.pricingMode).toBe("on-demand");
          expect(
            f.awsCalls.some(
              (c) =>
                c.op === "launch" && c.boxId === "box-spot-active" && c.pricingMode === "on-demand",
            ),
          ).toBe(true);
          expect(f.awsCalls.some((c) => c.op === "start" && c.boxId === "box-spot-active")).toBe(
            false,
          );
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "leases preview ports strictly before /bootstrap on boot and wake, sends loopback env defaults, skips gracefully without previewProxyUrl, and continues booting without devPortRange when the port range is exhausted",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-port-boot",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-port-boot"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-port-boot", agent);

        const registerBootstrapsSeen: Array<number> = [];
        const customPreviewProxyDriver: T4SessionBoxManager.PreviewProxyDriver = {
          register: async (input) => {
            // Prove leasePreviewPorts registers with preview-proxy BEFORE agentBootstrap runs.
            registerBootstrapsSeen.push(agent.state.bootstraps.length);
            await f.previewProxyDriver.register(input);
          },
          unregister: async (input) => {
            await f.previewProxyDriver.unregister(input);
          },
          listRoutes: async (input) => await f.previewProxyDriver.listRoutes(input),
        };

        const layer = buildManagerLayer(f, {
          config: { devPortRange: { lo: 12000, hi: 12001 } },
          previewProxyDriver: customPreviewProxyDriver,
        });

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-port-boot",
              threadId: "t-port-boot",
              worktreePath: "/t3/worktrees/port-boot",
              state: "provisioning",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          // 1. Fresh boot leases 12000-12001 BEFORE /bootstrap and sets loopback defaults in bootstrap.env.
          const ready = yield* mgr.ensureBoxReady("box-port-boot");
          expect(ready.box.state).toBe("running");
          expect(registerBootstrapsSeen).toEqual([0]);
          expect(f.proxyRegisters).toEqual([{ boxId: "box-port-boot", ports: [12000, 12001] }]);
          expect(agent.state.bootstraps).toHaveLength(1);
          expect(agent.state.bootstraps[0]?.devPortRange).toBe("12000-12001");
          expect(agent.state.bootstraps[0]?.env).toMatchObject({
            T4_CLIENT: "usa-rs",
            T4_SESSION_BOX: "1",
            T4_BOX_ID: "box-port-boot",
            T4_UI_URL: "http://127.0.0.1:7040",
            T4_TOKEN_FILE: "/run/t4-secrets/t3-agents/token",
            DEV_HOST: "127.0.0.1",
            MOPE_PUBLIC_HOST: "100.115.75.17",
          });

          // 2. Second box while 12000-12001 is occupied still boots cleanly without devPortRange (never blocks or terminates EC2).
          const agentSecond = yield* Effect.acquireRelease(
            Effect.promise(() =>
              startMockSessionAgent({
                boxId: "box-port-exhausted",
                client: "usa-rs",
                publicKey: f.pair.publicKey,
                fsRoot: NodePath.join(f.tmp, "agent-port-exhausted"),
              }),
            ),
            (started) => Effect.promise(() => started.close()),
          );
          f.agentByBoxId.set("box-port-exhausted", agentSecond);
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-port-exhausted",
              threadId: "t-port-exhausted",
              worktreePath: "/t3/worktrees/port-exhausted",
              state: "provisioning",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const readyWithoutPort = yield* mgr.ensureBoxReady("box-port-exhausted");
          expect(readyWithoutPort.box.state).toBe("running");
          expect(agentSecond.state.bootstraps).toHaveLength(1);
          expect(agentSecond.state.bootstraps[0]?.devPortRange).toBeUndefined();
          expect(
            f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-port-exhausted"),
          ).toBe(false);

          // 3. Stop releases lease; waking re-leases preferred 12000-12001 strictly before second /bootstrap.
          expect(yield* mgr.stopBox("box-port-boot", { force: true })).toEqual({ ok: true });
          expect(f.proxyUnregisters).toEqual(["box-port-boot"]);
          const woken = yield* mgr.ensureBoxReady("box-port-boot");
          expect(woken.box.state).toBe("running");
          expect(registerBootstrapsSeen).toEqual([0, 1]);
          expect(agent.state.bootstraps).toHaveLength(2);
          expect(agent.state.bootstraps[1]?.devPortRange).toBe("12000-12001");
        }).pipe(Effect.provide(layer));

        // 4. When previewProxyUrl is absent, boot succeeds gracefully without registering ports.
        const agentNoProxy = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-no-proxy",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-no-proxy"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-no-proxy", agentNoProxy);
        const noProxyLayer = buildManagerLayer(f, {
          config: { previewProxyUrl: null, devPortRange: { lo: 12000, hi: 12010 } },
        });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-no-proxy",
              threadId: "t-no-proxy",
              worktreePath: "/t3/worktrees/no-proxy",
              state: "provisioning",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const ready = yield* mgr.ensureBoxReady("box-no-proxy");
          expect(ready.box.state).toBe("running");
          expect(agentNoProxy.state.bootstraps).toHaveLength(1);
          expect(agentNoProxy.state.bootstraps[0]?.devPortRange).toBeUndefined();
          expect(f.proxyRegisters.some((r) => r.boxId === "box-no-proxy")).toBe(false);
        }).pipe(Effect.provide(noProxyLayer));
      }),
  );

  it.effect(
    "gives a running box the ports it started without, and puts routes back after the relay restarts",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        let refuseBootstrap = false;
        const startAgent = Effect.fnUntraced(function* (boxId: string) {
          const agent = yield* Effect.acquireRelease(
            Effect.promise(() =>
              startMockSessionAgent({
                boxId,
                client: "usa-rs",
                publicKey: f.pair.publicKey,
                fsRoot: NodePath.join(f.tmp, boxId),
                onBootstrap: async () => {
                  if (refuseBootstrap) throw new Error("box did not answer");
                },
              }),
            ),
            (started) => Effect.promise(() => started.close()),
          );
          f.agentByBoxId.set(boxId, agent);
          return agent.state;
        });
        const first = yield* startAgent("box-first");
        const late = yield* startAgent("box-late");
        const asleep = yield* startAgent("box-asleep");

        // Ports for one box only, as on usa-rs past its hundredth.
        const range = { lo: 12000, hi: 12001 };
        const layer = buildManagerLayer(f, { config: { devPortRange: range } });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
          for (const name of ["first", "late", "asleep"]) {
            yield* store.upsertBox(
              makeBoxRow({
                boxId: `box-${name}`,
                threadId: `t-${name}`,
                worktreePath: `/t3/worktrees/${name}`,
                state: "provisioning",
                lastActiveAt: nowIso,
                createdAt: nowIso,
                updatedAt: nowIso,
              }),
            );
            yield* mgr.ensureBoxReady(`box-${name}`);
          }
          yield* mgr.stopBox("box-asleep", { force: true });
          const lateRow = yield* mgr.getBoxById("box-late");
          const pairs = () =>
            [...f.proxyRoutes].map(([port, { boxId, targetHost }]) => [port, boxId, targetHost]);
          const firstPair = [
            [12000, "box-first", "172.31.10.20"],
            [12001, "box-first", "172.31.10.20"],
          ];
          const latePair = [
            [12002, "box-late", "172.31.10.20"],
            [12003, "box-late", "172.31.10.20"],
          ];

          // No pair is free: nobody is disturbed.
          expect(yield* mgr.syncPreviewPorts()).toBe(0);
          expect(late.bootstraps.map(({ devPortRange }) => devPortRange)).toEqual([undefined]);
          expect(pairs()).toEqual(firstPair);

          // The range grows. A box that does not answer is asked again, about the same pair.
          range.hi = 12005;
          refuseBootstrap = true;
          expect(yield* mgr.syncPreviewPorts()).toBe(0);
          refuseBootstrap = false;
          expect(yield* mgr.syncPreviewPorts()).toBe(1);
          expect(late.bootstraps.slice(1)).toEqual([
            { devPortRange: "12002-12003" },
            { devPortRange: "12002-12003" },
          ]);
          expect(pairs()).toEqual([...firstPair, ...latePair]);

          // It was told once, started nothing, and still has the same machine.
          expect(yield* mgr.syncPreviewPorts()).toBe(0);
          expect(late.bootstraps).toHaveLength(3);
          expect(late.spawns).toEqual([]);
          expect(yield* mgr.getBoxById("box-late")).toEqual({
            ...lateRow,
            preferredPortLo: 12002,
            updatedAt: expect.any(String),
          });

          // The relay restarts and has forgotten everything; the sleeping box stays out of it.
          // A route it refuses does not keep the others away, and is tried again.
          f.proxyRoutes.clear();
          f.proxyRefuses.add("box-first");
          expect(yield* mgr.syncPreviewPorts()).toBe(0);
          expect(pairs()).toEqual(latePair);
          f.proxyRefuses.clear();
          expect(yield* mgr.syncPreviewPorts()).toBe(0);
          expect(pairs()).toEqual([...latePair, ...firstPair]);
          expect([first, late, asleep].map(({ bootstraps }) => bootstraps.length)).toEqual([
            1, 3, 1,
          ]);

          // With every route in place nothing is sent again.
          const registersBefore = f.proxyRegisters.length;
          expect(yield* mgr.syncPreviewPorts()).toBe(0);
          expect(f.proxyRegisters).toHaveLength(registersBefore);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "tells every running box its ports again after a T3 start, but not one that lost its memory, also while the relay is down",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const layer = buildManagerLayer(f, {
          config: { devPortRange: { lo: 12000, hi: 12599 } },
          previewProxyDriver: {
            ...f.previewProxyDriver,
            listRoutes: async () => {
              throw new Error("connect ECONNREFUSED");
            },
          },
        });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
          const agents = yield* Effect.forEach(["kept", "rebooted"], (name) =>
            Effect.gen(function* () {
              const boxId = `box-${name}`;
              const agent = yield* Effect.acquireRelease(
                Effect.promise(() =>
                  startMockSessionAgent({
                    boxId,
                    client: "usa-rs",
                    publicKey: f.pair.publicKey,
                    fsRoot: NodePath.join(f.tmp, name),
                  }),
                ),
                (started) => Effect.promise(() => started.close()),
              );
              agent.state.bootstrapped = name === "kept";
              yield* store.upsertBox(
                makeBoxRow({
                  boxId,
                  threadId: `t-${name}`,
                  worktreePath: `/t3/worktrees/${name}`,
                  instanceId: `i-${name}`,
                  privateIp: "172.31.10.20",
                  directEndpoint: agent.url,
                  state: "running",
                  lastActiveAt: nowIso,
                  createdAt: nowIso,
                  updatedAt: nowIso,
                }),
              );
              yield* mgr.leasePreviewPorts({ boxId, threadId: `t-${name}` });
              return agent.state;
            }),
          );

          expect(yield* mgr.syncPreviewPorts()).toBe(1);
          expect(yield* mgr.syncPreviewPorts()).toBe(0);
          expect(agents.map(({ bootstraps }) => bootstraps)).toEqual([
            [{ devPortRange: "12000-12001" }],
            [],
          ]);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "syncs live /run/t4-secrets RAM files (following files symlink, excluding client.token and plaud) into bootstrap and /secrets/sync on gen change",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-ram-sec",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-ram-sec"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-ram-sec", agent);

        const secretsDir = NodePath.join(f.tmp, "run-t4-secrets");
        const rev1Files = NodePath.join(secretsDir, ".rev-42", "files");
        const outsideFile = NodePath.join(f.tmp, "outside-secret.txt");
        NodeFS.writeFileSync(outsideFile, "MUST_NEVER_ESCAPE");
        NodeFS.mkdirSync(NodePath.join(rev1Files, "usa-rs", "backend"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(rev1Files, "certs"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(rev1Files, "private", "plaud"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(rev1Files, "plaud"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(secretsDir, "aws"), { recursive: true });

        NodeFS.writeFileSync(
          NodePath.join(rev1Files, "usa-rs", "backend", ".env"),
          "DB_URL=postgres://dev-v1\n",
        );
        NodeFS.writeFileSync(NodePath.join(rev1Files, "certs", "ca.pem"), "CERT-V1\n");
        NodeFS.writeFileSync(
          NodePath.join(rev1Files, "private", "plaud", "oauth.json"),
          '{"plaud":"never"}',
        );
        NodeFS.writeFileSync(NodePath.join(rev1Files, "plaud", "token.txt"), "plaud-never");
        NodeFS.writeFileSync(NodePath.join(rev1Files, "client.token"), "nested-broker-never");
        NodeFS.symlinkSync(outsideFile, NodePath.join(rev1Files, "escape-link"));
        NodeFS.symlinkSync(".rev-42/files", NodePath.join(secretsDir, "files"));

        NodeFS.writeFileSync(NodePath.join(secretsDir, "client.token"), "mserv-broker-secret");
        NodeFS.writeFileSync(NodePath.join(secretsDir, "env.sh"), "export API_KEY='v1'\n");
        NodeFS.writeFileSync(NodePath.join(secretsDir, "env.json"), '{"API_KEY":"v1"}');
        NodeFS.writeFileSync(NodePath.join(secretsDir, "env.dotenv"), "API_KEY=v1\n");
        NodeFS.writeFileSync(
          NodePath.join(secretsDir, "aws", "credentials"),
          "[usa-rs]\naws_access_key_id=AKIAV1\n",
        );
        NodeFS.writeFileSync(NodePath.join(secretsDir, "gen"), "42\n");

        const legacyDefaultsEnv = NodePath.join(f.tmp, "legacy-defaults.env");
        NodeFS.writeFileSync(legacyDefaultsEnv, "LEGACY_DEFAULT=1\n");

        const layer = buildManagerLayer(f, {
          env: {
            T4_SECRETS_DIR: secretsDir,
            T4_DEFAULTS_ENV_FILE: legacyDefaultsEnv,
          },
        });

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-ram-sec",
              threadId: "t-ram-sec",
              worktreePath: "/t3/worktrees/ram-sec",
              state: "provisioning",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          const ready = yield* mgr.ensureBoxReady("box-ram-sec");
          expect(ready.box.state).toBe("running");

          const bootSecrets = agent.state.bootstraps[0]?.secrets;
          expect(bootSecrets).toBeDefined();
          expect(bootSecrets?.["gen"]).toBe("42\n");
          expect(bootSecrets?.["env.sh"]).toBe("export API_KEY='v1'\n");
          expect(bootSecrets?.["env.json"]).toBe('{"API_KEY":"v1"}');
          expect(bootSecrets?.["env.dotenv"]).toBe("API_KEY=v1\n");
          expect(bootSecrets?.["aws/credentials"]).toBe("[usa-rs]\naws_access_key_id=AKIAV1\n");
          expect(bootSecrets?.["files/usa-rs/backend/.env"]).toBe("DB_URL=postgres://dev-v1\n");
          expect(bootSecrets?.["files/certs/ca.pem"]).toBe("CERT-V1\n");
          expect(bootSecrets?.["defaults/.env"]).toBe("LEGACY_DEFAULT=1\n");
          // Strictly excluded broker auth, plaud paths, and inner symlinks.
          expect(bootSecrets?.["client.token"]).toBeUndefined();
          expect(bootSecrets?.["files/client.token"]).toBeUndefined();
          expect(bootSecrets?.["files/private/plaud/oauth.json"]).toBeUndefined();
          expect(bootSecrets?.["files/plaud/token.txt"]).toBeUndefined();
          expect(bootSecrets?.["files/escape-link"]).toBeUndefined();
          // Generation key is written last so remote readers see consistent files first.
          expect(Object.keys(bootSecrets ?? {}).at(-1)).toBe("gen");

          // The first pass sends the current files; unchanged gen does not broadcast again.
          expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(1);
          expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(0);
          expect(agent.state.secretSyncs).toHaveLength(1);
          expect(agent.state.secretSyncs[0]?.envFiles).toEqual(bootSecrets);

          // Simulate Bitwarden refresh to rev 43: update files, remove certs/ca.pem, add new file, bump gen.
          const rev2Files = NodePath.join(secretsDir, ".rev-43", "files");
          NodeFS.mkdirSync(NodePath.join(rev2Files, "usa-rs", "backend"), { recursive: true });
          NodeFS.mkdirSync(NodePath.join(rev2Files, "private", "plaud"), { recursive: true });
          NodeFS.writeFileSync(
            NodePath.join(rev2Files, "usa-rs", "backend", ".env"),
            "DB_URL=postgres://dev-v2\n",
          );
          NodeFS.writeFileSync(NodePath.join(rev2Files, "new.env"), "NEW_KEY=1\n");
          NodeFS.writeFileSync(
            NodePath.join(rev2Files, "private", "plaud", "secret.json"),
            '{"plaud":"still-never"}',
          );
          const tmpLink = NodePath.join(secretsDir, "files.tmp");
          NodeFS.symlinkSync(".rev-43/files", tmpLink);
          NodeFS.renameSync(tmpLink, NodePath.join(secretsDir, "files"));
          NodeFS.writeFileSync(NodePath.join(secretsDir, "env.sh"), "export API_KEY='v2'\n");
          NodeFS.writeFileSync(NodePath.join(secretsDir, "env.json"), '{"API_KEY":"v2"}');
          NodeFS.writeFileSync(NodePath.join(secretsDir, "env.dotenv"), "API_KEY=v2\n");
          NodeFS.writeFileSync(NodePath.join(secretsDir, "gen"), "43\n");

          expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(1);
          expect(agent.state.secretSyncs).toHaveLength(2);
          const envFiles = agent.state.secretSyncs[1]?.envFiles;
          expect(envFiles?.["gen"]).toBe("43\n");
          expect(envFiles?.["env.sh"]).toBe("export API_KEY='v2'\n");
          expect(envFiles?.["env.json"]).toBe('{"API_KEY":"v2"}');
          expect(envFiles?.["env.dotenv"]).toBe("API_KEY=v2\n");
          expect(envFiles?.["aws/credentials"]).toBe("[usa-rs]\naws_access_key_id=AKIAV1\n");
          expect(envFiles?.["files/usa-rs/backend/.env"]).toBe("DB_URL=postgres://dev-v2\n");
          expect(envFiles?.["files/new.env"]).toBe("NEW_KEY=1\n");
          expect(envFiles?.["files/certs/ca.pem"]).toBeNull();
          expect(envFiles?.["client.token"]).toBeUndefined();
          expect(envFiles?.["files/private/plaud/secret.json"]).toBeUndefined();
          expect(Object.keys(envFiles ?? {}).at(-1)).toBe("gen");

          // Subsequent poll with unchanged gen is a no-op.
          expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(0);
          expect(agent.state.secretSyncs).toHaveLength(2);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "sends logins and secrets that changed while T3 was down to a box that stayed up (AI-826)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-stayed-up",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-stayed-up"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-stayed-up", agent);

        const secretsDir = NodePath.join(f.tmp, "run-t4-secrets");
        const appEnv = NodePath.join(secretsDir, "files", "usa-rs", ".env");
        const aiProxyTokenFile = NodePath.join(f.tmp, "ai-proxy.token");
        const codexHome = NodePath.join(f.homeDir, ".codex");
        NodeFS.mkdirSync(NodePath.dirname(appEnv), { recursive: true });
        NodeFS.mkdirSync(codexHome, { recursive: true });
        const codexLogin = (version: number) =>
          JSON.stringify({
            tokens: { access_token: `codex-v${version}` },
            last_refresh: `2026-12-29T1${version}:00:00.000Z`,
          });
        const writeVersion = (version: number) => {
          NodeFS.writeFileSync(aiProxyTokenFile, `key-v${version}\n`);
          NodeFS.writeFileSync(NodePath.join(codexHome, "auth.json"), codexLogin(version));
          NodeFS.writeFileSync(appEnv, `APP_SECRET=v${version}\n`);
          NodeFS.writeFileSync(NodePath.join(secretsDir, "gen"), `${version}\n`);
        };

        const storeLayer = T4SessionBoxStore.layerWithOptions({
          activeIndexPath: f.baseConfig.activeIndexPath,
        }).pipe(Layer.provide(T4Sql.layerMemory));
        const makeMgrLayer = () =>
          T4SessionBoxManager.layerWithOptions({
            config: () => f.baseConfig,
            env: {
              T4_SECRETS_DIR: secretsDir,
              T4_AI_PROXY_TOKEN_FILE: aiProxyTokenFile,
              T4_CODEX_SHARED_HOME: codexHome,
              T4_CLIENT_DIR: NodePath.join(f.tmp, "missing-client"),
              T4_DEFAULTS_DIR: NodePath.join(f.tmp, "missing-defaults"),
            },
            awsDriver: f.awsDriver,
            previewProxyDriver: f.previewProxyDriver,
            homeDir: f.homeDir,
            healthPollIntervalMs: 25,
            healthTimeoutMs: 5_000,
          });

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-stayed-up",
              threadId: "t-stayed-up",
              worktreePath: "/t3/worktrees/stayed-up",
              state: "provisioning",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          writeVersion(1);
          yield* Effect.gen(function* () {
            const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
            yield* mgr.ensureBoxReady("box-stayed-up");
            yield* mgr.pollCredentialChangesAndBroadcast();
          }).pipe(Effect.provide(makeMgrLayer()));
          expect(agent.state.bootstraps[0]?.secrets?.["ai-proxy.token"]).toBe("key-v1");
          const syncsBeforeRestart = agent.state.secretSyncs.length;

          writeVersion(2);

          yield* Effect.gen(function* () {
            const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
            expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(1);
            expect(agent.state.secretSyncs).toHaveLength(syncsBeforeRestart + 1);
            const sent = agent.state.secretSyncs.at(-1);
            expect(sent?.envFiles?.["ai-proxy.token"]).toBe("key-v2");
            expect(sent?.codexAccounts?.["main"]).toEqual({
              authJson: codexLogin(2),
              lastRefresh: "2026-12-29T12:00:00.000Z",
            });
            expect(sent?.envFiles?.["files/usa-rs/.env"]).toBe("APP_SECRET=v2\n");
            expect(sent?.envFiles?.["gen"]).toBe("2\n");
            expect(Object.keys(sent?.envFiles ?? {}).at(-1)).toBe("gen");

            expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(0);
            expect(agent.state.secretSyncs).toHaveLength(syncsBeforeRestart + 1);
          }).pipe(Effect.provide(makeMgrLayer()));
        }).pipe(Effect.provide(storeLayer));
      }),
  );

  it.effect(
    "keeps trying a running box that cannot be reached when T3 starts until it has the current key (AI-826)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-late-relay",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-late-relay"),
              initialBootstrapped: true,
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentPort = Number.parseInt(new URL(agent.url).port, 10);
        let reachable = false;
        const relay = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockRelayConnectProxy({
              onConnect: () =>
                reachable
                  ? { targetHost: "127.0.0.1", targetPort: agentPort }
                  : { rejectStatusLine: "HTTP/1.1 502 Bad Gateway" },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const aiProxyTokenFile = NodePath.join(f.tmp, "ai-proxy.token");
        NodeFS.writeFileSync(aiProxyTokenFile, "key-v2\n");

        const layer = buildManagerLayer(f, {
          config: { relayProxyUrl: relay.url },
          env: { T4_AI_PROXY_TOKEN_FILE: aiProxyTokenFile },
        });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-late-relay",
              threadId: "t-late-relay",
              worktreePath: "/t3/worktrees/late-relay",
              instanceId: "i-late-relay",
              privateIp: "172.31.10.20",
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          // Two misses also run the check that asks AWS about the box; it must stay queued.
          expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(0);
          expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(0);
          expect(agent.state.secretSyncs).toHaveLength(0);

          reachable = true;
          expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(1);
          expect(agent.state.secretSyncs).toHaveLength(1);
          expect(agent.state.secretSyncs[0]?.envFiles?.["ai-proxy.token"]).toBe("key-v2");

          expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(0);
          expect(agent.state.secretSyncs).toHaveLength(1);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect("sends a changed /defaults or /client to boxes that are already running", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(BASE_TIME_MS);
      const f = yield* Effect.acquireRelease(
        Effect.sync(() => makeFixture()),
        (fixture) => Effect.sync(() => fixture.cleanup()),
      );
      const write = (root: string, rel: string, text: string) => {
        const file = NodePath.join(f.tmp, root, rel);
        NodeFS.mkdirSync(NodePath.dirname(file), { recursive: true });
        NodeFS.writeFileSync(file, text);
        // One time for every version: an edit of the same length must still arrive.
        NodeFS.utimesSync(file, BASE_TIME_MS / 1000, BASE_TIME_MS / 1000);
      };
      const read = (root: string, rel: string) => {
        const file = NodePath.join(f.tmp, root, rel);
        return NodeFS.existsSync(file) ? NodeFS.readFileSync(file, "utf8") : null;
      };
      write("defaults", "AGENTS.md", "old rules");
      write("defaults", "bin/hook", "old hook");
      write("defaults", "bin/__pycache__/hook.pyc", "1");
      write("defaults", ".env", "SECRET=1");
      write("client", "AGENTS.md", "old client rules");
      write("client", "skills-shared", "plaud");

      const boxes = ["busy", "failing", "asleep"] as const;
      const agents = new Map<string, StartedMockSessionAgent>();
      for (const name of boxes) {
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: `box-${name}`,
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, name),
              onBootstrap: (req, fsRoot) => {
                const defaultsDir = NodePath.join(fsRoot, "defaults");
                NodeFS.mkdirSync(defaultsDir, { recursive: true });
                const archive = NodePath.join(fsRoot, "bootstrap.tar");
                NodeFS.writeFileSync(archive, Buffer.from(req.defaultsBundleB64!, "base64"));
                NodeChildProcess.execFileSync("tar", ["-xf", archive, "-C", defaultsDir]);
                NodeFS.writeFileSync(
                  NodePath.join(defaultsDir, ".defaults-hash"),
                  `${req.defaultsHash}\n`,
                );
              },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        agents.set(name, agent);
        f.agentByBoxId.set(`box-${name}`, agent);
      }
      const busy = agents.get("busy")!.state;
      const failing = agents.get("failing")!.state;
      const asleep = agents.get("asleep")!.state;
      const layer = buildManagerLayer(f, {
        clientDir: NodePath.join(f.tmp, "client"),
        env: { T4_DEFAULTS_DIR: NodePath.join(f.tmp, "defaults") },
        config: { previewProxyUrl: null },
      });

      yield* Effect.gen(function* () {
        const store = yield* T4SessionBoxStore.T4SessionBoxStore;
        const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
        const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
        for (const name of boxes) {
          yield* store.upsertBox(
            makeBoxRow({
              boxId: `box-${name}`,
              threadId: `t-${name}`,
              worktreePath: `/t3/worktrees/${name}`,
              state: "provisioning",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* mgr.ensureBoxReady(`box-${name}`);
        }
        yield* mgr.stopBox("box-asleep", { force: true });
        const asleepRow = yield* mgr.getBoxById("box-asleep");
        const busyRow = yield* mgr.getBoxById("box-busy");

        // Bootstrap leaves no version for /client, so the first round sends that small one.
        expect(yield* mgr.syncDefaultsToRunningBoxes()).toBe(0);
        expect(yield* mgr.syncDefaultsToRunningBoxes()).toBe(2);
        expect(busy.fsWriteCalls.map((call) => call.path)).toEqual(["/tmp/t4-client-update"]);
        const spawnsWhenCurrent = busy.spawns.length;
        write("defaults", "bin/__pycache__/hook.pyc", "22");
        expect(yield* mgr.syncDefaultsToRunningBoxes()).toBe(0);
        expect(busy.spawns.length).toBe(spawnsWhenCurrent);

        const runningHook = NodeFS.openSync(NodePath.join(f.tmp, "busy/defaults/bin/hook"), "r");
        yield* Effect.addFinalizer(() => Effect.sync(() => NodeFS.closeSync(runningHook)));
        write("busy", "client/secrets/token", "stays");
        write("defaults", "AGENTS.md", "new rules: act or ask");
        write("defaults", "bin/hook", "new hook, longer");
        write("client", "AGENTS.md", "new client rules");
        failing.fsWriteErrorStatus = 500;
        expect(yield* mgr.syncDefaultsToRunningBoxes()).toBe(0);
        expect(yield* mgr.syncDefaultsToRunningBoxes()).toBe(1);

        expect(read("busy", "defaults/AGENTS.md")).toBe("new rules: act or ask");
        expect(read("busy", "defaults/bin/hook")).toBe("new hook, longer");
        expect(NodeFS.readFileSync(runningHook, "utf8")).toBe("old hook");
        expect(read("busy", "client/AGENTS.md")).toBe("new client rules");
        expect(read("busy", "client/skills-shared")).toBe("plaud");
        expect(read("busy", "client/secrets/token")).toBe("stays");
        expect(read("busy", "defaults/.env")).toBeNull();
        expect(NodeFS.existsSync(NodePath.join(f.tmp, "busy/defaults/bin/__pycache__"))).toBe(
          false,
        );
        expect(NodeFS.readdirSync(NodePath.join(f.tmp, "busy/tmp"))).toEqual([]);
        expect(read("failing", "defaults/AGENTS.md")).toBe("old rules");

        // The failed box waits its turn, then catches up on its own.
        failing.fsWriteErrorStatus = null;
        expect(yield* mgr.syncDefaultsToRunningBoxes()).toBe(0);
        yield* TestClock.adjust("5 minutes");
        expect(yield* mgr.syncDefaultsToRunningBoxes()).toBe(1);
        expect(read("failing", "defaults/AGENTS.md")).toBe("new rules: act or ask");

        // Nobody was woken, bootstrapped again or marked active, and the sleeping box heard nothing.
        expect([busy, failing, asleep].map((state) => state.bootstraps.length)).toEqual([1, 1, 1]);
        expect(asleep.spawns).toEqual([]);
        expect(asleep.fsWriteCalls).toEqual([]);
        expect(yield* mgr.getBoxById("box-asleep")).toEqual(asleepRow);
        expect(yield* mgr.getBoxById("box-busy")).toEqual(busyRow);

        yield* mgr.ensureBoxReady("box-asleep");
        expect(yield* mgr.syncDefaultsToRunningBoxes()).toBe(1);
        expect(asleep.fsWriteCalls.map((call) => call.path)).toEqual(["/tmp/t4-client-update"]);
        expect(read("asleep", "client/AGENTS.md")).toBe("new client rules");
      }).pipe(Effect.scoped, Effect.provide(layer));
    }),
  );

  it.effect(
    "bundles only safe /client/{AGENTS.md,ui-proof.json,skills/**} as cached clientBundleB64 and pushes ~/.aws/config via sharedHome while rejecting .aws/credentials",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-client-overlay",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-client-overlay"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-client-overlay", agent);

        const clientDir = NodePath.join(f.tmp, "client");
        const outsideTarget = NodePath.join(f.tmp, "outside.txt");
        NodeFS.writeFileSync(outsideTarget, "DO_NOT_BUNDLE");

        // Allowlisted files.
        NodeFS.mkdirSync(NodePath.join(clientDir, "skills", "usa-rs-root-cause", "ref"), {
          recursive: true,
        });
        NodeFS.writeFileSync(NodePath.join(clientDir, "AGENTS.md"), "# Client Rules v1\n");
        NodeFS.writeFileSync(
          NodePath.join(clientDir, "ui-proof.json"),
          '{"headers":{"x-edge":"ok"}}\n',
        );
        NodeFS.writeFileSync(
          NodePath.join(clientDir, "skills", "usa-rs-root-cause", "SKILL.md"),
          "# Root cause skill\n",
        );
        NodeFS.writeFileSync(
          NodePath.join(clientDir, "skills", "usa-rs-root-cause", "ref", "guide.md"),
          "guide\n",
        );

        // Strictly excluded paths inside /client and /client/skills.
        NodeFS.mkdirSync(NodePath.join(clientDir, "home", "user"), { recursive: true });
        NodeFS.writeFileSync(NodePath.join(clientDir, "home", "user", "data.txt"), "home-data");
        NodeFS.mkdirSync(NodePath.join(clientDir, "backups"), { recursive: true });
        NodeFS.writeFileSync(NodePath.join(clientDir, "backups", "huge.sql"), "backup-data");
        NodeFS.mkdirSync(NodePath.join(clientDir, "session-relay"), { recursive: true });
        NodeFS.writeFileSync(NodePath.join(clientDir, "session-relay", "relay.json"), "{}");
        NodeFS.writeFileSync(NodePath.join(clientDir, ".env"), "SECRET=1\n");
        NodeFS.writeFileSync(NodePath.join(clientDir, ".env.local"), "SECRET=2\n");
        NodeFS.writeFileSync(NodePath.join(clientDir, "unrelated.txt"), "skip");
        NodeFS.symlinkSync(outsideTarget, NodePath.join(clientDir, "secrets"));
        NodeFS.writeFileSync(NodePath.join(clientDir, "skills", ".env"), "SKILL_SECRET=1\n");
        NodeFS.writeFileSync(
          NodePath.join(clientDir, "skills", "usa-rs-root-cause", ".env.prod"),
          "SKILL_SECRET=2\n",
        );
        NodeFS.mkdirSync(NodePath.join(clientDir, "skills", "private", "plaud"), {
          recursive: true,
        });
        NodeFS.writeFileSync(
          NodePath.join(clientDir, "skills", "private", "plaud", "SKILL.md"),
          "plaud-skill",
        );
        NodeFS.symlinkSync(outsideTarget, NodePath.join(clientDir, "skills", "bad-symlink.md"));

        // Non-secret ~/.aws/config (pushed via sharedHome) + static ~/.aws/credentials (never pushed/accepted).
        const awsConfigContent =
          "[profile usa-rs]\ncredential_process = /defaults/bin/t4-aws-creds usa-rs\n";
        NodeFS.mkdirSync(NodePath.join(f.homeDir, ".aws"), { recursive: true });
        NodeFS.writeFileSync(NodePath.join(f.homeDir, ".aws", "config"), awsConfigContent, {
          mode: 0o600,
        });
        NodeFS.writeFileSync(
          NodePath.join(f.homeDir, ".aws", "credentials"),
          "[default]\naws_secret_access_key=NEVER\n",
          { mode: 0o600 },
        );

        const listTarGzEntries = (b64: string): ReadonlyArray<string> => {
          const buf = Buffer.from(b64, "base64");
          expect(buf[0]).toBe(0x1f);
          expect(buf[1]).toBe(0x8b);
          const out = NodeChildProcess.execFileSync("tar", ["-ztf", "-"], {
            input: buf,
            encoding: "utf8",
          });
          return out
            .split(/\r?\n/)
            .map((line) => line.trim())
            .filter(Boolean)
            .toSorted();
        };

        const layer = buildManagerLayer(f, {
          clientDir,
          config: { previewProxyUrl: null },
        });

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-client-overlay",
              threadId: "t-client-overlay",
              worktreePath: "/t3/worktrees/client-overlay",
              state: "provisioning",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          const ready = yield* mgr.ensureBoxReady("box-client-overlay");
          expect(ready.box.state).toBe("running");

          const boot1 = agent.state.bootstraps[0];
          expect(boot1?.clientBundleB64).toBeDefined();
          expect(listTarGzEntries(boot1!.clientBundleB64!)).toEqual([
            "AGENTS.md",
            "skills/usa-rs-root-cause/SKILL.md",
            "skills/usa-rs-root-cause/ref/guide.md",
            "ui-proof.json",
          ]);

          // ~/.aws/config is pushed in sharedHome; ~/.aws/credentials is never included.
          const awsEntry = boot1?.sharedHome?.[".aws/config"];
          expect(awsEntry).toBeDefined();
          expect(Buffer.from(awsEntry!.contentB64, "base64").toString("utf8")).toBe(
            awsConfigContent,
          );
          expect(awsEntry!.sha256).toBe(
            NodeCrypto.createHash("sha256").update(awsConfigContent).digest("hex"),
          );
          expect(boot1?.sharedHome?.[".aws/credentials"]).toBeUndefined();

          // syncSharedHomeFromBox still rejects static .aws/credentials.
          const rejectedCreds = yield* Effect.result(
            mgr.syncSharedHomeFromBox({
              boxId: "box-client-overlay",
              relPath: ".aws/credentials",
              contentB64: Buffer.from("static-creds", "utf8").toString("base64"),
            }),
          );
          expect(rejectedCreds._tag).toBe("Failure");

          // Stop + wake with unchanged /client reuses cached clientBundleB64 identically.
          expect(yield* mgr.stopBox("box-client-overlay", { force: true })).toEqual({ ok: true });
          yield* mgr.ensureBoxReady("box-client-overlay");
          expect(agent.state.bootstraps[1]?.clientBundleB64).toBe(boot1!.clientBundleB64);

          // Same-length edit to AGENTS.md invalidates the cache and ships updated content.
          expect(yield* mgr.stopBox("box-client-overlay", { force: true })).toEqual({ ok: true });
          NodeFS.writeFileSync(NodePath.join(clientDir, "AGENTS.md"), "# Client Rules v2\n");
          yield* mgr.ensureBoxReady("box-client-overlay");
          const boot3B64 = agent.state.bootstraps[2]?.clientBundleB64;
          expect(boot3B64).toBeDefined();
          expect(boot3B64).not.toBe(boot1!.clientBundleB64);
          const extracted = NodeChildProcess.execFileSync("tar", ["-zxOf", "-", "AGENTS.md"], {
            input: Buffer.from(boot3B64!, "base64"),
            encoding: "utf8",
          });
          expect(extracted).toBe("# Client Rules v2\n");
        }).pipe(Effect.provide(layer));

        // Client dir containing only excluded items omits clientBundleB64 entirely.
        const excludedOnlyDir = NodePath.join(f.tmp, "client-excluded-only");
        NodeFS.mkdirSync(NodePath.join(excludedOnlyDir, "home"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(excludedOnlyDir, "backups"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(excludedOnlyDir, "skills", "private", "plaud"), {
          recursive: true,
        });
        NodeFS.writeFileSync(NodePath.join(excludedOnlyDir, ".env"), "NO=1\n");
        NodeFS.writeFileSync(NodePath.join(excludedOnlyDir, "backups", "a.sql"), "big");
        NodeFS.writeFileSync(NodePath.join(excludedOnlyDir, "skills", ".env"), "NO=2\n");
        NodeFS.writeFileSync(
          NodePath.join(excludedOnlyDir, "skills", "private", "plaud", "SKILL.md"),
          "no",
        );
        NodeFS.symlinkSync(outsideTarget, NodePath.join(excludedOnlyDir, "AGENTS.md"));

        const agentEmpty = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-client-empty",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-client-empty"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-client-empty", agentEmpty);

        const emptyClientLayer = buildManagerLayer(f, {
          clientDir: excludedOnlyDir,
          config: { previewProxyUrl: null },
        });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-client-empty",
              threadId: "t-client-empty",
              worktreePath: "/t3/worktrees/client-empty",
              state: "provisioning",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* mgr.ensureBoxReady("box-client-empty");
          expect(agentEmpty.state.bootstraps[0]?.clientBundleB64).toBeUndefined();
        }).pipe(Effect.provide(emptyClientLayer));
      }),
  );

  it.effect.each([
    { when: "the project has a setup script", runs: "project" },
    { when: "the project has no setup script", runs: "plain", scripts: [] },
    {
      when: "a link below full access started the thread",
      runs: "plain",
      thread: Effect.succeed({
        projectId: "p-1",
        linkOrigin: { sessionId: "link-1", label: "Laptop", access: "auto" },
      }),
    },
    { when: "the thread is not there", runs: "plain", thread: Effect.succeed(null) },
    { when: "the thread cannot be read", runs: "plain", thread: Effect.fail("disk I/O error") },
    { when: "the project cannot be read", runs: "plain", project: Effect.die("no database") },
  ])("a rebuilt box runs the $runs setup when $when, a woken one none (AI-940)", (given) =>
    Effect.gen(function* () {
      yield* TestClock.setTime(BASE_TIME_MS);
      const f = yield* Effect.acquireRelease(Effect.sync(makeFixture), (fixture) =>
        Effect.sync(() => fixture.cleanup()),
      );
      const agent = yield* Effect.acquireRelease(
        Effect.promise(() =>
          startMockSessionAgent({
            boxId: "box-rebuilt",
            client: "usa-rs",
            publicKey: f.pair.publicKey,
            fsRoot: NodePath.join(f.tmp, "agent-rebuilt"),
          }),
        ),
        (started) => Effect.promise(() => started.close()),
      );
      f.setDefaultAgent(agent);
      const snapshotPath = NodePath.join(f.tmp, "saved.tar.zst");
      NodeFS.writeFileSync(snapshotPath, "saved copy");
      const setup = {
        id: "setup",
        name: "Setup",
        command: `[[ -v T3CODE_WORKTREE_PATH || -v T3CODE_PROJECT_ROOT ]] || touch set-up`,
        icon: "configure" as const,
        runOnWorktreeCreate: true,
      };
      const other = { ...setup, id: "test", command: "touch wrong", runOnWorktreeCreate: false };

      yield* Effect.gen(function* () {
        const store = yield* T4SessionBoxStore.T4SessionBoxStore;
        const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
        yield* T4Jobs.connectSessionBoxes(mgr).pipe(
          Effect.provide(
            Layer.mergeAll(
              Layer.succeed(ThreadManagementService.ThreadManagementService, {
                getThreadShell: () => given.thread ?? Effect.succeed({ projectId: "p-1" }),
                hasUnsettledCheckpointCapture: () => Effect.succeed(false),
              } as unknown as ThreadManagementService.ThreadManagementService["Service"]),
              Layer.succeed(ProjectService.ProjectService, {
                getById: () => given.project ?? Effect.succeedSome({ id: "p-1", scripts: [] }),
              } as unknown as ProjectService.ProjectService["Service"]),
              ServerSettings.layerTest({
                defaultProjectScripts: [other, ...(given.scripts ?? [setup])],
              }),
              Layer.succeed(ProviderSessionManager.ProviderSessionManagerV2, {
                releaseIdleOnBox: () => Effect.void,
              } as unknown as ProviderSessionManager.ProviderSessionManagerV2["Service"]),
              Layer.succeed(
                ProjectionStore.ProjectionStoreV2,
                {} as unknown as ProjectionStore.ProjectionStoreV2["Service"],
              ),
            ),
          ),
        );
        const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
        const worktreePath = "/t3/worktrees/rebuilt";
        yield* store.upsertBox(
          makeBoxRow({
            boxId: "box-rebuilt",
            threadId: "t-rebuilt",
            worktreePath,
            state: "hibernated",
            hibernatedAt: nowIso,
            snapshotPath,
            snapshotSha256: NodeCrypto.createHash("sha256").update("saved copy").digest("hex"),
            snapshotCreatedAt: nowIso,
            lastActiveAt: nowIso,
            createdAt: nowIso,
            updatedAt: nowIso,
          }),
        );
        const setups = () =>
          agent.state.spawns
            .filter(({ args }) => args.some((arg) => arg.includes("T3CODE_WORKTREE_PATH")))
            .map(({ command, args, cwd, cgroup }) => ({ command, args, cwd, cgroup }));
        const ran = {
          command: "bash",
          args: [
            "-c",
            `unset T3CODE_WORKTREE_PATH T3CODE_PROJECT_ROOT; ${
              given.runs === "project"
                ? setup.command
                : "if [ -x /defaults/bin/t4-setup-worktree ]; then /defaults/bin/t4-setup-worktree; fi"
            }`,
          ],
          cwd: worktreePath,
          cgroup: "work",
        };

        expect((yield* mgr.ensureBoxReady("box-rebuilt")).box.state).toBe("running");
        expect(agent.state.bootstraps[0]?.snapshotB64).toBeDefined();
        expect(setups()).toEqual([ran]);
        expect(NodeFS.readdirSync(NodePath.join(f.tmp, "agent-rebuilt", worktreePath))).toEqual(
          given.runs === "project" ? ["set-up"] : [],
        );

        expect(yield* mgr.stopBox("box-rebuilt", { force: true })).toEqual({ ok: true });
        expect((yield* mgr.ensureBoxReady("box-rebuilt")).box.state).toBe("running");
        expect(f.awsCalls.map(({ op }) => op).filter((op) => op !== "describe")).toEqual([
          "launch",
          "stop",
          "start",
        ]);
        expect(setups()).toEqual([ran]);
      }).pipe(Effect.provide(buildManagerLayer(f, { config: { previewProxyUrl: null } })));
    }),
  );

  it.effect(
    "migrateLocalThread enforces activity guards, size caps, main-repo protection, rollback on wake/HEAD failure, post-hydrate setup, and local retirement",
    () =>
      Effect.gen(function* () {
        const f = makeFixture();
        yield* Effect.addFinalizer(() => Effect.sync(() => f.cleanup()));
        yield* TestClock.setTime(BASE_TIME_MS);

        const runTestGit = (cwd: string, args: ReadonlyArray<string>): string =>
          NodeChildProcess.execFileSync("git", ["-C", cwd, ...args], {
            encoding: "utf8",
            env: {
              ...process.env,
              GIT_AUTHOR_NAME: "T4 Test",
              GIT_AUTHOR_EMAIL: "test@t4.local",
              GIT_COMMITTER_NAME: "T4 Test",
              GIT_COMMITTER_EMAIL: "test@t4.local",
            },
          });

        const originDir = NodePath.join(f.tmp, "origin.git");
        const baseRepo = NodePath.join(f.tmp, "usa-rs");
        const worktreesDir = NodePath.join(f.tmp, "worktrees");
        NodeFS.mkdirSync(worktreesDir, { recursive: true });
        runTestGit(f.tmp, ["init", "--bare", "-b", "main", originDir]);
        runTestGit(f.tmp, ["clone", originDir, baseRepo]);
        runTestGit(baseRepo, ["checkout", "-B", "main"]);
        NodeFS.writeFileSync(NodePath.join(baseRepo, "README.md"), "base\n");
        runTestGit(baseRepo, ["add", "."]);
        runTestGit(baseRepo, ["commit", "-m", "init"]);
        runTestGit(baseRepo, ["push", "-u", "origin", "HEAD:main"]);
        runTestGit(baseRepo, [
          "symbolic-ref",
          "refs/remotes/origin/HEAD",
          "refs/remotes/origin/main",
        ]);

        const wtMain = NodePath.join(worktreesDir, "wt-migrate-ok");
        runTestGit(baseRepo, ["worktree", "add", "-b", "feat/migrate-ok", wtMain, "origin/main"]);
        NodeFS.writeFileSync(NodePath.join(wtMain, "feature.txt"), "migrated commit\n");
        runTestGit(wtMain, ["add", "feature.txt"]);
        runTestGit(wtMain, ["commit", "-m", "worktree commit"]);
        const expectedHead = runTestGit(wtMain, ["rev-parse", "HEAD"]).trim();

        const project = {
          id: "proj-usa-rs",
          title: "usa-rs",
          workspaceRoot: baseRepo,
        };

        let launchBehavior: "fail" | "mismatch-head" | "ok" = "fail";
        const spawnedAgents: Array<StartedMockSessionAgent> = [];
        yield* Effect.addFinalizer(() =>
          Effect.promise(async () => {
            for (const a of spawnedAgents) await a.close();
          }),
        );

        const customAwsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          launch: async (input) => {
            f.awsCalls.push({ op: "launch", boxId: input.boxId, pricingMode: input.pricingMode });
            if (launchBehavior === "fail") {
              throw new Error("simulated ec2 launch failure");
            }
            const headMode = launchBehavior;
            const agentFsRoot = NodePath.join(f.tmp, `agent-${input.boxId}`);
            const started = await startMockSessionAgent({
              boxId: input.boxId,
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: agentFsRoot,
              onBootstrap: (req) => {
                expect(req.snapshotB64).toBeDefined();
                const mappedWt = NodePath.join(
                  agentFsRoot,
                  NodePath.resolve(input.worktreePath).replace(/^\/+/, ""),
                );
                NodeFS.mkdirSync(mappedWt, { recursive: true });
                runTestGit(mappedWt, ["init", "-b", "feat/migrate-ok"]);
                NodeFS.writeFileSync(NodePath.join(mappedWt, "remote.txt"), "hydrated\n");
                runTestGit(mappedWt, ["add", "remote.txt"]);
                runTestGit(mappedWt, ["commit", "-m", "remote"]);
                if (headMode === "ok") {
                  // Fetch the exact commit from baseRepo so remote git rev-parse HEAD matches.
                  runTestGit(mappedWt, ["fetch", baseRepo, expectedHead]);
                  runTestGit(mappedWt, ["checkout", "-f", "-B", "feat/migrate-ok", expectedHead]);
                }
              },
            });
            spawnedAgents.push(started);
            return {
              instanceId: `i-mig-${spawnedAgents.length}`,
              privateIp: "172.31.10.99",
              az: "us-west-2a",
              instanceType: "r8i.large",
              directEndpoint: started.url,
            };
          },
          start: f.awsDriver.start,
          stop: f.awsDriver.stop,
          terminate: f.awsDriver.terminate,
          describe: f.awsDriver.describe,
        };

        const layer = buildManagerLayer(f, {
          awsDriver: customAwsDriver,
          config: { previewProxyUrl: null, worktreesDir },
        });

        yield* Effect.gen(function* () {
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;

          // 1. Main repository checkout is refused.
          const mainRefused = yield* mgr.migrateLocalThread({
            threadId: "t-main",
            projectId: project.id,
            project,
            worktreePath: baseRepo,
            branch: "main",
          });
          expect(mainRefused).toMatchObject({ ok: false, reason: "main_repo_checkout" });

          // 2. Non-opted-in project is refused.
          const notOptedIn = yield* mgr.migrateLocalThread({
            threadId: "t-other-proj",
            projectId: "proj-other",
            project: { id: "proj-other", title: "other-repo", workspaceRoot: "/srv/Code/other" },
            worktreePath: wtMain,
            branch: "feat/migrate-ok",
          });
          expect(notOptedIn).toMatchObject({ ok: false, reason: "not_opted_in" });

          // 3. Active primary thread OR active sibling thread is refused (409).
          const activePrimary = yield* mgr.migrateLocalThread({
            threadId: "t-active",
            projectId: project.id,
            project,
            worktreePath: wtMain,
            branch: "feat/migrate-ok",
            isThreadActive: (tid) => Effect.succeed(tid === "t-active"),
          });
          expect(activePrimary).toEqual({ ok: false, reason: "thread_active" });

          const activeSibling = yield* mgr.migrateLocalThread({
            threadId: "t-idle-parent",
            projectId: project.id,
            project,
            worktreePath: wtMain,
            branch: "feat/migrate-ok",
            attachedThreadIds: ["t-active-sibling"],
            isThreadActive: (tid) => Effect.succeed(tid === "t-active-sibling"),
          });
          expect(activeSibling).toEqual({ ok: false, reason: "thread_active" });

          // 4. Thread becoming active DURING snapshot export is caught by post-export re-check and rolled back.
          let activeCheckCalls = 0;
          const activeDuringExport = yield* mgr.migrateLocalThread({
            threadId: "t-race",
            projectId: project.id,
            project,
            worktreePath: wtMain,
            branch: "feat/migrate-ok",
            isThreadActive: () =>
              Effect.sync(() => {
                activeCheckCalls += 1;
                return activeCheckCalls >= 2;
              }),
          });
          expect(activeDuringExport).toEqual({ ok: false, reason: "thread_active" });
          expect(yield* mgr.getBoxForThread("t-race")).toBeNull();
          expect(yield* mgr.getBoxForPath(wtMain)).toBeNull();
          expect(NodeFS.existsSync(wtMain)).toBe(true);
          expect(NodeFS.existsSync(f.snapshotDir) ? NodeFS.readdirSync(f.snapshotDir) : []).toEqual(
            [],
          );

          // 5. Oversized snapshot is refused fail-closed with offenders.
          const oversized = yield* mgr.migrateLocalThread({
            threadId: "t-oversized",
            projectId: project.id,
            project,
            worktreePath: wtMain,
            branch: "feat/migrate-ok",
            maxBytes: 10,
          });
          expect(oversized).toMatchObject({ ok: false, reason: "snapshot_too_large" });
          expect(yield* mgr.getBoxForThread("t-oversized")).toBeNull();

          // 6. Full rollback when wake: true fails during EC2 launch.
          launchBehavior = "fail";
          const launchFail = yield* Effect.result(
            mgr.migrateLocalThread({
              threadId: "t-rollback-launch",
              projectId: project.id,
              project,
              worktreePath: wtMain,
              branch: "feat/migrate-ok",
              wake: true,
              retireLocalWorktree: true,
            }),
          );
          expect(launchFail._tag).toBe("Failure");
          expect(yield* mgr.getBoxForThread("t-rollback-launch")).toBeNull();
          expect(yield* mgr.getBoxForPath(wtMain)).toBeNull();
          expect(NodeFS.existsSync(wtMain)).toBe(true);
          expect(NodeFS.readdirSync(f.snapshotDir)).toEqual([]);

          // 7. Full rollback when wake: true launches EC2 but remote HEAD mismatches exported local HEAD.
          launchBehavior = "mismatch-head";
          const terminateBeforeMismatch = f.awsCalls.filter((c) => c.op === "terminate").length;
          const headMismatch = yield* Effect.result(
            mgr.migrateLocalThread({
              threadId: "t-rollback-head",
              projectId: project.id,
              project,
              worktreePath: wtMain,
              branch: "feat/migrate-ok",
              wake: true,
              retireLocalWorktree: true,
            }),
          );
          expect(headMismatch._tag).toBe("Failure");
          expect(f.awsCalls.filter((c) => c.op === "terminate").length).toBeGreaterThan(
            terminateBeforeMismatch,
          );
          expect(yield* mgr.getBoxForThread("t-rollback-head")).toBeNull();
          expect(yield* mgr.getBoxForPath(wtMain)).toBeNull();
          expect(NodeFS.existsSync(wtMain)).toBe(true);
          expect(NodeFS.readdirSync(f.snapshotDir)).toEqual([]);

          // 8. Successful wake: true + retireLocalWorktree: true verifies HEAD, detaches local sessions before export, runs post-hydrate t4-setup-worktree, and removes local worktree.
          launchBehavior = "ok";
          let detachCount = 0;
          const migrated = yield* mgr.migrateLocalThread({
            threadId: "t-mig-ok",
            projectId: project.id,
            project,
            worktreePath: wtMain,
            branch: "feat/migrate-ok",
            attachedThreadIds: ["t-mig-sib"],
            provider: "claude",
            nativeSessionId: "sess-1",
            wake: true,
            retireLocalWorktree: true,
            isThreadActive: () => Effect.succeed(false),
            detachLocalSessions: () =>
              Effect.sync(() => {
                detachCount += 1;
              }),
          });
          expect(detachCount).toBe(1);
          expect(migrated.ok).toBe(true);
          if (migrated.ok) {
            expect(migrated.alreadyMigrated).toBe(false);
            expect(migrated.box.state).toBe("running");
            expect(migrated.snapshotBytes).toBeGreaterThan(0);
            expect(migrated.snapshotSha256).toMatch(/^[0-9a-f]{64}$/);
            expect(migrated.localWorktreeRemoved).toBe(true);
            expect(NodeFS.existsSync(wtMain)).toBe(false);
            expect(NodeFS.existsSync(baseRepo)).toBe(true);
            // Sibling thread attached and resolves to the migrated box.
            expect((yield* mgr.getBoxForThread("t-mig-sib"))?.boxId).toBe(migrated.box.boxId);

            // Mock agent saw post-hydrate /defaults/bin/t4-setup-worktree AND git rev-parse --verify HEAD.
            const liveAgent = spawnedAgents.at(-1)!;
            expect(
              liveAgent.state.spawns.some(
                (s) =>
                  s.command === "bash" &&
                  s.cwd === NodePath.resolve(wtMain) &&
                  s.args.some((a) => a.includes("/defaults/bin/t4-setup-worktree")),
              ),
            ).toBe(true);
            expect(
              liveAgent.state.spawns.some(
                (s) =>
                  s.command === "git" &&
                  s.cwd === NodePath.resolve(wtMain) &&
                  s.args.join(" ") === "rev-parse --verify HEAD",
              ),
            ).toBe(true);

            // 9. Idempotent re-call returns alreadyMigrated: true.
            const secondCall = yield* mgr.migrateLocalThread({
              threadId: "t-mig-ok",
              projectId: project.id,
              project,
              worktreePath: wtMain,
              branch: "feat/migrate-ok",
              wake: true,
              retireLocalWorktree: true,
            });
            expect(secondCall).toEqual({
              ok: true,
              alreadyMigrated: true,
              box: migrated.box,
              snapshotBytes: 0,
              snapshotSha256: migrated.box.snapshotSha256,
              localWorktreeRemoved: false,
            });
          }

          // 10. Worktree with excluded private/plaud files refuses local retirement to preserve the only copy.
          const wtPlaud = NodePath.join(worktreesDir, "wt-plaud");
          runTestGit(baseRepo, ["worktree", "add", "-b", "feat/plaud", wtPlaud, "origin/main"]);
          NodeFS.mkdirSync(NodePath.join(wtPlaud, "private", "plaud"), { recursive: true });
          NodeFS.writeFileSync(
            NodePath.join(wtPlaud, "private", "plaud", "keep.txt"),
            "never delete",
          );
          const plaudMigrated = yield* mgr.migrateLocalThread({
            threadId: "t-mig-plaud",
            projectId: project.id,
            project,
            worktreePath: wtPlaud,
            branch: "feat/plaud",
            wake: false,
            retireLocalWorktree: true,
          });
          expect(plaudMigrated.ok).toBe(true);
          if (plaudMigrated.ok) {
            expect(plaudMigrated.localWorktreeRemoved).toBe(false);
          }
          expect(NodeFS.existsSync(NodePath.join(wtPlaud, "private", "plaud", "keep.txt"))).toBe(
            true,
          );

          // 11. git refuses to remove a clone of its own, which is then deleted as a folder.
          const wtClone = NodePath.join(worktreesDir, "wt-clone");
          runTestGit(f.tmp, ["clone", originDir, wtClone]);
          runTestGit(wtClone, ["checkout", "-b", "feat/clone"]);
          const cloneMigrated = yield* mgr.migrateLocalThread({
            threadId: "t-mig-clone",
            projectId: project.id,
            project,
            worktreePath: wtClone,
            branch: "feat/clone",
            wake: false,
            retireLocalWorktree: true,
          });
          expect(cloneMigrated).toMatchObject({ ok: true, localWorktreeRemoved: true });
          expect(NodeFS.readdirSync(worktreesDir)).toEqual(["wt-plaud"]);
          expect(NodeFS.existsSync(baseRepo)).toBe(true);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "reaps and hibernates boxes waiting on non-blocking user cards while keeping blocking work active",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const makeAgent = (boxId: string, dirName: string) =>
          startMockSessionAgent({
            boxId,
            client: "usa-rs",
            publicKey: f.pair.publicKey,
            fsRoot: NodePath.join(f.tmp, dirName),
          });
        const agentMsgCard = yield* Effect.acquireRelease(
          Effect.promise(() => makeAgent("box-msg-card", "agent-msg-card")),
          (started) => Effect.promise(() => started.close()),
        );
        const agentUserOnlyCard = yield* Effect.acquireRelease(
          Effect.promise(() => makeAgent("box-user-only-card", "agent-user-only-card")),
          (started) => Effect.promise(() => started.close()),
        );
        const agentBlockingCard = yield* Effect.acquireRelease(
          Effect.promise(() => makeAgent("box-blocking-card", "agent-blocking-card")),
          (started) => Effect.promise(() => started.close()),
        );
        const agentBgTask = yield* Effect.acquireRelease(
          Effect.promise(() => makeAgent("box-bg-task", "agent-bg-task")),
          (started) => Effect.promise(() => started.close()),
        );
        const agentSubagent = yield* Effect.acquireRelease(
          Effect.promise(() => makeAgent("box-subagent", "agent-subagent")),
          (started) => Effect.promise(() => started.close()),
        );

        const nowDt = DateTime.makeUnsafe(BASE_TIME_MS);
        const shells = new Map<string, Parameters<typeof isSessionBoxThreadActive>[0]>([
          [
            "t-msg-card",
            {
              deletedAt: null,
              activeRunId: null,
              status: "completed",
              pendingRuntimeRequest: {
                id: RuntimeRequestId.make("req-msg"),
                kind: "user_input",
                createdAt: nowDt,
                blocking: false,
              },
              pendingBackgroundTasks: [],
              runningSubagentCount: 0,
            },
          ],
          [
            "t-user-only-card",
            {
              deletedAt: null,
              activeRunId: null,
              status: "completed",
              pendingRuntimeRequest: {
                id: RuntimeRequestId.make("req-secret"),
                kind: "user_input",
                createdAt: nowDt,
                blocking: true,
                userOnly: true,
              },
              pendingBackgroundTasks: [],
              runningSubagentCount: 0,
            },
          ],
          [
            "t-blocking-card",
            {
              deletedAt: null,
              activeRunId: null,
              status: "waiting",
              pendingRuntimeRequest: {
                id: RuntimeRequestId.make("req-approval"),
                kind: "command",
                createdAt: nowDt,
                blocking: true,
              },
              pendingBackgroundTasks: [],
              runningSubagentCount: 0,
            },
          ],
          [
            "t-bg-task",
            {
              deletedAt: null,
              activeRunId: null,
              status: "completed",
              pendingRuntimeRequest: null,
              pendingBackgroundTasks: [
                {
                  kind: "background_task",
                  taskId: "bg-1",
                  command: "pnpm test",
                },
              ],
              runningSubagentCount: 0,
            },
          ],
          [
            "t-subagent",
            {
              deletedAt: null,
              activeRunId: null,
              status: "completed",
              pendingRuntimeRequest: null,
              pendingBackgroundTasks: [],
              runningSubagentCount: 1,
            },
          ],
          [
            "t-running",
            {
              deletedAt: null,
              activeRunId: RunId.make("run-live"),
              status: "running",
              pendingRuntimeRequest: null,
              pendingBackgroundTasks: [],
              runningSubagentCount: 0,
            },
          ],
          [
            "t-deleted",
            {
              deletedAt: nowDt,
              activeRunId: RunId.make("run-del"),
              status: "running",
              pendingRuntimeRequest: null,
              pendingBackgroundTasks: [],
              runningSubagentCount: 1,
            },
          ],
        ]);

        // Pure helper checks across all thread activity states.
        expect(isSessionBoxThreadActive(null)).toBe(false);
        expect(isSessionBoxThreadActive(shells.get("t-deleted")!)).toBe(false);
        expect(isSessionBoxThreadActive(shells.get("t-msg-card")!)).toBe(false);
        expect(isSessionBoxThreadActive(shells.get("t-user-only-card")!)).toBe(false);
        expect(isSessionBoxThreadActive(shells.get("t-blocking-card")!)).toBe(true);
        expect(isSessionBoxThreadActive(shells.get("t-bg-task")!)).toBe(true);
        // AI-830: T3 watches a pull request itself, so only the command holds the box.
        const bgTaskShell = shells.get("t-bg-task")!;
        const pullRequestWatch = {
          taskId: pullRequestWatchTaskId({ host: "github.com", repository: "o/r", number: 1 }),
          kind: "monitor" as const,
          awaited: true as const,
        };
        const review = {
          taskId: "node:delegated-task:review",
          kind: "subagent" as const,
          childThreadId: ThreadId.make("t-review"),
        };
        for (const [pendingBackgroundTasks, runningSubagentCount, active] of [
          [[pullRequestWatch], 0, false],
          [[pullRequestWatch, ...bgTaskShell.pendingBackgroundTasks!], 0, true],
          // AI-835: a review stays pending until this thread reads it, also after it ended.
          [[review], 1, true],
          [[review], 0, false],
        ] as const) {
          expect(
            isSessionBoxThreadActive({
              ...bgTaskShell,
              pendingBackgroundTasks,
              runningSubagentCount,
            }),
          ).toBe(active);
        }
        expect(isSessionBoxThreadActive(shells.get("t-subagent")!)).toBe(true);
        expect(isSessionBoxThreadActive(shells.get("t-running")!)).toBe(true);

        const layer = buildManagerLayer(f);
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          mgr.setThreadActivityChecker((tid) =>
            Effect.succeed(isSessionBoxThreadActive(shells.get(tid) ?? null)),
          );
          const t0Iso = DateTime.formatIso(nowDt);

          const entries = [
            { boxId: "box-msg-card", threadId: "t-msg-card", url: agentMsgCard.url },
            {
              boxId: "box-user-only-card",
              threadId: "t-user-only-card",
              url: agentUserOnlyCard.url,
            },
            {
              boxId: "box-blocking-card",
              threadId: "t-blocking-card",
              url: agentBlockingCard.url,
            },
            { boxId: "box-bg-task", threadId: "t-bg-task", url: agentBgTask.url },
            { boxId: "box-subagent", threadId: "t-subagent", url: agentSubagent.url },
          ] as const;

          for (const [idx, entry] of entries.entries()) {
            yield* store.upsertBox(
              makeBoxRow({
                boxId: entry.boxId,
                threadId: entry.threadId,
                worktreePath: `/t3/worktrees/${entry.boxId}`,
                instanceId: `i-${entry.boxId}`,
                privateIp: `172.31.2.${idx + 10}`,
                directEndpoint: entry.url,
                state: "running",
                lastActiveAt: t0Iso,
                createdAt: t0Iso,
                updatedAt: t0Iso,
              }),
            );
          }

          yield* TestClock.adjust("15 minutes");
          const t15Ms = BASE_TIME_MS + 15 * 60_000;
          const reaped = yield* mgr.reap({ nowMs: t15Ms });

          expect(reaped.stopped).toContain("box-msg-card");
          expect(reaped.stopped).toContain("box-user-only-card");
          expect(reaped.skipped).toContainEqual({
            boxId: "box-blocking-card",
            reason: "thread_active",
          });
          expect(reaped.skipped).toContainEqual({
            boxId: "box-bg-task",
            reason: "thread_active",
          });
          expect(reaped.skipped).toContainEqual({
            boxId: "box-subagent",
            reason: "thread_active",
          });

          // Pre-stop snapshots on non-blocking cards must be fresh (never stale_snapshot on hibernate).
          const msgStopped = yield* store.getByBoxId("box-msg-card");
          expect(msgStopped?.state).toBe("stopped");
          expect(Date.parse(msgStopped!.snapshotCreatedAt!)).toBeGreaterThanOrEqual(
            Date.parse(msgStopped!.lastActiveAt),
          );
          expect(yield* mgr.hibernateBox("box-msg-card")).toEqual({ ok: true });
          expect(yield* mgr.hibernateBox("box-user-only-card")).toEqual({ ok: true });
          expect((yield* store.getByBoxId("box-msg-card"))?.state).toBe("hibernated");
          expect((yield* store.getByBoxId("box-user-only-card"))?.state).toBe("hibernated");
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "tracks interactive PTY I/O activity without leaking activeRefCounts and closes idle PTYs on reap",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-pty-idle",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-pty-idle"),
              trackLiveProcs: true,
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );

        const layer = buildManagerLayer(f);
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          mgr.setThreadActivityChecker(() => Effect.succeed(false));
          const t0Iso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-pty-idle",
              threadId: "t-pty-idle",
              worktreePath: "/t3/worktrees/pty-idle",
              instanceId: "i-pty-idle",
              privateIp: "172.31.2.50",
              directEndpoint: agent.url,
              state: "running",
              lastActiveAt: t0Iso,
              createdAt: t0Iso,
              updatedAt: t0Iso,
            }),
          );

          const ready = yield* mgr.ensureBoxReady("box-pty-idle");
          // Trap SIGTERM to match interactive `/bin/bash -l` behavior (must exit on SIGHUP/SIGKILL).
          const pty = yield* mgr.spawnPtyProcess(ready, {
            shell: "/bin/sh",
            args: [
              "-c",
              "trap '' TERM; echo ready; while IFS= read -r line; do echo echoed:$line; done",
            ],
            cwd: "/t3/worktrees/pty-idle",
            cols: 120,
            rows: 30,
            env: {},
          });

          let output = "";
          const outputWaiters: Array<{ readonly token: string; readonly resolve: () => void }> = [];
          const waitForOutput = (token: string) =>
            Effect.promise(
              () =>
                new Promise<void>((resolve) => {
                  if (output.includes(token)) {
                    resolve();
                    return;
                  }
                  outputWaiters.push({ token, resolve });
                }),
            );
          pty.onData((chunk) => {
            output += chunk;
            for (let i = outputWaiters.length - 1; i >= 0; i -= 1) {
              if (output.includes(outputWaiters[i]!.token)) {
                outputWaiters[i]!.resolve();
                outputWaiters.splice(i, 1);
              }
            }
          });
          let ptyExited = false;
          pty.onExit(() => {
            ptyExited = true;
          });

          yield* waitForOutput("ready");

          // Throttled I/O touch: +20s updates lastActiveAt; +5s is throttled; +20s updates again.
          yield* TestClock.adjust("20 seconds");
          const t20Iso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS + 20_000));
          pty.write("ping1\n");
          yield* waitForOutput("echoed:ping1");
          yield* Effect.yieldNow;
          expect((yield* store.getByBoxId("box-pty-idle"))?.lastActiveAt).toBe(t20Iso);

          yield* TestClock.adjust("5 seconds");
          pty.write("ping2\n");
          yield* waitForOutput("echoed:ping2");
          yield* Effect.yieldNow;
          expect((yield* store.getByBoxId("box-pty-idle"))?.lastActiveAt).toBe(t20Iso);

          yield* TestClock.adjust("20 seconds");
          const t45Iso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS + 45_000));
          pty.write("ping3\n");
          yield* waitForOutput("echoed:ping3");
          yield* Effect.yieldNow;
          expect((yield* store.getByBoxId("box-pty-idle"))?.lastActiveAt).toBe(t45Iso);

          // Non-forced manual stop without closeIdlePtys refuses with active_ptys (not active_refs).
          const manualStop = yield* mgr.stopBox("box-pty-idle", { force: false });
          expect(manualStop).toEqual({ ok: false, reason: "active_ptys:1" });
          expect(ptyExited).toBe(false);

          // If an untracked remote process runs alongside the idle PTY (activeProcs = 2 > 1),
          // reap() refuses with active_procs:2 BEFORE killing the tracked PTY.
          yield* TestClock.adjust("15 minutes");
          const t15m45sMs = BASE_TIME_MS + 45_000 + 15 * 60_000;
          agent.state.activeProcs = 1;
          const busyReap = yield* mgr.reap({ nowMs: t15m45sMs });
          expect(busyReap.stopped).toEqual([]);
          expect(busyReap.skipped).toContainEqual({
            boxId: "box-pty-idle",
            reason: "active_procs:2",
          });
          expect(ptyExited).toBe(false);
          // Verify the PTY is genuinely still alive after refusal.
          pty.write("still-alive\n");
          yield* waitForOutput("echoed:still-alive");

          // Clear the untracked process and let the box go idle past idleMinutes again.
          agent.state.activeProcs = 0;
          yield* TestClock.adjust("15 minutes");
          const t30m45sMs = t15m45sMs + 15 * 60_000;
          const idleReap = yield* mgr.reap({ nowMs: t30m45sMs });

          expect(idleReap.stopped).toContain("box-pty-idle");
          expect(ptyExited).toBe(true);
          expect(agent.state.signals.some((s) => s.signal === "SIGHUP")).toBe(true);

          // Snapshot exported cleanly with no stale timestamp; hibernation succeeds.
          const stoppedBox = yield* store.getByBoxId("box-pty-idle");
          expect(stoppedBox?.state).toBe("stopped");
          expect(Date.parse(stoppedBox!.snapshotCreatedAt!)).toBeGreaterThanOrEqual(
            Date.parse(stoppedBox!.lastActiveAt),
          );
          expect(yield* mgr.hibernateBox("box-pty-idle")).toEqual({ ok: true });
          expect((yield* store.getByBoxId("box-pty-idle"))?.state).toBe("hibernated");
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "reap re-checks idle cutoff under box lock so a terminal opened or used on a later box mid-sweep is not killed",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );

        let firstExportEntered!: () => void;
        const firstExporting = new Promise<void>((resolve) => {
          firstExportEntered = resolve;
        });
        let releaseFirstExport!: () => void;
        const firstExportGate = new Promise<void>((resolve) => {
          releaseFirstExport = resolve;
        });
        let gatedOnce = false;
        const gateFirstBoxExport = async () => {
          if (gatedOnce) return;
          gatedOnce = true;
          firstExportEntered();
          await firstExportGate;
        };

        const makeAgent = (boxId: string) =>
          Effect.acquireRelease(
            Effect.promise(() =>
              startMockSessionAgent({
                boxId,
                client: "usa-rs",
                publicKey: f.pair.publicKey,
                fsRoot: NodePath.join(f.tmp, boxId),
                trackLiveProcs: true,
                onBeforeSnapshotExport: gateFirstBoxExport,
              }),
            ),
            (started) => Effect.promise(() => started.close()),
          );

        const agentA = yield* makeAgent("box-sweep-a");
        const agentB = yield* makeAgent("box-sweep-b");
        const agentC = yield* makeAgent("box-sweep-c");

        // One at a time, so the later boxes are still to come when their terminals are used.
        const layer = buildManagerLayer(f, { stopConcurrency: 1 });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          mgr.setThreadActivityChecker(() => Effect.succeed(false));
          const t0Iso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          for (const [idx, [boxId, url]] of (
            [
              ["box-sweep-a", agentA.url],
              ["box-sweep-b", agentB.url],
              ["box-sweep-c", agentC.url],
            ] as const
          ).entries()) {
            yield* store.upsertBox(
              makeBoxRow({
                boxId,
                threadId: `t-${boxId}`,
                worktreePath: `/t3/worktrees/${boxId}`,
                instanceId: `i-${boxId}`,
                privateIp: `172.31.2.${60 + idx}`,
                directEndpoint: url,
                state: "running",
                lastActiveAt: t0Iso,
                createdAt: t0Iso,
                updatedAt: t0Iso,
              }),
            );
          }

          const sweepOrder = (yield* store.listAll({ includeTerminated: true })).map(
            (row) => row.boxId,
          );
          const firstBoxId = sweepOrder[0]!;
          const secondBoxId = sweepOrder[1]!;
          const thirdBoxId = sweepOrder[2]!;

          // Pre-open an idle PTY on thirdBoxId at t0 so it starts out idle at t0 + 15m.
          const readyThird = yield* mgr.ensureBoxReady(thirdBoxId);
          const existingPty = yield* mgr.spawnPtyProcess(readyThird, {
            shell: "/bin/sh",
            args: ["-c", "echo ready; while IFS= read -r l; do echo got:$l; done"],
            cwd: `/t3/worktrees/${thirdBoxId}`,
            cols: 80,
            rows: 24,
            env: {},
          });
          let existingOut = "";
          let existingExited = false;
          existingPty.onExit(() => {
            existingExited = true;
          });
          yield* Effect.promise(
            () =>
              new Promise<void>((resolve) => {
                existingPty.onData((chunk) => {
                  existingOut += chunk;
                  if (existingOut.includes("ready")) resolve();
                });
              }),
          );

          // Advance past idleMinutes and start reap(). It blocks while exporting firstBoxId.
          yield* TestClock.adjust("15 minutes");
          const reapFiber = yield* mgr
            .reap({ nowMs: BASE_TIME_MS + 15 * 60_000 })
            .pipe(Effect.forkChild);
          yield* Effect.promise(() => firstExporting);

          // While firstBoxId is stopping:
          // 1) User opens and writes to a brand-new PTY on secondBoxId.
          const readySecond = yield* mgr.ensureBoxReady(secondBoxId);
          const freshPty = yield* mgr.spawnPtyProcess(readySecond, {
            shell: "/bin/sh",
            args: ["-c", "echo ready; while IFS= read -r l; do echo got:$l; done"],
            cwd: `/t3/worktrees/${secondBoxId}`,
            cols: 80,
            rows: 24,
            env: {},
          });
          let freshExited = false;
          freshPty.onExit(() => {
            freshExited = true;
          });
          yield* Effect.promise(
            () =>
              new Promise<void>((resolve) => {
                let buf = "";
                freshPty.onData((chunk) => {
                  buf += chunk;
                  if (buf.includes("got:new-term")) resolve();
                });
                freshPty.write("new-term\n");
              }),
          );

          // 2) User types into the previously idle PTY on thirdBoxId.
          yield* Effect.promise(
            () =>
              new Promise<void>((resolve) => {
                const stop = existingPty.onData(() => {
                  if (existingOut.includes("got:resumed-term")) {
                    stop();
                    resolve();
                  }
                });
                existingPty.write("resumed-term\n");
              }),
          );
          yield* Effect.yieldNow;

          // Release firstBoxId's export and let reap() finish the sweep.
          releaseFirstExport();
          const result = yield* Fiber.join(reapFiber);

          expect(result.stopped).toEqual([firstBoxId]);
          expect(result.skipped).toContainEqual({
            boxId: secondBoxId,
            reason: "recent_activity",
          });
          expect(result.skipped).toContainEqual({
            boxId: thirdBoxId,
            reason: "recent_activity",
          });
          expect(freshExited).toBe(false);
          expect(existingExited).toBe(false);
          expect((yield* store.getByBoxId(secondBoxId))?.state).toBe("running");
          expect((yield* store.getByBoxId(thirdBoxId))?.state).toBe("running");

          freshPty.kill("SIGKILL");
          existingPty.kill("SIGKILL");
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "filters dotfiles, node_modules, symlinks, private/plaud, and secret-shaped paths from artifactsBundleB64 before /bootstrap",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );

        const detectArchiveFlag = (buf: Buffer): "--zstd" | "-z" | "" => {
          if (
            buf.length >= 4 &&
            buf[0] === 0x28 &&
            buf[1] === 0xb5 &&
            buf[2] === 0x2f &&
            buf[3] === 0xfd
          ) {
            return "--zstd";
          }
          if (buf.length >= 2 && buf[0] === 0x1f && buf[1] === 0x8b) {
            return "-z";
          }
          return "";
        };

        // Mirrors t4-session-agent's secrets-store.ts:safeUnpackArchive + fs-ops.ts:isSecretShapedPath.
        const agentSecretRe =
          /(^|\.)env($|\.)|\.(pem|key|p12|pfx|jks|keystore|gpg|asc|ovpn|kdbx)$|^id_(rsa|dsa|ecdsa|ed25519)|token|secret|credential|passw(or)?d|private[._-]?key/i;
        const agentSensitiveDirs = new Set([
          ".ssh",
          ".aws",
          ".gnupg",
          "t4-secrets",
          "secrets",
          "credentials",
        ]);
        const listAndValidateArtifactsArchive = (b64: string): ReadonlyArray<string> => {
          const buf = Buffer.from(b64, "base64");
          const flag = detectArchiveFlag(buf);
          const listArgs = flag ? [flag, "-tf", "-"] : ["-tf", "-"];
          const out = NodeChildProcess.execFileSync("tar", listArgs, {
            input: buf,
            encoding: "utf8",
          });
          const entries = out
            .split(/\r?\n/)
            .map((line) => line.trim())
            .filter(Boolean);
          for (const entry of entries) {
            expect(entry.endsWith("/")).toBe(false);
            const clean = entry.replace(/^\.\//, "").replace(/\/$/, "");
            const segments = clean.replaceAll("\\", "/").split("/").filter(Boolean);
            const base = segments.at(-1) ?? "";
            if (!base || base.startsWith(".") || agentSecretRe.test(base)) {
              throw new Error(`refusing secret-shaped archive entry: ${clean}`);
            }
            for (let i = 0; i < segments.length - 1; i += 1) {
              const seg = (segments[i] ?? "").toLowerCase();
              if (agentSensitiveDirs.has(seg)) {
                throw new Error(`refusing sensitive-dir archive entry: ${clean}`);
              }
              if (seg === "plaud" && i > 0 && (segments[i - 1] ?? "").toLowerCase() === "private") {
                throw new Error(`refusing plaud archive entry: ${clean}`);
              }
            }
          }
          return entries.toSorted();
        };

        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-artifacts-filter",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-artifacts-filter"),
              onBootstrap: (req) => {
                if (req.artifactsBundleB64) {
                  listAndValidateArtifactsArchive(req.artifactsBundleB64);
                }
              },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-artifacts-filter", agent);

        const outsideFile = NodePath.join(f.tmp, "outside-secret.md");
        const outsideDir = NodePath.join(f.tmp, "outside-dir");
        NodeFS.mkdirSync(outsideDir, { recursive: true });
        NodeFS.writeFileSync(outsideFile, "OUTSIDE");
        NodeFS.writeFileSync(NodePath.join(outsideDir, "nested.md"), "OUTSIDE_DIR");

        const artifactsRoot = NodePath.join(f.homeDir, "artifacts");
        const issueDir = NodePath.join(artifactsRoot, "USA-6047");
        NodeFS.mkdirSync(NodePath.join(issueDir, "before"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(issueDir, "token-fix"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(issueDir, ".claude"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(issueDir, ".git"), { recursive: true });
        NodeFS.mkdirSync(
          NodePath.join(issueDir, "main-frontend", "frontend-dashboard", "src", "auth"),
          { recursive: true },
        );
        NodeFS.mkdirSync(NodePath.join(issueDir, "node_modules", "parse5"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(issueDir, "node_modules", "lodash"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(issueDir, "secrets"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(issueDir, "credentials"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(issueDir, "t4-secrets"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(issueDir, "private", "plaud"), { recursive: true });

        // Safe artifacts that MUST be preserved.
        NodeFS.writeFileSync(NodePath.join(issueDir, "plan-draft.md"), "# Plan for USA-6047\n");
        const pngBytes = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
        NodeFS.writeFileSync(NodePath.join(issueDir, "before", "screen.png"), pngBytes);
        NodeFS.writeFileSync(NodePath.join(issueDir, "token-fix", "after.png"), pngBytes);

        // Excluded dotfiles, secret-shaped basenames, sensitive dirs, node_modules, private/plaud, symlinks.
        NodeFS.writeFileSync(NodePath.join(issueDir, ".gitignore"), "dist/\n");
        NodeFS.writeFileSync(NodePath.join(issueDir, ".env"), "API_KEY=1\n");
        NodeFS.writeFileSync(NodePath.join(issueDir, "env.sh"), "export A=1\n");
        NodeFS.writeFileSync(NodePath.join(issueDir, "app.pem"), "PEM\n");
        NodeFS.writeFileSync(NodePath.join(issueDir, "id_ed25519"), "SSH\n");
        NodeFS.writeFileSync(NodePath.join(issueDir, ".claude", "settings.json"), "{}");
        NodeFS.writeFileSync(NodePath.join(issueDir, ".git", "config"), "[core]\n");
        NodeFS.writeFileSync(
          NodePath.join(
            issueDir,
            "main-frontend",
            "frontend-dashboard",
            "src",
            "auth",
            "TokenAuthProvider.tsx",
          ),
          "export const TokenAuthProvider = () => null;\n",
        );
        NodeFS.writeFileSync(NodePath.join(issueDir, "tokens.json"), '{"color":"blue"}\n');
        NodeFS.writeFileSync(
          NodePath.join(issueDir, "node_modules", "parse5", "token.js"),
          "module.exports = {};\n",
        );
        NodeFS.writeFileSync(
          NodePath.join(issueDir, "node_modules", "lodash", "index.js"),
          "module.exports = {};\n",
        );
        NodeFS.writeFileSync(NodePath.join(issueDir, "secrets", "foo.txt"), "secret-dir-file\n");
        NodeFS.writeFileSync(NodePath.join(issueDir, "credentials", "bar.txt"), "cred-dir-file\n");
        NodeFS.writeFileSync(NodePath.join(issueDir, "t4-secrets", "baz.txt"), "t4-secret-file\n");
        NodeFS.writeFileSync(NodePath.join(issueDir, "private", "plaud", "note.md"), "plaud\n");
        NodeFS.symlinkSync(outsideFile, NodePath.join(issueDir, "outside-link.md"));
        NodeFS.symlinkSync(outsideDir, NodePath.join(issueDir, "dir-link"));

        // Second issue dir where ALL files are excluded -> artifactsBundleB64 MUST be omitted.
        const excludedOnlyIssueDir = NodePath.join(artifactsRoot, "USA-5884");
        NodeFS.mkdirSync(NodePath.join(excludedOnlyIssueDir, ".claude"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(excludedOnlyIssueDir, "node_modules", "parse5"), {
          recursive: true,
        });
        NodeFS.mkdirSync(NodePath.join(excludedOnlyIssueDir, "secrets"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(excludedOnlyIssueDir, "private", "plaud"), {
          recursive: true,
        });
        NodeFS.writeFileSync(NodePath.join(excludedOnlyIssueDir, ".gitignore"), "node_modules\n");
        NodeFS.writeFileSync(NodePath.join(excludedOnlyIssueDir, ".claude", "settings.json"), "{}");
        NodeFS.writeFileSync(NodePath.join(excludedOnlyIssueDir, "tokens.json"), "{}");
        NodeFS.writeFileSync(
          NodePath.join(excludedOnlyIssueDir, "node_modules", "parse5", "token.js"),
          "module.exports = {};\n",
        );
        NodeFS.writeFileSync(NodePath.join(excludedOnlyIssueDir, "secrets", "foo.txt"), "nope");
        NodeFS.writeFileSync(
          NodePath.join(excludedOnlyIssueDir, "private", "plaud", "note.md"),
          "nope",
        );
        NodeFS.symlinkSync(outsideFile, NodePath.join(excludedOnlyIssueDir, "symlink.md"));

        // Third issue dir that is itself a symlink -> artifactsBundleB64 MUST be omitted.
        NodeFS.symlinkSync(outsideDir, NodePath.join(artifactsRoot, "USA-4802"));

        const agentEmpty = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-artifacts-empty",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-artifacts-empty"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-artifacts-empty", agentEmpty);

        const agentSymlink = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-artifacts-symlink",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-artifacts-symlink"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-artifacts-symlink", agentSymlink);

        const layer = buildManagerLayer(f, {
          config: { previewProxyUrl: null },
        });

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-artifacts-filter",
              threadId: "t-usa-6047",
              worktreePath: "/t3/worktrees/usa-6047",
              branch: "fix/usa-6047-auth",
              state: "provisioning",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          const ready = yield* mgr.ensureBoxReady("box-artifacts-filter");
          expect(ready.box.state).toBe("running");

          const boot = agent.state.bootstraps[0];
          expect(boot?.artifactsBundleB64).toBeDefined();
          const entries = listAndValidateArtifactsArchive(boot!.artifactsBundleB64!);
          expect(entries).toEqual([
            "USA-6047/before/screen.png",
            "USA-6047/plan-draft.md",
            "USA-6047/token-fix/after.png",
          ]);
          expect(startedHere("t4-bundle-list-")).toEqual([]);

          // Verify the archive extracts cleanly without explicit parent directory entries.
          const extractDir = NodePath.join(f.tmp, "extracted-artifacts");
          NodeFS.mkdirSync(extractDir, { recursive: true });
          const archiveBuf = Buffer.from(boot!.artifactsBundleB64!, "base64");
          const flag = detectArchiveFlag(archiveBuf);
          NodeChildProcess.execFileSync(
            "tar",
            [...(flag ? [flag] : []), "-xf", "-", "-C", extractDir],
            { input: archiveBuf },
          );
          expect(
            NodeFS.readFileSync(NodePath.join(extractDir, "USA-6047", "plan-draft.md"), "utf8"),
          ).toBe("# Plan for USA-6047\n");
          expect(
            NodeFS.readFileSync(NodePath.join(extractDir, "USA-6047", "before", "screen.png")),
          ).toEqual(pngBytes);
          expect(
            NodeFS.readFileSync(NodePath.join(extractDir, "USA-6047", "token-fix", "after.png")),
          ).toEqual(pngBytes);

          // All-excluded artifacts directory omits artifactsBundleB64 and still bootstraps cleanly.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-artifacts-empty",
              threadId: "t-usa-5884",
              worktreePath: "/t3/worktrees/usa-5884",
              branch: "fix/usa-5884",
              state: "provisioning",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const readyEmpty = yield* mgr.ensureBoxReady("box-artifacts-empty");
          expect(readyEmpty.box.state).toBe("running");
          expect(agentEmpty.state.bootstraps[0]?.artifactsBundleB64).toBeUndefined();

          // Symlinked artifacts folder omits artifactsBundleB64 and still bootstraps cleanly.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-artifacts-symlink",
              threadId: "t-usa-4802",
              worktreePath: "/t3/worktrees/usa-4802",
              branch: "fix/usa-4802",
              state: "provisioning",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const readySymlink = yield* mgr.ensureBoxReady("box-artifacts-symlink");
          expect(readySymlink.box.state).toBe("running");
          expect(agentSymlink.state.bootstraps[0]?.artifactsBundleB64).toBeUndefined();

          // artifact-sync keeps accepting non-secret dot-dir and node_modules paths sent by
          // the box agent's artifact sync tick (avoiding 400 retry loops) while still rejecting .env.
          const safeBytes = Buffer.from("ok", "utf8");
          const safeSha = NodeCrypto.createHash("sha256").update(safeBytes).digest("hex");
          for (const acceptedRelPath of [
            "USA-6047/after/report.md",
            "USA-6047/.claude/settings.json",
            "USA-6047/node_modules/lodash/index.js",
          ]) {
            const synced = yield* sendArtifact(mgr, {
              boxId: "box-artifacts-filter",
              relPath: acceptedRelPath,
              sha256: safeSha,
              contentB64: safeBytes.toString("base64"),
            });
            expect(synced.ok).toBe(true);
          }
          const rejectedEnv = yield* Effect.result(
            sendArtifact(mgr, {
              boxId: "box-artifacts-filter",
              relPath: "USA-6047/.env",
              sha256: safeSha,
              contentB64: safeBytes.toString("base64"),
            }),
          );
          expect(rejectedEnv._tag).toBe("Failure");
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "deduplicates ensureBoxReady wakes, shields in-flight EC2 launch from caller interruption, and rolls back on manager scope shutdown",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );

        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-dedup-wake",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-dedup-wake"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-dedup-wake", agent);

        let markLaunchEntered!: () => void;
        const launchEnteredP = new Promise<void>((resolve) => {
          markLaunchEntered = resolve;
        });
        let releaseLaunch!: () => void;
        const releaseLaunchP = new Promise<void>((resolve) => {
          releaseLaunch = resolve;
        });
        yield* Effect.addFinalizer(() => Effect.sync(() => releaseLaunch()));
        let launchCount = 0;

        const gatedAwsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          ...f.awsDriver,
          launch: async (input) => {
            launchCount += 1;
            if (input.boxId === "box-dedup-wake") {
              markLaunchEntered();
              await releaseLaunchP;
            }
            return f.awsDriver.launch(input);
          },
        };

        const layer = buildManagerLayer(f, {
          awsDriver: gatedAwsDriver,
          config: { previewProxyUrl: null },
        });

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const t0Iso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-dedup-wake",
              threadId: "t-dedup-wake",
              worktreePath: "/t3/worktrees/dedup-wake",
              branch: "fix/usa-6148-dedup",
              pricingMode: "on-demand",
              state: "hibernated",
              lastActiveAt: t0Iso,
              hibernatedAt: t0Iso,
              createdAt: t0Iso,
              updatedAt: t0Iso,
            }),
          );

          yield* TestClock.adjust("2 minutes");
          const t2Iso = DateTime.formatIso(DateTime.makeUnsafe(yield* Clock.currentTimeMillis));

          const statusesA: Array<string> = [];
          const fiberA = yield* Effect.forkChild(
            mgr.ensureBoxReady("box-dedup-wake", {
              touchActivity: false,
              onStatus: (msg) =>
                Effect.sync(() => {
                  statusesA.push(msg);
                }),
            }),
          );
          yield* Effect.promise(() => launchEnteredP);
          expect(launchCount).toBe(1);
          expect(statusesA.length).toBeGreaterThan(0);

          // Caller A is interrupted mid-awsDriver.launch(); the wake fiber must keep running.
          yield* Fiber.interrupt(fiberA);
          const exitA = yield* Fiber.await(fiberA);
          expect(Exit.isFailure(exitA) && Cause.hasInterruptsOnly(exitA.cause)).toBe(true);
          expect(f.awsCalls.filter((c) => c.op === "terminate")).toEqual([]);

          // Caller B (by boxId, with touchActivity: true) and Caller C (by threadId) join the same wake.
          const fiberB = yield* Effect.forkChild(
            mgr.ensureBoxReady("box-dedup-wake", { touchActivity: true }),
          );
          const fiberC = yield* Effect.forkChild(
            mgr.ensureBoxReady("t-dedup-wake", { touchActivity: false }),
          );

          releaseLaunch();

          const [readyB, readyC] = yield* Effect.all([Fiber.join(fiberB), Fiber.join(fiberC)]);
          expect(launchCount).toBe(1);
          expect(readyB.box.state).toBe("running");
          expect(readyB.box.instanceId).toBe("i-launch-1");
          expect(readyC.box.instanceId).toBe("i-launch-1");
          expect(f.awsCalls.filter((c) => c.op === "launch")).toHaveLength(1);
          expect(f.awsCalls.filter((c) => c.op === "terminate")).toEqual([]);
          // Caller B requested touchActivity: true, so lastActiveAt must have advanced to t2.
          expect((yield* store.getByBoxId("box-dedup-wake"))?.lastActiveAt).toBe(t2Iso);

          // Fast path after running does not trigger another launch.
          const fast = yield* mgr.ensureBoxReady("box-dedup-wake");
          expect(fast.box.instanceId).toBe("i-launch-1");
          expect(launchCount).toBe(1);
        }).pipe(Effect.provide(layer));

        // Scope shutdown rollback: closing the manager Scope mid-bootstrap terminates the newly
        // launched EC2 instance and restores the hibernated row cleanly.
        let markBootstrapEntered!: () => void;
        const bootstrapEnteredP = new Promise<void>((resolve) => {
          markBootstrapEntered = resolve;
        });
        let releaseBootstrap!: () => void;
        const releaseBootstrapP = new Promise<void>((resolve) => {
          releaseBootstrap = resolve;
        });
        yield* Effect.addFinalizer(() => Effect.sync(() => releaseBootstrap()));
        const shutdownAgent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-scope-shutdown",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-scope-shutdown"),
              onBootstrap: async () => {
                markBootstrapEntered();
                await releaseBootstrapP;
              },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-scope-shutdown", shutdownAgent);

        const cfg: SessionBoxConfig = { ...f.baseConfig, previewProxyUrl: null };
        const storeLayer = T4SessionBoxStore.layerWithOptions({
          activeIndexPath: cfg.activeIndexPath,
        }).pipe(Layer.provide(T4Sql.layerMemory));

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-scope-shutdown",
              threadId: "t-scope-shutdown",
              worktreePath: "/t3/worktrees/scope-shutdown",
              branch: "fix/usa-6148-shutdown",
              state: "hibernated",
              lastActiveAt: nowIso,
              hibernatedAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          const mgrScope = yield* Scope.make();
          const mgrCtx = yield* Layer.buildWithScope(
            T4SessionBoxManager.layerWithOptions({
              config: () => cfg,
              env: {
                T4_SECRETS_DIR: NodePath.join(f.tmp, "missing-secrets"),
                T4_CLIENT_DIR: NodePath.join(f.tmp, "missing-client"),
                T4_DEFAULTS_DIR: NodePath.join(f.tmp, "missing-defaults"),
              },
              awsDriver: f.awsDriver,
              previewProxyDriver: f.previewProxyDriver,
              homeDir: f.homeDir,
              healthPollIntervalMs: 25,
              healthTimeoutMs: 5_000,
            }),
            mgrScope,
          );
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager.pipe(Effect.provide(mgrCtx));

          const wakeFiber = yield* Effect.forkChild(mgr.ensureBoxReady("box-scope-shutdown"));
          yield* Effect.promise(() => bootstrapEnteredP);

          // Shut down manager scope while wake is mid-bootstrap; rollback must terminate the instance.
          yield* Scope.close(mgrScope, Exit.void);
          releaseBootstrap();
          yield* Fiber.await(wakeFiber);

          const terminated = f.awsCalls.filter(
            (c) => c.op === "terminate" && c.boxId === "box-scope-shutdown",
          );
          expect(terminated).toHaveLength(1);
          expect(terminated[0]?.instanceId).toBe("i-launch-2");

          const rolledBack = yield* store.getByBoxId("box-scope-shutdown");
          expect(rolledBack?.state).toBe("hibernated");
          expect(rolledBack?.instanceId).toBeNull();
        }).pipe(Effect.provide(storeLayer));
      }),
  );

  it.effect(
    "records active threads on spot_reclaim, preserves pendingSpotReclaimResume across metadata updates, and auto-resumes failed turns once",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );

        const makeAgent = (boxId: string) =>
          Effect.acquireRelease(
            Effect.promise(() =>
              startMockSessionAgent({
                boxId,
                client: "usa-rs",
                publicKey: f.pair.publicKey,
                fsRoot: NodePath.join(f.tmp, `agent-${boxId}`),
              }),
            ),
            (started) => Effect.promise(() => started.close()),
          );

        for (const boxId of [
          "box-spot-fail",
          "box-spot-clean",
          "box-spot-idle",
          "box-spot-stale",
          "box-spot-newer",
        ]) {
          f.agentByBoxId.set(boxId, yield* makeAgent(boxId));
        }

        const layer = buildManagerLayer(f, {
          config: { previewProxyUrl: null },
        });

        const makeShell = (
          id: string,
          overrides: Partial<T4SessionBoxManager.SpotReclaimResumeThreadShell> = {},
        ): T4SessionBoxManager.SpotReclaimResumeThreadShell => ({
          id: ThreadId.make(id),
          status: "running",
          activeRunId: RunId.make("run-1"),
          deletedAt: null,
          archivedAt: null,
          latestRunRequestedAt: DateTime.makeUnsafe(BASE_TIME_MS - 30_000),
          latestRunStartedAt: DateTime.makeUnsafe(BASE_TIME_MS - 25_000),
          latestRunCompletedAt: null,
          latestRunStopRequested: false,
          updatedAt: DateTime.makeUnsafe(BASE_TIME_MS - 10_000),
          ...overrides,
        });

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const t0Iso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          const activeSet = new Set<string>([
            "t-spot-fail",
            "t-spot-clean",
            "t-spot-stale",
            "t-spot-newer",
          ]);
          mgr.setThreadActivityChecker((tid) => Effect.succeed(activeSet.has(tid)));

          for (const [boxId, threadId, attached] of [
            ["box-spot-fail", "t-spot-fail", ["t-spot-child-idle"]],
            ["box-spot-clean", "t-spot-clean", []],
            ["box-spot-idle", "t-spot-idle", []],
            ["box-spot-stale", "t-spot-stale", []],
            ["box-spot-newer", "t-spot-newer", []],
          ] as const) {
            const agent = f.agentByBoxId.get(boxId)!;
            yield* store.upsertBox(
              makeBoxRow({
                boxId,
                threadId,
                worktreePath: `/t3/worktrees/${boxId}`,
                branch: `fix/${boxId}`,
                instanceId: `i-${boxId}`,
                privateIp: "172.31.10.20",
                directEndpoint: agent.url,
                pricingMode: "spot-first",
                state: "running",
                attachedThreadsJson: attached.length > 0 ? JSON.stringify(attached) : null,
                lastActiveAt: t0Iso,
                createdAt: t0Iso,
                updatedAt: t0Iso,
              }),
            );
            yield* mgr.recordBoxEvent({ boxId, event: "spot_reclaim", detail: "2m spot notice" });
          }

          // (c) Idle thread was never recorded.
          const idleBox = yield* store.getByBoxId("box-spot-idle");
          expect(idleBox?.pricingMode).toBe("on-demand");
          expect(idleBox?.sessionMetadataJson ?? "").not.toContain("pendingSpotReclaimResume");

          // (a) Active primary thread recorded (idle child excluded) and preserved across setSessionMetadata & wake.
          const failBoxBefore = yield* store.getByBoxId("box-spot-fail");
          const parsedBefore = JSON.parse(failBoxBefore?.sessionMetadataJson ?? "{}") as {
            pendingSpotReclaimResume?: { at: string; threadIds: ReadonlyArray<string> };
          };
          expect(parsedBefore.pendingSpotReclaimResume).toEqual({
            at: t0Iso,
            threadIds: ["t-spot-fail"],
          });

          yield* mgr.setSessionMetadata("t-spot-fail", {
            provider: "claude",
            nativeSessionId: "sess-preserved",
          });
          // Waking the box (mergePendingSnapshotHydration true -> false) must also preserve it.
          yield* mgr.ensureBoxReady("box-spot-fail");
          const failBoxAfterWake = yield* store.getByBoxId("box-spot-fail");
          const parsedAfterWake = JSON.parse(failBoxAfterWake?.sessionMetadataJson ?? "{}") as {
            nativeSessionId?: string;
            pendingSpotReclaimResume?: { at: string; threadIds: ReadonlyArray<string> };
          };
          expect(parsedAfterWake.nativeSessionId).toBe("sess-preserved");
          expect(parsedAfterWake.pendingSpotReclaimResume).toEqual({
            at: t0Iso,
            threadIds: ["t-spot-fail"],
          });

          const shells = new Map<string, T4SessionBoxManager.SpotReclaimResumeThreadShell>([
            ["t-spot-fail", makeShell("t-spot-fail")],
            ["t-spot-clean", makeShell("t-spot-clean")],
            ["t-spot-stale", makeShell("t-spot-stale")],
            ["t-spot-newer", makeShell("t-spot-newer")],
          ]);
          const lookedUp: Array<string> = [];
          const delivered: Array<{
            readonly threadId: string;
            readonly text: string;
            readonly clearedBeforeDeliver: boolean;
          }> = [];

          const runSweep = () =>
            mgr.sweepSpotReclaimResumes({
              getThreadShell: (tid) =>
                Effect.sync(() => {
                  lookedUp.push(tid);
                  return shells.get(tid) ?? null;
                }),
              deliver: (input) =>
                Effect.gen(function* () {
                  const box = yield* mgr.getBoxForThread(input.target.id);
                  const clearedBeforeDeliver = !(box?.sessionMetadataJson ?? "").includes(
                    input.target.id,
                  );
                  delivered.push({
                    threadId: input.target.id,
                    text: input.text,
                    clearedBeforeDeliver,
                  });
                }),
            });

          // Tick 1 (+15s): all still running -> kept pending, zero deliveries.
          yield* TestClock.adjust("15 seconds");
          const tick1 = yield* runSweep();
          expect(tick1.resumed).toEqual([]);
          expect(tick1.cleared).toEqual([]);
          expect(tick1.pruned).toEqual([]);
          expect(tick1.pending.toSorted()).toEqual([
            "t-spot-clean",
            "t-spot-fail",
            "t-spot-newer",
            "t-spot-stale",
          ]);
          expect(lookedUp).not.toContain("t-spot-idle");
          expect(delivered).toHaveLength(0);

          // Tick 2 (+30s): fail resumes once (cleared before deliver); clean completion and newer failed turn clear with zero delivery.
          yield* TestClock.adjust("15 seconds");
          const nowT30 = yield* Clock.currentTimeMillis;
          shells.set(
            "t-spot-fail",
            makeShell("t-spot-fail", {
              status: "failed",
              activeRunId: null,
              latestRunRequestedAt: DateTime.makeUnsafe(BASE_TIME_MS - 30_000),
              latestRunCompletedAt: DateTime.makeUnsafe(nowT30 - 2_000),
              updatedAt: DateTime.makeUnsafe(nowT30 - 2_000),
            }),
          );
          shells.set(
            "t-spot-clean",
            makeShell("t-spot-clean", {
              status: "completed",
              activeRunId: null,
              latestRunCompletedAt: DateTime.makeUnsafe(nowT30 - 5_000),
              updatedAt: DateTime.makeUnsafe(nowT30 - 5_000),
            }),
          );
          shells.set(
            "t-spot-newer",
            makeShell("t-spot-newer", {
              status: "failed",
              activeRunId: null,
              latestRunRequestedAt: DateTime.makeUnsafe(BASE_TIME_MS + 20_000),
              latestRunStartedAt: DateTime.makeUnsafe(BASE_TIME_MS + 21_000),
              latestRunCompletedAt: DateTime.makeUnsafe(nowT30 - 1_000),
              updatedAt: DateTime.makeUnsafe(nowT30 - 1_000),
            }),
          );

          const tick2 = yield* runSweep();
          expect(tick2.resumed).toEqual(["t-spot-fail"]);
          expect(tick2.cleared.toSorted()).toEqual(["t-spot-clean", "t-spot-newer"]);
          expect(tick2.pending).toEqual(["t-spot-stale"]);
          expect(delivered).toHaveLength(1);
          expect(delivered[0]?.threadId).toBe("t-spot-fail");
          expect(delivered[0]?.clearedBeforeDeliver).toBe(true);
          expect(delivered[0]?.text).toContain("Spot");
          expect(delivered[0]?.text).toContain("on-demand");
          expect(delivered[0]?.text).toContain("git status");
          expect(delivered[0]?.text).toContain(RESTART_QUESTION_NOTE);

          // Tick 3 (+10m1s from BASE_TIME_MS): stale entry pruned with zero delivery.
          yield* TestClock.adjust("10 minutes");
          lookedUp.length = 0;
          const tick3 = yield* runSweep();
          expect(tick3.pruned).toEqual(["t-spot-stale"]);
          expect(tick3.resumed).toEqual([]);
          expect(lookedUp).toEqual([]);
          expect(delivered).toHaveLength(1);

          // Tick 4: fast-returns immediately with zero shell lookups.
          const tick4 = yield* runSweep();
          expect(tick4).toEqual({
            ok: true,
            resumed: [],
            cleared: [],
            pruned: [],
            pending: [],
          });
          expect(lookedUp).toEqual([]);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "keeps box.branch fresh in updateCachedGitStatus and bundles all matching ~/artifacts/<ISSUE> folders on wake",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );

        const listArchiveEntries = (b64: string): ReadonlyArray<string> => {
          const buf = Buffer.from(b64, "base64");
          const flag =
            buf.length >= 4 &&
            buf[0] === 0x28 &&
            buf[1] === 0xb5 &&
            buf[2] === 0x2f &&
            buf[3] === 0xfd
              ? "--zstd"
              : buf.length >= 2 && buf[0] === 0x1f && buf[1] === 0x8b
                ? "-z"
                : "";
          const out = NodeChildProcess.execFileSync("tar", [...(flag ? [flag] : []), "-tf", "-"], {
            input: buf,
            encoding: "utf8",
          });
          return out
            .split(/\r?\n/)
            .map((line) => line.trim())
            .filter(Boolean)
            .toSorted();
        };

        const agentStale = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-artifacts-stale",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-artifacts-stale"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-artifacts-stale", agentStale);

        const agentSwitched = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-artifacts-switched",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-artifacts-switched"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-artifacts-switched", agentSwitched);

        const artifactsRoot = NodePath.join(f.homeDir, "artifacts");
        NodeFS.mkdirSync(NodePath.join(artifactsRoot, "USA-6148", ".claude"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(artifactsRoot, "USA-6114"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(artifactsRoot, "usa-6014", "node_modules", "pkg"), {
          recursive: true,
        });
        NodeFS.mkdirSync(NodePath.join(artifactsRoot, "USA-9999"), { recursive: true });

        NodeFS.writeFileSync(NodePath.join(artifactsRoot, "USA-6148", "report.md"), "# USA-6148\n");
        NodeFS.writeFileSync(NodePath.join(artifactsRoot, "USA-6148", ".env"), "SECRET=1\n");
        NodeFS.writeFileSync(
          NodePath.join(artifactsRoot, "USA-6148", ".claude", "settings.json"),
          "{}",
        );
        NodeFS.writeFileSync(NodePath.join(artifactsRoot, "USA-6114", "plan.md"), "# USA-6114\n");
        NodeFS.writeFileSync(NodePath.join(artifactsRoot, "USA-6114", "tokens.json"), "{}");
        NodeFS.writeFileSync(NodePath.join(artifactsRoot, "usa-6014", "notes.md"), "# usa-6014\n");
        NodeFS.writeFileSync(
          NodePath.join(artifactsRoot, "usa-6014", "node_modules", "pkg", "index.js"),
          "module.exports = {};\n",
        );
        NodeFS.writeFileSync(
          NodePath.join(artifactsRoot, "USA-9999", "unrelated.md"),
          "# unrelated\n",
        );

        const layer = buildManagerLayer(f, {
          config: { previewProxyUrl: null },
        });

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          // 1. Pre-existing row whose cachedGitStatusJson switched to USA-6148 while box.branch
          //    still held USA-6114 on worktree usa-6014 bundles all three matching folders safely.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-artifacts-stale",
              threadId: "t-artifacts-stale",
              worktreePath: "/t3/worktrees/usa-6014",
              branch: "feature/usa-6114-initial",
              cachedGitStatusJson: JSON.stringify({
                isRepo: true,
                branch: "feature/usa-6148-followup",
              }),
              state: "hibernated",
              lastActiveAt: nowIso,
              hibernatedAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          const readyStale = yield* mgr.ensureBoxReady("box-artifacts-stale");
          expect(readyStale.box.state).toBe("running");
          const staleBoot = agentStale.state.bootstraps[0];
          expect(staleBoot?.artifactsBundleB64).toBeDefined();
          expect(listArchiveEntries(staleBoot!.artifactsBundleB64!)).toEqual([
            "USA-6114/plan.md",
            "USA-6148/report.md",
            "usa-6014/notes.md",
          ]);

          // 2. updateCachedGitStatus refreshes box.branch on valid branch switches, ignores
          //    detached/HEAD-less values, and wake bundles both current branch & worktree dirs.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-artifacts-switched",
              threadId: "t-artifacts-switched",
              worktreePath: "/t3/worktrees/usa-6014-alt",
              branch: "feature/usa-6114-initial",
              state: "hibernated",
              lastActiveAt: nowIso,
              hibernatedAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          yield* mgr.updateCachedGitStatus(
            "box-artifacts-switched",
            JSON.stringify({ isRepo: true, branch: "feature/usa-6148-live-switch" }),
          );
          expect((yield* store.getByBoxId("box-artifacts-switched"))?.branch).toBe(
            "feature/usa-6148-live-switch",
          );

          // Detached / HEAD-less / malformed git status must NOT clobber box.branch.
          for (const ignoredStatus of [
            JSON.stringify({ isRepo: true, branch: null }),
            JSON.stringify({ isRepo: true, branch: "" }),
            JSON.stringify({ isRepo: true, branch: "HEAD" }),
            JSON.stringify({ isRepo: true, branch: "(detached)" }),
            JSON.stringify({ isRepo: true, branch: "(HEAD detached at abc123)" }),
            "not-json",
          ]) {
            yield* mgr.updateCachedGitStatus("box-artifacts-switched", ignoredStatus);
            expect((yield* store.getByBoxId("box-artifacts-switched"))?.branch).toBe(
              "feature/usa-6148-live-switch",
            );
          }

          const readySwitched = yield* mgr.ensureBoxReady("box-artifacts-switched");
          expect(readySwitched.box.state).toBe("running");
          const switchedBoot = agentSwitched.state.bootstraps[0];
          expect(switchedBoot?.artifactsBundleB64).toBeDefined();
          expect(listArchiveEntries(switchedBoot!.artifactsBundleB64!)).toEqual([
            "USA-6148/report.md",
            "usa-6014/notes.md",
          ]);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "bundles both lowercase and uppercase ~/artifacts/<issue> directories in lowercase-first order while excluding symlinks, secrets, and unrelated issues (AI-803)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );

        const listArchiveEntriesInOrder = (b64: string): ReadonlyArray<string> => {
          const buf = Buffer.from(b64, "base64");
          const flag =
            buf.length >= 4 &&
            buf[0] === 0x28 &&
            buf[1] === 0xb5 &&
            buf[2] === 0x2f &&
            buf[3] === 0xfd
              ? "--zstd"
              : buf.length >= 2 && buf[0] === 0x1f && buf[1] === 0x8b
                ? "-z"
                : "";
          const out = NodeChildProcess.execFileSync("tar", [...(flag ? [flag] : []), "-tf", "-"], {
            input: buf,
            encoding: "utf8",
          });
          return out
            .split(/\r?\n/)
            .map((line) => line.trim())
            .filter(Boolean);
        };

        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-artifacts-dual-case",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-artifacts-dual-case"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-artifacts-dual-case", agent);

        const outsideDir = NodePath.join(f.tmp, "outside-symlink-target");
        NodeFS.mkdirSync(outsideDir, { recursive: true });
        NodeFS.writeFileSync(NodePath.join(outsideDir, "escaped.md"), "SECRET\n");

        const artifactsRoot = NodePath.join(f.homeDir, "artifacts");
        NodeFS.mkdirSync(NodePath.join(artifactsRoot, "USA-6117", "ai-proof"), {
          recursive: true,
        });
        NodeFS.mkdirSync(
          NodePath.join(artifactsRoot, "usa-6117", "proof", "887baa766e4ebd3a", "tiles"),
          { recursive: true },
        );
        NodeFS.mkdirSync(NodePath.join(artifactsRoot, "Usa-6117"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(artifactsRoot, "USA-9999"), { recursive: true });

        NodeFS.writeFileSync(
          NodePath.join(artifactsRoot, "USA-6117", "ai-proof", "verdict.json"),
          '{"verdict":"pass"}\n',
        );
        NodeFS.writeFileSync(NodePath.join(artifactsRoot, "USA-6117", ".env"), "SECRET=1\n");
        NodeFS.writeFileSync(
          NodePath.join(
            artifactsRoot,
            "usa-6117",
            "proof",
            "887baa766e4ebd3a",
            "tiles",
            "tracker-lapsed-plan-1280-1.png",
          ),
          Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]),
        );
        NodeFS.writeFileSync(NodePath.join(artifactsRoot, "usa-6117", "tokens.json"), "{}\n");
        NodeFS.writeFileSync(NodePath.join(artifactsRoot, "Usa-6117", "notes.md"), "# mixed\n");
        NodeFS.symlinkSync(outsideDir, NodePath.join(artifactsRoot, "uSa-6117"));
        NodeFS.writeFileSync(
          NodePath.join(artifactsRoot, "USA-9999", "unrelated.md"),
          "# unrelated\n",
        );
        const privateRoot = NodePath.join(f.homeDir, "private");
        for (const rel of [
          "USA-6117/a.csv",
          "usa-6117-b.csv",
          "USA-9999/c.csv",
          "USA-9999-d.csv",
        ]) {
          NodeFS.mkdirSync(NodePath.dirname(NodePath.join(privateRoot, rel)), { recursive: true });
          NodeFS.writeFileSync(NodePath.join(privateRoot, rel), rel);
        }
        const lookedAt = vi.spyOn(NodeFS.promises, "lstat");
        yield* Effect.addFinalizer(() => Effect.sync(() => lookedAt.mockRestore()));

        const layer = buildManagerLayer(f, {
          config: { previewProxyUrl: null },
        });

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-artifacts-dual-case",
              threadId: "t-artifacts-dual-case",
              worktreePath: "/t3/worktrees/usa-6117",
              branch: "fix/usa-6117-ui",
              state: "hibernated",
              lastActiveAt: nowIso,
              hibernatedAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          const ready = yield* mgr.ensureBoxReady("box-artifacts-dual-case");
          expect(ready.box.state).toBe("running");
          const boot = agent.state.bootstraps[0];
          expect(boot?.artifactsBundleB64).toBeDefined();
          expect(listArchiveEntriesInOrder(boot!.artifactsBundleB64!)).toEqual([
            "usa-6117/proof/887baa766e4ebd3a/tiles/tracker-lapsed-plan-1280-1.png",
            "USA-6117/ai-proof/verdict.json",
            "Usa-6117/notes.md",
          ]);
          expect(listArchiveEntriesInOrder(boot!.privateBundleB64!)).toEqual([
            "USA-6117/a.csv",
            "usa-6117-b.csv",
          ]);
          // A new disk is empty, so nobody asks it what it has (AI-895).
          expect([agent.state.fsListCalls, agent.state.spawns]).toEqual([[], []]);
          // Each look waits for T3's busy thread, and usa-rs has 2,600 folders of other issues (AI-893).
          const homePaths = lookedAt.mock.calls.map(([path]) => String(path));
          expect(homePaths.some((path) => path.includes("6117"))).toBe(true);
          expect(homePaths.filter((path) => path.includes("9999"))).toEqual([]);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "skips an oversized ~/artifacts/<issue> case-variant folder instead of dropping smaller sibling folders (AI-803)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );

        const listArchiveEntriesInOrder = (b64: string): ReadonlyArray<string> => {
          const buf = Buffer.from(b64, "base64");
          const flag =
            buf.length >= 4 &&
            buf[0] === 0x28 &&
            buf[1] === 0xb5 &&
            buf[2] === 0x2f &&
            buf[3] === 0xfd
              ? "--zstd"
              : buf.length >= 2 && buf[0] === 0x1f && buf[1] === 0x8b
                ? "-z"
                : "";
          const out = NodeChildProcess.execFileSync("tar", [...(flag ? [flag] : []), "-tf", "-"], {
            input: buf,
            encoding: "utf8",
          });
          return out
            .split(/\r?\n/)
            .map((line) => line.trim())
            .filter(Boolean);
        };

        const agentLowerOversized = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-artifacts-lower-oversized",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-artifacts-lower-oversized"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-artifacts-lower-oversized", agentLowerOversized);

        const agentUpperOversized = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-artifacts-upper-oversized",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-artifacts-upper-oversized"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-artifacts-upper-oversized", agentUpperOversized);

        const artifactsRoot = NodePath.join(f.homeDir, "artifacts");
        // Deterministic incompressible 4 KiB payload exceeds the 2 KiB test cap even after zstd/gzip.
        const incompressible4k = NodeCrypto.randomBytes(4_096);

        // Case 1: oversized lowercase folder (e.g. >50 MiB ui-proof video) + small uppercase/mixed folders.
        NodeFS.mkdirSync(NodePath.join(artifactsRoot, "ai-676", "proof"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(artifactsRoot, "AI-676", "ai-proof"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(artifactsRoot, "Ai-676"), { recursive: true });
        NodeFS.writeFileSync(
          NodePath.join(artifactsRoot, "ai-676", "proof", "walkthrough.mp4"),
          incompressible4k,
        );
        NodeFS.writeFileSync(
          NodePath.join(artifactsRoot, "AI-676", "ai-proof", "verdict.json"),
          '{"verdict":"pass"}\n',
        );
        NodeFS.writeFileSync(NodePath.join(artifactsRoot, "Ai-676", "notes.md"), "# notes\n");

        // Case 2: small lowercase folder + oversized uppercase folder + small mixed-case folder.
        NodeFS.mkdirSync(NodePath.join(artifactsRoot, "ai-677", "proof"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(artifactsRoot, "AI-677", "logs"), { recursive: true });
        NodeFS.mkdirSync(NodePath.join(artifactsRoot, "Ai-677"), { recursive: true });
        NodeFS.writeFileSync(
          NodePath.join(artifactsRoot, "ai-677", "proof", "screen.png"),
          Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]),
        );
        NodeFS.writeFileSync(
          NodePath.join(artifactsRoot, "AI-677", "logs", "dump.bin"),
          incompressible4k,
        );
        NodeFS.writeFileSync(NodePath.join(artifactsRoot, "Ai-677", "notes.md"), "# kept\n");

        const layer = buildManagerLayer(f, {
          config: { previewProxyUrl: null },
          maxArtifactsBundleBytes: 2_048,
        });

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-artifacts-lower-oversized",
              threadId: "t-artifacts-lower-oversized",
              worktreePath: "/t3/worktrees/ai-676",
              branch: "fix/ai-676",
              state: "hibernated",
              lastActiveAt: nowIso,
              hibernatedAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const readyLower = yield* mgr.ensureBoxReady("box-artifacts-lower-oversized");
          expect(readyLower.box.state).toBe("running");
          const lowerBoot = agentLowerOversized.state.bootstraps[0];
          expect(lowerBoot?.artifactsBundleB64).toBeDefined();
          expect(listArchiveEntriesInOrder(lowerBoot!.artifactsBundleB64!)).toEqual([
            "AI-676/ai-proof/verdict.json",
            "Ai-676/notes.md",
          ]);

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-artifacts-upper-oversized",
              threadId: "t-artifacts-upper-oversized",
              worktreePath: "/t3/worktrees/ai-677",
              branch: "fix/ai-677",
              state: "hibernated",
              lastActiveAt: nowIso,
              hibernatedAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const readyUpper = yield* mgr.ensureBoxReady("box-artifacts-upper-oversized");
          expect(readyUpper.box.state).toBe("running");
          const upperBoot = agentUpperOversized.state.bootstraps[0];
          expect(upperBoot?.artifactsBundleB64).toBeDefined();
          expect(listArchiveEntriesInOrder(upperBoot!.artifactsBundleB64!)).toEqual([
            "ai-677/proof/screen.png",
            "Ai-677/notes.md",
          ]);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "hydrates linked-issue artifacts ahead of branch regex matches, preserves Priority #0 review gates and bounded proof verdicts under cap overflow or zero issues, and tolerates missing t4_issue_links (AI-805)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );

        const sha16 = (raw: string) =>
          NodeCrypto.createHash("sha256").update(raw).digest("hex").slice(0, 16);

        const listArchiveEntriesInOrder = (bundleB64: string): Array<string> => {
          const buf = Buffer.from(bundleB64, "base64");
          const flag =
            buf.length >= 4 &&
            buf[0] === 0x28 &&
            buf[1] === 0xb5 &&
            buf[2] === 0x2f &&
            buf[3] === 0xfd
              ? "--zstd"
              : buf.length >= 2 && buf[0] === 0x1f && buf[1] === 0x8b
                ? "-z"
                : "";
          const out = NodeChildProcess.execFileSync("tar", [...(flag ? [flag] : []), "-tf", "-"], {
            input: buf,
            encoding: "utf8",
          });
          return out
            .split(/\r?\n/)
            .map((line) => line.trim())
            .filter(Boolean);
        };

        const startAgentFor = (boxId: string) =>
          Effect.acquireRelease(
            Effect.promise(() =>
              startMockSessionAgent({
                boxId,
                client: "usa-rs",
                publicKey: f.pair.publicKey,
                fsRoot: NodePath.join(f.tmp, `agent-${boxId}`),
              }),
            ),
            (started) => Effect.promise(() => started.close()),
          );

        const agentLinked = yield* startAgentFor("box-linked-issue");
        f.agentByBoxId.set("box-linked-issue", agentLinked);
        const agentOversized = yield* startAgentFor("box-oversized-proof");
        f.agentByBoxId.set("box-oversized-proof", agentOversized);
        const agentZero = yield* startAgentFor("box-zero-issues");
        f.agentByBoxId.set("box-zero-issues", agentZero);

        const artifactsRoot = NodePath.join(f.homeDir, "artifacts");
        const writeArt = (rel: string, content: string | Buffer) => {
          const full = NodePath.join(artifactsRoot, rel);
          NodeFS.mkdirSync(NodePath.dirname(full), { recursive: true });
          NodeFS.writeFileSync(full, content);
          return full;
        };
        // Incompressible 4 KiB payload exceeds the 2 KiB cap even after compression.
        const incompressible4k = NodeCrypto.randomBytes(4_096);

        // Case 1: false branch regex match (`ZIELINSKI-9`) vs linked `USA-6166` (owner) & `USA-6167` (attached).
        const wtLinked = "/t3/worktrees/session-kinslee-zielinski-9-42-am";
        writeArt("usa-6166/proof/scope-a/summary.json", '{"ok":true}\n');
        writeArt("usa-6166/proof/scope-a/review.json", '{"pass":true}\n');
        writeArt(
          "usa-6166/proof/scope-a/screen.png",
          Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]),
        );
        writeArt("USA-6166/notes.md", "# owner issue\n");
        writeArt("USA-6167/attached-note.md", "# attached issue\n");
        writeArt("ZIELINSKI-9/huge.bin", incompressible4k);
        writeArt(`t4-review-gates/wt-${sha16(wtLinked)}/code/gate/abc123.json`, '{"pass":true}\n');
        writeArt(
          `t4-review-gates/wt-${sha16(wtLinked)}/api-token.json`,
          '{"secret":"must-skip"}\n',
        );
        writeArt(
          `t4-review-gates/th-${sha16("t-linked-owner")}/plan/gate/owner.json`,
          '{"pass":true}\n',
        );
        writeArt(
          `t4-review-gates/th-${sha16("t-linked-attached")}/plan/gate/attached.json`,
          '{"pass":true}\n',
        );

        // Case 2: oversized issue folders where Priority #0 review gates + bounded proof metadata still hydrate.
        const wtOversized = "/t3/worktrees/usa-7001";
        for (const kind of ["code", "ai", "plan", "prod", "comms"] as const) {
          writeArt(`USA-7001/${kind}-proof/run-1/summary.json`, `{"kind":"${kind}"}\n`);
          writeArt(`USA-7001/${kind}-proof/run-1/review.json`, '{"pass":true}\n');
        }
        writeArt("usa-7001/proof/scope-1/summary.json", '{"kind":"ui"}\n');
        writeArt("usa-7001/proof/scope-1/review.json", '{"pass":true}\n');
        writeArt("USA-7001/code-proof/run-1/nested/summary.json", '{"tooDeep":true}\n');
        const symlinkTarget = writeArt("USA-7001/target.json", '{"symlinked":true}\n');
        NodeFS.mkdirSync(NodePath.join(artifactsRoot, "USA-7001", "code-proof", "run-2"), {
          recursive: true,
        });
        NodeFS.symlinkSync(
          symlinkTarget,
          NodePath.join(artifactsRoot, "USA-7001", "code-proof", "run-2", "review.json"),
        );
        writeArt("USA-7001/huge-upper.mp4", incompressible4k);
        writeArt("usa-7001/huge-lower.mp4", incompressible4k);
        writeArt(`t4-review-gates/wt-${sha16(wtOversized)}/code/gate/g1.json`, '{"pass":true}\n');
        writeArt(
          `t4-review-gates/th-${sha16("t-oversized-proof")}/prod/gate/p1.json`,
          '{"pass":true}\n',
        );

        // Case 3: zero issue IDs (no linked issues, plain branch/worktree) still hydrates t4-review-gates.
        const wtZero = "/t3/worktrees/plain-workspace";
        writeArt(`t4-review-gates/wt-${sha16(wtZero)}/code/gate/g0.json`, '{"pass":true}\n');
        writeArt(
          `t4-review-gates/th-${sha16("t-zero-issues")}/plan/gate/p0.json`,
          '{"pass":true}\n',
        );

        const cfg: SessionBoxConfig = { ...f.baseConfig, previewProxyUrl: null };
        const sharedStores = Layer.mergeAll(
          T4SessionBoxStore.layerWithOptions({ activeIndexPath: cfg.activeIndexPath }),
          T4Store.layer.pipe(
            Layer.provide(Layer.mergeAll(PlatformNodeServices.layer, PlatformNodeCrypto.layer)),
          ),
        ).pipe(Layer.provide(T4Sql.layerMemory));
        const layer = T4SessionBoxManager.layerWithOptions({
          config: () => cfg,
          env: {
            T4_SECRETS_DIR: NodePath.join(f.tmp, "missing-secrets"),
            T4_CLIENT_DIR: NodePath.join(f.tmp, "missing-client"),
            T4_DEFAULTS_DIR: NodePath.join(f.tmp, "missing-defaults"),
          },
          awsDriver: f.awsDriver,
          previewProxyDriver: f.previewProxyDriver,
          homeDir: f.homeDir,
          healthPollIntervalMs: 25,
          healthTimeoutMs: 5_000,
          maxArtifactsBundleBytes: 2_048,
          slotPollIntervalMs: 25,
          slotWaitTimeoutMs: 2_000,
        }).pipe(Layer.provideMerge(sharedStores));

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const t4Store = yield* T4Store.T4Store;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          yield* t4Store.linkIssue({
            threadId: "t-linked-owner",
            provider: "linear",
            identifier: "USA-6166",
            url: null,
            title: "Owner issue",
            linkedAt: "2026-12-29T12:00:01.000Z",
          });
          yield* t4Store.linkIssue({
            threadId: "t-linked-attached",
            provider: "linear",
            identifier: "USA-6167",
            url: null,
            title: "Attached issue",
            linkedAt: "2026-12-29T12:00:02.000Z",
          });
          yield* t4Store.linkIssue({
            threadId: "t-linked-attached",
            provider: "linear",
            identifier: "usa-6166",
            url: null,
            title: "Duplicate case variant",
            linkedAt: "2026-12-29T12:00:03.000Z",
          });

          expect(
            yield* store.listLinkedIssuesForThreads([
              " t-linked-owner ",
              "t-linked-attached",
              "t-linked-owner",
              "",
            ]),
          ).toEqual(["USA-6166", "USA-6167"]);
          expect(yield* store.listLinkedIssuesForThreads(["", "   "])).toEqual([]);

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-linked-issue",
              threadId: "t-linked-owner",
              attachedThreadsJson: JSON.stringify(["t-linked-attached"]),
              worktreePath: wtLinked,
              branch: "session/kinslee-zielinski-9-42-am-73929a",
              state: "hibernated",
              lastActiveAt: nowIso,
              hibernatedAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const readyLinked = yield* mgr.ensureBoxReady("box-linked-issue");
          expect(readyLinked.box.state).toBe("running");
          const linkedEntries = listArchiveEntriesInOrder(
            agentLinked.state.bootstraps[0]!.artifactsBundleB64!,
          );
          expect(linkedEntries).toEqual([
            `t4-review-gates/wt-${sha16(wtLinked)}/code/gate/abc123.json`,
            `t4-review-gates/th-${sha16("t-linked-owner")}/plan/gate/owner.json`,
            `t4-review-gates/th-${sha16("t-linked-attached")}/plan/gate/attached.json`,
            "usa-6166/proof/scope-a/review.json",
            "usa-6166/proof/scope-a/summary.json",
            "usa-6166/proof/scope-a/screen.png",
            "USA-6166/notes.md",
            "USA-6167/attached-note.md",
          ]);
          expect(new Set(linkedEntries).size).toBe(linkedEntries.length);

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-oversized-proof",
              threadId: "t-oversized-proof",
              worktreePath: wtOversized,
              branch: "fix/usa-7001",
              state: "hibernated",
              lastActiveAt: nowIso,
              hibernatedAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const readyOversized = yield* mgr.ensureBoxReady("box-oversized-proof");
          expect(readyOversized.box.state).toBe("running");
          const oversizedEntries = listArchiveEntriesInOrder(
            agentOversized.state.bootstraps[0]!.artifactsBundleB64!,
          );
          expect(oversizedEntries).toEqual([
            `t4-review-gates/wt-${sha16(wtOversized)}/code/gate/g1.json`,
            `t4-review-gates/th-${sha16("t-oversized-proof")}/prod/gate/p1.json`,
            "usa-7001/proof/scope-1/review.json",
            "usa-7001/proof/scope-1/summary.json",
            "USA-7001/code-proof/run-1/review.json",
            "USA-7001/code-proof/run-1/summary.json",
            "USA-7001/ai-proof/run-1/review.json",
            "USA-7001/ai-proof/run-1/summary.json",
            "USA-7001/plan-proof/run-1/review.json",
            "USA-7001/plan-proof/run-1/summary.json",
            "USA-7001/prod-proof/run-1/review.json",
            "USA-7001/prod-proof/run-1/summary.json",
            "USA-7001/comms-proof/run-1/review.json",
            "USA-7001/comms-proof/run-1/summary.json",
            // A new disk also gets the small files of the folder that did not fit whole (AI-819).
            "USA-7001/code-proof/run-1/nested/summary.json",
            "USA-7001/target.json",
          ]);

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-zero-issues",
              threadId: "t-zero-issues",
              worktreePath: wtZero,
              branch: "main",
              state: "hibernated",
              lastActiveAt: nowIso,
              hibernatedAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const readyZero = yield* mgr.ensureBoxReady("box-zero-issues");
          expect(readyZero.box.state).toBe("running");
          const zeroEntries = listArchiveEntriesInOrder(
            agentZero.state.bootstraps[0]!.artifactsBundleB64!,
          );
          expect(zeroEntries).toEqual([
            `t4-review-gates/wt-${sha16(wtZero)}/code/gate/g0.json`,
            `t4-review-gates/th-${sha16("t-zero-issues")}/plan/gate/p0.json`,
          ]);
        }).pipe(Effect.provide(layer));

        // Minimal SQLite DB without t4_issue_links table gracefully returns [].
        const minimalStoreLayer = T4SessionBoxStore.layerWithOptions({
          activeIndexPath: cfg.activeIndexPath,
        }).pipe(Layer.provide(NodeSqliteClient.layer({ filename: ":memory:" })));
        yield* Effect.gen(function* () {
          const minimalStore = yield* T4SessionBoxStore.T4SessionBoxStore;
          expect(yield* minimalStore.listLinkedIssuesForThreads(["t-missing-table"])).toEqual([]);
        }).pipe(Effect.provide(minimalStoreLayer));
      }),
  );

  it("extracts control-plane ~/artifacts paths across Markdown, quotes, bullets & prose while enforcing containment and secret guards (AI-796)", async () => {
    const tmp = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-extract-"));
    const homeDir = NodePath.join(tmp, "home");
    const artifactsDir = NodePath.join(homeDir, "artifacts");
    const outsideFile = NodePath.join(tmp, "outside-secret.txt");
    NodeFS.writeFileSync(outsideFile, "do-not-leak");

    const writeArtifact = (rel: string, body = "ok") => {
      const full = NodePath.join(artifactsDir, rel);
      NodeFS.mkdirSync(NodePath.dirname(full), { recursive: true });
      NodeFS.writeFileSync(full, body);
      return full;
    };

    try {
      // Valid files (including spaces & balanced parentheses, password-named upload, plaud, general).
      writeArtifact("uploads/2026-12-30-a33d30/Holiday Schedule (2026).pdf", "%PDF-2026");
      writeArtifact("uploads/2026-12-30-a33d30/Holiday Schedule (2027).pdf", "%PDF-2027");
      writeArtifact("uploads/2026-12-30-a33d30/Chart (Final) (2026).png", "PNG");
      writeArtifact("uploads/2026-12-30-a33d30/password-reset-ui.png", "PNG-PW");
      writeArtifact("uploads/2026-12-30-a33d30/my draft.txt", "draft");
      writeArtifact("uploads/2026-12-30-a33d30/my draft (v2).txt", "draft-v2");
      writeArtifact("plaud/2026-12-30-standup/transcript (clean).md", "hello");
      writeArtifact("USA-1/report.md", "# Report");

      // Forbidden / secret / symlink files.
      writeArtifact("private/plaud/recording.txt", "private");
      writeArtifact("uploads/2026-12-30-a33d30/.env", "SECRET=1");
      writeArtifact("uploads/2026-12-30-a33d30/.env.production", "SECRET=2");
      writeArtifact("uploads/2026-12-30-a33d30/server.key", "PRIVATE");
      writeArtifact("uploads/2026-12-30-a33d30/cert.pem", "PEM");
      writeArtifact("uploads/2026-12-30-a33d30/id_ed25519", "KEY");
      writeArtifact("uploads/secrets/note.txt", "secret-dir");
      writeArtifact("USA-1/api-token.txt", "tok");
      writeArtifact("USA-1/password-reset-ui.png", "general-password");
      NodeFS.symlinkSync(
        outsideFile,
        NodePath.join(artifactsDir, "uploads/2026-12-30-a33d30/escape-link.pdf"),
      );
      NodeFS.symlinkSync(
        NodePath.join(artifactsDir, "USA-1/report.md"),
        NodePath.join(artifactsDir, "uploads/2026-12-30-a33d30/internal-link.md"),
      );

      const abs = (rel: string) => `${homeDir}/artifacts/${rel}`;
      const prompt = [
        `See [Holiday 2026](${abs("uploads/2026-12-30-a33d30/Holiday Schedule (2026).pdf")})`,
        `Image ![Chart](<${abs("uploads/2026-12-30-a33d30/Chart (Final) (2026).png")}>)`,
        `Backtick \`${abs("uploads/2026-12-30-a33d30/password-reset-ui.png")}\``,
        `Quoted "${abs("uploads/2026-12-30-a33d30/Holiday Schedule (2027).pdf")}"`,
        `- File 1: ${abs("uploads/2026-12-30-a33d30/my draft (v2).txt")}`,
        `Inline ~/artifacts/plaud/2026-12-30-standup/transcript (clean).md and ${abs("USA-1/report.md")}.`,
        `File URL file://${homeDir}/artifacts/uploads/2026-12-30-a33d30/my%20draft.txt done`,
        // Rejected references:
        `Traversal ${abs("uploads/2026-12-30-a33d30/../../../outside-secret.txt")}`,
        `Symlink ${abs("uploads/2026-12-30-a33d30/escape-link.pdf")} and ${abs("uploads/2026-12-30-a33d30/internal-link.md")}`,
        `Private ${abs("private/plaud/recording.txt")}`,
        `Secrets ${abs("uploads/2026-12-30-a33d30/.env")} ${abs("uploads/2026-12-30-a33d30/.env.production")} ${abs("uploads/2026-12-30-a33d30/server.key")} ${abs("uploads/2026-12-30-a33d30/cert.pem")} ${abs("uploads/2026-12-30-a33d30/id_ed25519")} ${abs("uploads/secrets/note.txt")}`,
        `General secret ${abs("USA-1/api-token.txt")} ${abs("USA-1/password-reset-ui.png")}`,
        `Missing ${abs("uploads/2026-12-30-a33d30/does-not-exist.pdf")}`,
      ].join("\n");

      const extracted = await T4SessionBoxManager.extractControlPlaneArtifactPaths(
        [prompt],
        homeDir,
      );
      expect(extracted.map((e) => e.relPath)).toEqual([
        "uploads/2026-12-30-a33d30/Holiday Schedule (2026).pdf",
        "uploads/2026-12-30-a33d30/Chart (Final) (2026).png",
        "uploads/2026-12-30-a33d30/password-reset-ui.png",
        "uploads/2026-12-30-a33d30/Holiday Schedule (2027).pdf",
        "uploads/2026-12-30-a33d30/my draft (v2).txt",
        "plaud/2026-12-30-standup/transcript (clean).md",
        "USA-1/report.md",
        "uploads/2026-12-30-a33d30/my draft.txt",
      ]);
      expect(extracted.find((e) => e.relPath === "USA-1/report.md")?.kind).toBe("general");
      expect(
        extracted.find((e) => e.relPath === "uploads/2026-12-30-a33d30/password-reset-ui.png")
          ?.kind,
      ).toBe("upload_or_plaud");
      // Also handles percent-encoded parentheses in file:// URLs and Markdown bold/italic/blockquote/line-ref/ellipsis.
      const encodedOnly = await T4SessionBoxManager.extractControlPlaneArtifactPaths(
        [
          `[PDF](file://${homeDir}/artifacts/uploads/2026-12-30-a33d30/Holiday%20Schedule%20%282026%29.pdf)`,
          `**${abs("uploads/2026-12-30-a33d30/password-reset-ui.png")}**`,
          `_${abs("uploads/2026-12-30-a33d30/my draft.txt")}_`,
          `>${abs("USA-1/report.md")}:42 and ${abs("plaud/2026-12-30-standup/transcript (clean).md")}...`,
        ],
        homeDir,
      );
      expect(encodedOnly.map((e) => e.relPath)).toEqual([
        "uploads/2026-12-30-a33d30/Holiday Schedule (2026).pdf",
        "uploads/2026-12-30-a33d30/password-reset-ui.png",
        "uploads/2026-12-30-a33d30/my draft.txt",
        "USA-1/report.md",
        "plaud/2026-12-30-standup/transcript (clean).md",
      ]);
    } finally {
      NodeFS.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it.effect(
    "enforces overwrite protection, fail-closed stat, artifact-sync no-op skip, metadata preservation, and wake/replacement restore (AI-796)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agent1Root = NodePath.join(f.tmp, "agent-ai796-1");
        const agent2Root = NodePath.join(f.tmp, "agent-ai796-2");
        const agent1 = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-ai796",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: agent1Root,
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agent2 = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-ai796",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: agent2Root,
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-ai796", agent1);

        const writeLocalArtifact = (rel: string, content: string, mtimeMs?: number) => {
          const full = NodePath.join(f.homeDir, "artifacts", rel);
          NodeFS.mkdirSync(NodePath.dirname(full), { recursive: true });
          NodeFS.writeFileSync(full, content, "utf8");
          if (mtimeMs !== undefined) {
            const sec = mtimeMs / 1000;
            NodeFS.utimesSync(full, sec, sec);
          }
          return full;
        };

        const uploadPath = writeLocalArtifact(
          "uploads/2026-12-30-a33d30/Holiday Schedule (2026).pdf",
          "%PDF-holiday-2026",
        );
        const plaudPath = writeLocalArtifact(
          "plaud/2026-12-30-meeting/notes.md",
          "Plaud transcript body",
        );
        const generalMissingPath = writeLocalArtifact("USA-1/brief.md", "Control-plane brief v1");
        const generalDivergedSizePath = writeLocalArtifact("USA-1/report.md", "mserv-short");
        const generalDivergedMtimePath = writeLocalArtifact(
          "USA-1/same-size.md",
          "1234567890",
          BASE_TIME_MS + 60_000,
        );
        const generalStatFailPath = writeLocalArtifact("USA-1/stat-fail.md", "do-not-clobber");
        const nativeAttachPath = NodePath.join(f.tmp, "native-attach.txt");
        NodeFS.writeFileSync(nativeAttachPath, "native-attachment-payload", "utf8");

        const mapOnBox = (fsRoot: string, absPath: string) =>
          NodePath.join(fsRoot, absPath.replace(/^\/+/, ""));

        // Pre-populate box-side general artifacts to exercise overwrite protection & divergence.
        const boxDivergedSize = mapOnBox(agent1Root, generalDivergedSizePath);
        NodeFS.mkdirSync(NodePath.dirname(boxDivergedSize), { recursive: true });
        NodeFS.writeFileSync(boxDivergedSize, "unsent-local-box-edit-longer-content", "utf8");

        const boxDivergedMtime = mapOnBox(agent1Root, generalDivergedMtimePath);
        NodeFS.mkdirSync(NodePath.dirname(boxDivergedMtime), { recursive: true });
        NodeFS.writeFileSync(boxDivergedMtime, "abcdefghij", "utf8");
        const olderSec = BASE_TIME_MS / 1000;
        NodeFS.utimesSync(boxDivergedMtime, olderSec, olderSec);

        const boxStatFail = mapOnBox(agent1Root, generalStatFailPath);
        NodeFS.mkdirSync(NodePath.dirname(boxStatFail), { recursive: true });
        NodeFS.writeFileSync(boxStatFail, "box-copy-when-stat-fails", "utf8");
        agent1.state.failFsStatPaths.add(generalStatFailPath);

        const layer = buildManagerLayer(f);
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const now = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-ai796",
              threadId: "t-ai796",
              worktreePath: "/t3/worktrees/ai-796",
              branch: "fix/ai-796",
              instanceId: "i-ai796-1",
              directEndpoint: agent1.url,
              state: "running",
              lastActiveAt: now,
              createdAt: now,
              updatedAt: now,
            }),
          );

          // 1. Stage uploads, plaud, missing general, diverged general, and stat-failed general.
          const first = yield* mgr.stageReferencedArtifacts("t-ai796", [
            `[Holiday](${uploadPath})`,
            `Plaud: ~/artifacts/plaud/2026-12-30-meeting/notes.md`,
            `Brief: ${generalMissingPath}`,
            `Report: ${generalDivergedSizePath}`,
            `SameSize: ${generalDivergedMtimePath}`,
            `StatFail: ${generalStatFailPath}`,
          ]);
          expect(first.staged).toEqual([uploadPath, plaudPath, generalMissingPath]);
          expect(first.diverged).toEqual([generalDivergedSizePath, generalDivergedMtimePath]);
          expect(first.failed).toHaveLength(1);
          expect(first.failed[0]!.path).toBe(generalStatFailPath);
          expect(first.failed[0]!.reason).toContain("remote stat failed");

          // Verify writes landed on box1 and existing box files were NEVER overwritten.
          expect(NodeFS.readFileSync(mapOnBox(agent1Root, uploadPath), "utf8")).toBe(
            "%PDF-holiday-2026",
          );
          expect(NodeFS.readFileSync(mapOnBox(agent1Root, plaudPath), "utf8")).toBe(
            "Plaud transcript body",
          );
          expect(NodeFS.readFileSync(mapOnBox(agent1Root, generalMissingPath), "utf8")).toBe(
            "Control-plane brief v1",
          );
          expect(NodeFS.readFileSync(boxDivergedSize, "utf8")).toBe(
            "unsent-local-box-edit-longer-content",
          );
          expect(NodeFS.readFileSync(boxDivergedMtime, "utf8")).toBe("abcdefghij");
          expect(NodeFS.readFileSync(boxStatFail, "utf8")).toBe("box-copy-when-stat-fails");

          // 2. Repeat staging skips redundant PUT /fs/write for uploads/plaud and non-diverged general.
          const writeCountAfterFirst = agent1.state.fsWriteCalls.length;
          expect(writeCountAfterFirst).toBe(3);
          const second = yield* mgr.stageReferencedArtifacts("t-ai796", [
            `Again ${uploadPath} and ${plaudPath} and ${generalMissingPath}`,
          ]);
          expect(second.staged).toEqual([]);
          expect(second.skipped).toEqual([uploadPath, plaudPath, generalMissingPath]);
          expect(second.diverged).toEqual([]);
          expect(second.failed).toEqual([]);
          expect(agent1.state.fsWriteCalls.length).toBe(writeCountAfterFirst);

          // 3. Stage native attachment and verify persistence in sessionMetadataJson.
          const stagedNative = yield* mgr.stageInboundAttachments("t-ai796", [nativeAttachPath]);
          const remoteNativePath = stagedNative.get(nativeAttachPath)!;
          expect(remoteNativePath).toBe("/tmp/t3-attachments/box-ai796/native-attach.txt");
          expect(NodeFS.readFileSync(mapOnBox(agent1Root, remoteNativePath), "utf8")).toBe(
            "native-attachment-payload",
          );

          // 4. Verify sessionMetadataJson preserves staged files across setSessionMetadata & spot_reclaim.
          yield* mgr.setSessionMetadata("t-ai796", {
            provider: "claude",
            nativeSessionId: "sess-1",
            repoName: "usa-rs",
          });
          yield* mgr.setSessionMetadata("t-ai796", {
            provider: "codex",
            nativeSessionId: "sess-2",
          });
          const metaAfterProviderSwitch = JSON.parse(
            (yield* store.getByBoxId("box-ai796"))?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(metaAfterProviderSwitch.stagedArtifactPaths).toEqual([
            "uploads/2026-12-30-a33d30/Holiday Schedule (2026).pdf",
            "plaud/2026-12-30-meeting/notes.md",
            "USA-1/brief.md",
          ]);
          expect(metaAfterProviderSwitch.stagedNativeAttachments).toEqual([
            { localPath: nativeAttachPath, remotePath: remoteNativePath },
          ]);

          // 5. artifact-sync no-op skip preserves mtime & inode when SHA256 matches.
          const payloadBytes = Buffer.from("%PDF-holiday-2026", "utf8");
          const payloadSha = NodeCrypto.createHash("sha256").update(payloadBytes).digest("hex");
          const fixedPastSec = Date.parse("2025-01-02T03:04:05.000Z") / 1000;
          NodeFS.utimesSync(uploadPath, fixedPastSec, fixedPastSec);
          const statBeforeSync = NodeFS.statSync(uploadPath);
          const syncSame = yield* sendArtifact(mgr, {
            boxId: "box-ai796",
            relPath: "uploads/2026-12-30-a33d30/Holiday Schedule (2026).pdf",
            sha256: payloadSha,
            contentB64: payloadBytes.toString("base64"),
          });
          expect(syncSame.ok).toBe(true);
          const statAfterSameSync = NodeFS.statSync(uploadPath);
          expect(statAfterSameSync.mtimeMs).toBe(statBeforeSync.mtimeMs);
          expect(statAfterSameSync.ino).toBe(statBeforeSync.ino);

          // 6. Stopped -> woken box with EBS intact:
          //    Simulate unsent local edit on box's USA-1/brief.md AND ephemeral /tmp wipe on stop.
          const boxBrief1 = mapOnBox(agent1Root, generalMissingPath);
          NodeFS.writeFileSync(boxBrief1, "unsent-local-brief-edit-on-ebs", "utf8");
          expect(yield* mgr.stopBox("box-ai796", { force: true })).toEqual({ ok: true });
          NodeFS.rmSync(mapOnBox(agent1Root, remoteNativePath), { force: true });
          const writesBeforeWake = agent1.state.fsWriteCalls.length;

          const woken = yield* mgr.ensureBoxReady("box-ai796");
          expect(woken.box.state).toBe("running");
          // Only the missing /tmp/t3-attachments file was restored; intact EBS files were NOT overwritten.
          const wakeWrites = agent1.state.fsWriteCalls.slice(writesBeforeWake);
          expect(wakeWrites.map((w) => w.path)).toEqual([remoteNativePath]);
          expect(NodeFS.readFileSync(mapOnBox(agent1Root, remoteNativePath), "utf8")).toBe(
            "native-attachment-payload",
          );
          expect(NodeFS.readFileSync(boxBrief1, "utf8")).toBe("unsent-local-brief-edit-on-ebs");

          // 7. Spot reclaim + fresh replacement box (agent2 has empty fsRoot):
          //    Verify pendingSpotReclaimResume + pendingSnapshotHydration preserve staged metadata
          //    and bootstrap restores 100% of persisted uploads, plaud, general artifact & native attachment.
          mgr.setThreadActivityChecker(() => Effect.succeed(true));
          yield* mgr.recordBoxEvent({
            boxId: "box-ai796",
            event: "spot_reclaim",
            detail: "2m-warning",
          });
          const afterReclaimMeta = JSON.parse(
            (yield* store.getByBoxId("box-ai796"))?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(afterReclaimMeta.pendingSpotReclaimResume?.threadIds).toEqual(["t-ai796"]);
          expect(afterReclaimMeta.stagedArtifactPaths).toEqual([
            "uploads/2026-12-30-a33d30/Holiday Schedule (2026).pdf",
            "plaud/2026-12-30-meeting/notes.md",
            "USA-1/brief.md",
          ]);
          expect(afterReclaimMeta.stagedNativeAttachments).toEqual([
            { localPath: nativeAttachPath, remotePath: remoteNativePath },
          ]);

          f.agentByBoxId.set("box-ai796", agent2);
          const replaced = yield* mgr.ensureBoxReady("box-ai796");
          expect(replaced.box.state).toBe("running");
          expect(NodeFS.readFileSync(mapOnBox(agent2Root, uploadPath), "utf8")).toBe(
            "%PDF-holiday-2026",
          );
          expect(NodeFS.readFileSync(mapOnBox(agent2Root, plaudPath), "utf8")).toBe(
            "Plaud transcript body",
          );
          expect(NodeFS.readFileSync(mapOnBox(agent2Root, generalMissingPath), "utf8")).toBe(
            "Control-plane brief v1",
          );
          expect(NodeFS.readFileSync(mapOnBox(agent2Root, remoteNativePath), "utf8")).toBe(
            "native-attachment-payload",
          );

          // 8. 413 error on explicit upload propagates into `failed` & clear notice text.
          const oversizedUpload = writeLocalArtifact(
            "uploads/2026-12-30-a33d30/huge-video.mp4",
            "x".repeat(2048),
          );
          agent2.state.maxFsWriteBytes = 512;
          const fail413 = yield* mgr.stageReferencedArtifacts("t-ai796", [
            `Check ${oversizedUpload}`,
          ]);
          agent2.state.maxFsWriteBytes = null;
          expect(fail413.staged).toEqual([]);
          expect(fail413.failed).toHaveLength(1);
          expect(fail413.failed[0]!.path).toBe(oversizedUpload);
          expect(fail413.failed[0]!.reason).toContain("HTTP 413");
          const notice = T4SessionBoxManager.formatArtifactStagingNotes(fail413);
          expect(notice).toContain(oversizedUpload);
          expect(notice).toContain("HTTP 413");
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "detects reboots across fast-path TTL expiry, new/legacy AMI health signals, bootId rotation, and uptime regression while coalescing concurrent re-bootstraps without overwriting EBS snapshot",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const clientDir = NodePath.join(f.tmp, "client");
        NodeFS.mkdirSync(clientDir, { recursive: true });
        NodeFS.writeFileSync(NodePath.join(clientDir, "AGENTS.md"), "# Client Rules\n", "utf8");
        const defaultsDir = NodePath.join(f.tmp, "defaults");
        NodeFS.mkdirSync(defaultsDir, { recursive: true });
        NodeFS.writeFileSync(NodePath.join(defaultsDir, "gitconfig"), "[user]\nname=t4\n", "utf8");
        const ramSecretsDir = NodePath.join(f.tmp, "ram-secrets");
        NodeFS.mkdirSync(ramSecretsDir, { recursive: true });
        const aiProxyTokenFile = NodePath.join(ramSecretsDir, "ai-proxy.token");
        NodeFS.writeFileSync(aiProxyTokenFile, "tok-v1", "utf8");
        NodeFS.writeFileSync(NodePath.join(ramSecretsDir, "gen"), "gen-1", "utf8");

        const snapPath = NodePath.join(f.snapshotDir, "box-reboot.tar.zst");
        NodeFS.mkdirSync(f.snapshotDir, { recursive: true });
        const snapBytes = Buffer.from("older-snapshot-must-not-overwrite-ebs", "utf8");
        NodeFS.writeFileSync(snapPath, snapBytes);
        const snapSha = NodeCrypto.createHash("sha256").update(snapBytes).digest("hex");

        const localNativeAttach = NodePath.join(f.tmp, "inbound-shot.png");
        NodeFS.writeFileSync(localNativeAttach, "png-bytes-survive-reboot");
        const localGeneralArtifact = NodePath.join(f.homeDir, "artifacts", "AI-770", "notes.md");
        NodeFS.mkdirSync(NodePath.dirname(localGeneralArtifact), { recursive: true });
        NodeFS.writeFileSync(localGeneralArtifact, "control-plane-v1");

        const agentRoot = NodePath.join(f.tmp, "agent-reboot");
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-reboot",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: agentRoot,
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-reboot", agent);

        const layer = buildManagerLayer(f, {
          clientDir,
          env: {
            T4_DEFAULTS_DIR: defaultsDir,
            T4_SECRETS_DIR: ramSecretsDir,
            T4_AI_PROXY_TOKEN_FILE: aiProxyTokenFile,
          },
        });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          // Seed a hibernated box with snapshot so initial wake hydrates once, then later re-bootstraps NEVER send snapshotB64.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-reboot",
              threadId: "t-reboot",
              worktreePath: "/t3/worktrees/reboot",
              branch: "fix/ai-770-reboot",
              instanceId: null,
              privateIp: null,
              directEndpoint: null,
              state: "hibernated",
              snapshotPath: snapPath,
              snapshotSha256: snapSha,
              snapshotCreatedAt: nowIso,
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          const initialReady = yield* mgr.ensureBoxReady("box-reboot");
          expect(initialReady.box.state).toBe("running");
          expect(agent.state.bootstraps).toHaveLength(1);
          expect(agent.state.bootstraps[0]?.snapshotB64).toBe(snapBytes.toString("base64"));

          // Stage a native attachment (/tmp/t3-attachments) and general artifact on intact EBS.
          const stagedMap = yield* mgr.stageInboundAttachments("t-reboot", [localNativeAttach]);
          const remoteAttach = stagedMap.get(localNativeAttach)!;
          expect(remoteAttach).toContain("/tmp/t3-attachments/box-reboot/");
          const boxGeneralFile = NodePath.join(agentRoot, localGeneralArtifact.replace(/^\/+/, ""));
          NodeFS.mkdirSync(NodePath.dirname(boxGeneralFile), { recursive: true });
          NodeFS.writeFileSync(boxGeneralFile, "newer-ebs-edit-must-survive");
          yield* mgr.stageReferencedArtifacts("t-reboot", [`See ${localGeneralArtifact}`]);

          // 1. Within 15s TTL: fast path returns with ZERO /health or /bootstrap calls.
          const healthBeforeFast = agent.state.healthCalls;
          yield* TestClock.adjust("5 seconds");
          yield* mgr.ensureBoxReady("box-reboot");
          expect(agent.state.healthCalls).toBe(healthBeforeFast);
          expect(agent.state.bootstraps).toHaveLength(1);

          // 2. Past 15s TTL on healthy bootstrapped box: runs 1 /health check, ZERO /bootstrap.
          yield* TestClock.adjust("16 seconds");
          yield* mgr.ensureBoxReady("box-reboot");
          expect(agent.state.healthCalls).toBe(healthBeforeFast + 1);
          expect(agent.state.bootstraps).toHaveLength(1);

          // 3. New AMI reboot signal (bootstrapped=false + rotated bootId + uptimeMs reset):
          //    3 concurrent ensureBoxReady calls coalesce into ONE re-bootstrap with NO snapshotB64.
          NodeFS.writeFileSync(aiProxyTokenFile, "tok-v2", "utf8");
          agent.simulateReboot();
          expect(
            NodeFS.existsSync(NodePath.join(agentRoot, remoteAttach.replace(/^\/+/, ""))),
          ).toBe(false);
          yield* TestClock.adjust("16 seconds");
          const [r1, r2, r3] = yield* Effect.all(
            [
              mgr.ensureBoxReady("box-reboot"),
              mgr.ensureBoxReady("box-reboot"),
              mgr.ensureBoxReady("box-reboot"),
            ],
            { concurrency: "unbounded" },
          );
          expect(r1.box.state).toBe("running");
          expect(r2.box.state).toBe("running");
          expect(r3.box.state).toBe("running");
          expect(agent.state.bootstraps).toHaveLength(2);
          const reBoot = agent.state.bootstraps[1]!;
          expect(reBoot.snapshotB64).toBeUndefined();
          expect(reBoot.artifactsBundleB64).toBeUndefined();
          expect(reBoot.secrets?.["ai-proxy.token"]).toBe("tok-v2");
          expect(reBoot.defaultsHash).toBeTruthy();
          expect(reBoot.clientBundleB64).toBeTruthy();
          expect(reBoot.devPortRange).toBe("10400-10401");
          expect(reBoot.env?.T4_BOX_ID).toBe("box-reboot");
          // Wiped /tmp/t3-attachments restored; intact EBS general artifact untouched.
          expect(
            NodeFS.readFileSync(NodePath.join(agentRoot, remoteAttach.replace(/^\/+/, "")), "utf8"),
          ).toBe("png-bytes-survive-reboot");
          expect(NodeFS.readFileSync(boxGeneralFile, "utf8")).toBe("newer-ebs-edit-must-survive");

          // 4. Pre-upgrade AMI signal: bootstrapped===undefined && codexLoginEqualAt===null triggers re-bootstrap.
          agent.state.omitBootstrappedHealthFields = true;
          agent.state.codexLoginEqualAt = null;
          yield* TestClock.adjust("16 seconds");
          yield* mgr.ensureBoxReady("box-reboot");
          expect(agent.state.bootstraps).toHaveLength(3);
          expect(agent.state.bootstraps[2]?.snapshotB64).toBeUndefined();

          // 5. Kernel reboot via bootId rotation alone (even if bootstrapped stays true).
          agent.state.omitBootstrappedHealthFields = false;
          agent.state.uptimeMs = 80_000;
          yield* TestClock.adjust("16 seconds");
          yield* mgr.ensureBoxReady("box-reboot");
          expect(agent.state.bootstraps).toHaveLength(3);
          agent.state.bootId = NodeCrypto.randomUUID();
          yield* TestClock.adjust("16 seconds");
          yield* mgr.ensureBoxReady("box-reboot");
          expect(agent.state.bootstraps).toHaveLength(4);
          expect(agent.state.bootstraps[3]?.snapshotB64).toBeUndefined();

          // 6. Uptime regression alone (>10s drop) triggers re-bootstrap even on legacy AMI with non-null codexLoginEqualAt.
          agent.state.omitBootstrappedHealthFields = true;
          agent.state.uptimeMs = 90_000;
          yield* TestClock.adjust("16 seconds");
          yield* mgr.ensureBoxReady("box-reboot");
          expect(agent.state.bootstraps).toHaveLength(4);
          agent.state.uptimeMs = 5_000;
          yield* TestClock.adjust("16 seconds");
          yield* mgr.ensureBoxReady("box-reboot");
          expect(agent.state.bootstraps).toHaveLength(5);
          expect(agent.state.bootstraps[4]?.snapshotB64).toBeUndefined();

          // 7. Legacy AMI whose post-bootstrap /health keeps codexLoginEqualAt=null (no Codex accounts
          //    or agent restart skipping unchanged auth): re-bootstraps once on transition to null,
          //    then does NOT loop-rebootstrap across repeated 16s TTL expiries, yet still catches real reboots via uptime drop.
          agent.state.omitBootstrappedHealthFields = true;
          agent.state.keepNullCodexLoginEqualAt = true;
          agent.state.codexLoginEqualAt = null;
          agent.state.uptimeMs = 90_000;
          const observedCounts: Array<number> = [];
          for (let i = 0; i < 5; i += 1) {
            yield* TestClock.adjust("16 seconds");
            yield* mgr.ensureBoxReady("box-reboot");
            observedCounts.push(agent.state.bootstraps.length);
          }
          expect(observedCounts).toEqual([6, 6, 6, 6, 6]);
          // Actual reboot drops uptimeMs -> re-bootstraps once and stabilizes again.
          agent.state.uptimeMs = 100;
          yield* TestClock.adjust("16 seconds");
          yield* mgr.ensureBoxReady("box-reboot");
          expect(agent.state.bootstraps).toHaveLength(7);
          yield* TestClock.adjust("16 seconds");
          yield* mgr.ensureBoxReady("box-reboot");
          expect(agent.state.bootstraps).toHaveLength(7);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "recovers automatically from HTTP 412 box_not_bootstrapped inside the 15s fast-path window across runCommand, spawnNodeChildProcess, spawnEffectHandle, spawnPtyProcess, and broadcastSecrets",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-412-rec",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-412-rec"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-412-rec", agent);

        const layer = buildManagerLayer(f);
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const t0Iso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-412-rec",
              threadId: "t-412-rec",
              worktreePath: "/t3/worktrees/412-rec",
              instanceId: "i-412-rec",
              privateIp: "172.31.10.42",
              directEndpoint: agent.url,
              state: "running",
              lastActiveAt: t0Iso,
              createdAt: t0Iso,
              updatedAt: t0Iso,
            }),
          );

          // Initial verify populates 15s fast-path cache.
          const ready = yield* mgr.ensureBoxReady("box-412-rec");
          expect(agent.state.bootstraps).toHaveLength(1);

          // 1. Reboot inside 15s cache window -> runCommand (touchActivity: false) recovers via 412 without bumping lastActiveAt.
          yield* TestClock.adjust("4 seconds");
          agent.simulateReboot();
          const cmdRes = yield* mgr.runCommand("box-412-rec", {
            command: "sh",
            args: ["-c", "echo cmd-after-412"],
            cwd: "/t3/worktrees/412-rec",
            cgroup: "work",
            touchActivity: false,
          });
          expect(cmdRes?.code).toBe(0);
          expect(cmdRes?.stdout.trim()).toBe("cmd-after-412");
          expect(agent.state.bootstraps).toHaveLength(2);
          expect(agent.state.bootstraps[1]?.snapshotB64).toBeUndefined();
          expect((yield* store.getByBoxId("box-412-rec"))?.lastActiveAt).toBe(t0Iso);

          // 2. Reboot inside 15s cache window -> spawnNodeChildProcess (Claude path) recovers via 412 and flushes buffered stdin.
          yield* TestClock.adjust("2 seconds");
          agent.simulateReboot();
          const nodeChild = mgr.spawnNodeChildProcess(ready, {
            command: "sh",
            args: ["-c", "read line; echo claude:$line"],
            cwd: "/t3/worktrees/412-rec",
            cgroup: "ai-cli",
          });
          nodeChild.stdin.end("prompt-ok\n");
          const nodeOut = yield* Effect.promise(
            () =>
              new Promise<{ readonly stdout: string; readonly code: number | null }>(
                (resolve, reject) => {
                  let buf = "";
                  nodeChild.stdout.on("data", (c: Buffer) => {
                    buf += c.toString("utf8");
                  });
                  nodeChild.once("error", reject);
                  nodeChild.once("exit", (code) => resolve({ stdout: buf.trim(), code }));
                },
              ),
          );
          expect(nodeOut).toEqual({ stdout: "claude:prompt-ok", code: 0 });
          expect(agent.state.bootstraps).toHaveLength(3);

          // 3. Reboot inside 15s cache window -> spawnEffectHandle (Codex/Antigravity/Git path) recovers via 412.
          yield* TestClock.adjust("2 seconds");
          agent.simulateReboot();
          const effOut = yield* Effect.scoped(
            Effect.gen(function* () {
              const handle = yield* mgr.spawnEffectHandle(ready, {
                command: "sh",
                args: ["-c", "echo effect-after-412"],
                cwd: "/t3/worktrees/412-rec",
                cgroup: "ai-cli",
              });
              const chunks = yield* Stream.runCollect(handle.stdout);
              const code = yield* handle.exitCode;
              return {
                text: Buffer.concat([...chunks])
                  .toString("utf8")
                  .trim(),
                code,
              };
            }),
          );
          expect(effOut).toEqual({ text: "effect-after-412", code: 0 });
          expect(agent.state.bootstraps).toHaveLength(4);

          // 4. Reboot inside 15s cache window -> spawnPtyProcess recovers via 412.
          yield* TestClock.adjust("2 seconds");
          agent.simulateReboot();
          const pty = yield* mgr.spawnPtyProcess(ready, {
            shell: "/bin/sh",
            args: ["-c", "echo pty-after-412"],
            cwd: "/t3/worktrees/412-rec",
            cols: 80,
            rows: 24,
            env: {},
          });
          const ptyOut = yield* Effect.promise(
            () =>
              new Promise<{ readonly out: string; readonly exitCode: number }>((resolve) => {
                let out = "";
                pty.onData((d) => {
                  out += d;
                });
                pty.onExit((ev) => resolve({ out: out.trim(), exitCode: ev.exitCode }));
              }),
          );
          expect(ptyOut).toEqual({ out: "pty-after-412", exitCode: 0 });
          expect(agent.state.bootstraps).toHaveLength(5);

          // 5. Reboot inside 15s cache window -> broadcastSecretsToRunningBoxes recovers via 412 without touching lastActiveAt.
          const lastActiveBeforeBroadcast = (yield* store.getByBoxId("box-412-rec"))!.lastActiveAt;
          yield* TestClock.adjust("3 seconds");
          agent.state.rejectWhenUnbootstrapped = true;
          agent.simulateReboot();
          const delivered = yield* mgr.broadcastSecretsToRunningBoxes({
            antigravityToken: "fresh-ag-token",
          });
          expect(delivered).toBe(1);
          expect(agent.state.bootstraps).toHaveLength(6);
          expect(agent.state.secretSyncs.at(-1)?.antigravityToken).toBe("fresh-ag-token");
          expect((yield* store.getByBoxId("box-412-rec"))?.lastActiveAt).toBe(
            lastActiveBeforeBroadcast,
          );
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "recovers running boxes whose /health fails across stopped, running/pending, terminated+safe-snapshot, and terminated+unsafe fail-closed EC2 states",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const describeStateByBox = new Map<
          string,
          { readonly state: string; readonly privateIp?: string | null }
        >();
        const origDescribe = f.awsDriver.describe;
        const customAwsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          ...f.awsDriver,
          describe: async (input) => {
            f.awsCalls.push({ op: "describe", boxId: input.boxId, instanceId: input.instanceId });
            return describeStateByBox.get(input.boxId) ?? origDescribe(input);
          },
        };

        const agentStoppedWake = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-hf-stopped",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-hf-stopped"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-hf-stopped", agentStoppedWake);

        const agentPending = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-hf-pending",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-hf-pending"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-hf-pending", agentPending);

        const agentReplaced = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-hf-term-safe",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-hf-term-safe"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-hf-term-safe", agentReplaced);

        // Grab an unused closed local port so initial /health fails deterministically with ECONNREFUSED.
        const deadAgent = yield* Effect.promise(() =>
          startMockSessionAgent({
            boxId: "dead-port",
            client: "usa-rs",
            publicKey: f.pair.publicKey,
            fsRoot: NodePath.join(f.tmp, "dead-port"),
          }),
        );
        const deadUrl = deadAgent.url;
        yield* Effect.promise(() => deadAgent.close());

        const snapSafePath = NodePath.join(f.snapshotDir, "box-hf-term-safe.tar.zst");
        NodeFS.mkdirSync(f.snapshotDir, { recursive: true });
        const snapSafeBytes = Buffer.from("verified-safe-snapshot-bytes", "utf8");
        NodeFS.writeFileSync(snapSafePath, snapSafeBytes);
        const snapSafeSha = NodeCrypto.createHash("sha256").update(snapSafeBytes).digest("hex");

        const layer = buildManagerLayer(f, { awsDriver: customAwsDriver });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          // (a) EC2 stopped externally -> awsDriver.start + wait /health + bootstrap (NO snapshotB64).
          describeStateByBox.set("box-hf-stopped", { state: "stopped", privateIp: "172.31.10.20" });
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-hf-stopped",
              threadId: "t-hf-stopped",
              worktreePath: "/t3/worktrees/hf-stopped",
              instanceId: "i-hf-stopped",
              privateIp: "172.31.10.20",
              directEndpoint: deadUrl,
              snapshotPath: snapSafePath,
              snapshotSha256: snapSafeSha,
              snapshotCreatedAt: nowIso,
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const readyStopped = yield* mgr.ensureBoxReady("box-hf-stopped");
          expect(readyStopped.box.state).toBe("running");
          expect(readyStopped.box.instanceId).toBe("i-hf-stopped");
          expect(f.awsCalls.some((c) => c.op === "start" && c.boxId === "box-hf-stopped")).toBe(
            true,
          );
          expect(f.awsCalls.some((c) => c.op === "launch" && c.boxId === "box-hf-stopped")).toBe(
            false,
          );
          expect(agentStoppedWake.state.bootstraps).toHaveLength(1);
          expect(agentStoppedWake.state.bootstraps[0]?.snapshotB64).toBeUndefined();

          // (b) EC2 running/pending (rebooting) -> no start/launch, waits for /health + re-bootstraps (NO snapshotB64).
          //     Simulate transient /health failure (auth fail on first probe, then clears on describe).
          agentPending.state.failAuth = true;
          describeStateByBox.set("box-hf-pending", { state: "pending", privateIp: "172.31.10.88" });
          const origDescribeInner = customAwsDriver.describe;
          const pendingClearDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
            ...customAwsDriver,
            describe: async (input) => {
              if (input.boxId === "box-hf-pending") {
                agentPending.state.failAuth = false;
              }
              return origDescribeInner(input);
            },
          };
          yield* Effect.gen(function* () {
            const pStore = yield* T4SessionBoxStore.T4SessionBoxStore;
            const pMgr = yield* T4SessionBoxManager.T4SessionBoxManager;
            yield* pStore.upsertBox(
              makeBoxRow({
                boxId: "box-hf-pending",
                threadId: "t-hf-pending",
                worktreePath: "/t3/worktrees/hf-pending",
                instanceId: "i-hf-pending",
                privateIp: "172.31.10.20",
                directEndpoint: agentPending.url,
                state: "running",
                lastActiveAt: nowIso,
                createdAt: nowIso,
                updatedAt: nowIso,
              }),
            );
            const readyPending = yield* pMgr.ensureBoxReady("box-hf-pending");
            expect(readyPending.box.state).toBe("running");
            expect(readyPending.box.privateIp).toBe("172.31.10.88");
            expect(f.awsCalls.some((c) => c.op === "start" && c.boxId === "box-hf-pending")).toBe(
              false,
            );
            expect(f.awsCalls.some((c) => c.op === "launch" && c.boxId === "box-hf-pending")).toBe(
              false,
            );
            expect(agentPending.state.bootstraps).toHaveLength(1);
            expect(agentPending.state.bootstraps[0]?.snapshotB64).toBeUndefined();
          }).pipe(Effect.provide(buildManagerLayer(f, { awsDriver: pendingClearDriver })));

          // (c) EC2 terminated + safe snapshot -> launches replacement & hydrates snapshot.
          describeStateByBox.set("box-hf-term-safe", { state: "terminated", privateIp: null });
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-hf-term-safe",
              threadId: "t-hf-term-safe",
              worktreePath: "/t3/worktrees/hf-term-safe",
              instanceId: "i-hf-dead",
              privateIp: "172.31.10.20",
              directEndpoint: deadUrl,
              pricingMode: "on-demand",
              snapshotPath: snapSafePath,
              snapshotSha256: snapSafeSha,
              snapshotCreatedAt: nowIso,
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const readyReplaced = yield* mgr.ensureBoxReady("box-hf-term-safe");
          expect(readyReplaced.box.state).toBe("running");
          expect(readyReplaced.box.instanceId).not.toBe("i-hf-dead");
          expect(
            f.awsCalls.some(
              (c) =>
                c.op === "launch" &&
                c.boxId === "box-hf-term-safe" &&
                c.pricingMode === "on-demand",
            ),
          ).toBe(true);
          expect(agentReplaced.state.bootstraps).toHaveLength(1);
          expect(agentReplaced.state.bootstraps[0]?.snapshotB64).toBe(
            snapSafeBytes.toString("base64"),
          );

          // (d) EC2 gone + NO safe snapshot -> fails closed without launching an empty box.
          describeStateByBox.set("box-hf-term-unsafe", { state: "gone", privateIp: null });
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-hf-term-unsafe",
              threadId: "t-hf-term-unsafe",
              worktreePath: "/t3/worktrees/hf-term-unsafe",
              instanceId: "i-hf-unsafe",
              privateIp: "172.31.10.20",
              directEndpoint: deadUrl,
              snapshotPath: null,
              snapshotSha256: null,
              snapshotCreatedAt: null,
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const unsafeRes = yield* Effect.result(mgr.ensureBoxReady("box-hf-term-unsafe"));
          expect(unsafeRes._tag).toBe("Failure");
          expect(
            f.awsCalls.some((c) => c.op === "launch" && c.boxId === "box-hf-term-unsafe"),
          ).toBe(false);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "terminates persistent Spot on clean spot_reclaim, migrates spot_reclaim_snapshot_failed boxes to on-demand on next clean stop, and stops/hibernates ghost-running stopped boxes in reap",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const describeStateByInstance = new Map<string, string>();
        let terminateShouldFailForBox: string | null = null;
        const customAwsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          ...f.awsDriver,
          stop: async (input) => {
            describeStateByInstance.set(input.instanceId, "stopped");
            await f.awsDriver.stop(input);
          },
          terminate: async (input) => {
            f.awsCalls.push({
              op: "terminate",
              boxId: input.boxId,
              instanceId: input.instanceId,
            });
            if (terminateShouldFailForBox === input.boxId) {
              throw new Error("aws terminate transient error");
            }
            describeStateByInstance.set(input.instanceId, "terminated");
          },
          describe: async (input) => {
            f.awsCalls.push({
              op: "describe",
              boxId: input.boxId,
              instanceId: input.instanceId,
            });
            return {
              state: describeStateByInstance.get(input.instanceId) ?? "stopped",
              privateIp: "172.31.10.20",
            };
          },
        };

        const agentClean = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-spot-term",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-spot-term"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentTermErr = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-spot-term-err",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-spot-term-err"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        let failSnapshotForMig = true;
        const agentMig = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-spot-mig",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-spot-mig"),
              onBeforeSnapshotExport: async () => {
                if (failSnapshotForMig) {
                  throw new Error("emergency snapshot timed out");
                }
              },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentMigOnDemand = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-spot-mig",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-spot-mig-od"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-spot-mig", agentMig);

        const layer = buildManagerLayer(f, { awsDriver: customAwsDriver });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          // 1. Clean spot_reclaim calls awsDriver.terminate(instanceId) to cancel persistent sir-* BEFORE hibernating.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-spot-term",
              threadId: "t-spot-term",
              worktreePath: "/t3/worktrees/spot-term",
              instanceId: "i-sir-clean",
              privateIp: "172.31.10.21",
              directEndpoint: agentClean.url,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const cleanReclaim = yield* mgr.recordBoxEvent({
            boxId: "box-spot-term",
            event: "spot_reclaim",
            detail: "2m interruption",
          });
          expect(cleanReclaim.box?.state).toBe("hibernated");
          expect(cleanReclaim.box?.instanceId).toBeNull();
          expect(cleanReclaim.box?.pricingMode).toBe("on-demand");
          expect(
            f.awsCalls.filter((c) => c.op === "terminate" && c.boxId === "box-spot-term"),
          ).toEqual([{ op: "terminate", boxId: "box-spot-term", instanceId: "i-sir-clean" }]);

          // Best-effort terminate failure still completes hibernation cleanly.
          terminateShouldFailForBox = "box-spot-term-err";
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-spot-term-err",
              threadId: "t-spot-term-err",
              worktreePath: "/t3/worktrees/spot-term-err",
              instanceId: "i-sir-err",
              privateIp: "172.31.10.22",
              directEndpoint: agentTermErr.url,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const errReclaim = yield* mgr.recordBoxEvent({
            boxId: "box-spot-term-err",
            event: "spot_reclaim",
            detail: "2m interruption",
          });
          terminateShouldFailForBox = null;
          expect(errReclaim.box?.state).toBe("hibernated");
          expect(errReclaim.box?.instanceId).toBeNull();

          // 2. Failed spot_reclaim sets needsOnDemandMigration=true (preserved across metadata updates),
          //    keeps instanceId for wake, then migrates to hibernated on-demand on next clean stopBox.
          mgr.setThreadActivityChecker((tid) => Effect.succeed(tid === "t-spot-mig"));
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-spot-mig",
              threadId: "t-spot-mig",
              worktreePath: "/t3/worktrees/spot-mig",
              instanceId: "i-sir-mig",
              privateIp: "172.31.10.23",
              directEndpoint: agentMig.url,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const failedReclaim = yield* mgr.recordBoxEvent({
            boxId: "box-spot-mig",
            event: "spot_reclaim",
            detail: "2m interruption",
          });
          expect(failedReclaim.box?.state).toBe("stopped");
          expect(failedReclaim.box?.instanceId).toBe("i-sir-mig");
          expect(failedReclaim.box?.pricingMode).toBe("on-demand");
          expect(failedReclaim.box?.error).toBe("spot_reclaim_snapshot_failed");
          expect(f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-spot-mig")).toBe(
            false,
          );
          const metaAfterFail = JSON.parse(
            failedReclaim.box?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(metaAfterFail.needsOnDemandMigration).toBe(true);
          expect(metaAfterFail.pendingSpotReclaimResume?.threadIds).toEqual(["t-spot-mig"]);

          // Preserved across setSessionMetadata and staged file persistence.
          yield* mgr.setSessionMetadata("t-spot-mig", {
            provider: "claude",
            nativeSessionId: "sess-mig-1",
          });
          const metaAfterSet = JSON.parse(
            (yield* store.getByBoxId("box-spot-mig"))?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(metaAfterSet.needsOnDemandMigration).toBe(true);

          // 3. Reap catches ghost-running persistent Spot auto-restart while DB says stopped:
          //    (a) Unsafe snapshot (spot_reclaim_snapshot_failed) -> calls awsDriver.stop, keeps EBS & instanceId.
          describeStateByInstance.set("i-sir-mig", "running");
          yield* TestClock.adjust("2 minutes");
          const reapGhostUnsafe = yield* mgr.reap();
          expect(reapGhostUnsafe.stopped).toContain("box-spot-mig");
          expect(reapGhostUnsafe.hibernated).not.toContain("box-spot-mig");
          expect(
            f.awsCalls.some(
              (c) => c.op === "stop" && c.boxId === "box-spot-mig" && c.instanceId === "i-sir-mig",
            ),
          ).toBe(true);
          expect((yield* store.getByBoxId("box-spot-mig"))?.instanceId).toBe("i-sir-mig");

          // Wake starts the preserved instance (preserving un-snapshotted EBS work).
          mgr.setThreadActivityChecker(() => Effect.succeed(false));
          const wokenMig = yield* mgr.ensureBoxReady("box-spot-mig");
          expect(wokenMig.box.instanceId).toBe("i-sir-mig");

          // If pre-stop snapshot still fails, stopBox fails closed (stops instead of terminating) & keeps flag.
          const stopWhileFail = yield* mgr.stopBox("box-spot-mig");
          expect(stopWhileFail).toEqual({ ok: true });
          const afterUnsafeStop = yield* store.getByBoxId("box-spot-mig");
          expect(afterUnsafeStop?.state).toBe("stopped");
          expect(afterUnsafeStop?.instanceId).toBe("i-sir-mig");
          expect(
            (
              JSON.parse(
                afterUnsafeStop?.sessionMetadataJson ?? "{}",
              ) as T4SessionBoxManager.SessionBoxProviderMetadata
            ).needsOnDemandMigration,
          ).toBe(true);

          // Wake again, now snapshot succeeds -> clean stopBox immediately terminates sir-* & hibernates!
          failSnapshotForMig = false;
          yield* mgr.ensureBoxReady("box-spot-mig");
          yield* TestClock.adjust("15 minutes");
          const reapMigrate = yield* mgr.reap();
          expect(reapMigrate.hibernated).toContain("box-spot-mig");
          const afterMigrate = yield* store.getByBoxId("box-spot-mig");
          expect(afterMigrate?.state).toBe("hibernated");
          expect(afterMigrate?.instanceId).toBeNull();
          expect(afterMigrate?.pricingMode).toBe("on-demand");
          expect(
            (
              JSON.parse(
                afterMigrate?.sessionMetadataJson ?? "{}",
              ) as T4SessionBoxManager.SessionBoxProviderMetadata
            ).needsOnDemandMigration,
          ).toBeUndefined();
          expect(
            f.awsCalls.some(
              (c) =>
                c.op === "terminate" && c.boxId === "box-spot-mig" && c.instanceId === "i-sir-mig",
            ),
          ).toBe(true);

          // Next wake launches a genuine on-demand instance and hydrates the clean snapshot!
          f.agentByBoxId.set("box-spot-mig", agentMigOnDemand);
          const wokenOnDemand = yield* mgr.ensureBoxReady("box-spot-mig");
          expect(wokenOnDemand.box.state).toBe("running");
          expect(wokenOnDemand.box.instanceId).not.toBe("i-sir-mig");
          expect(
            f.awsCalls.some(
              (c) =>
                c.op === "launch" && c.boxId === "box-spot-mig" && c.pricingMode === "on-demand",
            ),
          ).toBe(true);
          expect(agentMigOnDemand.state.bootstraps[0]?.snapshotB64).toBeTruthy();

          // (b) Reap catches ghost-running stopped on-demand box WITH safe snapshot -> hibernates immediately before 4h TTL!
          const safeSnapPath = NodePath.join(f.snapshotDir, "box-ghost-safe.tar.zst");
          const safeSnapBytes = Buffer.from("ghost-safe-snapshot", "utf8");
          NodeFS.writeFileSync(safeSnapPath, safeSnapBytes);
          const safeSnapSha = NodeCrypto.createHash("sha256").update(safeSnapBytes).digest("hex");
          const nowT = DateTime.formatIso(DateTime.makeUnsafe(yield* Clock.currentTimeMillis));
          describeStateByInstance.set("i-ghost-safe", "running");
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-ghost-safe",
              threadId: "t-ghost-safe",
              worktreePath: "/t3/worktrees/ghost-safe",
              instanceId: "i-ghost-safe",
              privateIp: null,
              directEndpoint: null,
              pricingMode: "on-demand",
              state: "stopped",
              stoppedAt: nowT,
              snapshotPath: safeSnapPath,
              snapshotSha256: safeSnapSha,
              snapshotCreatedAt: nowT,
              sessionMetadataJson: JSON.stringify({
                homeFoldersCopied: true,
                homeFilesListed: true,
              }),
              lastActiveAt: nowT,
              createdAt: nowT,
              updatedAt: nowT,
            }),
          );
          yield* TestClock.adjust("2 minutes");
          const reapGhostSafe = yield* mgr.reap();
          expect(reapGhostSafe.hibernated).toContain("box-ghost-safe");
          const afterGhostSafe = yield* store.getByBoxId("box-ghost-safe");
          expect(afterGhostSafe?.state).toBe("hibernated");
          expect(afterGhostSafe?.instanceId).toBeNull();
          expect(
            f.awsCalls.some(
              (c) =>
                c.op === "terminate" &&
                c.boxId === "box-ghost-safe" &&
                c.instanceId === "i-ghost-safe",
            ),
          ).toBe(true);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "asks AWS about a stopped box once in 15 minutes, and again after a failed answer, a machine still stopping, or a wake (AI-836)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const boxId = "box-836";
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId,
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-836"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set(boxId, agent);

        let answer: T4SessionBoxManager.AwsDescribeResult | null = null;
        const layer = buildManagerLayer(f, {
          config: { pricingMode: "on-demand" },
          awsDriver: {
            ...f.awsDriver,
            describe: async (input) => {
              f.awsCalls.push({ op: "describe", boxId: input.boxId, instanceId: input.instanceId });
              if (answer === null) throw new Error("RequestLimitExceeded");
              return answer;
            },
          },
        });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
          const pass = Effect.fnUntraced(function* (minute: number) {
            const before = f.awsCalls.length;
            const result = yield* mgr.reap({ nowMs: BASE_TIME_MS + minute * 60_000 });
            return { ...result, calls: f.awsCalls.slice(before).map((call) => call.op) };
          });
          const callsOfPasses = (from: number, to: number) =>
            Effect.forEach(
              Array.from({ length: to - from + 1 }, (_, index) => from + index),
              (minute) => pass(minute).pipe(Effect.map(({ calls }) => calls)),
            ).pipe(Effect.map((calls) => calls.flat()));

          yield* store.upsertBox(
            makeBoxRow({
              boxId,
              threadId: "t-836",
              worktreePath: "/t3/worktrees/ai-836",
              instanceId: "i-836",
              privateIp: "172.31.10.20",
              directEndpoint: agent.url,
              pricingMode: "on-demand",
              state: "stopped",
              stoppedAt: nowIso,
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          // Until AWS says "stopped", every pass asks.
          expect(yield* callsOfPasses(0, 1)).toEqual(["describe", "describe"]);
          answer = { state: "stopping", privateIp: null };
          expect(yield* callsOfPasses(2, 3)).toEqual(["describe", "describe"]);

          answer = { state: "stopped", privateIp: null };
          expect(yield* callsOfPasses(4, 18)).toEqual(["describe"]);

          // A machine that starts behind T3's back is found at the next lookup.
          expect(yield* callsOfPasses(19, 25)).toEqual(["describe"]);
          answer = { state: "running", privateIp: "172.31.10.20" };
          expect(yield* callsOfPasses(26, 33)).toEqual([]);
          const found = yield* pass(34);
          expect(found.stopped).toEqual([boxId]);
          expect(found.calls).toEqual(["describe", "stop"]);

          answer = { state: "stopped", privateIp: null };
          expect(yield* callsOfPasses(35, 36)).toEqual(["describe"]);
          yield* mgr.ensureBoxReady(boxId);
          expect(yield* mgr.stopBox(boxId)).toEqual({ ok: true });
          expect(yield* callsOfPasses(37, 38)).toEqual(["describe"]);

          // The box still hibernates on time while the answer is remembered.
          expect((yield* pass(4 * 60 - 1)).calls).toEqual(["describe"]);
          const onTime = yield* pass(4 * 60);
          expect(onTime.hibernated).toEqual([boxId]);
          expect(onTime.calls).toEqual(["terminate"]);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "stages request_secret files per-box, shares parent box with subagents, restores/prunes on wake, removes expired strictly on owning boxes, and stages temp tool files without waking (AI-798)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const hostSecretsDir = NodePath.join(f.tmp, "userdata", "secrets");
        const hostFilesDir = NodePath.join(hostSecretsDir, "files");
        NodeFS.mkdirSync(hostFilesDir, { recursive: true, mode: 0o700 });

        const hexActive = "0123456789abcdef0123456789abcdef";
        const hexExpiring = "fedcba9876543210fedcba9876543210";
        const hexSubagent = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        const hexOtherBox = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        const hexMissing = "cccccccccccccccccccccccccccccccc";
        const hexSymlink = "dddddddddddddddddddddddddddddddd";

        NodeFS.writeFileSync(NodePath.join(hostFilesDir, hexActive), "super-secret-active", "utf8");
        NodeFS.writeFileSync(
          NodePath.join(hostFilesDir, hexExpiring),
          "super-secret-expiring",
          "utf8",
        );
        NodeFS.writeFileSync(
          NodePath.join(hostFilesDir, hexSubagent),
          "super-secret-subagent",
          "utf8",
        );
        NodeFS.writeFileSync(
          NodePath.join(hostFilesDir, hexOtherBox),
          "super-secret-other-box",
          "utf8",
        );
        const symlinkTarget = NodePath.join(f.tmp, "outside-secret.txt");
        NodeFS.writeFileSync(symlinkTarget, "do-not-follow-symlink", "utf8");
        NodeFS.symlinkSync(symlinkTarget, NodePath.join(hostFilesDir, hexSymlink));

        const agentARoot = NodePath.join(f.tmp, "agent-ai798-a");
        const agentBRoot = NodePath.join(f.tmp, "agent-ai798-b");
        const agentA = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-ai798-a",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: agentARoot,
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentB = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-ai798-b",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: agentBRoot,
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-ai798-a", agentA);
        f.agentByBoxId.set("box-ai798-b", agentB);

        const layer = T4SessionBoxManager.layerWithOptions({
          config: () => f.baseConfig,
          awsDriver: f.awsDriver,
          previewProxyDriver: f.previewProxyDriver,
          homeDir: f.homeDir,
          secretsDir: hostSecretsDir,
          env: {
            HOME: f.homeDir,
            T4_SECRETS_DIR: NodePath.join(f.tmp, "missing-ram-secrets"),
          },
          healthPollIntervalMs: 10,
          healthTimeoutMs: 5_000,
        }).pipe(Layer.provideMerge(T4SessionBoxStore.layer), Layer.provide(T4Sql.layerMemory));

        const mapOnBox = (root: string, absPath: string) =>
          NodePath.join(root, absPath.replace(/^\/+/, ""));

        yield* Effect.gen(function* () {
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          for (const [boxId, tid, wt, endpoint] of [
            ["box-ai798-a", "t-ai798-parent", "/t3/worktrees/ai798-a", agentA.url],
            ["box-ai798-b", "t-ai798-unrelated", "/t3/worktrees/ai798-b", agentB.url],
          ] as const) {
            yield* store.upsertBox({
              boxId,
              threadId: tid,
              projectId: "proj-usa-rs",
              worktreePath: wt,
              branch: "fix/ai-798",
              instanceId: `i-${boxId}`,
              privateIp: "172.31.10.20",
              directEndpoint: endpoint,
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
              sessionMetadataJson: null,
              attachedThreadsJson: null,
              error: null,
              createdAt: nowIso,
              updatedAt: nowIso,
            });
          }

          // 1. Stage secrets strictly onto Box A (never broadcasting to Box B), rejecting invalid/symlink/missing.
          const first = yield* mgr.stageSecretFilesForThread("t-ai798-parent", [
            hexActive,
            hexExpiring,
            hexMissing,
            hexSymlink,
            "../etc/passwd",
            `${hexActive}.partial`,
          ]);
          expect(first.isSessionBox).toBe(true);
          expect(first.staged.get(hexActive)).toBe(`/run/t4-secrets/request-secrets/${hexActive}`);
          expect(first.staged.get(hexExpiring)).toBe(
            `/run/t4-secrets/request-secrets/${hexExpiring}`,
          );
          expect(first.staged.size).toBe(2);
          expect(first.missing).toEqual([hexMissing]);
          expect(first.failed.map((entry) => entry.fileName)).toEqual([
            "../etc/passwd",
            `${hexActive}.partial`,
            hexSymlink,
          ]);
          expect(agentA.state.secretSyncs).toHaveLength(1);
          expect(agentA.state.secretSyncs[0]?.envFiles).toEqual({
            [`request-secrets/${hexActive}`]: "super-secret-active",
            [`request-secrets/${hexExpiring}`]: "super-secret-expiring",
          });
          expect(agentB.state.secretSyncs).toHaveLength(0);

          // Persisted metadata stores ONLY 32-hex filenames (never secret values) and survives provider switch.
          const rawMetaAfterFirst = (yield* store.getByBoxId("box-ai798-a"))?.sessionMetadataJson;
          expect(rawMetaAfterFirst).not.toContain("super-secret");
          expect(JSON.parse(rawMetaAfterFirst ?? "{}").stagedRequestSecretFiles).toEqual([
            hexActive,
            hexExpiring,
          ]);
          yield* mgr.setSessionMetadata("t-ai798-parent", {
            provider: "codex",
            nativeSessionId: "sess-ai798",
          });
          const metaAfterSwitch = JSON.parse(
            (yield* store.getByBoxId("box-ai798-a"))?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(metaAfterSwitch.stagedRequestSecretFiles).toEqual([hexActive, hexExpiring]);

          // 2. Subagent attached to parent's Session Box shares Box A for secrets & temp tool files.
          const attached = yield* mgr.attachThreadToWorktree({
            threadId: "t-ai798-subagent",
            worktreePath: "/t3/worktrees/ai798-a",
          });
          expect(attached?.boxId).toBe("box-ai798-a");
          const subStage = yield* mgr.stageSecretFilesForThread(
            "t-ai798-subagent",
            [hexSubagent],
            null,
            {
              wakeIfStopped: false,
            },
          );
          expect(subStage.isSessionBox).toBe(true);
          expect(subStage.staged.get(hexSubagent)).toBe(
            `/run/t4-secrets/request-secrets/${hexSubagent}`,
          );
          expect(agentA.state.secretSyncs.at(-1)?.envFiles).toEqual({
            [`request-secrets/${hexSubagent}`]: "super-secret-subagent",
          });
          expect(agentB.state.secretSyncs).toHaveLength(0);

          // Temp tool files on subagent thread land on Box A with exact modes.
          const mcpFile = yield* mgr.stageTempToolFile("t-ai798-subagent", {
            subDir: "t3-mcp-tool-output",
            fileName: "t3_thread_list-11111111-2222-3333-4444-555555555555.txt",
            content: '{"ok":true}\n',
            mode: 0o600,
          });
          expect(mcpFile).toEqual({
            isSessionBox: true,
            remotePath:
              "/tmp/t3-mcp-tool-output/t3_thread_list-11111111-2222-3333-4444-555555555555.txt",
          });
          expect(agentA.state.fsWriteCalls.at(-1)).toMatchObject({
            path: mcpFile.remotePath,
            mode: "600",
          });
          expect(NodeFS.readFileSync(mapOnBox(agentARoot, mcpFile.remotePath!), "utf8")).toBe(
            '{"ok":true}\n',
          );

          const shotFile = yield* mgr.stageTempToolFile("t-ai798-subagent", {
            subDir: "t3-browser-artifacts",
            fileName: "browser-screenshot-example-1234.png",
            content: Buffer.from("fake-png-bytes"),
            mode: 0o644,
          });
          expect(shotFile).toEqual({
            isSessionBox: true,
            remotePath: "/tmp/t3-browser-artifacts/browser-screenshot-example-1234.png",
          });
          expect(agentA.state.fsWriteCalls.at(-1)).toMatchObject({
            path: shotFile.remotePath,
            mode: "644",
          });

          // Path traversal fileName is rejected.
          const unsafe = yield* mgr.stageTempToolFile("t-ai798-subagent", {
            subDir: "t3-mcp-tool-output",
            fileName: "../escape.txt",
            content: "bad",
            mode: 0o600,
          });
          expect(unsafe).toEqual({ isSessionBox: true, remotePath: null });

          // Non-Session-Box thread returns isSessionBox: false.
          const localSecret = yield* mgr.stageSecretFilesForThread("t-local-only", [hexActive]);
          expect(localSecret.isSessionBox).toBe(false);
          const localTemp = yield* mgr.stageTempToolFile("t-local-only", {
            subDir: "t3-mcp-tool-output",
            fileName: "t3_thread_list-local.txt",
            content: "x",
            mode: 0o600,
          });
          expect(localTemp).toEqual({ isSessionBox: false, remotePath: null });

          // 3. Stage separate secret on Box B so removeExpiredSecretFiles isolation is verified.
          const stageB = yield* mgr.stageSecretFilesForThread("t-ai798-unrelated", [hexOtherBox]);
          expect(stageB.staged.get(hexOtherBox)).toBe(
            `/run/t4-secrets/request-secrets/${hexOtherBox}`,
          );
          const bSyncsBeforeRemove = agentB.state.secretSyncs.length;

          // 4. removeExpiredSecretFiles retains metadata on transient 503 and retries cleanly on next call,
          //    deleting strictly on Box A and never contacting Box B.
          agentA.state.secretSyncErrorStatus = 503;
          const failedRemove = yield* mgr.removeExpiredSecretFiles([hexExpiring]);
          agentA.state.secretSyncErrorStatus = null;
          expect(failedRemove).toEqual({ boxesUpdated: 0, filesRemoved: 0 });
          const metaAfterFailedRemove = JSON.parse(
            (yield* store.getByBoxId("box-ai798-a"))?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(metaAfterFailedRemove.stagedRequestSecretFiles).toEqual([
            hexActive,
            hexExpiring,
            hexSubagent,
          ]);
          expect(agentB.state.secretSyncs.length).toBe(bSyncsBeforeRemove);

          const removed = yield* mgr.removeExpiredSecretFiles([hexExpiring]);
          expect(removed).toEqual({ boxesUpdated: 1, filesRemoved: 1 });
          expect(agentA.state.secretSyncs.at(-1)?.envFiles).toEqual({
            [`request-secrets/${hexExpiring}`]: null,
          });
          expect(agentB.state.secretSyncs.length).toBe(bSyncsBeforeRemove);
          const metaAfterRemove = JSON.parse(
            (yield* store.getByBoxId("box-ai798-a"))?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(metaAfterRemove.stagedRequestSecretFiles).toEqual([hexActive, hexSubagent]);

          // Reconciling against hostFilesDir while hexActive and hexSubagent still exist on disk is a no-op.
          const syncsBeforeLiveReconcile = agentA.state.secretSyncs.length;
          const liveReconcile = yield* mgr.removeExpiredSecretFiles([], {
            reconcileMissingFromDir: hostFilesDir,
          });
          expect(liveReconcile).toEqual({ boxesUpdated: 0, filesRemoved: 0 });
          expect(agentA.state.secretSyncs.length).toBe(syncsBeforeLiveReconcile);

          // 5. Stop Box A: wakeIfStopped: false NEVER wakes Box A (neither for secrets nor temp tool files).
          expect(yield* mgr.stopBox("box-ai798-a", { force: true })).toEqual({ ok: true });
          const awsStartsBefore = f.awsCalls.filter((c) => c.op === "start").length;

          const noWakeSecret = yield* mgr.stageSecretFilesForThread(
            "t-ai798-parent",
            [hexActive],
            null,
            { wakeIfStopped: false },
          );
          expect(noWakeSecret.isSessionBox).toBe(true);
          expect(noWakeSecret.staged.size).toBe(0);
          expect(noWakeSecret.failed).toHaveLength(1);
          const noWakeTemp = yield* mgr.stageTempToolFile("t-ai798-parent", {
            subDir: "t3-mcp-tool-output",
            fileName: "stopped.txt",
            content: "x",
            mode: 0o600,
          });
          expect(noWakeTemp).toEqual({ isSessionBox: true, remotePath: null });
          expect(f.awsCalls.filter((c) => c.op === "start").length).toBe(awsStartsBefore);

          // 6. Delete hexSubagent on mserv before waking Box A -> bootstrapTarget restores hexActive
          //    in bootstrap.secrets AND prunes expired hexSubagent from session_metadata_json!
          NodeFS.rmSync(NodePath.join(hostFilesDir, hexSubagent), { force: true });
          const bootstrapsBeforeWake = agentA.state.bootstraps.length;
          const woken = yield* mgr.ensureBoxReady("box-ai798-a");
          expect(woken.box.state).toBe("running");
          expect(agentA.state.bootstraps.length).toBe(bootstrapsBeforeWake + 1);
          const lastBootstrap = agentA.state.bootstraps.at(-1)!;
          expect(lastBootstrap.secrets?.[`request-secrets/${hexActive}`]).toBe(
            "super-secret-active",
          );
          expect(lastBootstrap.secrets?.[`request-secrets/${hexSubagent}`]).toBeUndefined();
          const metaAfterWake = JSON.parse(
            (yield* store.getByBoxId("box-ai798-a"))?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(metaAfterWake.stagedRequestSecretFiles).toEqual([hexActive]);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "removeExpiredSecretFiles retains metadata during aborted stops (stoppingBoxes) and provisioning states, then delivers removal once running (AI-798)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const hostSecretsDir = NodePath.join(f.tmp, "userdata", "secrets");
        const hostFilesDir = NodePath.join(hostSecretsDir, "files");
        NodeFS.mkdirSync(hostFilesDir, { recursive: true, mode: 0o700 });

        const hexStopAbort = "12121212121212121212121212121212";
        const hexProvisioning = "34343434343434343434343434343434";
        NodeFS.writeFileSync(
          NodePath.join(hostFilesDir, hexStopAbort),
          "secret-stop-abort",
          "utf8",
        );
        NodeFS.writeFileSync(
          NodePath.join(hostFilesDir, hexProvisioning),
          "secret-provisioning",
          "utf8",
        );

        const exportEntered = Promise.withResolvers<void>();
        const releaseExport = Promise.withResolvers<void>();
        const agentStop = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-stop-abort",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-stop-abort"),
              onBeforeSnapshotExport: async () => {
                exportEntered.resolve();
                await releaseExport.promise;
              },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentProv = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-prov",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-prov"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-stop-abort", agentStop);
        f.agentByBoxId.set("box-prov", agentProv);

        const layer = T4SessionBoxManager.layerWithOptions({
          config: () => f.baseConfig,
          awsDriver: f.awsDriver,
          previewProxyDriver: f.previewProxyDriver,
          homeDir: f.homeDir,
          secretsDir: hostSecretsDir,
          env: {
            HOME: f.homeDir,
            T4_SECRETS_DIR: NodePath.join(f.tmp, "missing-ram-secrets"),
          },
          healthPollIntervalMs: 10,
          healthTimeoutMs: 5_000,
        }).pipe(Layer.provideMerge(T4SessionBoxStore.layer), Layer.provide(T4Sql.layerMemory));

        yield* Effect.gen(function* () {
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          yield* store.upsertBox({
            boxId: "box-stop-abort",
            threadId: "t-stop-abort",
            projectId: "proj-usa-rs",
            worktreePath: "/t3/worktrees/stop-abort",
            branch: "fix/ai-798",
            instanceId: "i-stop-abort",
            privateIp: "172.31.10.21",
            directEndpoint: agentStop.url,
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
            sessionMetadataJson: null,
            attachedThreadsJson: null,
            error: null,
            createdAt: nowIso,
            updatedAt: nowIso,
          });
          yield* store.upsertBox({
            boxId: "box-prov",
            threadId: "t-prov",
            projectId: "proj-usa-rs",
            worktreePath: "/t3/worktrees/prov",
            branch: "fix/ai-798",
            instanceId: "i-prov",
            privateIp: "172.31.10.22",
            directEndpoint: agentProv.url,
            az: "us-west-2a",
            instanceType: "r8i.large",
            pricingMode: "spot-first",
            state: "provisioning",
            lastActiveAt: nowIso,
            stoppedAt: null,
            hibernatedAt: null,
            terminatedAt: null,
            snapshotPath: null,
            snapshotSha256: null,
            snapshotCreatedAt: null,
            cachedGitStatusJson: null,
            preferredPortLo: null,
            sessionMetadataJson: JSON.stringify({
              stagedRequestSecretFiles: [hexProvisioning],
            }),
            attachedThreadsJson: null,
            error: null,
            createdAt: nowIso,
            updatedAt: nowIso,
          });

          // 1. Stage secret onto running box-stop-abort, start non-forced stop, and run removal mid-export.
          yield* mgr.stageSecretFilesForThread("t-stop-abort", [hexStopAbort]);
          const syncsBeforeAbort = agentStop.state.secretSyncs.length;

          const stopFiber = yield* mgr.stopBox("box-stop-abort").pipe(Effect.forkChild);
          yield* Effect.promise(() => exportEntered.promise);

          // Sweep runs while stoppingBoxes has box-stop-abort: must NOT prune metadata or report removed.
          const midStopRemove = yield* mgr.removeExpiredSecretFiles([hexStopAbort]);
          expect(midStopRemove).toEqual({ boxesUpdated: 0, filesRemoved: 0 });
          expect(agentStop.state.secretSyncs.length).toBe(syncsBeforeAbort);
          const metaMidStop = JSON.parse(
            (yield* store.getByBoxId("box-stop-abort"))?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(metaMidStop.stagedRequestSecretFiles).toEqual([hexStopAbort]);

          // Abort stop via activity during export, then confirm next sweep delivers null removal and prunes.
          const holdActive = yield* Deferred.make<void>();
          const activeFiber = yield* mgr
            .withActiveRef("box-stop-abort", Deferred.await(holdActive))
            .pipe(Effect.forkChild);
          releaseExport.resolve();
          const stopResult = yield* Fiber.join(stopFiber);
          expect(stopResult).toEqual({ ok: false, reason: "activity_during_export" });
          yield* Deferred.succeed(holdActive, undefined);
          yield* Fiber.join(activeFiber);

          const postAbortRemove = yield* mgr.removeExpiredSecretFiles([hexStopAbort]);
          expect(postAbortRemove).toEqual({ boxesUpdated: 1, filesRemoved: 1 });
          expect(agentStop.state.secretSyncs.length).toBe(syncsBeforeAbort + 1);
          expect(agentStop.state.secretSyncs.at(-1)?.envFiles).toEqual({
            [`request-secrets/${hexStopAbort}`]: null,
          });
          const metaPostAbort = JSON.parse(
            (yield* store.getByBoxId("box-stop-abort"))?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(metaPostAbort.stagedRequestSecretFiles).toBeUndefined();

          // 2. Box in transitional `provisioning` state: sweep must NOT prune metadata prematurely.
          const provSyncsBefore = agentProv.state.secretSyncs.length;
          const midProvRemove = yield* mgr.removeExpiredSecretFiles([hexProvisioning]);
          expect(midProvRemove).toEqual({ boxesUpdated: 0, filesRemoved: 0 });
          expect(agentProv.state.secretSyncs.length).toBe(provSyncsBefore);
          const metaMidProv = JSON.parse(
            (yield* store.getByBoxId("box-prov"))?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(metaMidProv.stagedRequestSecretFiles).toEqual([hexProvisioning]);

          // Once box transitions to `running`, next sweep delivers null removal and prunes metadata.
          yield* store.updateBox("box-prov", { state: "running", updatedAt: nowIso });
          const postProvRemove = yield* mgr.removeExpiredSecretFiles([hexProvisioning]);
          expect(postProvRemove).toEqual({ boxesUpdated: 1, filesRemoved: 1 });
          expect(agentProv.state.secretSyncs.length).toBe(provSyncsBefore + 1);
          expect(agentProv.state.secretSyncs.at(-1)?.envFiles).toEqual({
            [`request-secrets/${hexProvisioning}`]: null,
          });
          const metaPostProv = JSON.parse(
            (yield* store.getByBoxId("box-prov"))?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(metaPostProv.stagedRequestSecretFiles).toBeUndefined();
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "enqueues spot_reclaim/idle_poweroff onto detached fibers with coalescing, raises SPOT_RECLAIM_SNAPSHOT_TIMEOUT_MS to 65s, and handles post-hibernation spot_reclaim idempotently (AI-802)",
    () =>
      Effect.gen(function* () {
        expect(T4SessionBoxManager.SPOT_RECLAIM_SNAPSHOT_TIMEOUT_MS).toBe(65_000);
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const exportEntered = Promise.withResolvers<void>();
        const releaseExport = Promise.withResolvers<void>();
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-det-spot",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-det-spot"),
              initialBootstrapped: true,
              onBeforeSnapshotExport: async () => {
                exportEntered.resolve();
                await releaseExport.promise;
              },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const layer = buildManagerLayer(f);

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
          mgr.setThreadActivityChecker((tid) => Effect.succeed(tid === "t-det-spot"));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-det-spot",
              threadId: "t-det-spot",
              worktreePath: "/t3/worktrees/det-spot",
              instanceId: "i-det-spot",
              privateIp: "172.31.10.50",
              directEndpoint: agent.url,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          // 1. enqueueBoxEvent returns immediately while snapshot export is still blocked,
          //    and coalesces duplicate in-flight spot_reclaim calls into a single export & terminate.
          const first = yield* mgr.enqueueBoxEvent({
            boxId: "box-det-spot",
            event: "spot_reclaim",
            detail: "2m notice #1",
          });
          expect(first).toEqual({ ok: true, accepted: true });
          yield* Effect.promise(() => exportEntered.promise);

          const dup = yield* mgr.enqueueBoxEvent({
            boxId: "box-det-spot",
            event: "spot_reclaim",
            detail: "2m notice #2",
          });
          expect(dup).toEqual({ ok: true, accepted: true });

          releaseExport.resolve();
          yield* mgr.drainBoxEvents();

          expect(agent.state.snapshotExports).toHaveLength(1);
          expect(
            f.awsCalls.filter((c) => c.op === "terminate" && c.boxId === "box-det-spot"),
          ).toEqual([{ op: "terminate", boxId: "box-det-spot", instanceId: "i-det-spot" }]);

          const afterReclaim = yield* store.getByBoxId("box-det-spot");
          expect(afterReclaim?.state).toBe("hibernated");
          expect(afterReclaim?.pricingMode).toBe("on-demand");
          expect(afterReclaim?.instanceId).toBeNull();
          const meta = JSON.parse(
            afterReclaim?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(meta.pendingSpotReclaimResume?.threadIds).toEqual(["t-det-spot"]);

          // 2. A late retry after hibernation completed stays idempotent (never regresses to stopped/failed).
          yield* mgr.enqueueBoxEvent({
            boxId: "box-det-spot",
            event: "spot_reclaim",
            detail: "late retry",
          });
          yield* mgr.drainBoxEvents();
          const afterLateRetry = yield* store.getByBoxId("box-det-spot");
          expect(afterLateRetry?.state).toBe("hibernated");
          expect(afterLateRetry?.error).toContain("2m notice #1");
          expect(agent.state.snapshotExports).toHaveLength(1);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "detects persistent Spot via describe lifecycle/spotRequestId/spotInterrupted and migrates pre-existing on-demand boxes across stopBox, ensureBoxReady, reap, and unexpected reboots (AI-802)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );

        // 0. isAwsSpotInstance helper and createDefaultAwsDriver describe parser.
        expect(T4SessionBoxManager.isAwsSpotInstance({ lifecycle: "spot" })).toBe(true);
        expect(T4SessionBoxManager.isAwsSpotInstance({ spotRequestId: "sir-123" })).toBe(true);
        expect(T4SessionBoxManager.isAwsSpotInstance({ spotInterrupted: true })).toBe(true);
        expect(
          T4SessionBoxManager.isAwsSpotInstance({
            lifecycle: "on-demand",
            spotRequestId: null,
            spotInterrupted: false,
          }),
        ).toBe(false);
        expect(T4SessionBoxManager.isAwsSpotInstance(null)).toBe(false);

        const mockDevbox = NodePath.join(f.tmp, "mock-devbox-spot.mjs");
        NodeFS.writeFileSync(
          mockDevbox,
          `#!/usr/bin/env node
const id = process.argv[process.argv.indexOf("--instance-id") + 1];
if (id === "i-camel") {
  process.stdout.write(JSON.stringify({ state: "stopped", privateIp: "172.31.1.2", lifecycle: "spot", spotRequestId: "sir-camel", spotInterrupted: true }));
} else {
  process.stdout.write(JSON.stringify({ state: "running", private_ip: "172.31.1.3", instance_lifecycle: "spot", spot_request_id: "sir-snake", spot_interrupted: false }));
}
`,
          { mode: 0o755 },
        );
        NodeFS.chmodSync(mockDevbox, 0o755);
        const cliDriver = T4SessionBoxManager.createDefaultAwsDriver(() => ({
          ...f.baseConfig,
          mockEndpoint: null,
          devboxBin: mockDevbox,
        }));
        expect(
          yield* Effect.promise(() =>
            cliDriver.describe({ boxId: "b-camel", instanceId: "i-camel" }),
          ),
        ).toEqual({
          state: "stopped",
          privateIp: "172.31.1.2",
          lifecycle: "spot",
          spotRequestId: "sir-camel",
          spotInterrupted: true,
        });
        expect(
          yield* Effect.promise(() =>
            cliDriver.describe({ boxId: "b-snake", instanceId: "i-snake" }),
          ),
        ).toEqual({
          state: "running",
          privateIp: "172.31.1.3",
          lifecycle: "spot",
          spotRequestId: "sir-snake",
          spotInterrupted: false,
        });

        const describeByInstance = new Map<string, T4SessionBoxManager.AwsDescribeResult>();
        const customAwsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          ...f.awsDriver,
          describe: async (input) => {
            f.awsCalls.push({ op: "describe", boxId: input.boxId, instanceId: input.instanceId });
            return (
              describeByInstance.get(input.instanceId) ?? {
                state: "running",
                privateIp: "172.31.10.20",
              }
            );
          },
        };

        const agentStop = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-pre-stop",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-pre-stop"),
              initialBootstrapped: true,
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentWakeFresh = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-pre-wake-safe",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-pre-wake-safe"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentWakeUnsafe = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-pre-wake-unsafe",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-pre-wake-unsafe"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentReboot = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-missed-reclaim",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-missed-reclaim"),
              initialBootstrapped: true,
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-pre-wake-safe", agentWakeFresh);
        f.agentByBoxId.set("box-pre-wake-unsafe", agentWakeUnsafe);
        f.agentByBoxId.set("box-missed-reclaim", agentReboot);

        NodeFS.mkdirSync(f.snapshotDir, { recursive: true });
        const makeSafeSnap = (boxId: string) => {
          const snapPath = NodePath.join(f.snapshotDir, `${boxId}.tar.zst`);
          const bytes = Buffer.from(`snap-${boxId}`, "utf8");
          NodeFS.writeFileSync(snapPath, bytes);
          return {
            snapshotPath: snapPath,
            snapshotSha256: NodeCrypto.createHash("sha256").update(bytes).digest("hex"),
          };
        };

        const layer = buildManagerLayer(f, { awsDriver: customAwsDriver });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          // 1. Pre-existing pricingMode='on-demand' box on Spot (WITHOUT needsOnDemandMigration) -> stopBox terminates & hibernates!
          describeByInstance.set("i-sir-pre-stop", {
            state: "running",
            privateIp: "172.31.10.61",
            lifecycle: "spot",
            spotRequestId: "sir-pre-stop",
          });
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-pre-stop",
              threadId: "t-pre-stop",
              worktreePath: "/t3/worktrees/pre-stop",
              instanceId: "i-sir-pre-stop",
              privateIp: "172.31.10.61",
              directEndpoint: agentStop.url,
              pricingMode: "on-demand",
              state: "running",
              sessionMetadataJson: null,
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          expect(yield* mgr.stopBox("box-pre-stop")).toEqual({ ok: true });
          const afterPreStop = yield* store.getByBoxId("box-pre-stop");
          expect(afterPreStop?.state).toBe("hibernated");
          expect(afterPreStop?.instanceId).toBeNull();
          expect(
            f.awsCalls.some(
              (c) =>
                c.op === "terminate" &&
                c.boxId === "box-pre-stop" &&
                c.instanceId === "i-sir-pre-stop",
            ),
          ).toBe(true);
          expect(f.awsCalls.some((c) => c.op === "stop" && c.boxId === "box-pre-stop")).toBe(false);

          // 2. Waking stopped pricingMode='on-demand' box on Spot WITH safe snapshot -> terminates old Spot & launches fresh on-demand!
          const safeWakeSnap = makeSafeSnap("box-pre-wake-safe");
          describeByInstance.set("i-sir-wake-safe", {
            state: "stopped",
            privateIp: null,
            lifecycle: "spot",
            spotRequestId: "sir-wake-safe",
          });
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-pre-wake-safe",
              threadId: "t-pre-wake-safe",
              worktreePath: "/t3/worktrees/pre-wake-safe",
              instanceId: "i-sir-wake-safe",
              privateIp: null,
              directEndpoint: null,
              pricingMode: "on-demand",
              state: "stopped",
              stoppedAt: nowIso,
              snapshotPath: safeWakeSnap.snapshotPath,
              snapshotSha256: safeWakeSnap.snapshotSha256,
              snapshotCreatedAt: nowIso,
              sessionMetadataJson: JSON.stringify({
                homeFoldersCopied: true,
                homeFilesListed: true,
              }),
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const wokenFresh = yield* mgr.ensureBoxReady("box-pre-wake-safe");
          expect(wokenFresh.box.state).toBe("running");
          expect(wokenFresh.box.instanceId).not.toBe("i-sir-wake-safe");
          expect(wokenFresh.box.pricingMode).toBe("on-demand");
          expect(
            f.awsCalls.some(
              (c) =>
                c.op === "terminate" &&
                c.boxId === "box-pre-wake-safe" &&
                c.instanceId === "i-sir-wake-safe",
            ),
          ).toBe(true);
          expect(
            f.awsCalls.some(
              (c) =>
                c.op === "launch" &&
                c.boxId === "box-pre-wake-safe" &&
                c.pricingMode === "on-demand",
            ),
          ).toBe(true);
          expect(f.awsCalls.some((c) => c.op === "start" && c.boxId === "box-pre-wake-safe")).toBe(
            false,
          );
          expect(agentWakeFresh.state.bootstraps[0]?.snapshotB64).toBeTruthy();

          // 3. Waking stopped pricingMode='on-demand' box on Spot WITHOUT safe snapshot -> stays fail-closed (starts existing) and flags needsOnDemandMigration=true!
          describeByInstance.set("i-sir-wake-unsafe", {
            state: "stopped",
            privateIp: null,
            lifecycle: "spot",
            spotRequestId: "sir-wake-unsafe",
          });
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-pre-wake-unsafe",
              threadId: "t-pre-wake-unsafe",
              worktreePath: "/t3/worktrees/pre-wake-unsafe",
              instanceId: "i-sir-wake-unsafe",
              privateIp: null,
              directEndpoint: null,
              pricingMode: "on-demand",
              state: "stopped",
              stoppedAt: nowIso,
              error: "spot_reclaim_snapshot_failed",
              sessionMetadataJson: null,
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const wokenUnsafe = yield* mgr.ensureBoxReady("box-pre-wake-unsafe");
          expect(wokenUnsafe.box.instanceId).toBe("i-sir-wake-unsafe");
          expect(
            f.awsCalls.some(
              (c) =>
                c.op === "start" &&
                c.boxId === "box-pre-wake-unsafe" &&
                c.instanceId === "i-sir-wake-unsafe",
            ),
          ).toBe(true);
          expect(
            f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-pre-wake-unsafe"),
          ).toBe(false);
          const unsafeMeta = JSON.parse(
            wokenUnsafe.box.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(unsafeMeta.needsOnDemandMigration).toBe(true);

          // 4. reap immediately hibernates stopped pricingMode='on-demand' Spot box with safe snapshot before deleteStoppedAfterHours!
          const safeReapSnap = makeSafeSnap("box-reap-spot-stopped");
          describeByInstance.set("i-sir-reap-stopped", {
            state: "stopped",
            privateIp: null,
            lifecycle: "spot",
            spotRequestId: "sir-reap-stopped",
          });
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-reap-spot-stopped",
              threadId: "t-reap-spot-stopped",
              worktreePath: "/t3/worktrees/reap-spot-stopped",
              instanceId: "i-sir-reap-stopped",
              privateIp: null,
              directEndpoint: null,
              pricingMode: "on-demand",
              state: "stopped",
              stoppedAt: nowIso,
              snapshotPath: safeReapSnap.snapshotPath,
              snapshotSha256: safeReapSnap.snapshotSha256,
              snapshotCreatedAt: nowIso,
              sessionMetadataJson: JSON.stringify({
                homeFoldersCopied: true,
                homeFilesListed: true,
              }),
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const reapRes = yield* mgr.reap();
          expect(reapRes.hibernated).toContain("box-reap-spot-stopped");
          const afterReap = yield* store.getByBoxId("box-reap-spot-stopped");
          expect(afterReap?.state).toBe("hibernated");
          expect(afterReap?.instanceId).toBeNull();
          expect(
            f.awsCalls.some(
              (c) =>
                c.op === "terminate" &&
                c.boxId === "box-reap-spot-stopped" &&
                c.instanceId === "i-sir-reap-stopped",
            ),
          ).toBe(true);

          // 5. Unexpected reboot of a spot-first box (missed spot_reclaim) flips pricingMode='on-demand' + needsOnDemandMigration=true
          //    so the very next clean stopBox retires it off persistent Spot!
          describeByInstance.set("i-sir-missed", {
            state: "running",
            privateIp: "172.31.10.65",
            lifecycle: "spot",
            spotRequestId: "sir-missed",
          });
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-missed-reclaim",
              threadId: "t-missed-reclaim",
              worktreePath: "/t3/worktrees/missed-reclaim",
              instanceId: "i-sir-missed",
              privateIp: "172.31.10.65",
              directEndpoint: agentReboot.url,
              pricingMode: "spot-first",
              state: "running",
              sessionMetadataJson: null,
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          // Initial healthy verify keeps spot-first untouched.
          const healthyInitial = yield* mgr.ensureBoxReady("box-missed-reclaim");
          expect(healthyInitial.box.pricingMode).toBe("spot-first");

          // Silent AWS Spot reboot (no spot_reclaim event) -> 15s TTL expires -> re-bootstrap flips to on-demand + needsOnDemandMigration!
          agentReboot.simulateReboot();
          yield* TestClock.adjust("16 seconds");
          const afterSilentReboot = yield* mgr.ensureBoxReady("box-missed-reclaim");
          expect(afterSilentReboot.box.pricingMode).toBe("on-demand");
          const rebootMeta = JSON.parse(
            afterSilentReboot.box.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(rebootMeta.needsOnDemandMigration).toBe(true);

          // Next clean stopBox retires it off persistent Spot straight to hibernated!
          expect(yield* mgr.stopBox("box-missed-reclaim")).toEqual({ ok: true });
          const retired = yield* store.getByBoxId("box-missed-reclaim");
          expect(retired?.state).toBe("hibernated");
          expect(retired?.instanceId).toBeNull();
          expect(
            f.awsCalls.some(
              (c) =>
                c.op === "terminate" &&
                c.boxId === "box-missed-reclaim" &&
                c.instanceId === "i-sir-missed",
            ),
          ).toBe(true);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "recovers from transient pre-spawn relay 502/504 inside the 15s fast-path window across all spawn paths (coalesced) and handles running->stopped transition mid-wait in runningNeedsHealthWaitAndRebootstrap (AI-802)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-502-rec",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-502-rec"),
              initialBootstrapped: true,
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentPort = Number.parseInt(new URL(agent.url).port, 10);
        let nextRejectStatus: string | null = null;
        let boxDown = false;
        const relay = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockRelayConnectProxy({
              onConnect: () => {
                if (boxDown) {
                  return { rejectStatusLine: nextRejectStatus ?? "HTTP/1.1 502 Bad Gateway" };
                }
                return { targetHost: "127.0.0.1", targetPort: agentPort };
              },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );

        let startCount = 0;
        const customAwsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          ...f.awsDriver,
          describe: async (input) => {
            f.awsCalls.push({ op: "describe", boxId: input.boxId, instanceId: input.instanceId });
            return {
              state: boxDown ? "stopped" : "running",
              privateIp: "127.0.0.1",
              lifecycle: "spot",
              spotRequestId: "sir-502-rec",
            };
          },
          start: async (input) => {
            startCount += 1;
            f.awsCalls.push({ op: "start", boxId: input.boxId, instanceId: input.instanceId });
            boxDown = false;
            agent.simulateReboot();
            return {
              instanceId: input.instanceId,
              privateIp: "127.0.0.1",
              az: "us-west-2a",
            };
          },
        };

        const layer = buildManagerLayer(f, {
          awsDriver: customAwsDriver,
          config: { relayProxyUrl: relay.url },
        });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-502-rec",
              threadId: "t-502-rec",
              worktreePath: "/t3/worktrees/502-rec",
              instanceId: "i-502-rec",
              privateIp: "127.0.0.1",
              directEndpoint: null,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const ready = yield* mgr.ensureBoxReady("box-502-rec");
          expect(agent.state.bootstraps).toHaveLength(0);

          // 1. Inside 15s fast-path window, box stops -> relay returns 502 -> two concurrent callers
          //    (runCommand + spawnEffectHandle) coalesce into ONE awsDriver.start + ONE bootstrap!
          yield* TestClock.adjust("3 seconds");
          boxDown = true;
          nextRejectStatus = "HTTP/1.1 502 Bad Gateway";
          const [cmdRes, effOut] = yield* Effect.all(
            [
              mgr.runCommand("box-502-rec", {
                command: "sh",
                args: ["-c", "echo cmd-502-ok"],
                cwd: "/t3/worktrees/502-rec",
                cgroup: "work",
              }),
              Effect.scoped(
                Effect.gen(function* () {
                  const handle = yield* mgr.spawnEffectHandle(ready, {
                    command: "sh",
                    args: ["-c", "echo eff-502-ok"],
                    cwd: "/t3/worktrees/502-rec",
                    cgroup: "ai-cli",
                  });
                  const chunks = yield* Stream.runCollect(handle.stdout);
                  const code = yield* handle.exitCode;
                  return {
                    text: Buffer.concat([...chunks])
                      .toString("utf8")
                      .trim(),
                    code,
                  };
                }),
              ),
            ],
            { concurrency: "unbounded" },
          );
          expect(cmdRes?.code).toBe(0);
          expect(cmdRes?.stdout.trim()).toBe("cmd-502-ok");
          expect(effOut).toEqual({ text: "eff-502-ok", code: 0 });
          expect(startCount).toBe(1);
          expect(agent.state.bootstraps).toHaveLength(1);
          // Spot lifecycle detected on health_failed_stopped flipped pricingMode='on-demand' + needsOnDemandMigration=true!
          const afterFirstRec = yield* store.getByBoxId("box-502-rec");
          expect(afterFirstRec?.pricingMode).toBe("on-demand");
          expect(
            (
              JSON.parse(
                afterFirstRec?.sessionMetadataJson ?? "{}",
              ) as T4SessionBoxManager.SessionBoxProviderMetadata
            ).needsOnDemandMigration,
          ).toBe(true);

          // 2. spawnNodeChildProcess recovers from 504 inside 15s cache window.
          yield* TestClock.adjust("2 seconds");
          boxDown = true;
          nextRejectStatus = "HTTP/1.1 504 Gateway Timeout";
          const child = mgr.spawnNodeChildProcess(ready, {
            command: "sh",
            args: ["-c", "read line; echo claude-504:$line"],
            cwd: "/t3/worktrees/502-rec",
            cgroup: "ai-cli",
          });
          child.stdin.end("prompt-504\n");
          const nodeOut = yield* Effect.promise(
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
          expect(nodeOut).toEqual({ out: "claude-504:prompt-504", code: 0 });
          expect(startCount).toBe(2);

          // 3. spawnPtyProcess recovers from 502 inside 15s cache window.
          yield* TestClock.adjust("2 seconds");
          boxDown = true;
          nextRejectStatus = "HTTP/1.1 502 Bad Gateway";
          const pty = yield* mgr.spawnPtyProcess(ready, {
            shell: "/bin/sh",
            args: ["-c", "echo pty-502-ok"],
            cwd: "/t3/worktrees/502-rec",
            cols: 80,
            rows: 24,
            env: {},
          });
          const ptyOut = yield* Effect.promise(
            () =>
              new Promise<{ readonly out: string; readonly exitCode: number }>((resolve) => {
                let out = "";
                pty.onData((d) => {
                  out += d;
                });
                pty.onExit((ev) => resolve({ out: out.trim(), exitCode: ev.exitCode }));
              }),
          );
          expect(ptyOut).toEqual({ out: "pty-502-ok", exitCode: 0 });
          expect(startCount).toBe(3);

          // 4. runCommand with wakeIfStopped: false NEVER wakes a stopped box on transient 502.
          yield* TestClock.adjust("2 seconds");
          boxDown = true;
          nextRejectStatus = "HTTP/1.1 502 Bad Gateway";
          const noWakeRes = yield* Effect.result(
            mgr.runCommand("box-502-rec", {
              command: "sh",
              args: ["-c", "echo no-wake"],
              cwd: "/t3/worktrees/502-rec",
              cgroup: "work",
              wakeIfStopped: false,
            }),
          );
          expect(noWakeRes._tag).toBe("Failure");
          expect(startCount).toBe(3);

          // 4b. runCommand pauses its timeoutMs timer during both slow 412 re-bootstrap and slow 502 EC2 start
          //     so short command timeouts (e.g. git / guard hooks) never SIGKILL mid-recovery.
          boxDown = false;
          const readyForSlow = yield* mgr.ensureBoxReady("box-502-rec");
          expect(readyForSlow.box.state).toBe("running");

          yield* Effect.scoped(
            Effect.gen(function* () {
              yield* Effect.acquireRelease(
                Effect.sync(() => vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] })),
                () => Effect.sync(() => vi.useRealTimers()),
              );

              // Slow 412 recovery exceeding timeoutMs=200 still succeeds cleanly.
              yield* TestClock.adjust("2 seconds");
              agent.simulateReboot();
              const slow412BootEntered = Promise.withResolvers<void>();
              const releaseSlow412Boot = Promise.withResolvers<void>();
              const origDescribeForSlow = customAwsDriver.describe;
              let pauseDescribeForSlow412 = true;
              (customAwsDriver as { describe: typeof customAwsDriver.describe }).describe = async (
                input,
              ) => {
                if (pauseDescribeForSlow412) {
                  pauseDescribeForSlow412 = false;
                  slow412BootEntered.resolve();
                  await releaseSlow412Boot.promise;
                }
                return origDescribeForSlow(input);
              };
              yield* store.updateBox("box-502-rec", {
                pricingMode: "spot-first",
                sessionMetadataJson: null,
                updatedAt: nowIso,
              });
              const slow412Fiber = yield* mgr
                .runCommand("box-502-rec", {
                  command: "sh",
                  args: ["-c", "echo mgr-slow-412-ok"],
                  cwd: "/t3/worktrees/502-rec",
                  cgroup: "work",
                  timeoutMs: 200,
                })
                .pipe(Effect.forkChild);
              yield* Effect.promise(() => slow412BootEntered.promise);
              yield* Effect.promise(() => vi.advanceTimersByTimeAsync(500));
              (customAwsDriver as { describe: typeof customAwsDriver.describe }).describe =
                origDescribeForSlow;
              releaseSlow412Boot.resolve();
              const slow412Out = yield* Fiber.join(slow412Fiber);
              expect(slow412Out?.timedOut).toBe(false);
              expect(slow412Out?.code).toBe(0);
              expect(slow412Out?.stdout.trim()).toBe("mgr-slow-412-ok");

              // Slow 502 recovery (awsDriver.start paused past timeoutMs=200) still succeeds cleanly.
              yield* TestClock.adjust("2 seconds");
              boxDown = true;
              nextRejectStatus = "HTTP/1.1 502 Bad Gateway";
              const slow502StartEntered = Promise.withResolvers<void>();
              const releaseSlow502Start = Promise.withResolvers<void>();
              const origStartForSlow = customAwsDriver.start;
              (customAwsDriver as { start: typeof customAwsDriver.start }).start = async (
                input,
              ) => {
                slow502StartEntered.resolve();
                await releaseSlow502Start.promise;
                return origStartForSlow(input);
              };
              const slow502Fiber = yield* mgr
                .runCommand("box-502-rec", {
                  command: "sh",
                  args: ["-c", "echo mgr-slow-502-ok"],
                  cwd: "/t3/worktrees/502-rec",
                  cgroup: "work",
                  timeoutMs: 200,
                })
                .pipe(Effect.forkChild);
              yield* Effect.promise(() => slow502StartEntered.promise);
              yield* Effect.promise(() => vi.advanceTimersByTimeAsync(500));
              (customAwsDriver as { start: typeof customAwsDriver.start }).start = origStartForSlow;
              releaseSlow502Start.resolve();
              const slow502Out = yield* Fiber.join(slow502Fiber);
              expect(slow502Out?.timedOut).toBe(false);
              expect(slow502Out?.code).toBe(0);
              expect(slow502Out?.stdout.trim()).toBe("mgr-slow-502-ok");
            }),
          );
        }).pipe(Effect.provide(layer));

        // 5. runningNeedsHealthWaitAndRebootstrap: first describe sees EC2 still 'running' (mid-ACPI shutdown),
        //    then after runningHealthRecheckMs re-describe sees 'stopped' -> calls awsDriver.start with updated privateIp & recovers!
        const agentAcpi = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-acpi-race",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-acpi-race"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const deadAcpiAgent = yield* Effect.promise(() =>
          startMockSessionAgent({
            boxId: "box-acpi-dead",
            client: "usa-rs",
            publicKey: f.pair.publicKey,
            fsRoot: NodePath.join(f.tmp, "agent-acpi-dead"),
          }),
        );
        const deadAcpiUrl = deadAcpiAgent.url;
        yield* Effect.promise(() => deadAcpiAgent.close());

        let acpiDescribeCount = 0;
        let acpiStartCount = 0;
        const acpiAwsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          ...f.awsDriver,
          describe: async () => {
            acpiDescribeCount += 1;
            if (acpiDescribeCount === 1) {
              return {
                state: "running",
                privateIp: "172.31.10.71",
                lifecycle: "spot",
                spotRequestId: "sir-acpi-race",
              };
            }
            return {
              state: "stopped",
              privateIp: "172.31.10.71",
              lifecycle: "spot",
              spotRequestId: "sir-acpi-race",
            };
          },
          start: async (input) => {
            acpiStartCount += 1;
            return {
              instanceId: input.instanceId,
              privateIp: "172.31.10.99",
              directEndpoint: agentAcpi.url,
              az: "us-west-2a",
            };
          },
        };

        const acpiLayer = buildManagerLayer(f, {
          awsDriver: acpiAwsDriver,
          healthPollIntervalMs: 10,
          healthTimeoutMs: 5_000,
          runningHealthRecheckMs: 40,
        });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-acpi-race",
              threadId: "t-acpi-race",
              worktreePath: "/t3/worktrees/acpi-race",
              instanceId: "i-sir-acpi",
              privateIp: "172.31.10.71",
              directEndpoint: deadAcpiUrl,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          const recoveredAcpi = yield* mgr.ensureBoxReady("box-acpi-race");
          expect(acpiDescribeCount).toBe(2);
          expect(acpiStartCount).toBe(1);
          expect(recoveredAcpi.box.state).toBe("running");
          expect(recoveredAcpi.box.privateIp).toBe("172.31.10.99");
          expect(recoveredAcpi.box.pricingMode).toBe("on-demand");
          expect(
            (
              JSON.parse(
                recoveredAcpi.box.sessionMetadataJson ?? "{}",
              ) as T4SessionBoxManager.SessionBoxProviderMetadata
            ).needsOnDemandMigration,
          ).toBe(true);
          expect(agentAcpi.state.bootstraps).toHaveLength(1);
          expect(agentAcpi.state.bootstraps[0]?.snapshotB64).toBeUndefined();
        }).pipe(Effect.provide(acpiLayer));
      }),
  );

  it.effect(
    "preserves EBS on spot_reclaim with incomplete emergency flush, stays fail-closed across reap/wake, and differentiates artifact-sync write errors (AI-802)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        expect(
          T4SessionBoxManager.isEmergencyFlushIncompleteDetail(
            '{"emergencyFlushIncomplete":true,"action":"stop"}',
          ),
        ).toBe(true);
        expect(
          T4SessionBoxManager.isEmergencyFlushIncompleteDetail(
            '{"emergencyFlushTimedOut":true,"action":"stop"}',
          ),
        ).toBe(true);
        expect(
          T4SessionBoxManager.isEmergencyFlushIncompleteDetail(
            '{"emergencyFlushIncomplete":false,"emergencyFlushTimedOut":false,"action":"stop"}',
          ),
        ).toBe(false);
        expect(T4SessionBoxManager.isEmergencyFlushIncompleteDetail('{"action":"stop"}')).toBe(
          false,
        );
        expect(T4SessionBoxManager.isEmergencyFlushIncompleteDetail(undefined)).toBe(false);
        expect(T4SessionBoxManager.isEmergencyFlushIncompleteDetail("")).toBe(false);
        expect(
          T4SessionBoxManager.isEmergencyFlushIncompleteDetail(
            '{"emergencyFlushIncomplete":true,"action":"st',
          ),
        ).toBe(true);
        expect(
          T4SessionBoxManager.isEmergencyFlushIncompleteDetail("emergencyFlushTimedOut=true"),
        ).toBe(true);
        expect(
          T4SessionBoxManager.isEmergencyFlushIncompleteDetail("emergencyFlushIncomplete=false"),
        ).toBe(false);

        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const describeByInstance = new Map<string, T4SessionBoxManager.AwsDescribeResult>();
        let failStartOnceForBox: string | null = null;
        const customAwsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          ...f.awsDriver,
          start: async (input) => {
            f.awsCalls.push({ op: "start", boxId: input.boxId, instanceId: input.instanceId });
            if (failStartOnceForBox === input.boxId) {
              failStartOnceForBox = null;
              throw new Error("InsufficientInstanceCapacity");
            }
            const agent = f.agentByBoxId.get(input.boxId);
            return {
              instanceId: input.instanceId,
              privateIp: "172.31.10.40",
              directEndpoint: agent?.url ?? null,
            };
          },
          stop: async (input) => {
            describeByInstance.set(input.instanceId, {
              state: "stopped",
              privateIp: "172.31.10.40",
              lifecycle: "spot",
              spotRequestId: `sir-${input.boxId}`,
            });
            await f.awsDriver.stop(input);
          },
          terminate: async (input) => {
            describeByInstance.set(input.instanceId, {
              state: "terminated",
              privateIp: null,
              lifecycle: "spot",
              spotRequestId: `sir-${input.boxId}`,
            });
            await f.awsDriver.terminate(input);
          },
          describe: async (input) => {
            f.awsCalls.push({ op: "describe", boxId: input.boxId, instanceId: input.instanceId });
            return (
              describeByInstance.get(input.instanceId) ?? {
                state: "stopped",
                privateIp: "172.31.10.40",
                lifecycle: "spot",
                spotRequestId: `sir-${input.boxId}`,
              }
            );
          },
        };

        const agentUnsynced = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-spot-unsynced",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-spot-unsynced"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentTimedOut = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-spot-timedout",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-spot-timedout"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentBothFail = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-spot-both-fail",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-spot-both-fail"),
              onBeforeSnapshotExport: async () => {
                throw new Error("snapshot export failed");
              },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentNormal = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-spot-normal",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-spot-normal"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentProvRecovery = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-prov-unsynced",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-prov-unsynced"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentProvStoppedRecovery = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-prov-stopped-snapfail",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-prov-stopped-snapfail"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentCleanStop = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-clean-stop-wake",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-clean-stop-wake"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentGoneRecover = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-spot-gone",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-spot-gone"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-spot-unsynced", agentUnsynced);
        f.agentByBoxId.set("box-prov-unsynced", agentProvRecovery);
        f.agentByBoxId.set("box-prov-stopped-snapfail", agentProvStoppedRecovery);
        f.agentByBoxId.set("box-clean-stop-wake", agentCleanStop);
        f.agentByBoxId.set("box-spot-gone", agentGoneRecover);

        // Seed a server-side artifact for AI-802 so wake tests catch accidental artifactsBundleB64 overwrites.
        const serverIssueArtifact = NodePath.join(f.homeDir, "artifacts", "AI-802", "report.md");
        NodeFS.mkdirSync(NodePath.dirname(serverIssueArtifact), { recursive: true });
        NodeFS.writeFileSync(serverIssueArtifact, "OLD SERVER COPY", "utf8");

        const layer = buildManagerLayer(f, { awsDriver: customAwsDriver });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          // 1. emergencyFlushIncomplete=true: takes snapshot & records resume, but skips terminate and preserves EBS.
          mgr.setThreadActivityChecker((tid) => Effect.succeed(tid === "t-spot-unsynced"));
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-spot-unsynced",
              threadId: "t-spot-unsynced",
              worktreePath: "/t3/worktrees/ai-802-unsynced",
              branch: "fix/ai-802-spot-reclaim",
              instanceId: "i-spot-unsynced",
              privateIp: "172.31.10.41",
              directEndpoint: agentUnsynced.url,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const unsyncedReclaim = yield* mgr.recordBoxEvent({
            boxId: "box-spot-unsynced",
            event: "spot_reclaim",
            detail: '{"emergencyFlushIncomplete":true,"action":"stop"}',
          });
          expect(agentUnsynced.state.snapshotExports).toHaveLength(1);
          expect(unsyncedReclaim.box?.snapshotSha256).toBeTruthy();
          expect(unsyncedReclaim.box?.state).toBe("stopped");
          expect(unsyncedReclaim.box?.instanceId).toBe("i-spot-unsynced");
          expect(unsyncedReclaim.box?.pricingMode).toBe("on-demand");
          expect(unsyncedReclaim.box?.error).toBe("spot_reclaim_artifacts_unsynced");
          expect(
            f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-spot-unsynced"),
          ).toBe(false);
          const unsyncedMeta = JSON.parse(
            unsyncedReclaim.box?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(unsyncedMeta.needsOnDemandMigration).toBe(true);
          expect(unsyncedMeta.pendingSpotReclaimResume?.threadIds).toEqual(["t-spot-unsynced"]);

          // Reap on stopped persistent Spot, ghost-running Spot, and past deleteStoppedAfterHours MUST stay fail-closed.
          describeByInstance.set("i-spot-unsynced", {
            state: "stopped",
            privateIp: "172.31.10.41",
            lifecycle: "spot",
            spotRequestId: "sir-unsynced",
          });
          const reapStopped = yield* mgr.reap();
          expect(reapStopped.hibernated).not.toContain("box-spot-unsynced");
          expect(
            f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-spot-unsynced"),
          ).toBe(false);

          describeByInstance.set("i-spot-unsynced", {
            state: "running",
            privateIp: "172.31.10.41",
            lifecycle: "spot",
            spotRequestId: "sir-unsynced",
          });
          yield* TestClock.adjust("2 minutes");
          const reapGhost = yield* mgr.reap();
          expect(reapGhost.stopped).toContain("box-spot-unsynced");
          expect(reapGhost.hibernated).not.toContain("box-spot-unsynced");
          expect(
            f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-spot-unsynced"),
          ).toBe(false);

          yield* TestClock.adjust("5 hours");
          const reapPastTtl = yield* mgr.reap();
          expect(reapPastTtl.hibernated).not.toContain("box-spot-unsynced");
          expect(reapPastTtl.skipped).toContainEqual({
            boxId: "box-spot-unsynced",
            reason: "spot_reclaim_artifacts_unsynced",
          });
          expect(
            f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-spot-unsynced"),
          ).toBe(false);

          // Transient wake start failure rolls back while keeping the fail-closed prefix intact.
          failStartOnceForBox = "box-spot-unsynced";
          const failedWake = yield* Effect.result(mgr.ensureBoxReady("box-spot-unsynced"));
          expect(failedWake._tag).toBe("Failure");
          const afterFailedWake = yield* store.getByBoxId("box-spot-unsynced");
          expect(afterFailedWake?.state).toBe("stopped");
          expect(afterFailedWake?.instanceId).toBe("i-spot-unsynced");
          expect(afterFailedWake?.error).toMatch(/^spot_reclaim_artifacts_unsynced:/);
          const reapAfterFailedWake = yield* mgr.reap();
          expect(reapAfterFailedWake.hibernated).not.toContain("box-spot-unsynced");
          expect(
            f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-spot-unsynced"),
          ).toBe(false);

          // Next wake starts the preserved EBS instance (never terminates/launches fresh, and omits
          // artifactsBundleB64 so unsynced edits on disk are not overwritten by older server copies),
          // then a clean stop migrates to hibernated on-demand.
          mgr.setThreadActivityChecker(() => Effect.succeed(false));
          const woken = yield* mgr.ensureBoxReady("box-spot-unsynced");
          expect(woken.box.instanceId).toBe("i-spot-unsynced");
          expect(woken.box.error).toBeNull();
          expect(agentUnsynced.state.bootstraps).toHaveLength(1);
          expect(agentUnsynced.state.bootstraps[0]?.snapshotB64).toBeUndefined();
          expect(agentUnsynced.state.bootstraps[0]?.artifactsBundleB64).toBeUndefined();
          expect(f.awsCalls.some((c) => c.op === "launch" && c.boxId === "box-spot-unsynced")).toBe(
            false,
          );
          expect(
            f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-spot-unsynced"),
          ).toBe(false);

          const cleanStop = yield* mgr.stopBox("box-spot-unsynced");
          expect(cleanStop).toEqual({ ok: true });
          const migrated = yield* store.getByBoxId("box-spot-unsynced");
          expect(migrated?.state).toBe("hibernated");
          expect(migrated?.instanceId).toBeNull();
          expect(
            f.awsCalls.filter((c) => c.op === "terminate" && c.boxId === "box-spot-unsynced"),
          ).toEqual([
            { op: "terminate", boxId: "box-spot-unsynced", instanceId: "i-spot-unsynced" },
          ]);

          // Mid-wake provisioning recovery of preserved boxes (both running & stopped EC2 states,
          // where the fail-closed error marker stayed intact across provisioning) omits artifactsBundleB64.
          describeByInstance.set("i-prov-unsynced", {
            state: "running",
            privateIp: "172.31.10.45",
            lifecycle: "spot",
            spotRequestId: "sir-prov-unsynced",
          });
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-prov-unsynced",
              threadId: "t-prov-unsynced",
              worktreePath: "/t3/worktrees/ai-802-prov",
              branch: "fix/ai-802-spot-reclaim",
              instanceId: "i-prov-unsynced",
              privateIp: "172.31.10.45",
              directEndpoint: agentProvRecovery.url,
              pricingMode: "on-demand",
              state: "provisioning",
              error: "spot_reclaim_artifacts_unsynced",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const recoveredProv = yield* mgr.ensureBoxReady("box-prov-unsynced");
          expect(recoveredProv.box.state).toBe("running");
          expect(recoveredProv.box.instanceId).toBe("i-prov-unsynced");
          expect(recoveredProv.box.error).toBeNull();
          expect(agentProvRecovery.state.bootstraps).toHaveLength(1);
          expect(agentProvRecovery.state.bootstraps[0]?.artifactsBundleB64).toBeUndefined();

          describeByInstance.set("i-prov-stopped-snapfail", {
            state: "stopped",
            privateIp: "172.31.10.47",
            lifecycle: "spot",
            spotRequestId: "sir-prov-stopped-snapfail",
          });
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-prov-stopped-snapfail",
              threadId: "t-prov-stopped-snapfail",
              worktreePath: "/t3/worktrees/ai-802-prov-stop",
              branch: "fix/ai-802-spot-reclaim",
              instanceId: "i-prov-stopped-snapfail",
              privateIp: "172.31.10.47",
              directEndpoint: agentProvStoppedRecovery.url,
              pricingMode: "on-demand",
              state: "provisioning",
              error: "spot_reclaim_snapshot_failed",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const recoveredProvStopped = yield* mgr.ensureBoxReady("box-prov-stopped-snapfail");
          expect(recoveredProvStopped.box.state).toBe("running");
          expect(recoveredProvStopped.box.error).toBeNull();
          expect(agentProvStoppedRecovery.state.bootstraps).toHaveLength(1);
          expect(agentProvStoppedRecovery.state.bootstraps[0]?.artifactsBundleB64).toBeUndefined();

          // Ordinary clean stop + wake MUST still send artifactsBundleB64 so the woken agent
          // receives newer server copies and seeds its baseline instead of uploading stale V1 files.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-clean-stop-wake",
              threadId: "t-clean-stop-wake",
              worktreePath: "/t3/worktrees/ai-802-clean",
              branch: "fix/ai-802-spot-reclaim",
              instanceId: "i-clean-stop-wake",
              privateIp: "172.31.10.48",
              directEndpoint: agentCleanStop.url,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          expect(yield* mgr.stopBox("box-clean-stop-wake")).toEqual({ ok: true });
          const cleanStoppedRow = yield* store.getByBoxId("box-clean-stop-wake");
          expect(cleanStoppedRow?.state).toBe("stopped");
          expect(cleanStoppedRow?.error).toBeNull();
          const wokenClean = yield* mgr.ensureBoxReady("box-clean-stop-wake");
          expect(wokenClean.box.state).toBe("running");
          expect(wokenClean.box.instanceId).toBe("i-clean-stop-wake");
          expect(agentCleanStop.state.bootstraps).toHaveLength(1);
          expect(agentCleanStop.state.bootstraps[0]?.artifactsBundleB64).toBeTruthy();

          // If a preserved spot_reclaim_artifacts_unsynced instance is later terminated/gone on AWS
          // while its snapshot is valid, wake recovers by launching a fresh on-demand box from the snapshot
          // (and restores server-side artifacts onto the fresh disk) rather than wedging forever.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-spot-gone",
              threadId: "t-spot-gone",
              worktreePath: "/t3/worktrees/ai-802-gone",
              branch: "fix/ai-802-spot-reclaim",
              instanceId: "i-spot-gone",
              privateIp: "172.31.10.46",
              directEndpoint: agentGoneRecover.url,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const goneReclaim = yield* mgr.recordBoxEvent({
            boxId: "box-spot-gone",
            event: "spot_reclaim",
            detail: '{"emergencyFlushIncomplete":true,"action":"stop"}',
          });
          expect(goneReclaim.box?.state).toBe("stopped");
          expect(goneReclaim.box?.error).toBe("spot_reclaim_artifacts_unsynced");
          describeByInstance.set("i-spot-gone", {
            state: "terminated",
            privateIp: null,
            lifecycle: "spot",
            spotRequestId: "sir-spot-gone",
          });
          const recoveredGone = yield* mgr.ensureBoxReady("box-spot-gone");
          expect(recoveredGone.box.state).toBe("running");
          expect(recoveredGone.box.instanceId).not.toBe("i-spot-gone");
          expect(f.awsCalls.some((c) => c.op === "launch" && c.boxId === "box-spot-gone")).toBe(
            true,
          );
          expect(f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-spot-gone")).toBe(
            false,
          );
          expect(agentGoneRecover.state.bootstraps).toHaveLength(1);
          expect(agentGoneRecover.state.bootstraps[0]?.snapshotB64).toBeTruthy();
          expect(agentGoneRecover.state.bootstraps[0]?.artifactsBundleB64).toBeTruthy();

          // 2. emergencyFlushTimedOut=true also preserves EBS with spot_reclaim_artifacts_unsynced.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-spot-timedout",
              threadId: "t-spot-timedout",
              worktreePath: "/t3/worktrees/spot-timedout",
              instanceId: "i-spot-timedout",
              privateIp: "172.31.10.42",
              directEndpoint: agentTimedOut.url,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const timedOutReclaim = yield* mgr.recordBoxEvent({
            boxId: "box-spot-timedout",
            event: "spot_reclaim",
            detail: '{"emergencyFlushTimedOut":true,"action":"stop"}',
          });
          expect(agentTimedOut.state.snapshotExports).toHaveLength(1);
          expect(timedOutReclaim.box?.state).toBe("stopped");
          expect(timedOutReclaim.box?.instanceId).toBe("i-spot-timedout");
          expect(timedOutReclaim.box?.pricingMode).toBe("on-demand");
          expect(timedOutReclaim.box?.error).toBe("spot_reclaim_artifacts_unsynced");
          expect(
            (
              JSON.parse(
                timedOutReclaim.box?.sessionMetadataJson ?? "{}",
              ) as T4SessionBoxManager.SessionBoxProviderMetadata
            ).needsOnDemandMigration,
          ).toBe(true);
          expect(
            f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-spot-timedout"),
          ).toBe(false);

          // 3. If snapshot export ALSO fails when emergencyFlushIncomplete=true, error stays spot_reclaim_snapshot_failed.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-spot-both-fail",
              threadId: "t-spot-both-fail",
              worktreePath: "/t3/worktrees/spot-both-fail",
              instanceId: "i-spot-both-fail",
              privateIp: "172.31.10.43",
              directEndpoint: agentBothFail.url,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const bothFailReclaim = yield* mgr.recordBoxEvent({
            boxId: "box-spot-both-fail",
            event: "spot_reclaim",
            detail: '{"emergencyFlushIncomplete":true,"action":"stop"}',
          });
          expect(bothFailReclaim.box?.state).toBe("stopped");
          expect(bothFailReclaim.box?.instanceId).toBe("i-spot-both-fail");
          expect(bothFailReclaim.box?.error).toBe("spot_reclaim_snapshot_failed");
          expect(
            f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-spot-both-fail"),
          ).toBe(false);

          // 4. Normal spot_reclaim detail still terminates and hibernates cleanly.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-spot-normal",
              threadId: "t-spot-normal",
              worktreePath: "/t3/worktrees/spot-normal",
              instanceId: "i-spot-normal",
              privateIp: "172.31.10.44",
              directEndpoint: agentNormal.url,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const normalReclaim = yield* mgr.recordBoxEvent({
            boxId: "box-spot-normal",
            event: "spot_reclaim",
            detail: '{"action":"stop"}',
          });
          expect(agentNormal.state.snapshotExports).toHaveLength(1);
          expect(normalReclaim.box?.state).toBe("hibernated");
          expect(normalReclaim.box?.instanceId).toBeNull();
          expect(normalReclaim.box?.pricingMode).toBe("on-demand");
          expect(
            f.awsCalls.filter((c) => c.op === "terminate" && c.boxId === "box-spot-normal"),
          ).toEqual([{ op: "terminate", boxId: "box-spot-normal", instanceId: "i-spot-normal" }]);

          // 5. artifact-sync uses operation "artifact-sync-write" on disk write failure vs "artifact-sync" on validation errors.
          const payload = Buffer.from("artifact-body", "utf8");
          const payloadSha = NodeCrypto.createHash("sha256").update(payload).digest("hex");
          const blockedParent = NodePath.join(f.homeDir, "artifacts", "blocked-parent");
          NodeFS.mkdirSync(NodePath.dirname(blockedParent), { recursive: true });
          NodeFS.writeFileSync(blockedParent, "not-a-directory", "utf8");

          const writeErr = yield* Effect.result(
            sendArtifact(mgr, {
              boxId: "box-spot-normal",
              relPath: "blocked-parent/report.txt",
              sha256: payloadSha,
              contentB64: payload.toString("base64"),
            }),
          );
          expect(writeErr._tag).toBe("Failure");
          if (writeErr._tag === "Failure") {
            expect(writeErr.failure).toEqual({ status: 500, operation: "artifact-sync-write" });
          }

          const badShaErr = yield* Effect.result(
            sendArtifact(mgr, {
              boxId: "box-spot-normal",
              relPath: "AI-802/report.txt",
              sha256: "0".repeat(64),
              contentB64: payload.toString("base64"),
            }),
          );
          expect(badShaErr._tag).toBe("Failure");
          if (badShaErr._tag === "Failure") {
            expect(badShaErr.failure).toEqual({ status: 400, operation: "artifact-sync" });
          }
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "sweepSessionBoxInfraFailures heals boxes before resuming across ERR_PROXY_TUNNEL, 502/504, 412, and error-state boxes with backoff, dedup, cap, eligibility filters, and metadata preservation (AI-770)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const makeAgent = (boxId: string, initialBootstrapped = true) =>
          Effect.acquireRelease(
            Effect.promise(() =>
              startMockSessionAgent({
                boxId,
                client: "usa-rs",
                publicKey: f.pair.publicKey,
                fsRoot: NodePath.join(f.tmp, `agent-${boxId}`),
                initialBootstrapped,
              }),
            ),
            (started) => Effect.promise(() => started.close()),
          );

        const agentProxy = yield* makeAgent("box-infra-proxy", true);
        const agent502 = yield* makeAgent("box-infra-502", true);
        const agent412 = yield* makeAgent("box-infra-412", false);
        const agentErrSnap = yield* makeAgent("box-infra-err-snap", true);
        const agentErrStopped = yield* makeAgent("box-infra-err-stopped", true);
        const agentErrTermNoSnap = yield* makeAgent("box-infra-err-term-nosnap", true);

        const agent502Port = Number.parseInt(new URL(agent502.url).port, 10);
        let box502Down = true;
        const relay502 = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockRelayConnectProxy({
              onConnect: () =>
                box502Down
                  ? { rejectStatusLine: "HTTP/1.1 502 Bad Gateway" }
                  : { targetHost: "127.0.0.1", targetPort: agent502Port },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );

        const describeByInstance = new Map<string, T4SessionBoxManager.AwsDescribeResult>([
          ["i-infra-502", { state: "stopped", privateIp: "127.0.0.1" }],
          ["i-infra-err-stopped", { state: "stopped", privateIp: "172.31.10.62" }],
          ["i-infra-err-term-nosnap", { state: "terminated", privateIp: null }],
        ]);
        const agentByBox = new Map<string, StartedMockSessionAgent>([
          ["box-infra-proxy", agentProxy],
          ["box-infra-502", agent502],
          ["box-infra-412", agent412],
          ["box-infra-err-snap", agentErrSnap],
          ["box-infra-err-stopped", agentErrStopped],
          ["box-infra-err-term-nosnap", agentErrTermNoSnap],
        ]);
        let launchSeq = 0;
        const customAwsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          ...f.awsDriver,
          describe: async (input) => {
            f.awsCalls.push({ op: "describe", boxId: input.boxId, instanceId: input.instanceId });
            return (
              describeByInstance.get(input.instanceId) ?? {
                state: "running",
                privateIp: "172.31.10.60",
              }
            );
          },
          start: async (input) => {
            f.awsCalls.push({ op: "start", boxId: input.boxId, instanceId: input.instanceId });
            if (input.boxId === "box-infra-502") {
              box502Down = false;
              describeByInstance.set(input.instanceId, {
                state: "running",
                privateIp: "127.0.0.1",
              });
              return { instanceId: input.instanceId, privateIp: "127.0.0.1" };
            }
            describeByInstance.set(input.instanceId, {
              state: "running",
              privateIp: "172.31.10.62",
            });
            return {
              instanceId: input.instanceId,
              privateIp: "172.31.10.62",
              directEndpoint: agentByBox.get(input.boxId)?.url ?? null,
            };
          },
          launch: async (input) => {
            launchSeq += 1;
            f.awsCalls.push({ op: "launch", boxId: input.boxId, pricingMode: input.pricingMode });
            return {
              instanceId: `i-infra-fresh-${launchSeq}`,
              privateIp: "172.31.10.70",
              az: "us-west-2a",
              instanceType: "r8i.large",
              directEndpoint: agentByBox.get(input.boxId)?.url ?? null,
            };
          },
        };

        const layer = buildManagerLayer(f, {
          awsDriver: customAwsDriver,
          config: { relayProxyUrl: relay502.url },
        });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          const snapFile = NodePath.join(f.tmp, "err-snap.tar.zst");
          const snapData = Buffer.from("snapshot-archive-payload", "utf8");
          NodeFS.writeFileSync(snapFile, snapData);
          const snapSha = NodeCrypto.createHash("sha256").update(snapData).digest("hex");

          const makeShell = (
            id: string,
            overrides: Partial<T4SessionBoxManager.SessionBoxInfraFailureThreadShell> = {},
          ): T4SessionBoxManager.SessionBoxInfraFailureThreadShell => ({
            id: id as T4SessionBoxManager.SessionBoxInfraFailureThreadShell["id"],
            projectId:
              "p-usa-rs" as T4SessionBoxManager.SessionBoxInfraFailureThreadShell["projectId"],
            status: "failed",
            activeRunId: null,
            latestRunId:
              `run-${id}-1` as T4SessionBoxManager.SessionBoxInfraFailureThreadShell["latestRunId"],
            deletedAt: null,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            snoozedUntil: null,
            latestRunCompletedAt: DateTime.makeUnsafe(BASE_TIME_MS - 20_000),
            latestRunStopRequested: false,
            lastError: null,
            lastErrorClass: null,
            updatedAt: DateTime.makeUnsafe(BASE_TIME_MS - 20_000),
            ...overrides,
          });

          // 1. Seed boxes covering ERR_PROXY_TUNNEL (with attached child + skip cases), 502, 412, and error-state recovery.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-infra-proxy",
              threadId: "t-proxy",
              worktreePath: "/t3/worktrees/infra-proxy",
              instanceId: "i-infra-proxy",
              privateIp: "172.31.10.60",
              directEndpoint: agentProxy.url,
              state: "running",
              attachedThreadsJson: JSON.stringify([
                "t-proxy-child",
                "t-usage-limit",
                "t-stop-requested",
                "t-spot-pending",
                "t-settled",
                "t-non-infra",
              ]),
              sessionMetadataJson: JSON.stringify({
                provider: "claude",
                pendingSpotReclaimResume: { at: nowIso, threadIds: ["t-spot-pending"] },
              }),
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          // Warm fast-path cache for box-infra-proxy and box-infra-502 to verify sweep invalidates it!
          yield* mgr.ensureBoxReady("box-infra-proxy");
          expect(agentProxy.state.bootstraps).toHaveLength(0);

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-infra-502",
              threadId: "t-502",
              worktreePath: "/t3/worktrees/infra-502",
              instanceId: "i-infra-502",
              privateIp: "127.0.0.1",
              directEndpoint: null,
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          box502Down = false;
          yield* mgr.ensureBoxReady("box-infra-502");
          box502Down = true;

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-infra-412",
              threadId: "t-412",
              worktreePath: "/t3/worktrees/infra-412",
              instanceId: "i-infra-412",
              privateIp: "172.31.10.61",
              directEndpoint: agent412.url,
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-infra-err-snap",
              threadId: "t-err-snap",
              worktreePath: "/t3/worktrees/infra-err-snap",
              instanceId: null,
              privateIp: null,
              directEndpoint: null,
              state: "error",
              error: "previous wake failed",
              snapshotPath: snapFile,
              snapshotSha256: snapSha,
              snapshotCreatedAt: nowIso,
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-infra-err-stopped",
              threadId: "t-err-stopped",
              worktreePath: "/t3/worktrees/infra-err-stopped",
              instanceId: "i-infra-err-stopped",
              privateIp: null,
              directEndpoint: null,
              state: "error",
              error: "unexpected stop",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-infra-err-term-nosnap",
              threadId: "t-err-term-nosnap",
              worktreePath: "/t3/worktrees/infra-err-term-nosnap",
              instanceId: "i-infra-err-term-nosnap",
              privateIp: null,
              directEndpoint: null,
              state: "error",
              error:
                "EC2 instance i-infra-err-term-nosnap is terminated; no safe snapshot (missing_snapshot)",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          const shells = new Map<string, T4SessionBoxManager.SessionBoxInfraFailureThreadShell>([
            ["t-proxy", makeShell("t-proxy", { lastError: "Claude Code exited with code 1" })],
            [
              "t-proxy-child",
              makeShell("t-proxy-child", {
                lastError: "connect ECONNRESET 172.31.10.60:7051",
              }),
            ],
            [
              "t-usage-limit",
              makeShell("t-usage-limit", {
                lastError: "ERR_PROXY_TUNNEL",
                lastErrorClass: "usage_limit",
              }),
            ],
            [
              "t-stop-requested",
              makeShell("t-stop-requested", {
                lastError: "ERR_PROXY_TUNNEL",
                latestRunStopRequested: true,
              }),
            ],
            ["t-spot-pending", makeShell("t-spot-pending", { lastError: "ERR_PROXY_TUNNEL" })],
            [
              "t-settled",
              makeShell("t-settled", {
                lastError: "ERR_PROXY_TUNNEL",
                settledAt: DateTime.makeUnsafe(BASE_TIME_MS - 30_000),
              }),
            ],
            [
              "t-non-infra",
              makeShell("t-non-infra", { lastError: "TypeError: cannot read properties of null" }),
            ],
            [
              "t-502",
              makeShell("t-502", {
                lastError: "Relay CONNECT rejected with 'HTTP/1.1 502 Bad Gateway'",
              }),
            ],
            [
              "t-412",
              makeShell("t-412", {
                lastError:
                  "Session box 'box-infra-412' POST /proc/spawn failed (HTTP 412): box_not_bootstrapped",
              }),
            ],
            ["t-err-snap", makeShell("t-err-snap", { lastError: "Provider turn failed" })],
            ["t-err-stopped", makeShell("t-err-stopped", { lastError: "Provider turn failed" })],
            [
              "t-err-term-nosnap",
              makeShell("t-err-term-nosnap", { lastError: "Provider turn failed" }),
            ],
          ]);

          const errorItemMessageByThread = new Map<string, string>([
            [
              "t-proxy",
              "API Error: Couldn't connect through your proxy (ERR_PROXY_TUNNEL) — the proxy refused the tunnel: check its credentials and that it allows this host",
            ],
          ]);

          const delivered: Array<{
            readonly threadId: string;
            readonly text: string;
            readonly deliveryKey: string;
            readonly force: true;
            readonly patient: true;
            readonly createdBy: "system";
            readonly creationSource: "server";
            readonly boxBootstrapsAtDeliver: number;
            readonly boxStateAtDeliver: string | undefined;
          }> = [];

          const runSweep = (nowMsOverride?: number) =>
            mgr.sweepSessionBoxInfraFailures({
              ...(nowMsOverride !== undefined ? { nowMs: nowMsOverride } : {}),
              findFailedThreads: failedAmong(shells),
              getThreadShell: (tid) => Effect.succeed(shells.get(tid) ?? null),
              getLatestFailureMessage: (thread) =>
                Effect.succeed(errorItemMessageByThread.get(thread.id) ?? thread.lastError ?? null),
              deliver: (input) =>
                Effect.gen(function* () {
                  const b = yield* mgr.getBoxForThread(input.target.id);
                  const ag = b ? agentByBox.get(b.boxId) : undefined;
                  delivered.push({
                    threadId: input.target.id,
                    text: input.text,
                    deliveryKey: input.deliveryKey,
                    force: input.force,
                    patient: input.patient,
                    createdBy: input.createdBy,
                    creationSource: input.creationSource,
                    boxBootstrapsAtDeliver: ag?.state.bootstraps.length ?? 0,
                    boxStateAtDeliver: b?.state,
                  });
                }),
            });

          const first = yield* runSweep();
          expect(first.recovered.toSorted()).toEqual([
            "t-412",
            "t-502",
            "t-err-snap",
            "t-err-stopped",
            "t-proxy",
            "t-proxy-child",
          ]);
          expect(first.failed).toEqual([
            expect.objectContaining({ threadId: "t-err-term-nosnap" }),
          ]);
          expect(first.skipped).toContainEqual({
            threadId: "t-spot-pending",
            reason: "pending_spot_reclaim_resume",
          });
          expect(first.skipped).toContainEqual({
            threadId: "t-non-infra",
            reason: "non_infra_failure",
          });

          // Verify every recovered thread healed/bootstrapped BEFORE resume delivery!
          const byThread = new Map(delivered.map((d) => [d.threadId, d]));
          expect(byThread.get("t-proxy")?.boxBootstrapsAtDeliver).toBe(1);
          expect(byThread.get("t-proxy")?.text).toMatch(/^Note from t4, not the user:/);
          expect(byThread.get("t-proxy")?.text).toContain("ERR_PROXY_TUNNEL");
          expect(byThread.get("t-proxy")?.deliveryKey).toBe(
            "box-infra-recovery:t-proxy:run-t-proxy-1",
          );
          expect(byThread.get("t-proxy")?.force).toBe(true);
          expect(byThread.get("t-proxy")?.patient).toBe(true);
          expect(byThread.get("t-proxy")?.createdBy).toBe("system");
          expect(byThread.get("t-proxy")?.creationSource).toBe("server");
          expect(byThread.get("t-502")?.boxBootstrapsAtDeliver).toBe(1);
          expect(byThread.get("t-502")?.boxStateAtDeliver).toBe("running");
          expect(byThread.get("t-412")?.boxBootstrapsAtDeliver).toBe(1);
          expect(byThread.get("t-err-snap")?.boxBootstrapsAtDeliver).toBe(1);
          expect(byThread.get("t-err-snap")?.boxStateAtDeliver).toBe("running");
          expect(agentErrSnap.state.bootstraps[0]?.snapshotB64).toBeTruthy();
          expect(byThread.get("t-err-stopped")?.boxBootstrapsAtDeliver).toBe(1);
          expect(byThread.get("t-err-stopped")?.boxStateAtDeliver).toBe("running");
          expect(
            f.awsCalls.some((c) => c.op === "start" && c.boxId === "box-infra-err-stopped"),
          ).toBe(true);
          // Fail-closed terminated error box with no safe snapshot was NEVER launched or resumed.
          expect(byThread.has("t-err-term-nosnap")).toBe(false);
          expect(
            f.awsCalls.some((c) => c.op === "launch" && c.boxId === "box-infra-err-term-nosnap"),
          ).toBe(false);
          const errTermAfter = yield* store.getByBoxId("box-infra-err-term-nosnap");
          expect(errTermAfter?.state).toBe("error");

          // 2. Sweeping again with the SAME latestRunId must dedup (zero duplicate deliveries).
          const countAfterFirst = delivered.length;
          const dupSweep = yield* runSweep();
          expect(dupSweep.recovered).toEqual([]);
          expect(dupSweep.skipped).toContainEqual({
            threadId: "t-proxy",
            reason: "already_retried_run",
          });
          expect(delivered).toHaveLength(countAfterFirst);

          // 3. Metadata preservation: setSessionMetadata and wake/hydration preserve boxInfraRecovery!
          yield* mgr.setSessionMetadata("t-proxy", {
            provider: "claude",
            nativeSessionId: "sess-infra-keep",
          });
          const proxyBoxAfterMeta = yield* store.getByBoxId("box-infra-proxy");
          const proxyMeta = JSON.parse(
            proxyBoxAfterMeta?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(proxyMeta.nativeSessionId).toBe("sess-infra-keep");
          expect(proxyMeta.boxInfraRecovery?.["t-proxy"]?.attempts).toBe(1);
          expect(proxyMeta.boxInfraRecovery?.["t-proxy"]?.lastRunId).toBe("run-t-proxy-1");
          expect(proxyMeta.boxInfraRecovery?.["t-proxy-child"]?.attempts).toBe(1);

          // 4. Backoff + 3-per-30m cap + window reset!
          // Attempt 1 (2nd recovery) requires >= 45s since failure.
          const fail2At = BASE_TIME_MS + 60_000;
          shells.set(
            "t-proxy",
            makeShell("t-proxy", {
              latestRunId:
                "run-t-proxy-2" as T4SessionBoxManager.SessionBoxInfraFailureThreadShell["latestRunId"],
              latestRunCompletedAt: DateTime.makeUnsafe(fail2At),
              updatedAt: DateTime.makeUnsafe(fail2At),
              lastError: "Relay CONNECT rejected with 'HTTP/1.1 504 Gateway Timeout'",
            }),
          );
          errorItemMessageByThread.delete("t-proxy");
          const backoff1TooEarly = yield* runSweep(fail2At + 30_000);
          expect(backoff1TooEarly.skipped).toContainEqual({
            threadId: "t-proxy",
            reason: "backoff",
          });
          const attempt2 = yield* runSweep(fail2At + 45_000);
          expect(attempt2.recovered).toContain("t-proxy");

          // Attempt 2 (3rd recovery) requires >= 120s since failure.
          const fail3At = BASE_TIME_MS + 200_000;
          shells.set(
            "t-proxy",
            makeShell("t-proxy", {
              latestRunId:
                "run-t-proxy-3" as T4SessionBoxManager.SessionBoxInfraFailureThreadShell["latestRunId"],
              latestRunCompletedAt: DateTime.makeUnsafe(fail3At),
              updatedAt: DateTime.makeUnsafe(fail3At),
              lastError: "Relay socket closed before CONNECT completed",
            }),
          );
          const backoff2TooEarly = yield* runSweep(fail3At + 90_000);
          expect(backoff2TooEarly.skipped).toContainEqual({
            threadId: "t-proxy",
            reason: "backoff",
          });
          const attempt3 = yield* runSweep(fail3At + 120_000);
          expect(attempt3.recovered).toContain("t-proxy");

          // Attempt 3 (4th recovery within 30m window) -> capped (rate_limited)!
          const fail4At = BASE_TIME_MS + 400_000;
          shells.set(
            "t-proxy",
            makeShell("t-proxy", {
              latestRunId:
                "run-t-proxy-4" as T4SessionBoxManager.SessionBoxInfraFailureThreadShell["latestRunId"],
              latestRunCompletedAt: DateTime.makeUnsafe(fail4At),
              updatedAt: DateTime.makeUnsafe(fail4At),
              lastError: "Relay CONNECT rejected with 'HTTP/1.1 502 Bad Gateway'",
            }),
          );
          const capped = yield* runSweep(fail4At + 180_000);
          expect(capped.recovered).not.toContain("t-proxy");
          expect(capped.skipped).toContainEqual({ threadId: "t-proxy", reason: "rate_limited" });

          // After > 30 minutes past windowStartedAt, window resets to attempt 0 (>= 15s backoff) and recovers!
          const afterWindowFail = BASE_TIME_MS + 31 * 60_000;
          shells.set(
            "t-proxy",
            makeShell("t-proxy", {
              latestRunId:
                "run-t-proxy-5" as T4SessionBoxManager.SessionBoxInfraFailureThreadShell["latestRunId"],
              latestRunCompletedAt: DateTime.makeUnsafe(afterWindowFail),
              updatedAt: DateTime.makeUnsafe(afterWindowFail),
              lastError: "Relay CONNECT rejected with 'HTTP/1.1 502 Bad Gateway'",
            }),
          );
          const resetTooEarly = yield* runSweep(afterWindowFail + 10_000);
          expect(resetTooEarly.skipped).toContainEqual({ threadId: "t-proxy", reason: "backoff" });
          const resetRecovered = yield* runSweep(afterWindowFail + 15_000);
          expect(resetRecovered.recovered).toContain("t-proxy");
          const finalProxyBox = yield* store.getByBoxId("box-infra-proxy");
          const finalProxyMeta = JSON.parse(
            finalProxyBox?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(finalProxyMeta.boxInfraRecovery?.["t-proxy"]?.attempts).toBe(1);
          expect(finalProxyMeta.boxInfraRecovery?.["t-proxy"]?.lastRunId).toBe("run-t-proxy-5");
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "reconciles unreachable running boxes after 2 transient secret-sync failures (stopped, terminated+snap->hibernated, terminated+nosnap->error, running+unbootstrapped->rebootstrap) while isolating healthy boxes (AI-770)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const aiProxyTokenFile = NodePath.join(f.tmp, "ai-proxy.token");
        NodeFS.writeFileSync(aiProxyTokenFile, "tok-v1\n", { mode: 0o600 });

        const makeAgent = (boxId: string, initialBootstrapped = true) =>
          Effect.acquireRelease(
            Effect.promise(() =>
              startMockSessionAgent({
                boxId,
                client: "usa-rs",
                publicKey: f.pair.publicKey,
                fsRoot: NodePath.join(f.tmp, `agent-${boxId}`),
                initialBootstrapped,
              }),
            ),
            (started) => Effect.promise(() => started.close()),
          );

        const agentH1 = yield* makeAgent("box-healthy-1", true);
        const agentH2 = yield* makeAgent("box-healthy-2", true);
        const agentRebooted = yield* makeAgent("box-rebooted", false);
        const rebootedPort = Number.parseInt(new URL(agentRebooted.url).port, 10);

        let rebootedRejectCount = 2;
        const relay = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockRelayConnectProxy({
              onConnect: (req) => {
                const targetHost = (req.url ?? "").split(":")[0] ?? "";
                if (targetHost === "172.31.20.1") {
                  return { rejectStatusLine: "HTTP/1.1 502 Bad Gateway" };
                }
                if (targetHost === "172.31.20.2") {
                  return { rejectStatusLine: "HTTP/1.1 502 Bad Gateway" };
                }
                if (targetHost === "172.31.20.3") {
                  return { rejectStatusLine: "HTTP/1.1 504 Gateway Timeout" };
                }
                if (targetHost === "172.31.20.4") {
                  if (rebootedRejectCount > 0) {
                    rebootedRejectCount -= 1;
                    return { rejectStatusLine: "HTTP/1.1 502 Bad Gateway" };
                  }
                  return { targetHost: "127.0.0.1", targetPort: rebootedPort };
                }
                return { rejectStatusLine: "HTTP/1.1 502 Bad Gateway" };
              },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );

        const describeByInstance = new Map<string, T4SessionBoxManager.AwsDescribeResult>([
          ["i-dead-stopped", { state: "stopped", privateIp: "172.31.20.1" }],
          ["i-dead-term-snap", { state: "terminated", privateIp: null }],
          ["i-dead-term-nosnap", { state: "not-found", privateIp: null }],
          ["i-rebooted", { state: "running", privateIp: "172.31.20.4" }],
        ]);
        const customAwsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          ...f.awsDriver,
          describe: async (input) => {
            f.awsCalls.push({ op: "describe", boxId: input.boxId, instanceId: input.instanceId });
            return (
              describeByInstance.get(input.instanceId) ?? {
                state: "running",
                privateIp: "172.31.20.99",
              }
            );
          },
        };

        const layer = buildManagerLayer(f, {
          awsDriver: customAwsDriver,
          config: { relayProxyUrl: relay.url },
          env: { T4_AI_PROXY_TOKEN_FILE: aiProxyTokenFile },
        });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          // First pass while no box is running: tok-v1 goes to nobody, so the counts below are tok-v2's.
          expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(0);

          const snapPath = NodePath.join(f.tmp, "term-snap.tar.zst");
          const snapBytes = Buffer.from("verified-snap", "utf8");
          NodeFS.writeFileSync(snapPath, snapBytes);
          const snapSha = NodeCrypto.createHash("sha256").update(snapBytes).digest("hex");

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-healthy-1",
              threadId: "t-h1",
              worktreePath: "/t3/worktrees/h1",
              instanceId: "i-h1",
              privateIp: "172.31.20.11",
              directEndpoint: agentH1.url,
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-healthy-2",
              threadId: "t-h2",
              worktreePath: "/t3/worktrees/h2",
              instanceId: "i-h2",
              privateIp: "172.31.20.12",
              directEndpoint: agentH2.url,
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-dead-stopped",
              threadId: "t-dead-stopped",
              worktreePath: "/t3/worktrees/dead-stopped",
              instanceId: "i-dead-stopped",
              privateIp: "172.31.20.1",
              directEndpoint: null,
              snapshotPath: snapPath,
              snapshotSha256: snapSha,
              snapshotCreatedAt: nowIso,
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-dead-term-snap",
              threadId: "t-dead-term-snap",
              worktreePath: "/t3/worktrees/dead-term-snap",
              instanceId: "i-dead-term-snap",
              privateIp: "172.31.20.2",
              directEndpoint: null,
              snapshotPath: snapPath,
              snapshotSha256: snapSha,
              snapshotCreatedAt: nowIso,
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-dead-term-nosnap",
              threadId: "t-dead-term-nosnap",
              worktreePath: "/t3/worktrees/dead-term-nosnap",
              instanceId: "i-dead-term-nosnap",
              privateIp: "172.31.20.3",
              directEndpoint: null,
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-rebooted",
              threadId: "t-rebooted",
              worktreePath: "/t3/worktrees/rebooted",
              instanceId: "i-rebooted",
              privateIp: "172.31.20.4",
              directEndpoint: null,
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          // Rotate ai-proxy.token -> Tick 1 delivers to 2 healthy boxes, records 1st failure on 4 unreachable boxes.
          NodeFS.writeFileSync(aiProxyTokenFile, "tok-v2\n", { mode: 0o600 });
          expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(2);
          expect(agentH1.state.secretSyncs).toHaveLength(1);
          expect(agentH2.state.secretSyncs).toHaveLength(1);
          expect(agentH1.state.secretSyncs[0]?.envFiles?.["ai-proxy.token"]).toBe("tok-v2");
          expect(f.awsCalls.filter((c) => c.op === "describe")).toHaveLength(0);

          // Tick 2 (unchanged creds): healthy boxes are NOT re-broadcast! Only failed boxes retry, hit 2nd failure, and reconcile!
          yield* TestClock.adjust("15 seconds");
          expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(0);
          expect(agentH1.state.secretSyncs).toHaveLength(1);
          expect(agentH2.state.secretSyncs).toHaveLength(1);

          // Verify reconciliation outcomes:
          const deadStopped = yield* store.getByBoxId("box-dead-stopped");
          expect(deadStopped?.state).toBe("stopped");
          expect(deadStopped?.stoppedAt).not.toBeNull();
          expect(deadStopped?.instanceId).toBe("i-dead-stopped");
          expect(deadStopped?.snapshotPath).toBe(snapPath);

          const deadTermSnap = yield* store.getByBoxId("box-dead-term-snap");
          expect(deadTermSnap?.state).toBe("hibernated");
          expect(deadTermSnap?.instanceId).toBeNull();
          expect(deadTermSnap?.privateIp).toBeNull();

          const deadTermNoSnap = yield* store.getByBoxId("box-dead-term-nosnap");
          expect(deadTermNoSnap?.state).toBe("error");
          expect(deadTermNoSnap?.error).toContain("not-found");

          // Rebooted running box was proactively re-bootstrapped with the fresh token!
          const rebootedBox = yield* store.getByBoxId("box-rebooted");
          expect(rebootedBox?.state).toBe("running");
          expect(agentRebooted.state.bootstraps).toHaveLength(1);
          expect(agentRebooted.state.bootstraps[0]?.secrets?.["ai-proxy.token"]).toBe("tok-v2");

          // Tick 3 (unchanged creds): zero further secret syncs or AWS describes!
          const describesBeforeTick3 = f.awsCalls.filter((c) => c.op === "describe").length;
          yield* TestClock.adjust("15 seconds");
          expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(0);
          expect(agentH1.state.secretSyncs).toHaveLength(1);
          expect(agentH2.state.secretSyncs).toHaveLength(1);
          expect(agentRebooted.state.secretSyncs).toHaveLength(0);
          expect(f.awsCalls.filter((c) => c.op === "describe")).toHaveLength(describesBeforeTick3);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "reap, stopped-box wake, and hibernated launch enforce on-demand pricing when config pricingMode is switched to on-demand (AI-770)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const agentHib = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-cfg-od-hibernated",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-cfg-od-hib"),
              initialBootstrapped: true,
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentStoppedWake = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-cfg-od-stopped-wake",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-cfg-od-stopped-wake"),
              initialBootstrapped: true,
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentByBox = new Map<string, StartedMockSessionAgent>([
          ["box-cfg-od-hibernated", agentHib],
          ["box-cfg-od-stopped-wake", agentStoppedWake],
        ]);
        let launchSeq = 0;
        const customAwsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          ...f.awsDriver,
          launch: async (input) => {
            launchSeq += 1;
            f.awsCalls.push({ op: "launch", boxId: input.boxId, pricingMode: input.pricingMode });
            return {
              instanceId: `i-cfg-od-launch-${launchSeq}`,
              privateIp: "172.31.10.80",
              az: "us-west-2a",
              instanceType: "r8i.large",
              directEndpoint: agentByBox.get(input.boxId)?.url ?? null,
            };
          },
          describe: async (input) => {
            f.awsCalls.push({ op: "describe", boxId: input.boxId, instanceId: input.instanceId });
            return {
              state: "stopped",
              privateIp: null,
              lifecycle: "spot",
              spotRequestId: `sir-${input.boxId}`,
            };
          },
        };

        const layer = buildManagerLayer(f, {
          awsDriver: customAwsDriver,
          config: { pricingMode: "on-demand" },
        });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          const snapFile = NodePath.join(f.tmp, "cfg-od-snap.tar.zst");
          const snapBytes = Buffer.from("safe-snap-bytes", "utf8");
          NodeFS.writeFileSync(snapFile, snapBytes);
          const snapSha = NodeCrypto.createHash("sha256").update(snapBytes).digest("hex");

          // Box 1: stopped spot-first box WITH safe snapshot -> reap retires to hibernated on-demand.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-cfg-od-safe",
              threadId: "t-cfg-od-safe",
              worktreePath: "/t3/worktrees/cfg-od-safe",
              instanceId: "i-sir-cfg-safe",
              privateIp: null,
              pricingMode: "spot-first",
              state: "stopped",
              stoppedAt: nowIso,
              snapshotPath: snapFile,
              snapshotSha256: snapSha,
              snapshotCreatedAt: nowIso,
              sessionMetadataJson: JSON.stringify({
                homeFoldersCopied: true,
                homeFilesListed: true,
              }),
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          // Box 2: stopped spot-first box WITHOUT safe snapshot -> preserves EBS & marks needsOnDemandMigration=true.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-cfg-od-unsafe",
              threadId: "t-cfg-od-unsafe",
              worktreePath: "/t3/worktrees/cfg-od-unsafe",
              instanceId: "i-sir-cfg-unsafe",
              privateIp: null,
              pricingMode: "spot-first",
              state: "stopped",
              stoppedAt: nowIso,
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          const res = yield* mgr.reap({ nowMs: BASE_TIME_MS + 5 * 60_000 });
          expect(res.hibernated).toEqual(["box-cfg-od-safe"]);
          expect(
            f.awsCalls.some(
              (c) =>
                c.op === "terminate" &&
                c.boxId === "box-cfg-od-safe" &&
                c.instanceId === "i-sir-cfg-safe",
            ),
          ).toBe(true);
          const safeAfter = yield* store.getByBoxId("box-cfg-od-safe");
          expect(safeAfter?.state).toBe("hibernated");
          expect(safeAfter?.instanceId).toBeNull();
          expect(safeAfter?.pricingMode).toBe("on-demand");

          const unsafeAfter = yield* store.getByBoxId("box-cfg-od-unsafe");
          expect(unsafeAfter?.state).toBe("stopped");
          expect(unsafeAfter?.instanceId).toBe("i-sir-cfg-unsafe");
          expect(unsafeAfter?.pricingMode).toBe("on-demand");
          expect(
            (
              JSON.parse(
                unsafeAfter?.sessionMetadataJson ?? "{}",
              ) as T4SessionBoxManager.SessionBoxProviderMetadata
            ).needsOnDemandMigration,
          ).toBe(true);
          expect(
            f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-cfg-od-unsafe"),
          ).toBe(false);

          // Box 3: hibernated box with box.pricingMode="spot-first" launches on-demand and persists pricingMode="on-demand".
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-cfg-od-hibernated",
              threadId: "t-cfg-od-hibernated",
              worktreePath: "/t3/worktrees/cfg-od-hibernated",
              instanceId: null,
              privateIp: null,
              pricingMode: "spot-first",
              state: "hibernated",
              hibernatedAt: nowIso,
              snapshotPath: snapFile,
              snapshotSha256: snapSha,
              snapshotCreatedAt: nowIso,
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const wokenHib = yield* mgr.ensureBoxReady("box-cfg-od-hibernated");
          expect(wokenHib.box.state).toBe("running");
          expect(wokenHib.box.pricingMode).toBe("on-demand");
          expect(
            f.awsCalls.some(
              (c) =>
                c.op === "launch" &&
                c.boxId === "box-cfg-od-hibernated" &&
                c.pricingMode === "on-demand",
            ),
          ).toBe(true);
          const hibPersisted = yield* store.getByBoxId("box-cfg-od-hibernated");
          expect(hibPersisted?.pricingMode).toBe("on-demand");

          // Box 4: stopped spot-first persistent-Spot box with safe snapshot wakes by retiring Spot & launching On-Demand.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-cfg-od-stopped-wake",
              threadId: "t-cfg-od-stopped-wake",
              worktreePath: "/t3/worktrees/cfg-od-stopped-wake",
              instanceId: "i-sir-cfg-stopped-wake",
              privateIp: null,
              pricingMode: "spot-first",
              state: "stopped",
              stoppedAt: nowIso,
              snapshotPath: snapFile,
              snapshotSha256: snapSha,
              snapshotCreatedAt: nowIso,
              sessionMetadataJson: JSON.stringify({
                homeFoldersCopied: true,
                homeFilesListed: true,
              }),
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const wokenStopped = yield* mgr.ensureBoxReady("box-cfg-od-stopped-wake");
          expect(wokenStopped.box.state).toBe("running");
          expect(wokenStopped.box.pricingMode).toBe("on-demand");
          expect(wokenStopped.box.instanceId).not.toBe("i-sir-cfg-stopped-wake");
          expect(
            f.awsCalls.some(
              (c) =>
                c.op === "terminate" &&
                c.boxId === "box-cfg-od-stopped-wake" &&
                c.instanceId === "i-sir-cfg-stopped-wake",
            ),
          ).toBe(true);
          expect(
            f.awsCalls.some(
              (c) =>
                c.op === "launch" &&
                c.boxId === "box-cfg-od-stopped-wake" &&
                c.pricingMode === "on-demand",
            ),
          ).toBe(true);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "retries after failed infra delivery with identical deliveryKey, skips snoozed/blocked/stale threads before waking, caps repeated heal failures to 3 per 30m, and preserves local ~/artifacts on reconciled and error-stopped wakes (AI-770)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const aiProxyTokenFile = NodePath.join(f.tmp, "ai-proxy-rev.token");
        NodeFS.writeFileSync(aiProxyTokenFile, "tok-r1\n", { mode: 0o600 });

        // Server-side ~/artifacts/AI-770/server.txt so ordinary clean stop+wake sends artifactsBundleB64.
        const serverArtifact = NodePath.join(f.homeDir, "artifacts", "AI-770", "server.txt");
        NodeFS.mkdirSync(NodePath.dirname(serverArtifact), { recursive: true });
        NodeFS.writeFileSync(serverArtifact, "older-server-copy\n", "utf8");

        const makeAgent = (boxId: string, opts?: { readonly initialBootstrapped?: boolean }) =>
          Effect.acquireRelease(
            Effect.promise(() =>
              startMockSessionAgent({
                boxId,
                client: "usa-rs",
                publicKey: f.pair.publicKey,
                fsRoot: NodePath.join(f.tmp, `agent-${boxId}`),
                initialBootstrapped: opts?.initialBootstrapped ?? true,
              }),
            ),
            (started) => Effect.promise(() => started.close()),
          );

        const agentDeliverRetry = yield* makeAgent("box-del-retry");
        const agentSnooze = yield* makeAgent("box-snooze");
        const agentReconcile = yield* makeAgent("box-rec-art");
        const agentErrStopped = yield* makeAgent("box-err-art");
        let bootstrapFailMode = true;
        const agentFlakyHeal = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-flaky-heal",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-flaky-heal"),
              initialBootstrapped: true,
              onBootstrap: () => {
                if (bootstrapFailMode) {
                  throw new Error("simulated bootstrap failure");
                }
              },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );

        let recDown = true;
        const recPort = Number.parseInt(new URL(agentReconcile.url).port, 10);
        let failFirstRunningStartBootstrap = true;
        const agentRollbackRetry = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-rb-art",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-rb-art"),
              initialBootstrapped: true,
              onBootstrap: () => {
                if (failFirstRunningStartBootstrap) {
                  failFirstRunningStartBootstrap = false;
                  throw new Error("transient bootstrap failure on attempt 1");
                }
              },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentProv = yield* makeAgent("box-prov-art");
        let rbDown = true;
        const rbPort = Number.parseInt(new URL(agentRollbackRetry.url).port, 10);
        const relay = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockRelayConnectProxy({
              onConnect: (req) => {
                const targetHost = (req.url ?? "").split(":")[0] ?? "";
                if (targetHost === "172.31.30.1") {
                  return recDown
                    ? { rejectStatusLine: "HTTP/1.1 502 Bad Gateway" }
                    : { targetHost: "127.0.0.1", targetPort: recPort };
                }
                if (targetHost === "172.31.30.3") {
                  return rbDown
                    ? { rejectStatusLine: "HTTP/1.1 502 Bad Gateway" }
                    : { targetHost: "127.0.0.1", targetPort: rbPort };
                }
                return { rejectStatusLine: "HTTP/1.1 502 Bad Gateway" };
              },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );

        const agentByBox = new Map<string, StartedMockSessionAgent>([
          ["box-del-retry", agentDeliverRetry],
          ["box-snooze", agentSnooze],
          ["box-rec-art", agentReconcile],
          ["box-err-art", agentErrStopped],
          ["box-flaky-heal", agentFlakyHeal],
          ["box-rb-art", agentRollbackRetry],
          ["box-prov-art", agentProv],
        ]);
        let launchSeq = 0;
        const customAwsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          ...f.awsDriver,
          launch: async (input) => {
            launchSeq += 1;
            f.awsCalls.push({ op: "launch", boxId: input.boxId, pricingMode: input.pricingMode });
            return {
              instanceId: `i-flaky-${launchSeq}`,
              privateIp: "172.31.30.9",
              az: "us-west-2a",
              instanceType: "r8i.large",
              directEndpoint: agentByBox.get(input.boxId)?.url ?? null,
            };
          },
          start: async (input) => {
            f.awsCalls.push({ op: "start", boxId: input.boxId, instanceId: input.instanceId });
            if (input.boxId === "box-rec-art") {
              recDown = false;
              return { instanceId: input.instanceId, privateIp: "172.31.30.1" };
            }
            if (input.boxId === "box-rb-art") {
              rbDown = false;
              return { instanceId: input.instanceId, privateIp: "172.31.30.3" };
            }
            return {
              instanceId: input.instanceId,
              privateIp: "172.31.30.2",
              directEndpoint: agentByBox.get(input.boxId)?.url ?? null,
            };
          },
          stop: async (input) => {
            f.awsCalls.push({ op: "stop", boxId: input.boxId, instanceId: input.instanceId });
            if (input.boxId === "box-rb-art") {
              rbDown = true;
            }
          },
          describe: async (input) => {
            f.awsCalls.push({ op: "describe", boxId: input.boxId, instanceId: input.instanceId });
            if (input.instanceId === "i-rec-art") {
              return { state: recDown ? "stopped" : "running", privateIp: "172.31.30.1" };
            }
            if (input.instanceId === "i-rb-art") {
              return { state: rbDown ? "stopped" : "running", privateIp: "172.31.30.3" };
            }
            if (input.instanceId === "i-err-art") {
              return { state: "stopped", privateIp: "172.31.30.2" };
            }
            if (input.instanceId === "i-prov-art") {
              return { state: "running", privateIp: "172.31.30.4" };
            }
            return { state: "running", privateIp: "172.31.30.9" };
          },
        };

        const layer = buildManagerLayer(f, {
          awsDriver: customAwsDriver,
          config: { relayProxyUrl: relay.url },
          env: { T4_AI_PROXY_TOKEN_FILE: aiProxyTokenFile },
        });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          // First pass while no box is running: tok-r1 goes to nobody, so part 4 counts only tok-r2's failures.
          expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(0);

          const snapFile = NodePath.join(f.tmp, "flaky-snap.tar.zst");
          const snapData = Buffer.from("flaky-snap-payload", "utf8");
          NodeFS.writeFileSync(snapFile, snapData);
          const snapSha = NodeCrypto.createHash("sha256").update(snapData).digest("hex");

          const makeShell = (
            id: string,
            overrides: Partial<T4SessionBoxManager.SessionBoxInfraFailureThreadShell> = {},
          ): T4SessionBoxManager.SessionBoxInfraFailureThreadShell => ({
            id: id as T4SessionBoxManager.SessionBoxInfraFailureThreadShell["id"],
            projectId:
              "p-usa-rs" as T4SessionBoxManager.SessionBoxInfraFailureThreadShell["projectId"],
            status: "failed",
            activeRunId: null,
            latestRunId:
              `run-${id}-1` as T4SessionBoxManager.SessionBoxInfraFailureThreadShell["latestRunId"],
            deletedAt: null,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            snoozedUntil: null,
            pendingRuntimeRequest: null,
            latestRunCompletedAt: DateTime.makeUnsafe(BASE_TIME_MS - 20_000),
            latestRunStopRequested: false,
            lastError: "Relay CONNECT rejected with 'HTTP/1.1 502 Bad Gateway'",
            lastErrorClass: null,
            updatedAt: DateTime.makeUnsafe(BASE_TIME_MS - 20_000),
            ...overrides,
          });

          // 1. Failed delivery retry: 1st deliver throws, retry after 45s succeeds with identical deliveryKey!
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-del-retry",
              threadId: "t-del-retry",
              worktreePath: "/t3/worktrees/del-retry",
              branch: "fix/ai-770",
              instanceId: "i-del-retry",
              privateIp: "172.31.30.10",
              directEndpoint: agentDeliverRetry.url,
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          // 2. Snoozed, blocking-request, and >24h stale threads (must skip BEFORE waking!).
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-snooze",
              threadId: "t-snooze",
              worktreePath: "/t3/worktrees/snooze",
              branch: "fix/ai-770",
              instanceId: "i-snooze",
              privateIp: "172.31.30.11",
              directEndpoint: agentSnooze.url,
              attachedThreadsJson: JSON.stringify(["t-blocked", "t-stale"]),
              state: "stopped",
              stoppedAt: nowIso,
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          // 3. Flaky heal box (state=error, instanceId=null, snapshotPath set) whose bootstrap fails.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-flaky-heal",
              threadId: "t-flaky-heal",
              worktreePath: "/t3/worktrees/flaky-heal",
              branch: "fix/ai-770",
              instanceId: null,
              privateIp: null,
              directEndpoint: null,
              snapshotPath: snapFile,
              snapshotSha256: snapSha,
              snapshotCreatedAt: nowIso,
              state: "error",
              error: "previous failure",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          const shells = new Map<string, T4SessionBoxManager.SessionBoxInfraFailureThreadShell>([
            ["t-del-retry", makeShell("t-del-retry")],
            [
              "t-snooze",
              makeShell("t-snooze", {
                snoozedUntil: DateTime.makeUnsafe(BASE_TIME_MS + 11 * 60_000),
              }),
            ],
            [
              "t-blocked",
              makeShell("t-blocked", {
                pendingRuntimeRequest: {
                  id: "req-1" as NonNullable<
                    T4SessionBoxManager.SessionBoxInfraFailureThreadShell["pendingRuntimeRequest"]
                  >["id"],
                  kind: "permission",
                  createdAt: DateTime.makeUnsafe(BASE_TIME_MS - 20_000),
                  blocking: true,
                },
              }),
            ],
            [
              "t-stale",
              makeShell("t-stale", {
                latestRunCompletedAt: DateTime.makeUnsafe(BASE_TIME_MS - 25 * 60 * 60_000),
                updatedAt: DateTime.makeUnsafe(BASE_TIME_MS - 25 * 60 * 60_000),
              }),
            ],
            ["t-flaky-heal", makeShell("t-flaky-heal")],
          ]);

          let failFirstDelivery = true;
          const deliveryAttempts: Array<{
            readonly threadId: string;
            readonly deliveryKey: string;
          }> = [];
          const runSweep = (nowMs: number) =>
            mgr.sweepSessionBoxInfraFailures({
              nowMs,
              findFailedThreads: failedAmong(shells),
              getThreadShell: (tid) => Effect.succeed(shells.get(tid) ?? null),
              deliver: (input) =>
                Effect.gen(function* () {
                  deliveryAttempts.push({
                    threadId: input.target.id,
                    deliveryKey: input.deliveryKey,
                  });
                  if (input.target.id === "t-del-retry" && failFirstDelivery) {
                    failFirstDelivery = false;
                    return yield* new T4SessionBoxManager.T4SessionBoxError({
                      operation: "infra-recovery-deliver",
                      threadId: input.target.id,
                      reason: "transient delivery failure",
                    });
                  }
                }),
            });

          // Tick 0 (BASE_TIME_MS):
          // - t-del-retry fails delivery, clears lastRunId so it is NOT stranded.
          // - t-snooze, t-blocked, t-stale all skipped BEFORE waking box-snooze.
          // - t-flaky-heal fails heal (attempt 1 of 3).
          const s0 = yield* runSweep(BASE_TIME_MS);
          expect(s0.failed).toContainEqual({ threadId: "t-del-retry", reason: "deliver_failed" });
          expect(s0.failed).toContainEqual(expect.objectContaining({ threadId: "t-flaky-heal" }));
          expect(s0.skipped).toContainEqual({ threadId: "t-snooze", reason: "snoozed" });
          expect(s0.skipped).toContainEqual({
            threadId: "t-blocked",
            reason: "blocking_runtime_request",
          });
          expect(s0.skipped).toContainEqual({ threadId: "t-stale", reason: "failure_too_old" });
          expect(f.awsCalls.filter((c) => c.boxId === "box-snooze")).toHaveLength(0);

          const delMetaAfterFail = JSON.parse(
            (yield* store.getByBoxId("box-del-retry"))?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(delMetaAfterFail.boxInfraRecovery?.["t-del-retry"]?.attempts).toBe(1);
          expect(delMetaAfterFail.boxInfraRecovery?.["t-del-retry"]?.lastRunId).toBeNull();

          // +30s (< 45s backoff since previous attempt): t-del-retry backed off.
          const s30 = yield* runSweep(BASE_TIME_MS + 30_000);
          expect(s30.skipped).toContainEqual({ threadId: "t-del-retry", reason: "backoff" });
          expect(deliveryAttempts.filter((d) => d.threadId === "t-del-retry")).toHaveLength(1);

          // +45s: t-del-retry retries with IDENTICAL deliveryKey and succeeds!
          const s45 = yield* runSweep(BASE_TIME_MS + 45_000);
          expect(s45.recovered).toContain("t-del-retry");
          const delForRetry = deliveryAttempts.filter((d) => d.threadId === "t-del-retry");
          expect(delForRetry).toHaveLength(2);
          expect(delForRetry[0]?.deliveryKey).toBe(delForRetry[1]?.deliveryKey);

          // Subsequent sweep deduplicates t-del-retry permanently for that run.
          const s60 = yield* runSweep(BASE_TIME_MS + 60_000);
          expect(s60.skipped).toContainEqual({
            threadId: "t-del-retry",
            reason: "already_retried_run",
          });

          // Run 20 sweeps across 10 minutes: t-flaky-heal MUST be capped at 3 EC2 launches (NOT 20!).
          for (let step = 3; step <= 20; step += 1) {
            yield* runSweep(BASE_TIME_MS + step * 30_000);
          }
          expect(
            f.awsCalls.filter((c) => c.op === "launch" && c.boxId === "box-flaky-heal"),
          ).toHaveLength(3);
          expect(
            f.awsCalls.filter((c) => c.op === "terminate" && c.boxId === "box-flaky-heal"),
          ).toHaveLength(3);
          const flakyMeta = JSON.parse(
            (yield* store.getByBoxId("box-flaky-heal"))?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(flakyMeta.boxInfraRecovery?.["t-flaky-heal"]?.attempts).toBe(3);
          expect(flakyMeta.boxInfraRecovery?.["t-flaky-heal"]?.lastRunId).toBeNull();

          // Still zero AWS calls for box-snooze across the entire 10-minute snooze window.
          expect(f.awsCalls.filter((c) => c.boxId === "box-snooze")).toHaveLength(0);

          // Once snooze expires (+11m1s), t-snooze wakes box-snooze and recovers cleanly!
          const afterSnooze = yield* runSweep(BASE_TIME_MS + 11 * 60_000 + 1_000);
          expect(afterSnooze.recovered).toContain("t-snooze");
          expect(f.awsCalls.some((c) => c.op === "start" && c.boxId === "box-snooze")).toBe(true);

          // Once bootstrap heals AND 30m window expires, t-flaky-heal recovers cleanly!
          bootstrapFailMode = false;
          const afterWindow = yield* runSweep(BASE_TIME_MS + 31 * 60_000);
          expect(afterWindow.recovered).toContain("t-flaky-heal");

          // 4. Reconciling running -> stopped preserves local ~/artifacts on wake (omits artifactsBundleB64),
          //    clears the marker after wake, and subsequent clean stop + wake DOES send artifactsBundleB64.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-rec-art",
              threadId: "t-rec-art",
              worktreePath: "/t3/worktrees/rec-art",
              branch: "fix/ai-770",
              instanceId: "i-rec-art",
              privateIp: "172.31.30.1",
              directEndpoint: null,
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          NodeFS.writeFileSync(aiProxyTokenFile, "tok-r2\n", { mode: 0o600 });
          yield* mgr.pollCredentialChangesAndBroadcast();
          yield* TestClock.adjust("15 seconds");
          yield* mgr.pollCredentialChangesAndBroadcast();

          const reconciled = yield* store.getByBoxId("box-rec-art");
          expect(reconciled?.state).toBe("stopped");
          const recMeta = JSON.parse(
            reconciled?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(recMeta.preserveLocalArtifactsOnNextWake).toBe(true);

          const wokenAfterRec = yield* mgr.ensureBoxReady("box-rec-art");
          expect(wokenAfterRec.box.state).toBe("running");
          expect(agentReconcile.state.bootstraps).toHaveLength(1);
          expect(agentReconcile.state.bootstraps[0]?.artifactsBundleB64).toBeUndefined();
          const recMetaAfterWake = JSON.parse(
            wokenAfterRec.box.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(recMetaAfterWake.preserveLocalArtifactsOnNextWake).toBeUndefined();

          // Subsequent clean stop + wake DOES send artifactsBundleB64 as expected.
          expect(yield* mgr.stopBox("box-rec-art")).toEqual({ ok: true });
          yield* mgr.ensureBoxReady("box-rec-art");
          expect(agentReconcile.state.bootstraps).toHaveLength(2);
          expect(agentReconcile.state.bootstraps[1]?.artifactsBundleB64).toBeTruthy();

          // 5. Recovering an error-state box whose EC2 is stopped also omits artifactsBundleB64.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-err-art",
              threadId: "t-err-art",
              worktreePath: "/t3/worktrees/err-art",
              branch: "fix/ai-770",
              instanceId: "i-err-art",
              privateIp: null,
              directEndpoint: null,
              state: "error",
              error: "unexpected ec2 error",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const wokenErrArt = yield* mgr.ensureBoxReady("box-err-art");
          expect(wokenErrArt.box.state).toBe("running");
          expect(agentErrStopped.state.bootstraps).toHaveLength(1);
          expect(agentErrStopped.state.bootstraps[0]?.artifactsBundleB64).toBeUndefined();

          // 6. Rolled-back wake on running-box-with-stopped-EC2 persists preserveLocalArtifactsOnNextWake
          //    so the sweep's automatic retry ALSO omits artifactsBundleB64 (no clobber on retry!).
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-rb-art",
              threadId: "t-rb-art",
              worktreePath: "/t3/worktrees/rb-art",
              branch: "fix/ai-770",
              instanceId: "i-rb-art",
              privateIp: "172.31.30.3",
              directEndpoint: null,
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const rbShell = makeShell("t-rb-art");
          const rbSweep1 = yield* mgr.sweepSessionBoxInfraFailures({
            nowMs: BASE_TIME_MS,
            findFailedThreads: failedAmong(new Map([["t-rb-art", rbShell]])),
            getThreadShell: (tid) => Effect.succeed(tid === "t-rb-art" ? rbShell : null),
            deliver: () => Effect.void,
          });
          expect(rbSweep1.failed).toEqual([expect.objectContaining({ threadId: "t-rb-art" })]);
          const rbAfterRollback = yield* store.getByBoxId("box-rb-art");
          expect(rbAfterRollback?.state).toBe("stopped");
          const rbMetaAfterRollback = JSON.parse(
            rbAfterRollback?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(rbMetaAfterRollback.preserveLocalArtifactsOnNextWake).toBe(true);

          // Automatic retry after 45s backoff succeeds and STILL omits artifactsBundleB64!
          const rbSweep2 = yield* mgr.sweepSessionBoxInfraFailures({
            nowMs: BASE_TIME_MS + 45_000,
            findFailedThreads: failedAmong(new Map([["t-rb-art", rbShell]])),
            getThreadShell: (tid) => Effect.succeed(tid === "t-rb-art" ? rbShell : null),
            deliver: () => Effect.void,
          });
          expect(rbSweep2.recovered).toEqual(["t-rb-art"]);
          expect(agentRollbackRetry.state.bootstraps).toHaveLength(2);
          expect(agentRollbackRetry.state.bootstraps[0]?.artifactsBundleB64).toBeUndefined();
          expect(agentRollbackRetry.state.bootstraps[1]?.artifactsBundleB64).toBeUndefined();
          const rbAfterRetry = yield* store.getByBoxId("box-rb-art");
          expect(
            (
              JSON.parse(
                rbAfterRetry?.sessionMetadataJson ?? "{}",
              ) as T4SessionBoxManager.SessionBoxProviderMetadata
            ).preserveLocalArtifactsOnNextWake,
          ).toBeUndefined();

          // 7. Resuming from provisioning after a mid-wake crash also honors preserveLocalArtifactsOnNextWake!
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-prov-art",
              threadId: "t-prov-art",
              worktreePath: "/t3/worktrees/prov-art",
              branch: "fix/ai-770",
              instanceId: "i-prov-art",
              privateIp: "172.31.30.4",
              directEndpoint: agentProv.url,
              state: "provisioning",
              sessionMetadataJson: JSON.stringify({
                provider: "claude",
                preserveLocalArtifactsOnNextWake: true,
              }),
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const wokenProv = yield* mgr.ensureBoxReady("box-prov-art");
          expect(wokenProv.box.state).toBe("running");
          expect(agentProv.state.bootstraps).toHaveLength(1);
          expect(agentProv.state.bootstraps[0]?.artifactsBundleB64).toBeUndefined();
          expect(
            (
              JSON.parse(
                wokenProv.box.sessionMetadataJson ?? "{}",
              ) as T4SessionBoxManager.SessionBoxProviderMetadata
            ).preserveLocalArtifactsOnNextWake,
          ).toBeUndefined();
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "private-sync enforces 0700 dirs, 0600/0700 modes, path/symlink/size/sha filters, and allows non-credential working names (AI-807)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const layer = buildManagerLayer(f);

        yield* Effect.gen(function* () {
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const privateRoot = NodePath.join(f.homeDir, "private");
          // Pre-create ~/private with overly wide 0755 to confirm sync tightens it to 0700.
          NodeFS.mkdirSync(privateRoot, { recursive: true, mode: 0o755 });
          NodeFS.chmodSync(privateRoot, 0o755);

          const shaOf = (buf: Buffer) => NodeCrypto.createHash("sha256").update(buf).digest("hex");
          const allowedFiles = [
            {
              rel: "AI-807/tokens.json",
              mode: 0o644,
              expectedMode: 0o600,
              mtimeMs: 1_700_000_001_000,
            },
            {
              rel: "AI-807/credits.json",
              mode: 0o600,
              expectedMode: 0o600,
              mtimeMs: 1_700_000_002_000,
            },
            {
              rel: "AI-807/write.json",
              mode: null,
              expectedMode: 0o600,
              mtimeMs: 1_700_000_003_000,
            },
            { rel: "AI-807/units.jsonl", mode: undefined, expectedMode: 0o600, mtimeMs: null },
            {
              rel: "AI-807/old.json",
              mode: 0o666,
              expectedMode: 0o600,
              mtimeMs: 1_700_000_004_000,
            },
            {
              rel: "AI-807/sub/after_check.py",
              mode: 0o644,
              expectedMode: 0o600,
              mtimeMs: 1_700_000_005_000,
            },
            {
              rel: "AI-807/winco_apply.sh",
              mode: 0o755,
              expectedMode: 0o700,
              mtimeMs: 1_700_000_006_000,
            },
          ] as const;

          for (const item of allowedFiles) {
            const bytes = Buffer.from(`content:${item.rel}\n`, "utf8");
            const res = yield* sendPrivate(mgr, {
              boxId: "box-priv-sync",
              relPath: item.rel,
              sha256: shaOf(bytes),
              contentB64: bytes.toString("base64"),
              ...(item.mode !== undefined ? { mode: item.mode } : {}),
              ...(item.mtimeMs !== undefined ? { mtimeMs: item.mtimeMs } : {}),
            });
            expect(res.ok).toBe(true);
            expect(res.size).toBe(bytes.byteLength);
            const st = NodeFS.lstatSync(res.path);
            expect(st.mode & 0o777).toBe(item.expectedMode);
            if (item.mtimeMs !== null) {
              expect(Math.abs(st.mtimeMs - item.mtimeMs)).toBeLessThan(1_000);
            }
          }

          expect(NodeFS.lstatSync(privateRoot).mode & 0o777).toBe(0o700);
          expect(NodeFS.lstatSync(NodePath.join(privateRoot, "AI-807")).mode & 0o777).toBe(0o700);
          expect(NodeFS.lstatSync(NodePath.join(privateRoot, "AI-807", "sub")).mode & 0o777).toBe(
            0o700,
          );

          // Identical SHA-256 sync tightens wider permissions without rewriting content.
          const tokensPath = NodePath.join(privateRoot, "AI-807", "tokens.json");
          const tokensBytes = NodeFS.readFileSync(tokensPath);
          NodeFS.chmodSync(tokensPath, 0o644);
          const beforeIno = NodeFS.lstatSync(tokensPath).ino;
          const sameRes = yield* sendPrivate(mgr, {
            boxId: "box-priv-sync",
            relPath: "AI-807/tokens.json",
            sha256: shaOf(tokensBytes),
            contentB64: tokensBytes.toString("base64"),
            mode: 0o600,
          });
          expect(sameRes.ok).toBe(true);
          expect(NodeFS.lstatSync(tokensPath).ino).toBe(beforeIno);
          expect(NodeFS.lstatSync(tokensPath).mode & 0o777).toBe(0o600);

          // Exact 32 MiB succeeds; 32 MiB + 1 fails with private-sync-too-large (413).
          const exact32 = Buffer.alloc(32 * 1024 * 1024, 0x42);
          const exactRes = yield* sendPrivate(mgr, {
            boxId: "box-priv-sync",
            relPath: "AI-807/exact-32m.bin",
            sha256: shaOf(exact32),
            contentB64: exact32.toString("base64"),
          });
          expect(exactRes.size).toBe(32 * 1024 * 1024);
          NodeFS.unlinkSync(exactRes.path);

          const over32 = Buffer.alloc(32 * 1024 * 1024 + 1, 0x43);
          const overErr = yield* Effect.result(
            sendPrivate(mgr, {
              boxId: "box-priv-sync",
              relPath: "AI-807/over-32m.bin",
              sha256: shaOf(over32),
              contentB64: over32.toString("base64"),
            }),
          );
          expect(overErr._tag).toBe("Failure");
          if (overErr._tag === "Failure") {
            expect(overErr.failure).toEqual({ status: 413, operation: "private-sync-too-large" });
          }

          // SHA-256 mismatch -> private-sync (400).
          const sample = Buffer.from("hello", "utf8");
          const shaErr = yield* Effect.result(
            sendPrivate(mgr, {
              boxId: "box-priv-sync",
              relPath: "AI-807/good.json",
              sha256: "0".repeat(64),
              contentB64: sample.toString("base64"),
            }),
          );
          expect(shaErr._tag).toBe("Failure");
          if (shaErr._tag === "Failure") expect(shaErr.failure.operation).toBe("private-sync");

          // Reject forbidden basenames, excluded dir segments, dotfiles, and traversal.
          const rejectedPaths = [
            ".env",
            "AI-807/.env",
            "AI-807/prod.env",
            "AI-807/env.local",
            "AI-807/cert.pem",
            "AI-807/server.key",
            "AI-807/vault.p12",
            "AI-807/id_rsa",
            "AI-807/id_ed25519",
            "AI-807/my_private_key.txt",
            "AI-807/secrets/x.json",
            "AI-807/ Credentials /x.json",
            "AI-807/plaud/transcript.json",
            "AI-807/node_modules/pkg/index.js",
            "AI-807/.git/config",
            "AI-807/.venv/bin/python",
            "AI-807/__pycache__/mod.pyc",
            "AI-807/.ssh/config",
            "AI-807/ .hidden/file.txt",
            "../escape.txt",
            "AI-807/../escape.txt",
            "/abs/file.txt",
            "AI-807//empty.txt",
            "AI-807/./dot.txt",
            "AI-807\\win.txt",
            "AI-807/bad\nname.txt",
          ];
          for (const badRel of rejectedPaths) {
            const err = yield* Effect.result(
              sendPrivate(mgr, {
                boxId: "box-priv-sync",
                relPath: badRel,
                sha256: shaOf(sample),
                contentB64: sample.toString("base64"),
              }),
            );
            expect(err._tag, `expected reject for '${badRel}'`).toBe("Failure");
            if (err._tag === "Failure") {
              expect(err.failure.operation, `expected private-sync for '${badRel}'`).toBe(
                "private-sync",
              );
            }
          }

          // Reject symlink parent and symlink destination (400).
          const outsideDir = NodePath.join(f.tmp, "outside-priv");
          NodeFS.mkdirSync(outsideDir, { recursive: true });
          NodeFS.symlinkSync(outsideDir, NodePath.join(privateRoot, "sym-issue"));
          const symParentErr = yield* Effect.result(
            sendPrivate(mgr, {
              boxId: "box-priv-sync",
              relPath: "sym-issue/write.json",
              sha256: shaOf(sample),
              contentB64: sample.toString("base64"),
            }),
          );
          expect(symParentErr._tag).toBe("Failure");
          if (symParentErr._tag === "Failure") {
            expect(symParentErr.failure.operation).toBe("private-sync");
          }

          const outsideFile = NodePath.join(outsideDir, "target.json");
          NodeFS.writeFileSync(outsideFile, "outside", "utf8");
          NodeFS.symlinkSync(outsideFile, NodePath.join(privateRoot, "AI-807", "sym-dest.json"));
          const symDestErr = yield* Effect.result(
            sendPrivate(mgr, {
              boxId: "box-priv-sync",
              relPath: "AI-807/sym-dest.json",
              sha256: shaOf(sample),
              contentB64: sample.toString("base64"),
            }),
          );
          expect(symDestErr._tag).toBe("Failure");
          if (symDestErr._tag === "Failure") {
            expect(symDestErr.failure.operation).toBe("private-sync");
          }

          // Non-directory parent collision -> private-sync-write (500).
          NodeFS.writeFileSync(NodePath.join(privateRoot, "blocked-parent"), "file", "utf8");
          const writeErr = yield* Effect.result(
            sendPrivate(mgr, {
              boxId: "box-priv-sync",
              relPath: "blocked-parent/write.json",
              sha256: shaOf(sample),
              contentB64: sample.toString("base64"),
            }),
          );
          expect(writeErr._tag).toBe("Failure");
          if (writeErr._tag === "Failure") {
            expect(writeErr.failure.operation).toBe("private-sync-write");
          }
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "collectPrivateBundleB64 hydrates linked issues, dual-case dirs, root <ISSUE>-* files, respects dynamic headroom and smallest-first fallback, and omits when includeArtifactsBundle=false (AI-807)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );

        const listTarEntries = (bundleB64: string): Array<string> => {
          const archive = Buffer.from(bundleB64, "base64");
          let res = NodeChildProcess.spawnSync("tar", ["--zstd", "-tf", "-"], {
            input: archive,
            encoding: "utf8",
          });
          if (res.status !== 0) {
            res = NodeChildProcess.spawnSync("tar", ["-tzf", "-"], {
              input: archive,
              encoding: "utf8",
            });
          }
          expect(res.status).toBe(0);
          return res.stdout
            .split("\n")
            .map((line) => line.trim())
            .filter(Boolean)
            .toSorted();
        };

        const privRoot = NodePath.join(f.homeDir, "private");
        const writePriv = (rel: string, data: Buffer | string, mode = 0o600) => {
          const full = NodePath.join(privRoot, rel);
          NodeFS.mkdirSync(NodePath.dirname(full), { recursive: true, mode: 0o700 });
          NodeFS.writeFileSync(full, data, { mode });
          NodeFS.chmodSync(full, mode);
        };

        // Linked issue AI-805 + branch issue AI-807 (dual-case dirs + root files) + excluded & unrelated files.
        writePriv("AI-805/winco_apply.sh", "#!/bin/sh\necho ok\n", 0o700);
        writePriv("AI-807/tokens.json", '{"ok":true}\n');
        writePriv("AI-807/credits.json", '{"n":1}\n');
        writePriv("AI-807/.env", "SECRET=1\n");
        writePriv("AI-807/secrets/leak.json", "leak\n");
        writePriv("AI-807/plaud/rec.json", "plaud\n");
        writePriv("ai-807/old.json", '{"legacy":true}\n');
        writePriv("AI-807-rollback.json", '{"step":1}\n');
        writePriv("ai-807.units.jsonl", '{"u":1}\n');
        writePriv("AI-807-bad.pem", "PEM\n");
        writePriv("AI-8070-other.json", "other-issue\n");
        writePriv("AI-999/unrelated.json", "nope\n");
        NodeFS.symlinkSync(
          NodePath.join(privRoot, "AI-999", "unrelated.json"),
          NodePath.join(privRoot, "AI-807", "link.json"),
        );

        const agentMain = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-priv-bundle-1",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "priv-bundle-1"),
            }),
          ),
          (a) => Effect.promise(() => a.close()),
        );
        const agentOverflow = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-priv-overflow",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "priv-overflow"),
            }),
          ),
          (a) => Effect.promise(() => a.close()),
        );
        const agentHeadroom = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-priv-headroom",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "priv-headroom"),
            }),
          ),
          (a) => Effect.promise(() => a.close()),
        );
        const agentPreserve = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-priv-preserve",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "priv-preserve"),
            }),
          ),
          (a) => Effect.promise(() => a.close()),
        );

        f.agentByBoxId.set("box-priv-bundle-1", agentMain);
        f.agentByBoxId.set("box-priv-overflow", agentOverflow);
        f.agentByBoxId.set("box-priv-headroom", agentHeadroom);
        f.agentByBoxId.set("box-priv-preserve", agentPreserve);

        const cfgMain: SessionBoxConfig = { ...f.baseConfig, previewProxyUrl: null };
        const sharedStores = Layer.mergeAll(
          T4SessionBoxStore.layerWithOptions({ activeIndexPath: cfgMain.activeIndexPath }),
          T4Store.layer.pipe(
            Layer.provide(Layer.mergeAll(PlatformNodeServices.layer, PlatformNodeCrypto.layer)),
          ),
        ).pipe(Layer.provide(T4Sql.layerMemory));
        const layerMain = T4SessionBoxManager.layerWithOptions({
          config: () => cfgMain,
          env: {
            T4_SECRETS_DIR: NodePath.join(f.tmp, "missing-secrets"),
            T4_CLIENT_DIR: NodePath.join(f.tmp, "missing-client"),
            T4_DEFAULTS_DIR: NodePath.join(f.tmp, "missing-defaults"),
          },
          awsDriver: f.awsDriver,
          previewProxyDriver: f.previewProxyDriver,
          homeDir: f.homeDir,
          healthPollIntervalMs: 25,
          healthTimeoutMs: 5_000,
          slotPollIntervalMs: 25,
          slotWaitTimeoutMs: 2_000,
        }).pipe(Layer.provideMerge(sharedStores));
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const t4Store = yield* T4Store.T4Store;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

          yield* t4Store.linkIssue({
            threadId: "t-priv-bundle-1",
            provider: "linear",
            identifier: "AI-805",
            url: null,
            title: "Linked issue",
            linkedAt: nowIso,
          });
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-priv-bundle-1",
              threadId: "t-priv-bundle-1",
              worktreePath: "/t3/worktrees/ai-807-work",
              branch: "feat/ai-807-private",
              state: "hibernated",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* mgr.ensureBoxReady("box-priv-bundle-1");
          const boot = agentMain.state.bootstraps[0];
          expect(boot?.privateBundleB64).toBeDefined();
          expect(listTarEntries(boot!.privateBundleB64!)).toEqual([
            "AI-805/winco_apply.sh",
            "AI-807-rollback.json",
            "AI-807/credits.json",
            "AI-807/tokens.json",
            "ai-807.units.jsonl",
            "ai-807/old.json",
          ]);
          // Mock agent unpacked bundle into /home/max/private with strict modes.
          const unpackedScript = NodePath.join(
            agentMain.state.fsRoot,
            "home",
            "max",
            "private",
            "AI-805",
            "winco_apply.sh",
          );
          expect(NodeFS.readFileSync(unpackedScript, "utf8")).toContain("echo ok");
          expect(NodeFS.lstatSync(unpackedScript).mode & 0o777).toBe(0o700);

          // preserveLocalArtifactsOnNextWake=true omits privateBundleB64 (no clobber of unsent edits!).
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-priv-preserve",
              threadId: "t-priv-preserve",
              worktreePath: "/t3/worktrees/ai-807-preserve",
              branch: "feat/ai-807-private",
              instanceId: "i-priv-preserve",
              privateIp: "172.31.10.88",
              directEndpoint: agentPreserve.url,
              state: "stopped",
              stoppedAt: nowIso,
              sessionMetadataJson: JSON.stringify({ preserveLocalArtifactsOnNextWake: true }),
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* mgr.ensureBoxReady("box-priv-preserve");
          expect(agentPreserve.state.bootstraps[0]?.privateBundleB64).toBeUndefined();
          expect(agentPreserve.state.bootstraps[0]?.artifactsBundleB64).toBeUndefined();
        }).pipe(Effect.provide(layerMain));

        // Smallest-first overflow fallback inside an oversized single issue folder.
        writePriv("AI-808/small-a.json", '{"a":1}\n');
        writePriv("AI-808/small-b.json", '{"b":2}\n');
        writePriv("AI-808/huge-random.bin", NodeCrypto.randomBytes(64 * 1024));
        const layerOverflow = buildManagerLayer(f, { maxPrivateBundleBytes: 8 * 1024 });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-priv-overflow",
              threadId: "t-priv-overflow",
              worktreePath: "/t3/worktrees/ai-808",
              branch: "feat/ai-808",
              state: "hibernated",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* mgr.ensureBoxReady("box-priv-overflow");
          const boot = agentOverflow.state.bootstraps[0];
          expect(boot?.privateBundleB64).toBeDefined();
          expect(listTarEntries(boot!.privateBundleB64!)).toEqual([
            "AI-808/small-a.json",
            "AI-808/small-b.json",
          ]);
          // The file that did not fit follows after bootstrap, with its time and owner-only mode (AI-818).
          const sent = NodePath.join(privRoot, "AI-808", "huge-random.bin");
          const arrived = NodePath.join(
            agentOverflow.state.fsRoot,
            "home/max/private/AI-808/huge-random.bin",
          );
          expect(NodeFS.readFileSync(arrived).equals(NodeFS.readFileSync(sent))).toBe(true);
          expect(NodeFS.statSync(arrived).mode & 0o777).toBe(0o600);
          expect(
            Math.abs(NodeFS.statSync(arrived).mtimeMs - NodeFS.statSync(sent).mtimeMs),
          ).toBeLessThan(1_001);
          expect(
            NodeFS.readdirSync(NodePath.join(agentOverflow.state.fsRoot, "home/max/private")),
          ).toEqual(["AI-808"]);
        }).pipe(Effect.provide(layerOverflow));

        // Dynamic headroom below maxBootstrapBodyBytes - 16 MiB reserve trims/omits privateBundleB64.
        const snapPath = NodePath.join(f.snapshotDir, "box-priv-headroom.tar.zst");
        NodeFS.mkdirSync(f.snapshotDir, { recursive: true });
        const snapBytes = Buffer.alloc(120 * 1024, 0x55);
        NodeFS.writeFileSync(snapPath, snapBytes);
        const snapSha = NodeCrypto.createHash("sha256").update(snapBytes).digest("hex");
        const snapB64Len = snapBytes.toString("base64").length;
        // Leave only 4 KiB above reserve after snapshotB64 so 64 KiB random file is trimmed while tiny JSONs fit.
        const tightMaxBootstrapBytes = 16 * 1024 * 1024 + snapB64Len + 4 * 1024;
        const layerHeadroom = buildManagerLayer(f, {
          maxPrivateBundleBytes: 25 * 1024 * 1024,
          maxBootstrapBodyBytes: tightMaxBootstrapBytes,
        });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-priv-headroom",
              threadId: "t-priv-headroom",
              worktreePath: "/t3/worktrees/ai-808-headroom",
              branch: "feat/ai-808",
              state: "hibernated",
              snapshotPath: snapPath,
              snapshotSha256: snapSha,
              snapshotCreatedAt: nowIso,
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* mgr.ensureBoxReady("box-priv-headroom");
          const boot = agentHeadroom.state.bootstraps[0];
          expect(boot?.privateBundleB64).toBeDefined();
          expect(
            (boot!.snapshotB64?.length ?? 0) +
              (boot!.artifactsBundleB64?.length ?? 0) +
              (boot!.defaultsBundleB64?.length ?? 0) +
              (boot!.clientBundleB64?.length ?? 0) +
              boot!.privateBundleB64!.length +
              16 * 1024 * 1024,
          ).toBeLessThan(tightMaxBootstrapBytes);
          expect(listTarEntries(boot!.privateBundleB64!)).toEqual([
            "AI-808/small-a.json",
            "AI-808/small-b.json",
          ]);
        }).pipe(Effect.provide(layerHeadroom));
      }),
  );

  it.effect(
    "enforces fail-closed ~/private pull across pre-bake stop, stopped wake-and-pull, concurrent reap guard, wake flag clear, oversized skip, spot_reclaim, and forced terminate (AI-807)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );

        const startAgent = (boxId: string, opts?: { readonly omitPrivateSync?: boolean }) =>
          Effect.acquireRelease(
            Effect.promise(() =>
              startMockSessionAgent({
                boxId,
                client: "usa-rs",
                publicKey: f.pair.publicKey,
                fsRoot: NodePath.join(f.tmp, `agent-${boxId}`),
                initialBootstrapped: true,
                ...(opts?.omitPrivateSync ? { omitPrivateSync: true } : {}),
              }),
            ),
            (a) => Effect.promise(() => a.close()),
          );

        const agentPrebakeStop = yield* startAgent("box-prebake-stop", { omitPrivateSync: true });
        const agentStoppedPull = yield* startAgent("box-stopped-pull", { omitPrivateSync: true });
        const agentBakedWake = yield* startAgent("box-baked-wake");
        const agentReclaimFail = yield* startAgent("box-reclaim-pull-fail", {
          omitPrivateSync: true,
        });
        const agentReclaimOk = yield* startAgent("box-reclaim-pull-ok", { omitPrivateSync: true });
        const agentForceTerm = yield* startAgent("box-force-term-pull", { omitPrivateSync: true });

        f.agentByBoxId.set("box-prebake-stop", agentPrebakeStop);
        f.agentByBoxId.set("box-stopped-pull", agentStoppedPull);
        f.agentByBoxId.set("box-baked-wake", agentBakedWake);
        f.agentByBoxId.set("box-reclaim-pull-fail", agentReclaimFail);
        f.agentByBoxId.set("box-reclaim-pull-ok", agentReclaimOk);
        f.agentByBoxId.set("box-force-term-pull", agentForceTerm);

        let blockStartForStoppedPull: {
          readonly notifyEntered: () => void;
          readonly waitRelease: Promise<void>;
        } | null = null;
        const describeByBox = new Map<string, T4SessionBoxManager.AwsDescribeResult>();
        const customAwsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
          ...f.awsDriver,
          start: async (input) => {
            if (input.boxId === "box-stopped-pull" && blockStartForStoppedPull !== null) {
              blockStartForStoppedPull.notifyEntered();
              await blockStartForStoppedPull.waitRelease;
            }
            return await f.awsDriver.start(input);
          },
          describe: async (input) => {
            f.awsCalls.push({ op: "describe", boxId: input.boxId, instanceId: input.instanceId });
            return (
              describeByBox.get(input.boxId) ?? { state: "running", privateIp: "172.31.10.20" }
            );
          },
        };

        const layer = buildManagerLayer(f, {
          awsDriver: customAwsDriver,
          healthPollIntervalMs: 10,
          healthTimeoutMs: 5_000,
          homePullTimeoutMs: 10_000,
          homePullBackoffMs: 0,
        });

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
          const privRoot = NodePath.join(f.homeDir, "private");

          // 1. Running pre-bake AMI stop-migrate-terminate is BLOCKED when ~/private pull fails,
          //    leaving EBS in stopped state with homeFoldersCopied unset; succeeds once pull works.
          agentPrebakeStop.writePrivateFile("AI-807/prebake.json", '{"v":1}\n', {
            mode: 0o644,
            mtimeMs: BASE_TIME_MS,
          });
          agentPrebakeStop.state.failFsReadPaths.add("/home/max/private/AI-807/prebake.json");
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-prebake-stop",
              threadId: "t-prebake-stop",
              worktreePath: "/t3/worktrees/prebake-stop",
              branch: "feat/ai-807",
              instanceId: "i-prebake-stop",
              privateIp: "172.31.10.50",
              directEndpoint: agentPrebakeStop.url,
              pricingMode: "on-demand",
              state: "running",
              sessionMetadataJson: JSON.stringify({ needsOnDemandMigration: true }),
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          expect(yield* mgr.stopBox("box-prebake-stop")).toEqual({ ok: true });
          const afterPrebakeFail = yield* store.getByBoxId("box-prebake-stop");
          expect(afterPrebakeFail?.state).toBe("stopped");
          expect(afterPrebakeFail?.instanceId).toBe("i-prebake-stop");
          expect(
            f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-prebake-stop"),
          ).toBe(false);
          const prebakeFailMeta = JSON.parse(
            afterPrebakeFail?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(prebakeFailMeta.homeFoldersCopied).toBeUndefined();
          expect(prebakeFailMeta.preserveLocalArtifactsOnNextWake).toBe(true);

          // Hibernate from running pre-bake box when pull fails refuses with private_sync_unverified.
          yield* store.updateBox("box-prebake-stop", {
            state: "running",
            stoppedAt: null,
            updatedAt: nowIso,
          });
          expect(yield* mgr.hibernateBox("box-prebake-stop")).toEqual({
            ok: false,
            reason: "private_sync_unverified",
          });
          expect(
            f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-prebake-stop"),
          ).toBe(false);

          // Clear failure -> stopBox pulls file, sets homeFoldersCopied, and completes stop-migrate-terminate!
          agentPrebakeStop.state.failFsReadPaths.clear();
          yield* store.updateBox("box-prebake-stop", {
            state: "running",
            stoppedAt: null,
            updatedAt: nowIso,
          });
          expect(yield* mgr.stopBox("box-prebake-stop")).toEqual({ ok: true });
          const afterPrebakeOk = yield* store.getByBoxId("box-prebake-stop");
          expect(afterPrebakeOk?.state).toBe("hibernated");
          expect(afterPrebakeOk?.instanceId).toBeNull();
          expect(
            NodeFS.readFileSync(NodePath.join(privRoot, "AI-807", "prebake.json"), "utf8"),
          ).toBe('{"v":1}\n');
          expect(
            NodeFS.lstatSync(NodePath.join(privRoot, "AI-807", "prebake.json")).mode & 0o777,
          ).toBe(0o600);
          expect(NodeFS.lstatSync(NodePath.join(privRoot, "AI-807")).mode & 0o777).toBe(0o700);

          // 2. Stopped unverified box (idle_poweroff) wakes -> pulls without /bootstrap -> skips newer mserv
          //    file, copies the >32 MiB file too (AI-818) -> skips concurrent reap ghost-running detector -> terminates.
          const snapPath = NodePath.join(f.snapshotDir, "box-stopped-pull.tar.zst");
          NodeFS.mkdirSync(f.snapshotDir, { recursive: true });
          const snapBytes = Buffer.from("stopped-pull-snap", "utf8");
          NodeFS.writeFileSync(snapPath, snapBytes);
          const snapSha = NodeCrypto.createHash("sha256").update(snapBytes).digest("hex");

          // Newer file on mserv must NOT be overwritten by older remote copy.
          const mservNewerPath = NodePath.join(privRoot, "AI-807", "newer-on-mserv.json");
          NodeFS.mkdirSync(NodePath.dirname(mservNewerPath), { recursive: true, mode: 0o700 });
          NodeFS.writeFileSync(mservNewerPath, '{"source":"mserv-newer"}\n', { mode: 0o600 });
          const newerSec = (BASE_TIME_MS + 60_000) / 1000;
          NodeFS.utimesSync(mservNewerPath, newerSec, newerSec);

          agentStoppedPull.writePrivateFile("AI-807/from-stopped.json", '{"pulled":true}\n', {
            mode: 0o644,
            mtimeMs: BASE_TIME_MS,
          });
          agentStoppedPull.writePrivateFile("AI-807/run.sh", "#!/bin/sh\nexit 0\n", {
            mode: 0o755,
            mtimeMs: BASE_TIME_MS,
          });
          agentStoppedPull.writePrivateFile("AI-807/newer-on-mserv.json", '{"source":"stale"}\n', {
            mode: 0o600,
            mtimeMs: BASE_TIME_MS - 60_000,
          });
          agentStoppedPull.writePrivateFile("AI-807/.env", "NO_SYNC=1\n", {
            mode: 0o600,
            mtimeMs: BASE_TIME_MS,
          });
          // >32 MiB file: reaches mserv before the disk is deleted (AI-818).
          const hugeRemotePath = agentStoppedPull.writePrivateFile("AI-807/huge-33m.bin", "", {
            mode: 0o600,
            mtimeMs: BASE_TIME_MS,
          });
          NodeFS.truncateSync(hugeRemotePath, 32 * 1024 * 1024 + 1024);

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-stopped-pull",
              threadId: "t-stopped-pull",
              worktreePath: "/t3/worktrees/stopped-pull",
              branch: "feat/ai-807",
              instanceId: "i-stopped-pull",
              privateIp: "172.31.10.51",
              directEndpoint: agentStoppedPull.url,
              pricingMode: "on-demand",
              state: "running",
              snapshotPath: snapPath,
              snapshotSha256: snapSha,
              snapshotCreatedAt: nowIso,
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          // idle_poweroff transitions running -> stopped without setting homeFoldersCopied.
          yield* mgr.recordBoxEvent({ boxId: "box-stopped-pull", event: "idle_poweroff" });
          expect((yield* store.getByBoxId("box-stopped-pull"))?.state).toBe("stopped");

          // Pull failure during wake-and-pull stops EC2 best-effort and refuses termination.
          agentStoppedPull.state.failFsListPaths.add("/home/max/private/AI-807");
          const failedHib = yield* mgr.hibernateBox("box-stopped-pull");
          expect(failedHib).toEqual({ ok: false, reason: "private_pull_failed" });
          expect((yield* store.getByBoxId("box-stopped-pull"))?.state).toBe("stopped");
          expect(
            f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-stopped-pull"),
          ).toBe(false);
          expect(f.awsCalls.some((c) => c.op === "stop" && c.boxId === "box-stopped-pull")).toBe(
            true,
          );
          expect(agentStoppedPull.state.bootstraps).toHaveLength(0);

          // Now allow pull and verify concurrent reap() ghost-running check skips homePullingBoxes!
          agentStoppedPull.state.failFsListPaths.clear();
          describeByBox.set("box-stopped-pull", { state: "running", privateIp: "172.31.10.51" });
          let notifyEntered!: () => void;
          const enteredP = new Promise<void>((resolve) => {
            notifyEntered = resolve;
          });
          let releaseStart!: () => void;
          const waitRelease = new Promise<void>((resolve) => {
            releaseStart = resolve;
          });
          blockStartForStoppedPull = { notifyEntered, waitRelease };
          const describesBefore = f.awsCalls.filter(
            (c) => c.op === "describe" && c.boxId === "box-stopped-pull",
          ).length;

          const hibFiber = yield* Effect.forkChild(mgr.hibernateBox("box-stopped-pull"));
          yield* Effect.promise(() => enteredP);
          const concurrentReap = yield* mgr.reap({ nowMs: BASE_TIME_MS + 5 * 3_600_000 });
          expect(concurrentReap.skipped).toContainEqual({
            boxId: "box-stopped-pull",
            reason: "private_pull_in_progress",
          });
          expect(
            f.awsCalls.filter((c) => c.op === "describe" && c.boxId === "box-stopped-pull").length,
          ).toBe(describesBefore);
          releaseStart();
          blockStartForStoppedPull = null;

          expect(yield* Fiber.join(hibFiber)).toEqual({ ok: true });
          const afterStoppedHib = yield* store.getByBoxId("box-stopped-pull");
          expect(afterStoppedHib?.state).toBe("hibernated");
          expect(afterStoppedHib?.instanceId).toBeNull();
          expect(agentStoppedPull.state.bootstraps).toHaveLength(0);
          expect(
            NodeFS.readFileSync(NodePath.join(privRoot, "AI-807", "from-stopped.json"), "utf8"),
          ).toBe('{"pulled":true}\n');
          expect(NodeFS.lstatSync(NodePath.join(privRoot, "AI-807", "run.sh")).mode & 0o777).toBe(
            0o700,
          );
          expect(NodeFS.readFileSync(mservNewerPath, "utf8")).toBe('{"source":"mserv-newer"}\n');
          expect(NodeFS.existsSync(NodePath.join(privRoot, "AI-807", ".env"))).toBe(false);
          expect(NodeFS.statSync(NodePath.join(privRoot, "AI-807", "huge-33m.bin")).size).toBe(
            32 * 1024 * 1024 + 1024,
          );

          // 3. Baked AMI stop sets homeFoldersCopied=true; subsequent wake clears homeFoldersCopied!
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-baked-wake",
              threadId: "t-baked-wake",
              worktreePath: "/t3/worktrees/baked-wake",
              branch: "feat/ai-807",
              instanceId: "i-baked-wake",
              privateIp: "172.31.10.52",
              directEndpoint: agentBakedWake.url,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          expect(yield* mgr.stopBox("box-baked-wake")).toEqual({ ok: true });
          const bakedStopped = yield* store.getByBoxId("box-baked-wake");
          expect(
            (
              JSON.parse(
                bakedStopped?.sessionMetadataJson ?? "{}",
              ) as T4SessionBoxManager.SessionBoxProviderMetadata
            ).homeFoldersCopied,
          ).toBe(true);

          const wokenBaked = yield* mgr.ensureBoxReady("box-baked-wake");
          expect(wokenBaked.box.state).toBe("running");
          expect(
            (
              JSON.parse(
                wokenBaked.box.sessionMetadataJson ?? "{}",
              ) as T4SessionBoxManager.SessionBoxProviderMetadata
            ).homeFoldersCopied,
          ).toBeUndefined();

          // 4. spot_reclaim on pre-bake AMI: pull failure preserves EBS; pull success hibernates!
          agentReclaimFail.writePrivateFile("AI-807/reclaim-fail.json", '{"keep":true}\n', {
            mtimeMs: BASE_TIME_MS,
          });
          agentReclaimFail.state.failFsReadPaths.add("/home/max/private/AI-807/reclaim-fail.json");
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-reclaim-pull-fail",
              threadId: "t-reclaim-pull-fail",
              worktreePath: "/t3/worktrees/reclaim-pull-fail",
              branch: "feat/ai-807",
              instanceId: "i-reclaim-pull-fail",
              privateIp: "172.31.10.53",
              directEndpoint: agentReclaimFail.url,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const reclaimFailRes = yield* mgr.recordBoxEvent({
            boxId: "box-reclaim-pull-fail",
            event: "spot_reclaim",
            detail: "2m warning",
          });
          expect(reclaimFailRes.box?.state).toBe("stopped");
          expect(reclaimFailRes.box?.instanceId).toBe("i-reclaim-pull-fail");
          expect(reclaimFailRes.box?.error).toBe("spot_reclaim_private_unsynced");
          expect(
            f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-reclaim-pull-fail"),
          ).toBe(false);
          const reclaimFailMeta = JSON.parse(
            reclaimFailRes.box?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(reclaimFailMeta.needsOnDemandMigration).toBe(true);
          expect(reclaimFailMeta.preserveLocalArtifactsOnNextWake).toBe(true);
          expect(reclaimFailMeta.homeFoldersCopied).toBeUndefined();

          agentReclaimOk.writePrivateFile("AI-807/reclaim-ok.json", '{"saved":true}\n', {
            mtimeMs: BASE_TIME_MS,
          });
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-reclaim-pull-ok",
              threadId: "t-reclaim-pull-ok",
              worktreePath: "/t3/worktrees/reclaim-pull-ok",
              branch: "feat/ai-807",
              instanceId: "i-reclaim-pull-ok",
              privateIp: "172.31.10.54",
              directEndpoint: agentReclaimOk.url,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const reclaimOkRes = yield* mgr.recordBoxEvent({
            boxId: "box-reclaim-pull-ok",
            event: "spot_reclaim",
            detail: "2m warning",
          });
          expect(reclaimOkRes.box?.state).toBe("hibernated");
          expect(reclaimOkRes.box?.instanceId).toBeNull();
          expect(
            NodeFS.readFileSync(NodePath.join(privRoot, "AI-807", "reclaim-ok.json"), "utf8"),
          ).toBe('{"saved":true}\n');

          // 5. Forced terminateBox on running pre-bake box runs best-effort pull without blocking on errors.
          agentForceTerm.writePrivateFile("AI-807/force-pulled.json", '{"bestEffort":true}\n', {
            mtimeMs: BASE_TIME_MS,
          });
          agentForceTerm.writePrivateFile("AI-807/force-fail.json", "boom", {
            mtimeMs: BASE_TIME_MS,
          });
          agentForceTerm.state.failFsReadPaths.add("/home/max/private/AI-807/force-fail.json");
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-force-term-pull",
              threadId: "t-force-term-pull",
              worktreePath: "/t3/worktrees/force-term-pull",
              branch: "feat/ai-807",
              instanceId: "i-force-term-pull",
              privateIp: "172.31.10.55",
              directEndpoint: agentForceTerm.url,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          expect(yield* mgr.terminateBox("box-force-term-pull", { force: true })).toEqual({
            ok: true,
          });
          expect((yield* store.getByBoxId("box-force-term-pull"))?.state).toBe("terminated");
          expect(
            f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-force-term-pull"),
          ).toBe(true);
          expect(NodeFS.existsSync(NodePath.join(privRoot, "AI-807", "force-pulled.json"))).toBe(
            true,
          );

          // 6. Unverified stopped persistent Spot box woken via ensureBoxReady keeps EBS (starts
          //    existing instance instead of terminating it) and unforced terminateBox on stopped
          //    unverified box wakes -> pulls -> terminates.
          const agentSpotUnverified = yield* startAgent("box-spot-unverified-wake", {
            omitPrivateSync: true,
          });
          f.agentByBoxId.set("box-spot-unverified-wake", agentSpotUnverified);
          agentSpotUnverified.writePrivateFile("AI-807/spot-unverified.json", '{"kept":1}\n', {
            mtimeMs: BASE_TIME_MS,
          });
          describeByBox.set("box-spot-unverified-wake", {
            state: "stopped",
            privateIp: null,
            lifecycle: "spot",
            spotRequestId: "sir-unverified-wake",
          });
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-spot-unverified-wake",
              threadId: "t-spot-unverified-wake",
              worktreePath: "/t3/worktrees/spot-unverified-wake",
              branch: "feat/ai-807",
              instanceId: "i-spot-unverified-wake",
              privateIp: null,
              directEndpoint: agentSpotUnverified.url,
              pricingMode: "on-demand",
              state: "stopped",
              stoppedAt: nowIso,
              snapshotPath: snapPath,
              snapshotSha256: snapSha,
              snapshotCreatedAt: nowIso,
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const wokenUnverifiedSpot = yield* mgr.ensureBoxReady("box-spot-unverified-wake");
          expect(wokenUnverifiedSpot.box.instanceId).toBe("i-spot-unverified-wake");
          expect(
            f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-spot-unverified-wake"),
          ).toBe(false);
          expect(
            (
              JSON.parse(
                wokenUnverifiedSpot.box.sessionMetadataJson ?? "{}",
              ) as T4SessionBoxManager.SessionBoxProviderMetadata
            ).needsOnDemandMigration,
          ).toBe(true);

          // Unforced terminateBox on running pre-bake box refuses on pull failure, then succeeds once pull works.
          agentSpotUnverified.state.failFsReadPaths.add(
            "/home/max/private/AI-807/spot-unverified.json",
          );
          expect(yield* mgr.terminateBox("box-spot-unverified-wake")).toEqual({
            ok: false,
            reason: "private_pull_failed",
          });
          expect((yield* store.getByBoxId("box-spot-unverified-wake"))?.state).toBe("stopped");
          expect(
            f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-spot-unverified-wake"),
          ).toBe(false);

          // Retry unforced terminateBox from stopped unverified state -> wakes, pulls, terminates!
          agentSpotUnverified.state.failFsReadPaths.clear();
          const bootstrapsBeforeTerm = agentSpotUnverified.state.bootstraps.length;
          expect(yield* mgr.terminateBox("box-spot-unverified-wake")).toEqual({ ok: true });
          expect((yield* store.getByBoxId("box-spot-unverified-wake"))?.state).toBe("terminated");
          expect(agentSpotUnverified.state.bootstraps.length).toBe(bootstrapsBeforeTerm);
          expect(
            NodeFS.readFileSync(NodePath.join(privRoot, "AI-807", "spot-unverified.json"), "utf8"),
          ).toBe('{"kept":1}\n');

          // 7. Review regression tests:
          // (a) Failed awsDriver.start during stopped-box wake-and-pull still invokes best-effort stop.
          const agentStartFail = yield* startAgent("box-start-fail-pull", {
            omitPrivateSync: true,
          });
          f.agentByBoxId.set("box-start-fail-pull", agentStartFail);
          let failStartForBox: string | null = "box-start-fail-pull";
          const startFailAwsDriver: T4SessionBoxManager.SessionBoxAwsDriver = {
            ...f.awsDriver,
            start: async (input) => {
              f.awsCalls.push({ op: "start", boxId: input.boxId, instanceId: input.instanceId });
              if (input.boxId === failStartForBox) {
                throw new Error("devbox start timed out after 300s");
              }
              return await f.awsDriver.start(input);
            },
          };
          const startFailLayer = buildManagerLayer(f, {
            awsDriver: startFailAwsDriver,
            healthPollIntervalMs: 10,
            healthTimeoutMs: 5_000,
          });
          yield* Effect.gen(function* () {
            const subStore = yield* T4SessionBoxStore.T4SessionBoxStore;
            const subMgr = yield* T4SessionBoxManager.T4SessionBoxManager;
            yield* subStore.upsertBox(
              makeBoxRow({
                boxId: "box-start-fail-pull",
                threadId: "t-start-fail-pull",
                worktreePath: "/t3/worktrees/start-fail-pull",
                branch: "feat/ai-807",
                instanceId: "i-start-fail-pull",
                privateIp: "172.31.10.60",
                directEndpoint: agentStartFail.url,
                pricingMode: "on-demand",
                state: "stopped",
                stoppedAt: nowIso,
                snapshotPath: snapPath,
                snapshotSha256: snapSha,
                snapshotCreatedAt: nowIso,
                lastActiveAt: nowIso,
                createdAt: nowIso,
                updatedAt: nowIso,
              }),
            );
            expect(yield* subMgr.hibernateBox("box-start-fail-pull")).toEqual({
              ok: false,
              reason: "private_pull_failed",
            });
            expect(
              f.awsCalls.some(
                (c) =>
                  c.op === "stop" &&
                  c.boxId === "box-start-fail-pull" &&
                  c.instanceId === "i-start-fail-pull",
              ),
            ).toBe(true);
            expect(
              f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-start-fail-pull"),
            ).toBe(false);
            failStartForBox = null;
          }).pipe(Effect.provide(startFailLayer));

          // (b) hibernateBox on unverified provisioning/error boxes and unforced terminateBox on
          //     unverified error boxes NEVER delete EBS without pulling/verifying ~/private first.
          const agentProvUnv = yield* startAgent("box-prov-unverified-hib", {
            omitPrivateSync: true,
          });
          const agentErrUnv = yield* startAgent("box-err-unverified-hib", {
            omitPrivateSync: true,
          });
          const agentErrTerm = yield* startAgent("box-err-unverified-term", {
            omitPrivateSync: true,
          });
          f.agentByBoxId.set("box-prov-unverified-hib", agentProvUnv);
          f.agentByBoxId.set("box-err-unverified-hib", agentErrUnv);
          f.agentByBoxId.set("box-err-unverified-term", agentErrTerm);
          agentProvUnv.writePrivateFile("AI-807/prov-rescued.json", '{"from":"prov"}\n', {
            mtimeMs: BASE_TIME_MS,
          });
          agentErrUnv.writePrivateFile("AI-807/err-hib-rescued.json", '{"from":"err-hib"}\n', {
            mtimeMs: BASE_TIME_MS,
          });
          agentErrTerm.writePrivateFile("AI-807/err-term-rescued.json", '{"from":"err-term"}\n', {
            mtimeMs: BASE_TIME_MS,
          });

          agentProvUnv.state.failFsReadPaths.add("/home/max/private/AI-807/prov-rescued.json");
          agentErrUnv.state.failFsReadPaths.add("/home/max/private/AI-807/err-hib-rescued.json");
          agentErrTerm.state.failFsReadPaths.add("/home/max/private/AI-807/err-term-rescued.json");

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-prov-unverified-hib",
              threadId: "t-prov-unverified-hib",
              worktreePath: "/t3/worktrees/prov-unverified-hib",
              branch: "feat/ai-807",
              instanceId: "i-prov-unverified-hib",
              privateIp: "172.31.10.61",
              directEndpoint: agentProvUnv.url,
              state: "provisioning",
              snapshotPath: snapPath,
              snapshotSha256: snapSha,
              snapshotCreatedAt: nowIso,
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-err-unverified-hib",
              threadId: "t-err-unverified-hib",
              worktreePath: "/t3/worktrees/err-unverified-hib",
              branch: "feat/ai-807",
              instanceId: "i-err-unverified-hib",
              privateIp: "172.31.10.62",
              directEndpoint: agentErrUnv.url,
              state: "error",
              error: "previous transient failure",
              snapshotPath: snapPath,
              snapshotSha256: snapSha,
              snapshotCreatedAt: nowIso,
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-err-unverified-term",
              threadId: "t-err-unverified-term",
              worktreePath: "/t3/worktrees/err-unverified-term",
              branch: "feat/ai-807",
              instanceId: "i-err-unverified-term",
              privateIp: "172.31.10.63",
              directEndpoint: agentErrTerm.url,
              state: "error",
              error: "previous transient failure",
              snapshotPath: snapPath,
              snapshotSha256: snapSha,
              snapshotCreatedAt: nowIso,
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          // All three refuse EBS deletion when pull fails!
          expect(yield* mgr.hibernateBox("box-prov-unverified-hib")).toEqual({
            ok: false,
            reason: "private_pull_failed",
          });
          expect(yield* mgr.hibernateBox("box-err-unverified-hib")).toEqual({
            ok: false,
            reason: "private_pull_failed",
          });
          expect(yield* mgr.terminateBox("box-err-unverified-term")).toEqual({
            ok: false,
            reason: "private_pull_failed",
          });
          expect(
            f.awsCalls.some(
              (c) =>
                c.op === "terminate" &&
                (c.boxId === "box-prov-unverified-hib" ||
                  c.boxId === "box-err-unverified-hib" ||
                  c.boxId === "box-err-unverified-term"),
            ),
          ).toBe(false);

          // Clear pull failures -> all three rescue ~/private first, then delete EBS!
          agentProvUnv.state.failFsReadPaths.clear();
          agentErrUnv.state.failFsReadPaths.clear();
          agentErrTerm.state.failFsReadPaths.clear();
          expect(yield* mgr.hibernateBox("box-prov-unverified-hib")).toEqual({ ok: true });
          expect(yield* mgr.hibernateBox("box-err-unverified-hib")).toEqual({ ok: true });
          expect(yield* mgr.terminateBox("box-err-unverified-term")).toEqual({ ok: true });
          expect(
            NodeFS.readFileSync(NodePath.join(privRoot, "AI-807", "prov-rescued.json"), "utf8"),
          ).toBe('{"from":"prov"}\n');
          expect(
            NodeFS.readFileSync(NodePath.join(privRoot, "AI-807", "err-hib-rescued.json"), "utf8"),
          ).toBe('{"from":"err-hib"}\n');
          expect(
            NodeFS.readFileSync(NodePath.join(privRoot, "AI-807", "err-term-rescued.json"), "utf8"),
          ).toBe('{"from":"err-term"}\n');

          // (c) Waking an unverified intact disk (idle_poweroff) MUST
          //     omit privateBundleB64 so unsent local ~/private edits are never clobbered by mserv.
          const mservStaleFile = NodePath.join(privRoot, "AI-807", "unsent.json");
          NodeFS.mkdirSync(NodePath.dirname(mservStaleFile), { recursive: true, mode: 0o700 });
          NodeFS.writeFileSync(mservStaleFile, "STALE\n", { mode: 0o600 });

          const agentBakedFail = yield* startAgent("box-baked-export-fail");
          f.agentByBoxId.set("box-baked-export-fail", agentBakedFail);
          const bakedUnsentPath = agentBakedFail.writePrivateFile("AI-807/unsent.json", "UNSENT\n");
          agentBakedFail.state.snapshotTooLarge = true;
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-baked-export-fail",
              threadId: "t-baked-export-fail",
              worktreePath: "/t3/worktrees/ai-807-baked-fail",
              branch: "feat/ai-807",
              instanceId: "i-baked-export-fail",
              privateIp: "172.31.10.64",
              directEndpoint: agentBakedFail.url,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          expect(yield* mgr.stopBox("box-baked-export-fail")).toEqual({ ok: true });
          yield* mgr.ensureBoxReady("box-baked-export-fail");
          // The snapshot failed, but ~/private was compared and copied on its own (AI-818).
          expect(NodeFS.readFileSync(mservStaleFile, "utf8")).toBe("UNSENT\n");
          expect(NodeFS.readFileSync(bakedUnsentPath, "utf8")).toBe("UNSENT\n");

          const agentIdleWake = yield* startAgent("box-idle-poweroff-wake");
          f.agentByBoxId.set("box-idle-poweroff-wake", agentIdleWake);
          const idleUnsentPath = agentIdleWake.writePrivateFile("AI-807/unsent.json", "UNSENT\n");
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-idle-poweroff-wake",
              threadId: "t-idle-poweroff-wake",
              worktreePath: "/t3/worktrees/ai-807-idle-wake",
              branch: "feat/ai-807",
              instanceId: "i-idle-poweroff-wake",
              privateIp: "172.31.10.65",
              directEndpoint: agentIdleWake.url,
              pricingMode: "spot-first",
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* mgr.recordBoxEvent({ boxId: "box-idle-poweroff-wake", event: "idle_poweroff" });
          yield* mgr.ensureBoxReady("box-idle-poweroff-wake");
          expect(agentIdleWake.state.bootstraps.at(-1)?.privateBundleB64).toBeUndefined();
          expect(NodeFS.readFileSync(idleUnsentPath, "utf8")).toBe("UNSENT\n");
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "deletes a disk only after comparing the box's ~/private with mserv, on any image and whatever the old mark says, backs off between failed tries, and gives way to a waking thread (AI-818)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const startAgent = (boxId: string) =>
          Effect.acquireRelease(
            Effect.promise(async () => {
              const agent = await startMockSessionAgent({
                boxId,
                client: "usa-rs",
                publicKey: f.pair.publicKey,
                fsRoot: NodePath.join(f.tmp, `agent-${boxId}`),
                initialBootstrapped: true,
              });
              f.agentByBoxId.set(boxId, agent);
              return agent;
            }),
            (agent) => Effect.promise(() => agent.close()),
          );
        const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
        const privRoot = NodePath.join(f.homeDir, "private");
        const snapPath = NodePath.join(f.snapshotDir, "ai-818.tar.zst");
        NodeFS.mkdirSync(f.snapshotDir, { recursive: true });
        NodeFS.writeFileSync(snapPath, "snap");
        const boxRow = (
          boxId: string,
          agent: StartedMockSessionAgent,
          state: "running" | "stopped",
          sessionMetadataJson: string | null = null,
        ) =>
          makeBoxRow({
            boxId,
            threadId: `t-${boxId}`,
            worktreePath: `/t3/worktrees/${boxId}`,
            branch: "feat/ai-818",
            instanceId: `i-${boxId}`,
            privateIp: "172.31.10.70",
            directEndpoint: agent.url,
            pricingMode: "on-demand",
            state,
            stoppedAt: state === "stopped" ? nowIso : null,
            snapshotPath: snapPath,
            snapshotSha256: NodeCrypto.createHash("sha256").update("snap").digest("hex"),
            snapshotCreatedAt: nowIso,
            sessionMetadataJson,
            lastActiveAt: nowIso,
            createdAt: nowIso,
            updatedAt: nowIso,
          });
        const calls = (op: RecordedAwsCall["op"], boxId: string) =>
          f.awsCalls.filter((c) => c.op === op && c.boxId === boxId).length;

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const verified = (boxId: string) =>
            store
              .getByBoxId(boxId)
              .pipe(
                Effect.map(
                  (row) =>
                    (
                      JSON.parse(
                        row?.sessionMetadataJson ?? "{}",
                      ) as T4SessionBoxManager.SessionBoxProviderMetadata
                    ).homeFoldersCopied === true,
                ),
              );

          // USA-6230: the image's own agent reports privateSync but skipped a 41 MB PDF.
          const pdf = NodeCrypto.randomBytes(41 * 1024 * 1024);
          const current = yield* startAgent("box-818-current");
          current.writePrivateFile("AI-818/pdf/garland.pdf", pdf, { mtimeMs: BASE_TIME_MS });
          current.state.failFsReadPaths.add("/home/max/private/AI-818/pdf/garland.pdf");
          yield* store.upsertBox(boxRow("box-818-current", current, "running"));
          expect(yield* mgr.terminateBox("box-818-current")).toEqual({
            ok: false,
            reason: "private_pull_failed",
          });
          expect(calls("terminate", "box-818-current")).toBe(0);
          expect(yield* verified("box-818-current")).toBe(false);

          current.state.failFsReadPaths.clear();
          yield* store.updateBox("box-818-current", {
            state: "running",
            error: null,
            updatedAt: nowIso,
          });
          expect(yield* mgr.terminateBox("box-818-current")).toEqual({ ok: true });
          expect(
            NodeFS.readFileSync(NodePath.join(privRoot, "AI-818/pdf/garland.pdf")).equals(pdf),
          ).toBe(true);

          // The mark that stood for ~/private alone does not count: the disk is checked again.
          const old = yield* startAgent("box-818-old-mark");
          old.writePrivateFile("AI-818/old.bin", Buffer.alloc(33 * 1024 * 1024, 7), {
            mtimeMs: BASE_TIME_MS,
          });
          yield* store.upsertBox(
            boxRow(
              "box-818-old-mark",
              old,
              "stopped",
              JSON.stringify({ privateCopyVerified: true }),
            ),
          );
          expect(yield* mgr.hibernateBox("box-818-old-mark")).toEqual({ ok: true });
          expect(NodeFS.statSync(NodePath.join(privRoot, "AI-818/old.bin")).size).toBe(
            33 * 1024 * 1024,
          );

          // USA-6331: a try that fails starts the machine once, not again on every sweep.
          const failing = yield* startAgent("box-818-failing");
          failing.writePrivateFile("AI-818/blocked.json", "{}", { mtimeMs: BASE_TIME_MS });
          failing.state.failFsReadPaths.add("/home/max/private/AI-818/blocked.json");
          yield* store.upsertBox(boxRow("box-818-failing", failing, "stopped"));
          expect(yield* mgr.hibernateBox("box-818-failing")).toEqual({
            ok: false,
            reason: "private_pull_failed",
          });
          expect((yield* store.getByBoxId("box-818-failing"))?.error).toBe("private_pull_failed");
          expect(yield* mgr.hibernateBox("box-818-failing")).toEqual({
            ok: false,
            reason: "private_pull_failed",
          });
          expect(calls("start", "box-818-failing")).toBe(1);
          for (const [failures, waitMinutes] of [10, 20, 40, 60].entries()) {
            yield* TestClock.adjust(`${waitMinutes - 1} minutes`);
            expect((yield* mgr.hibernateBox("box-818-failing")).ok).toBe(false);
            expect(calls("start", "box-818-failing")).toBe(failures + 1);
            yield* TestClock.adjust("1 minute");
            expect((yield* mgr.hibernateBox("box-818-failing")).ok).toBe(false);
            expect(calls("start", "box-818-failing")).toBe(failures + 2);
          }
          failing.state.failFsReadPaths.clear();
          yield* TestClock.adjust("60 minutes");
          expect(yield* mgr.hibernateBox("box-818-failing")).toEqual({ ok: true });
          expect(calls("start", "box-818-failing")).toBe(6);
          expect(NodeFS.existsSync(NodePath.join(privRoot, "AI-818/blocked.json"))).toBe(true);

          // A message to a box that is being copied gets the running machine, not a stop and start.
          const wanted = yield* startAgent("box-818-wanted");
          NodeFS.mkdirSync(NodePath.join(privRoot, "AI-818/many"), { recursive: true });
          for (let i = 0; i < 200; i += 1) {
            wanted.writePrivateFile(`AI-818/many/${i}.json`, String(i), { mtimeMs: BASE_TIME_MS });
            // An older copy on mserv: these come one by one, not in an archive.
            const older = NodePath.join(privRoot, `AI-818/many/${i}.json`);
            NodeFS.writeFileSync(older, "older");
            NodeFS.utimesSync(older, 1, 1);
          }
          wanted.state.fsReadDelayMs = 50;
          yield* store.upsertBox(boxRow("box-818-wanted", wanted, "stopped"));
          const hibernating = yield* Effect.forkChild(mgr.hibernateBox("box-818-wanted"));
          yield* Effect.promise(() =>
            vi.waitFor(() => expect(wanted.state.fsReadCalls.length).toBeGreaterThan(0)),
          );
          const ready = yield* mgr.ensureBoxReady("box-818-wanted");
          expect(ready.box.state).toBe("running");
          expect(ready.box.instanceId).toBe("i-box-818-wanted");
          expect(yield* Fiber.join(hibernating)).toEqual({
            ok: false,
            reason: "private_pull_failed",
          });
          expect(wanted.state.fsReadCalls.length).toBeLessThan(200);
          expect(calls("stop", "box-818-wanted")).toBe(0);
          expect(calls("terminate", "box-818-wanted")).toBe(0);

          // The same when the thread had just settled and its running box was being deleted.
          wanted.state.fsReadCalls.length = 0;
          const terminating = yield* Effect.forkChild(mgr.terminateBox("box-818-wanted"));
          yield* Effect.promise(() =>
            vi.waitFor(() => expect(wanted.state.fsReadCalls.length).toBeGreaterThan(0)),
          );
          expect((yield* mgr.ensureBoxReady("box-818-wanted")).box.state).toBe("running");
          expect(yield* Fiber.join(terminating)).toEqual({ ok: false, reason: "waking" });
          expect(calls("stop", "box-818-wanted")).toBe(0);
          expect(calls("terminate", "box-818-wanted")).toBe(0);
        }).pipe(Effect.provide(buildManagerLayer(f, { healthPollIntervalMs: 10 })));
      }),
  );

  it.effect.each(
    (
      [
        "idle stop of a spot box",
        "hibernate",
        "terminate",
        "sweep of stopped boxes",
        "wake of a retired spot box",
        "spot reclaim",
      ] as const
    ).flatMap((path) => [
      [path, "a large ~/artifacts file is not on mserv"] as const,
      [path, "the list of its files is not saved"] as const,
    ]),
  )(
    "keeps the disk while it is needed, and lets it go afterwards: %s, %s (AI-819, AI-944)",
    ([path, need]) =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const boxId = "box-819";
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId,
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent"),
              initialBootstrapped: true,
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set(boxId, agent);
        const video = NodeCrypto.randomBytes(17 * 1024 * 1024);
        agent.writeArtifactFile("AI-819/walkthrough.mp4", video, { mtimeMs: BASE_TIME_MS });
        agent.writeArtifactFile("AI-819/api-token.json", "{}", { mtimeMs: BASE_TIME_MS });
        agent.syncArtifacts(f.homeDir);
        const mservArtifacts = NodePath.join(f.homeDir, "artifacts");
        NodeFS.rmSync(NodePath.join(mservArtifacts, "AI-819/api-token.json"), { force: true });
        const lists = NodePath.dirname(homeListPath(f, boxId));
        if (need === "the list of its files is not saved") {
          NodeFS.mkdirSync(NodePath.dirname(lists), { recursive: true });
          NodeFS.writeFileSync(lists, "no folder");
        } else {
          agent.state.failFsReadPaths.add("/home/max/artifacts/AI-819/walkthrough.mp4");
        }
        agent.state.failFsReadPaths.add("/home/max/artifacts/AI-819/api-token.json");

        let described: T4SessionBoxManager.AwsDescribeResult = {
          state: "running",
          privateIp: "172.31.10.20",
        };
        const stoppedSpot = {
          state: "stopped",
          privateIp: "172.31.10.20",
          lifecycle: "spot",
          spotRequestId: "sir-819",
        };
        const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
        const snapPath = NodePath.join(f.snapshotDir, "ai-819.tar.zst");
        NodeFS.mkdirSync(f.snapshotDir, { recursive: true });
        NodeFS.writeFileSync(snapPath, "snap");

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const startsStopped = [
            "hibernate",
            "sweep of stopped boxes",
            "wake of a retired spot box",
          ];
          const deleteDisk: Effect.Effect<unknown, T4SessionBoxManager.T4SessionBoxError> = {
            "idle stop of a spot box": mgr.reap({ nowMs: BASE_TIME_MS + 11 * 60_000 }),
            hibernate: mgr.hibernateBox(boxId),
            terminate: mgr.terminateBox(boxId),
            "sweep of stopped boxes": mgr.reap({ nowMs: BASE_TIME_MS + 5 * 3_600_000 }),
            "wake of a retired spot box": mgr.ensureBoxReady(boxId),
            "spot reclaim": mgr.recordBoxEvent({ boxId, event: "spot_reclaim" }),
          }[path];
          const deletedDisks = () =>
            f.awsCalls.flatMap((call) => (call.op === "terminate" ? [call.instanceId] : []));
          // The sweep copies in the background and deletes the disk afterwards.
          const deleteDiskAndWaitFor = (op: RecordedAwsCall["op"]) =>
            path === "sweep of stopped boxes"
              ? eventually(
                  deleteDisk.pipe(
                    Effect.map(() =>
                      f.awsCalls.some((call) => call.op === op || call.op === "terminate"),
                    ),
                  ),
                )
              : deleteDisk;

          yield* store.upsertBox(
            makeBoxRow({
              boxId,
              threadId: "t-819",
              worktreePath: "/t3/worktrees/ai-819",
              branch: "main",
              instanceId: "i-819",
              privateIp: "172.31.10.20",
              directEndpoint: agent.url,
              pricingMode: path === "wake of a retired spot box" ? "on-demand" : "spot-first",
              state: startsStopped.includes(path) ? "stopped" : "running",
              stoppedAt: startsStopped.includes(path) ? nowIso : null,
              snapshotPath: snapPath,
              snapshotSha256: NodeCrypto.createHash("sha256").update("snap").digest("hex"),
              snapshotCreatedAt: nowIso,
              // The mark from before ~/artifacts was checked says nothing about this file.
              sessionMetadataJson: JSON.stringify({
                privateCopyVerified: true,
                needsOnDemandMigration: path === "idle stop of a spot box",
                // As a box that stopped before there were lists.
                homeFoldersCopied:
                  startsStopped.includes(path) && need === "the list of its files is not saved",
              }),
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          if (path === "wake of a retired spot box") described = stoppedSpot;
          yield* deleteDiskAndWaitFor("stop");
          expect(deletedDisks()).toEqual([]);
          expect((yield* store.getByBoxId(boxId))?.instanceId).toBe("i-819");

          agent.state.failFsReadPaths.delete("/home/max/artifacts/AI-819/walkthrough.mp4");
          if (need === "the list of its files is not saved") NodeFS.rmSync(lists);
          if (!startsStopped.includes(path)) {
            yield* store.updateBox(boxId, {
              state: "running",
              directEndpoint: agent.url,
              error: null,
              updatedAt: nowIso,
            });
          }
          if (path === "wake of a retired spot box") {
            described = { state: "running", privateIp: "172.31.10.20" };
            yield* store.updateBox(boxId, { sessionMetadataJson: null, updatedAt: nowIso });
            expect(yield* mgr.stopBox(boxId)).toEqual({ ok: true });
            expect(deletedDisks()).toEqual([]);
            described = stoppedSpot;
          }
          yield* deleteDiskAndWaitFor("terminate");
          expect(deletedDisks()).toEqual(["i-819"]);
          const copied = NodePath.join(mservArtifacts, "AI-819/walkthrough.mp4");
          expect(NodeFS.readFileSync(copied).equals(video)).toBe(true);
          expect(NodeFS.readdirSync(NodePath.dirname(copied))).toEqual(["walkthrough.mp4"]);
        }).pipe(
          Effect.provide(
            buildManagerLayer(f, {
              awsDriver: { ...f.awsDriver, describe: async () => described },
              healthPollIntervalMs: 10,
              homePullBackoffMs: 0,
            }),
          ),
        );
      }),
  );

  const withPrivateHeavyBox = <A, E>(
    test: (box: {
      readonly f: ReturnType<typeof makeFixture>;
      readonly agent: StartedMockSessionAgent;
      readonly row: (
        overrides?: Partial<T4SessionBoxStore.T4SessionBoxRow>,
      ) => T4SessionBoxStore.T4SessionBoxRow;
      readonly calls: (op: RecordedAwsCall["op"]) => number;
      readonly missingOnMserv: () => ReadonlyArray<string>;
    }) => Effect.Effect<
      A,
      E,
      T4SessionBoxManager.T4SessionBoxManager | T4SessionBoxStore.T4SessionBoxStore
    >,
    options: {
      readonly config?: Partial<SessionBoxConfig>;
      /** Called for each start of the machine, which then fails. */
      readonly startFails?: () => void;
      readonly isSpot?: boolean;
    } = {},
  ) =>
    Effect.gen(function* () {
      yield* TestClock.setTime(BASE_TIME_MS);
      const f = yield* Effect.acquireRelease(
        Effect.sync(() => makeFixture()),
        (fixture) => Effect.sync(() => fixture.cleanup()),
      );
      // Stands in for the agent code on the box's image: an archive over the 4 MiB a command's
      // output is normally cut at, and a refusal like the real one for a worktree that is too large.
      const boxAgent = NodePath.join(f.tmp, "box-agent");
      NodeFS.mkdirSync(boxAgent);
      NodeFS.writeFileSync(
        NodePath.join(boxAgent, "fs-ops.ts"),
        `export const DEFAULT_ALLOWED_ROOTS = ["/t3/worktrees"];
         export const DEFAULT_SECRETS_DIR = "/run/t4-secrets";
         export const DEFAULT_ANTIGRAVITY_ROOT = "/t3/userdata/providers/antigravity";`,
      );
      NodeFS.writeFileSync(
        NodePath.join(boxAgent, "snapshot.ts"),
        `import { createHash } from "node:crypto";
         export const exportSnapshot = (config, request) => {
           if (!config.homeDir || config.fsOps.allowedRoots[0] !== "/t3/worktrees") throw new Error("config");
           if (request.threadId === "t-835-large" && 600_000_000 > request.maxBytes) {
             const body = { error: "snapshot_too_large", totalBytes: 600_000_000, maxBytes: request.maxBytes, offenders: [] };
             throw Object.assign(new Error("snapshot_too_large"), { status: 413, body });
           }
           const archive = Buffer.alloc(5 * 1024 * 1024, request.threadId);
           const sha256 = createHash("sha256").update(archive).digest("hex");
           return { ok: true, sha256, sizeBytes: archive.length, createdAt: "", archiveB64: archive.toString("base64") };
         };`,
      );
      const boxId = "box-835";
      const agent = yield* Effect.acquireRelease(
        Effect.promise(() =>
          startMockSessionAgent({
            boxId,
            client: "usa-rs",
            publicKey: f.pair.publicKey,
            fsRoot: NodePath.join(f.tmp, "agent"),
            initialBootstrapped: true,
            trackLiveProcs: true,
            pathView: [
              ["/srv/data/t4/remote/session-agent", boxAgent],
              // Or a command would run in this computer's own home, which can have these folders too.
              ["/home/max", NodePath.join(f.tmp, "agent", "home", "max")],
            ],
          }),
        ),
        (started) => Effect.promise(() => started.close()),
      );
      f.agentByBoxId.set(boxId, agent);
      agent.state.refuseSnapshotForPrivate = true;
      const names = Array.from({ length: 200 }, (_, i) => `AI-835/usa-rs/src/${i}.ts`);
      for (const name of names) agent.writePrivateFile(name, name, { mtimeMs: BASE_TIME_MS });
      const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
      const row = (rowOverrides: Partial<T4SessionBoxStore.T4SessionBoxRow> = {}) =>
        makeBoxRow({
          boxId,
          threadId: "t-835",
          worktreePath: "/t3/worktrees/ai-835",
          instanceId: "i-835",
          privateIp: "172.31.10.20",
          directEndpoint: agent.url,
          state: "running",
          lastActiveAt: nowIso,
          createdAt: nowIso,
          updatedAt: nowIso,
          ...rowOverrides,
        });
      return yield* test({
        f,
        agent,
        row,
        calls: (op) => f.awsCalls.filter((call) => call.op === op && call.boxId === boxId).length,
        missingOnMserv: () =>
          names.filter((name) => !NodeFS.existsSync(NodePath.join(f.homeDir, "private", name))),
      }).pipe(
        Effect.provide(
          buildManagerLayer(f, {
            healthPollIntervalMs: 10,
            ...(options.config !== undefined ? { config: options.config } : {}),
            awsDriver: {
              ...f.awsDriver,
              describe: async () => ({
                state: "stopped",
                privateIp: "172.31.10.20",
                ...(options.isSpot === true ? { lifecycle: "spot" } : {}),
              }),
              start: async (input) => {
                if (options.startFails === undefined) return f.awsDriver.start(input);
                options.startFails();
                throw new Error("InsufficientInstanceCapacity");
              },
            },
          }),
        ),
      );
    });
  const stoppedAfterFailedCopy = {
    state: "stopped",
    stoppedAt: DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS)),
    pricingMode: "on-demand",
    error: "snapshot_export_failed",
  } as const;
  /** Sweeps until no box is being worked on in the background. */
  const sweepAndWait = Effect.gen(function* () {
    const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
    yield* mgr.reap();
    yield* eventually(
      mgr
        .reap()
        .pipe(
          Effect.map(
            ({ skipped }) =>
              !skipped.some(({ reason }) =>
                ["waking", "private_pull_in_progress"].includes(reason),
              ),
          ),
        ),
    );
  });

  it.effect(
    "deletes the disk of a settled box in one go when the box cannot send its ~/private files in time (AI-835)",
    () =>
      withPrivateHeavyBox(({ row, calls, missingOnMserv }) =>
        Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          yield* store.upsertBox(row());
          expect(yield* mgr.terminateBox("box-835")).toEqual({ ok: true });
          expect(missingOnMserv()).toEqual([]);
          expect(calls("terminate")).toBe(1);
          expect(calls("stop")).toBe(0);
          const settled = yield* store.getByBoxId("box-835");
          const archive = NodeFS.readFileSync(settled?.snapshotPath ?? "");
          expect(archive.equals(Buffer.alloc(5 * 1024 * 1024, "t-835"))).toBe(true);

          // A worktree that is too large is still refused, and its disk kept.
          yield* store.upsertBox(row({ threadId: "t-835-large" }));
          expect(yield* mgr.terminateBox("box-835")).toEqual({
            ok: false,
            reason: "snapshot_too_large",
          });
          expect(calls("terminate")).toBe(1);
        }),
      ),
  );

  it.effect(
    "sweeps a stopped box whose snapshot failed again until its disk can go, and never before every file is on mserv (AI-835)",
    () =>
      withPrivateHeavyBox(({ agent, row, calls, missingOnMserv }) =>
        Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const unreadable = "AI-835/usa-rs/src/7.ts";
          agent.state.failFsReadPaths.add(`/home/max/private/${unreadable}`);
          yield* store.upsertBox(row(stoppedAfterFailedCopy));

          yield* TestClock.adjust("3 hours");
          yield* sweepAndWait;
          expect(calls("start")).toBe(0);

          yield* TestClock.adjust("2 hours");
          yield* sweepAndWait;
          expect([calls("start"), calls("stop"), calls("terminate")]).toEqual([1, 1, 0]);
          expect(missingOnMserv()).toEqual([unreadable]);
          expect((yield* store.getByBoxId("box-835"))?.state).toBe("stopped");
          // The box's own ~/artifacts were never compared, so mserv's are not put over them.
          expect(agent.state.bootstraps.map((request) => request.artifactsBundleB64)).toEqual([
            undefined,
          ]);

          yield* sweepAndWait;
          expect(calls("start")).toBe(1);

          agent.state.failFsReadPaths.clear();
          yield* TestClock.adjust("5 hours");
          yield* sweepAndWait;
          expect(missingOnMserv()).toEqual([]);
          expect(calls("terminate")).toBe(1);
          expect(yield* store.getByBoxId("box-835")).toMatchObject({
            state: "hibernated",
            instanceId: null,
            error: null,
          });
        }),
      ),
  );

  it.effect.each([
    { refused: "600000000 > 524288000", limit: 2_147_483_648, retried: true },
    { refused: "600000000 > 524288000", limit: 524_288_000, retried: false },
    // Refused for its packed size: the worktree itself was within the limit.
    { refused: "600000000 > 2147483648", limit: 2_147_483_648, retried: false },
  ])(
    "a stopped box refused with $refused is tried again under a limit of $limit: $retried (AI-835)",
    ({ refused, limit, retried }) =>
      withPrivateHeavyBox(
        ({ row, calls, missingOnMserv }) =>
          Effect.gen(function* () {
            const store = yield* T4SessionBoxStore.T4SessionBoxStore;
            const error = `snapshot_too_large: ${refused} (.timing/dist/index.js.map (21MB))`;
            yield* store.upsertBox(
              row({ ...stoppedAfterFailedCopy, threadId: "t-835-large", error }),
            );
            yield* TestClock.adjust("5 hours");
            yield* sweepAndWait;
            expect([calls("start"), calls("terminate")]).toEqual(retried ? [1, 1] : [0, 0]);
            if (retried) expect(missingOnMserv()).toEqual([]);
            expect(yield* store.getByBoxId("box-835")).toMatchObject(
              retried
                ? { state: "hibernated", instanceId: null, error: null }
                : { state: "stopped", instanceId: "i-835", error },
            );
          }),
        { config: { maxSnapshotBytes: limit } },
      ),
  );

  it.effect(
    "starts a stopped box only for its files at first, and fully once such a copy has failed (AI-835)",
    () =>
      withPrivateHeavyBox(({ f, agent, row, calls, missingOnMserv }) =>
        Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const snapshotPath = NodePath.join(f.tmp, "good-snapshot.tar.zst");
          NodeFS.writeFileSync(snapshotPath, "good snapshot");
          const withGoodSnapshot = {
            ...stoppedAfterFailedCopy,
            error: null,
            snapshotPath,
            snapshotSha256: NodeCrypto.createHash("sha256").update("good snapshot").digest("hex"),
            snapshotCreatedAt: stoppedAfterFailedCopy.stoppedAt,
          };
          const unreadable = "/home/max/private/AI-835/usa-rs/src/7.ts";
          agent.state.failFsReadPaths.add(unreadable);
          agent.state.bootstrapped = false;
          yield* store.upsertBox(row(withGoodSnapshot));

          yield* TestClock.adjust("5 hours");
          yield* sweepAndWait;
          expect([calls("start"), calls("terminate")]).toEqual([1, 0]);
          expect(agent.state.bootstraps).toHaveLength(0);
          expect(agent.state.spawns).toHaveLength(0);
          expect((yield* store.getByBoxId("box-835"))?.error).toBe("private_pull_failed");

          agent.state.failFsReadPaths.clear();
          yield* TestClock.adjust("1 hour");
          yield* sweepAndWait;
          expect(agent.state.bootstraps).toHaveLength(1);
          expect(missingOnMserv()).toEqual([]);
          expect([calls("start"), calls("terminate")]).toEqual([2, 1]);
          expect(yield* store.getByBoxId("box-835")).toMatchObject({
            state: "hibernated",
            instanceId: null,
            error: null,
          });
        }),
      ),
  );

  it.effect(
    "waits longer after each failed copy from a stopped spot machine instead of starting it on every sweep (AI-835)",
    () =>
      withPrivateHeavyBox(
        ({ agent, row, calls, missingOnMserv }) =>
          Effect.gen(function* () {
            const store = yield* T4SessionBoxStore.T4SessionBoxStore;
            agent.state.failFsReadPaths.add("/home/max/private/AI-835/usa-rs/src/7.ts");
            yield* store.upsertBox(row(stoppedAfterFailedCopy));
            yield* TestClock.adjust("5 hours");
            for (let sweep = 0; sweep < 4; sweep += 1) yield* sweepAndWait;
            expect([calls("start"), calls("stop"), calls("terminate")]).toEqual([1, 1, 0]);

            yield* TestClock.adjust("11 minutes");
            for (let sweep = 0; sweep < 4; sweep += 1) yield* sweepAndWait;
            expect([calls("start"), calls("stop"), calls("terminate")]).toEqual([2, 2, 0]);

            agent.state.failFsReadPaths.clear();
            yield* TestClock.adjust("11 minutes");
            yield* sweepAndWait;
            expect(calls("start")).toBe(2);
            yield* TestClock.adjust("11 minutes");
            yield* sweepAndWait;
            expect([calls("start"), calls("terminate")]).toEqual([3, 1]);
            expect(missingOnMserv()).toEqual([]);
          }),
        { isSpot: true },
      ),
  );

  it.effect(
    "leaves a stopped box running for a thread that writes while its snapshot is retried (AI-835)",
    () =>
      withPrivateHeavyBox(({ agent, row, calls }) =>
        Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          agent.state.beforeCommand = (command) =>
            command === "tar" ? ["sleep", "60"] : undefined;
          yield* store.upsertBox(row(stoppedAfterFailedCopy));
          yield* TestClock.adjust("5 hours");
          yield* mgr.reap();
          yield* Effect.promise(() =>
            vi.waitFor(
              () => expect(agent.state.spawns.map(({ command }) => command)).toContain("tar"),
              10_000,
            ),
          );
          expect((yield* mgr.ensureBoxReady("box-835")).box.state).toBe("running");
          yield* sweepAndWait;
          expect((yield* store.getByBoxId("box-835"))?.state).toBe("running");
          expect([calls("start"), calls("stop"), calls("terminate")]).toEqual([1, 0, 0]);
        }),
      ),
  );

  it.effect(
    "waits longer after each failed start of a stopped box, and leaves the last free slot to threads (AI-835)",
    () => {
      let starts = 0;
      return withPrivateHeavyBox(
        ({ row }) =>
          Effect.gen(function* () {
            const store = yield* T4SessionBoxStore.T4SessionBoxStore;
            yield* store.upsertBox(row(stoppedAfterFailedCopy));
            yield* TestClock.adjust("5 hours");
            const active = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS + 5 * 3_600_000));
            yield* store.upsertBox(
              row({
                boxId: "box-other",
                threadId: "t-other",
                instanceId: "i-other",
                lastActiveAt: active,
              }),
            );
            yield* sweepAndWait;
            expect(starts).toBe(0);

            yield* store.updateBox("box-other", { state: "terminated", updatedAt: active });
            yield* sweepAndWait;
            expect(starts).toBe(1);
            for (const [failures, waitMinutes] of [10, 20, 40, 60].entries()) {
              yield* TestClock.adjust(`${waitMinutes - 1} minutes`);
              yield* sweepAndWait;
              expect(starts).toBe(failures + 1);
              yield* TestClock.adjust("1 minute");
              yield* sweepAndWait;
              expect(starts).toBe(failures + 2);
            }
            expect(yield* store.getByBoxId("box-835")).toMatchObject({
              state: "stopped",
              instanceId: "i-835",
              error: expect.stringMatching(
                /^snapshot_export_failed: .*InsufficientInstanceCapacity/,
              ),
            });
          }),
        {
          // The four retries that may run at once, and one for a thread.
          config: { maxRunning: 5 },
          startFails: () => {
            starts += 1;
          },
        },
      );
    },
  );

  it.effect(
    "keeps the box's own large ~/artifacts files when it wakes after powering itself off (AI-819)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const boxId = "box-819-poweroff";
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId,
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set(boxId, agent);
        const mib = 1024 * 1024;
        const onMserv = (name: string) => NodePath.join(f.homeDir, "artifacts/AI-819", name);
        const onBox = (name: string) =>
          NodePath.join(f.tmp, "agent/home/max/artifacts/AI-819", name);
        const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          yield* store.upsertBox(
            makeBoxRow({
              boxId,
              threadId: "t-819-poweroff",
              worktreePath: "/t3/worktrees/ai-819",
              branch: "fix/ai-819",
              instanceId: "i-819-poweroff",
              privateIp: "172.31.10.20",
              directEndpoint: agent.url,
              pricingMode: "on-demand",
              state: "stopped",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* mgr.ensureBoxReady(boxId);
          agent.writeArtifactFile("AI-819/plan.json", Buffer.alloc(17 * mib, 1), {
            mtimeMs: BASE_TIME_MS,
          });
          expect(yield* mgr.stopBox(boxId)).toEqual({ ok: true });
          expect(NodeFS.statSync(onMserv("plan.json")).size).toBe(17 * mib);

          // A new version of it, and a recording of which mserv has the first half second.
          yield* mgr.ensureBoxReady(boxId);
          agent.writeArtifactFile("AI-819/plan.json", Buffer.alloc(18 * mib, 2));
          agent.writeArtifactFile("AI-819/screen.webm", "start");
          agent.syncArtifacts(f.homeDir);
          agent.writeArtifactFile("AI-819/screen.webm", Buffer.alloc(20 * mib, 3));
          yield* mgr.recordBoxEvent({ boxId, event: "idle_poweroff" });
          agent.simulateReboot();
          NodeFS.writeFileSync(onMserv("review.json"), "{}");
          NodeFS.writeFileSync(onMserv("reference.bin"), Buffer.alloc(19 * mib, 4));

          yield* mgr.ensureBoxReady(boxId);
          expect(NodeFS.readFileSync(onBox("plan.json")).equals(Buffer.alloc(18 * mib, 2))).toBe(
            true,
          );
          expect(NodeFS.statSync(onBox("screen.webm")).size).toBe(20 * mib);
          expect(NodeFS.readFileSync(onBox("review.json"), "utf8")).toBe("{}");
          expect(NodeFS.statSync(onBox("reference.bin")).size).toBe(19 * mib);

          expect(yield* mgr.stopBox(boxId)).toEqual({ ok: true });
          expect(NodeFS.statSync(onMserv("plan.json")).size).toBe(18 * mib);
          expect(NodeFS.statSync(onMserv("screen.webm")).size).toBe(20 * mib);

          // Without the box's file list nothing of mserv's is unpacked over it.
          yield* mgr.ensureBoxReady(boxId);
          agent.writeArtifactFile("AI-819/plan.json", Buffer.alloc(21 * mib, 5));
          yield* mgr.recordBoxEvent({ boxId, event: "idle_poweroff" });
          agent.simulateReboot();
          agent.state.failFsListPaths.add("/home/max/artifacts/AI-819");
          yield* mgr.ensureBoxReady(boxId);
          expect(NodeFS.statSync(onBox("plan.json")).size).toBe(21 * mib);
        }).pipe(Effect.provide(buildManagerLayer(f, { healthPollIntervalMs: 10 })));
      }),
  );

  it.effect.each(["checked", "unchecked"] as const)(
    "starts a stopped box whose session put links and files where mserv has old folders: %s disk (AI-895)",
    (disk) =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const boxId = "box-895";
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId,
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set(boxId, agent);
        const boxHome = NodePath.join(f.tmp, "agent/home/max");
        const folders = ["private", "artifacts"] as const;
        const write = (path: string, text: string, mtimeMs: number) => {
          NodeFS.mkdirSync(NodePath.dirname(path), { recursive: true });
          NodeFS.writeFileSync(path, text);
          NodeFS.utimesSync(path, mtimeMs / 1000, mtimeMs / 1000);
        };
        const work = NodePath.join(boxHome, "work/base");
        write(NodePath.join(work, "own.ts"), "session", BASE_TIME_MS);
        for (const folder of folders) {
          const onMserv = (rel: string) => NodePath.join(f.homeDir, folder, "AI-895", rel);
          const onBox = (rel: string) => NodePath.join(boxHome, folder, "AI-895", rel);
          for (const rel of ["linked/old.ts", "dangling/old.ts", "file/old.ts", "lacks/new.txt"]) {
            write(onMserv(rel), "mserv", BASE_TIME_MS);
          }
          for (const [rel, aheadMs] of [
            ["older.txt", -60_000],
            ["same.txt", 0],
            ["newer.txt", 60_000],
          ] as const) {
            write(onMserv(rel), "mserv", BASE_TIME_MS + aheadMs);
            write(onBox(rel), "box", BASE_TIME_MS);
          }
          NodeFS.symlinkSync(work, onBox("linked"));
          NodeFS.symlinkSync("gone", onBox("dangling"));
          NodeFS.writeFileSync(onBox("file"), "box");
        }
        const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
        const stoppedBox = makeBoxRow({
          boxId,
          threadId: "t-895",
          worktreePath: "/t3/worktrees/ai-895",
          branch: "fix/ai-895",
          instanceId: "i-895",
          pricingMode: "on-demand",
          state: "stopped",
          sessionMetadataJson:
            disk === "checked" ? JSON.stringify({ homeFoldersCopied: true }) : null,
          lastActiveAt: nowIso,
          createdAt: nowIso,
          updatedAt: nowIso,
        });
        const textsOnBox = (folder: string) =>
          ["lacks/new.txt", "older.txt", "same.txt", "newer.txt"].map((rel) => {
            const path = NodePath.join(boxHome, folder, "AI-895", rel);
            return NodeFS.existsSync(path) ? NodeFS.readFileSync(path, "utf8") : null;
          });

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;

          // A box that cannot list its folders starts too, and keeps its files as they are.
          yield* store.upsertBox(stoppedBox);
          for (const folder of folders) {
            agent.state.failFsListPaths.add(`/home/max/${folder}/AI-895`);
          }
          expect((yield* mgr.ensureBoxReady(boxId)).box.state).toBe("running");
          for (const folder of folders) {
            expect(textsOnBox(folder)).toEqual([null, "box", "box", "box"]);
          }

          agent.state.failFsListPaths.clear();
          agent.simulateReboot();
          yield* store.upsertBox(stoppedBox);
          for (const calls of [agent.state.fsListCalls, agent.state.fsStatCalls]) calls.length = 0;
          agent.state.spawns.length = 0;
          expect((yield* mgr.ensureBoxReady(boxId)).box.state).toBe("running");
          const isChecked = disk === "checked";
          expect(textsOnBox("private")).toEqual([
            isChecked ? "mserv" : null,
            "box",
            "box",
            isChecked ? "mserv" : "box",
          ]);
          expect(textsOnBox("artifacts")).toEqual(
            isChecked ? ["mserv", "box", "box", "mserv"] : ["mserv", "mserv", "mserv", "mserv"],
          );
          for (const folder of folders) {
            const onBox = (rel: string) => NodePath.join(boxHome, folder, "AI-895", rel);
            expect(NodeFS.readlinkSync(onBox("linked"))).toBe(work);
            expect(NodeFS.readlinkSync(onBox("dangling"))).toBe("gone");
            expect(NodeFS.readFileSync(onBox("file"), "utf8")).toBe("box");
          }
          expect(NodeFS.readdirSync(work)).toEqual(["own.ts"]);
          // One list for each folder: before the box takes commands by folder, then by command.
          expect(agent.state.fsListCalls.toSorted()).toEqual([
            "/home/max/artifacts",
            "/home/max/artifacts/AI-895",
          ]);
          expect(agent.state.fsStatCalls).toEqual(
            isChecked ? ["/home/max/artifacts", "/home/max/private"] : ["/home/max/artifacts"],
          );
          expect(agent.state.spawns.map(({ command }) => command)).toEqual(
            isChecked ? ["bash", "sh"] : [],
          );
        }).pipe(Effect.provide(buildManagerLayer(f, { healthPollIntervalMs: 10 })));
      }),
  );

  it.effect.each(["checked", "checked, not listed", "unchecked", "new"] as const)(
    "keeps another session's newer ~/private file when a started box sends all its files again: %s disk (AI-895)",
    (disk) => {
      const keptLines: Array<unknown> = [];
      return Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const boxId = "box-895-again";
        const bootstrapped = Promise.withResolvers<void>();
        const firstRoundSent = Promise.withResolvers<void>();
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId,
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent"),
              onBootstrap: () => {
                bootstrapped.resolve();
                return firstRoundSent.promise;
              },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set(boxId, agent);
        const folder = NodePath.join(f.homeDir, "private/AI-895");
        const textOnMserv = (name: string) =>
          NodeFS.readFileSync(NodePath.join(folder, name), "utf8");
        const writeOnMserv = (name: string, text: string, aheadMs: number) => {
          NodeFS.mkdirSync(folder, { recursive: true });
          const at = (BASE_TIME_MS + aheadMs) / 1000;
          NodeFS.writeFileSync(NodePath.join(folder, name), text);
          NodeFS.utimesSync(NodePath.join(folder, name), at, at);
        };
        const writeOnBox = (name: string, text: string, aheadMs: number) =>
          agent.writePrivateFile(`AI-895/${name}`, text, { mtimeMs: BASE_TIME_MS + aheadMs });
        const textOnBox = (name: string) =>
          NodeFS.readFileSync(NodePath.join(f.tmp, "agent/home/max/private/AI-895", name), "utf8");

        writeOnMserv("plan.md", "the other session's", 60_000);
        writeOnMserv("report.md", "old", -60_000);
        if (disk !== "new") {
          writeOnBox("plan.md", "old", 0);
          writeOnBox("report.md", "this session's", 0);
        }
        if (disk === "checked, not listed") {
          agent.state.failFsListPaths.add("/home/max/private/AI-895");
        }
        const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          yield* store.upsertBox(
            makeBoxRow({
              boxId,
              threadId: "t-895-again",
              worktreePath: "/t3/worktrees/ai-895",
              branch: "fix/ai-895",
              instanceId: disk === "new" ? null : "i-895-again",
              pricingMode: "on-demand",
              state: disk === "new" ? "hibernated" : "stopped",
              sessionMetadataJson: disk.startsWith("checked")
                ? JSON.stringify({ homeFoldersCopied: true })
                : null,
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const start = yield* Effect.forkChild(mgr.ensureBoxReady(boxId));
          yield* Effect.promise(() => bootstrapped.promise);
          const firstRound = agent.takeUnsentPrivate();
          expect(firstRound).toHaveLength(disk === "new" ? 0 : 2);
          yield* Effect.forEach(firstRound, (file) => sendPrivate(mgr, file));
          // A box that missed the answer sends the same files once more.
          yield* Effect.forEach(firstRound, (file) => sendPrivate(mgr, file));
          expect(textOnMserv("plan.md")).toBe("the other session's");
          expect(textOnMserv("report.md")).toBe(disk === "new" ? "old" : "this session's");
          firstRoundSent.resolve();
          expect((yield* Fiber.join(start)).box.state).toBe("running");
          expect(textOnBox("plan.md")).toBe(
            disk === "checked" || disk === "new" ? "the other session's" : "old",
          );

          // The box sends back what T3 just put there; the other session went on writing.
          writeOnMserv("plan.md", "the other session's next", 120_000);
          yield* Effect.forEach(agent.takeUnsentPrivate(), (file) => sendPrivate(mgr, file));
          expect(textOnMserv("plan.md")).toBe("the other session's next");

          // A file put back with its old time is a change this session made.
          for (const name of ["plan.md", "report.md"]) writeOnBox(name, "put back", -3_600_000);
          yield* Effect.forEach(agent.takeUnsentPrivate(), (file) => sendPrivate(mgr, file));
          expect(textOnMserv("plan.md")).toBe("put back");
          expect(textOnMserv("report.md")).toBe("put back");
        }).pipe(Effect.provide(buildManagerLayer(f, { healthPollIntervalMs: 10 })));
        // One line for them all, after a minute or, as here, when T3 stops.
        expect(keptLines).toEqual(
          disk === "new" ? [] : [{ boxId, count: 1, names: ["~/private/AI-895/plan.md"] }],
        );
      }).pipe(
        Effect.provide(
          Logger.layer([
            Logger.make(({ message }) => {
              const [text, details] = Array.isArray(message) ? message : [message];
              if (String(text).startsWith("t4 session box sent older files")) {
                keptLines.push(details);
              }
            }),
          ]),
        ),
      );
    },
  );

  it.effect.each(["unchecked", "new"] as const)(
    "a box that asks before it sends never puts an old ~/private file over a newer one: %s disk (AI-912)",
    (disk) =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const boxId = "box-912";
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId,
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set(boxId, agent);
        const onMserv = (name: string) => NodePath.join(f.homeDir, "private/AI-912", name);
        const textOnMserv = (name: string) => NodeFS.readFileSync(onMserv(name), "utf8");
        const writeOnMserv = (name: string, text: string, aheadMs: number) => {
          NodeFS.mkdirSync(onMserv(""), { recursive: true });
          const at = (BASE_TIME_MS + aheadMs) / 1000;
          NodeFS.writeFileSync(onMserv(name), text);
          NodeFS.utimesSync(onMserv(name), at, at);
        };
        const fromBox = (name: string, text: string, aheadMs: number) =>
          boxFile("private", `AI-912/${name}`, text, { mtimeMs: BASE_TIME_MS + aheadMs });

        // The unpack of the late files waits between its end and T3 hearing of it.
        const unpacked = NodePath.join(f.tmp, "unpacked");
        const goOn = NodePath.join(f.tmp, "go-on");
        NodeChildProcess.execFileSync("mkfifo", [unpacked, goOn]);
        agent.state.beforeCommand = (command, args) =>
          command === "sh"
            ? [
                "bash",
                "-c",
                'sh "${@:3}"; code=$?; echo > "$1"; read -r < "$2"; exit $code',
                "bash",
                unpacked,
                goOn,
                ...args,
              ]
            : undefined;
        writeOnMserv("asked-early.md", "placed", 0);
        writeOnMserv("asked-late.md", "placed", 0);
        const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const sync = (...files: ReadonlyArray<BoxFile>) =>
            sendFiles(mgr, boxId, files).pipe(
              Effect.map((results) => results.map(({ state }) => state)),
            );
          yield* store.upsertBox(
            makeBoxRow({
              boxId,
              threadId: "t-912",
              worktreePath: "/t3/worktrees/ai-912",
              branch: "fix/ai-912",
              instanceId: disk === "new" ? null : "i-912",
              pricingMode: "on-demand",
              state: disk === "new" ? "hibernated" : "stopped",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const early = fromBox("asked-early.md", "placed", 0);
          const late = fromBox("asked-late.md", "placed", 0);
          const putBack = fromBox("asked-early.md", "put back", -3_600_000);
          if (disk === "new") {
            const start = yield* Effect.forkChild(mgr.ensureBoxReady(boxId));
            yield* Effect.promise(() => NodeFS.promises.readFile(unpacked));
            expect(
              NodeFS.readdirSync(NodePath.join(f.tmp, "agent/home/max/private/AI-912")),
            ).toEqual(["asked-early.md", "asked-late.md"]);
            expect(yield* sync(withoutBytes(early))).toEqual(["have"]);
            yield* Effect.promise(() => NodeFS.promises.writeFile(goOn, "\n"));
            expect((yield* Fiber.join(start)).box.state).toBe("running");
          } else {
            expect((yield* mgr.ensureBoxReady(boxId)).box.state).toBe("running");
            expect(yield* sync(withoutBytes(early))).toEqual(["have"]);
          }

          // The other session goes on writing; then the box asks about the copies T3 gave it.
          for (const name of ["asked-early.md", "asked-late.md"]) {
            writeOnMserv(name, "the other session's next", 60_000);
          }
          expect(yield* sync(withoutBytes(late), late)).toEqual(["kept", "kept"]);
          expect(textOnMserv("asked-late.md")).toBe("the other session's next");

          // Other content is this session's own change, with an old time too.
          expect(yield* sync(withoutBytes(putBack))).toEqual(["send"]);
          expect(yield* sync(putBack)).toEqual(["ok"]);
          expect(textOnMserv("asked-early.md")).toBe("put back");
          expect(yield* sync(fromBox("asked-late.md", "changed", 120_000))).toEqual(["ok"]);
          expect(textOnMserv("asked-late.md")).toBe("changed");

          // A file T3 did not place is the session's own on a new disk, and may be old on its own disk.
          writeOnMserv("own.md", "the other session's", 60_000);
          const own = fromBox("own.md", "this session's", 0);
          expect(yield* sync(withoutBytes(own))).toEqual([disk === "new" ? "send" : "kept"]);
          expect(yield* sync(own)).toEqual([disk === "new" ? "ok" : "kept"]);
        }).pipe(
          Effect.provide(
            buildManagerLayer(f, { healthPollIntervalMs: 10, maxPrivateBundleBytes: 1 }),
          ),
        );
      }),
  );

  it.effect(
    "starts no further file of a request after its time limit, and forgets that the rest came (AI-912)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const START_LIMIT_MS = 400;
        const boxId = "box-912-later";
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId,
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set(boxId, agent);
        const plan = NodePath.join(f.homeDir, "private/AI-912/plan.md");
        NodeFS.mkdirSync(NodePath.dirname(plan), { recursive: true });
        NodeFS.writeFileSync(plan, "the other session's");
        NodeFS.utimesSync(plan, BASE_TIME_MS / 1000, BASE_TIME_MS / 1000);
        const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
        const oldPlan = (text: string) =>
          boxFile("private", "AI-912/plan.md", text, { mtimeMs: BASE_TIME_MS - 60_000 });

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          yield* store.upsertBox(
            makeBoxRow({
              boxId,
              threadId: "t-912-later",
              worktreePath: "/t3/worktrees/ai-912",
              instanceId: "i-912-later",
              state: "stopped",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* mgr.ensureBoxReady(boxId);

          const slowDisk = Promise.withResolvers<void>();
          for (let slot = 0; slot < 2; slot += 1) void withCopySlot(() => slowDisk.promise);
          const request = yield* sendFiles(mgr, boxId, [
            boxFile("artifacts", "AI-912/1.txt", "1"),
            boxFile("artifacts", "AI-912/2.txt", "2"),
            boxFile("artifacts", "AI-912/3.txt", "3"),
            oldPlan("old"),
          ]).pipe(Effect.forkChild({ startImmediately: true }));
          yield* Effect.promise(() =>
            untilInTurn(NodePath.join(f.homeDir, "artifacts/AI-912/2.txt")),
          );
          // oxlint-disable-next-line t3code/no-real-time-wait-in-tests -- the file thread has its own, real clock.
          yield* Effect.promise(() => NodeTimersPromises.setTimeout(START_LIMIT_MS));
          slowDisk.resolve();
          expect((yield* Fiber.join(request)).map(({ state }) => state)).toEqual([
            "ok",
            "ok",
            "later",
            "later",
          ]);
          expect(NodeFS.readdirSync(NodePath.join(f.homeDir, "artifacts/AI-912"))).toEqual([
            "1.txt",
            "2.txt",
          ]);

          // Had the late one counted as the first content, this one would be a change and be written.
          expect(yield* sendFiles(mgr, boxId, [oldPlan("old, but another text")])).toEqual([
            { state: "kept" },
          ]);
          expect(NodeFS.readFileSync(plan, "utf8")).toBe("the other session's");
        }).pipe(
          Effect.provide(
            buildManagerLayer(f, {
              healthPollIntervalMs: 10,
              boxFiles: { startLimitMs: START_LIMIT_MS },
            }),
          ),
        );
      }),
  );

  it.effect(
    "gives a new disk an issue folder over the bundle budget, carries on after a stop, and copies linked files while the box runs (AI-819)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const boxId = "box-819-new-disk";
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId,
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set(boxId, agent);
        const mservFolder = NodePath.join(f.homeDir, "artifacts", "AI-819");
        const boxFolder = NodePath.join(f.tmp, "agent", "home/max/artifacts/AI-819");
        const madeAtMs = BASE_TIME_MS - 86_400_000;
        NodeFS.mkdirSync(mservFolder, { recursive: true });
        for (const [name, size] of [
          ["notes.md", 100],
          ["first.png", 40_000],
          ["second.png", 50_000],
          ["over-the-cap.mp4", 300_000],
        ] as const) {
          NodeFS.writeFileSync(NodePath.join(mservFolder, name), NodeCrypto.randomBytes(size));
          NodeFS.utimesSync(NodePath.join(mservFolder, name), madeAtMs / 1000, madeAtMs / 1000);
        }
        const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const waitForRestore = eventually(
            store.getByBoxId(boxId).pipe(
              Effect.map((row) => {
                const meta = JSON.parse(
                  row?.sessionMetadataJson ?? "{}",
                ) as T4SessionBoxManager.SessionBoxProviderMetadata;
                return (
                  meta.artifactsRestorePending === undefined &&
                  NodeFS.existsSync(NodePath.join(boxFolder, "second.png"))
                );
              }),
            ),
          );

          yield* store.upsertBox(
            makeBoxRow({
              boxId,
              threadId: "t-819-new-disk",
              worktreePath: "/t3/worktrees/ai-819",
              branch: "fix/ai-819",
              state: "hibernated",
              pricingMode: "on-demand",
              hibernatedAt: nowIso,
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* mgr.ensureBoxReady(boxId);
          yield* waitForRestore;
          expect(agent.state.fsWriteCalls.map((call) => NodePath.basename(call.path))).toEqual([
            "second.png",
          ]);
          const restored = NodeFS.readdirSync(boxFolder).toSorted();
          expect(restored).toEqual(["first.png", "notes.md", "second.png"]);
          for (const name of restored) {
            expect(Math.round(NodeFS.statSync(NodePath.join(boxFolder, name)).mtimeMs)).toBe(
              madeAtMs,
            );
          }

          // Nothing travels back: the box sends no file again and the next stop fetches none.
          expect(agent.syncArtifacts(f.homeDir)).toEqual([]);
          agent.state.fsReadCalls.length = 0;
          expect(yield* mgr.stopBox(boxId)).toEqual({ ok: true });
          expect(agent.state.fsReadCalls).toEqual([]);
          expect(NodeFS.readdirSync(mservFolder)).toHaveLength(4);

          // A box that stopped before the last file arrived gets it at its next start.
          NodeFS.rmSync(NodePath.join(boxFolder, "second.png"));
          yield* store.updateBox(boxId, {
            sessionMetadataJson: JSON.stringify({ artifactsRestorePending: true }),
            updatedAt: nowIso,
          });
          yield* mgr.ensureBoxReady(boxId);
          yield* waitForRestore;

          const video = NodeCrypto.randomBytes(17 * 1024 * 1024);
          agent.writeArtifactFile("AI-819/walkthrough.mp4", video, { mtimeMs: BASE_TIME_MS });
          yield* mgr.copyLinkedArtifacts("t-819-new-disk", [
            "Done: [walkthrough](https://files.example/dl/usa-rs/AI-819/walkthrough.mp4)",
          ]);
          const copied = NodePath.join(mservFolder, "walkthrough.mp4");
          yield* eventually(Effect.sync(() => NodeFS.existsSync(copied)));
          expect(NodeFS.readFileSync(copied).equals(video)).toBe(true);
        }).pipe(
          Effect.provide(
            buildManagerLayer(f, {
              healthPollIntervalMs: 10,
              maxArtifactsBundleBytes: 64 * 1024,
              maxArtifactsRestoreBytes: 200_000,
            }),
          ),
        );
      }),
  );

  it.effect(
    "bootstrapEnv propagates T4_SESSION_BOX_JOBS_ENABLED, T4_SESSION_BOX_JOB_CPUS, and T4_SESSION_BOX_JOB_MAX_JOBS across disabled, devbox.json, devbox.mode, and env overrides with clamping (AI-766)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));

        const runBootstrapCase = (opts: {
          readonly boxId: string;
          readonly repoName: string;
          readonly env?: NodeJS.ProcessEnv;
          readonly devboxJson?: Record<string, unknown>;
          readonly devboxMode?: string;
        }) =>
          Effect.gen(function* () {
            const f = yield* Effect.acquireRelease(
              Effect.sync(() => makeFixture()),
              (fixture) => Effect.sync(() => fixture.cleanup()),
            );
            const configDir = NodePath.join(f.homeDir, ".config", "t4");
            NodeFS.mkdirSync(configDir, { recursive: true });
            const devboxConfigPath = NodePath.join(configDir, "devbox.json");
            if (opts.devboxJson !== undefined) {
              NodeFS.writeFileSync(devboxConfigPath, JSON.stringify(opts.devboxJson), "utf8");
            }
            if (opts.devboxMode !== undefined) {
              NodeFS.writeFileSync(
                NodePath.join(configDir, "devbox.mode"),
                opts.devboxMode,
                "utf8",
              );
            }
            const agent = yield* Effect.acquireRelease(
              Effect.promise(() =>
                startMockSessionAgent({
                  boxId: opts.boxId,
                  client: "usa-rs",
                  publicKey: f.pair.publicKey,
                  fsRoot: NodePath.join(f.tmp, `agent-${opts.boxId}`),
                }),
              ),
              (started) => Effect.promise(() => started.close()),
            );
            f.agentByBoxId.set(opts.boxId, agent);
            const layer = buildManagerLayer(f, {
              env: {
                HOME: f.homeDir,
                T4_SESSION_BOX_DEVBOX_CONFIG: devboxConfigPath,
                ...opts.env,
              },
            });
            return yield* Effect.gen(function* () {
              const store = yield* T4SessionBoxStore.T4SessionBoxStore;
              const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
              yield* store.upsertBox(
                makeBoxRow({
                  boxId: opts.boxId,
                  threadId: `t-${opts.boxId}`,
                  worktreePath: `/t3/worktrees/${opts.boxId}`,
                  state: "provisioning",
                  sessionMetadataJson: JSON.stringify({ repoName: opts.repoName }),
                  lastActiveAt: nowIso,
                  createdAt: nowIso,
                  updatedAt: nowIso,
                }),
              );
              yield* mgr.ensureBoxReady(opts.boxId);
              return agent.state.bootstraps[0]?.env ?? {};
            }).pipe(Effect.provide(layer));
          });

        // 1. Disabled by default when no devbox.json / devbox.mode / T4_DEVBOX is configured.
        const disabledEnv = yield* runBootstrapCase({
          boxId: "box-jobs-disabled",
          repoName: "usa-rs",
        });
        expect(disabledEnv).toMatchObject({
          T4_SESSION_BOX_JOBS_ENABLED: "0",
          T4_SESSION_BOX_JOB_CPUS: "16",
          T4_SESSION_BOX_JOB_MAX_JOBS: "6",
        });

        // 2. Enabled via devbox.json with custom jobCpus/maxJobs and per-project opt-out.
        const jsonConfig = {
          enabled: true,
          scope: "all",
          jobCpus: 32,
          maxJobs: 8,
          projects: {
            "usa-rs": { enabled: true },
            "shopify-theme-v2": { enabled: false },
          },
        };
        const enabledJsonEnv = yield* runBootstrapCase({
          boxId: "box-jobs-json-on",
          repoName: "usa-rs",
          devboxJson: jsonConfig,
        });
        expect(enabledJsonEnv).toMatchObject({
          T4_SESSION_BOX_JOBS_ENABLED: "1",
          T4_SESSION_BOX_JOB_CPUS: "32",
          T4_SESSION_BOX_JOB_MAX_JOBS: "8",
        });

        const optedOutRepoEnv = yield* runBootstrapCase({
          boxId: "box-jobs-json-repo-off",
          repoName: "shopify-theme-v2",
          devboxJson: jsonConfig,
        });
        expect(optedOutRepoEnv).toMatchObject({
          T4_SESSION_BOX_JOBS_ENABLED: "0",
          T4_SESSION_BOX_JOB_CPUS: "32",
          T4_SESSION_BOX_JOB_MAX_JOBS: "8",
        });

        // 3. Enabled via devbox.mode for listed project only.
        const modeOnEnv = yield* runBootstrapCase({
          boxId: "box-jobs-mode-on",
          repoName: "usa-rs",
          devboxMode: "aws-opt-in\nprojects: usa-rs\n",
        });
        expect(modeOnEnv.T4_SESSION_BOX_JOBS_ENABLED).toBe("1");

        const modeOffEnv = yield* runBootstrapCase({
          boxId: "box-jobs-mode-off",
          repoName: "other-repo",
          devboxMode: "aws-opt-in\nprojects: usa-rs\n",
        });
        expect(modeOffEnv.T4_SESSION_BOX_JOBS_ENABLED).toBe("0");

        // 4. T4_DEVBOX env override + upper/lower clamping of CPUs (2..96) and maxJobs (1..50).
        const clampedHighEnv = yield* runBootstrapCase({
          boxId: "box-jobs-clamp-hi",
          repoName: "usa-rs",
          env: {
            T4_DEVBOX: "aws",
            T4_DEVBOX_JOB_CPUS: "256",
            T4_DEVBOX_MAX_JOBS: "99",
          },
        });
        expect(clampedHighEnv).toMatchObject({
          T4_SESSION_BOX_JOBS_ENABLED: "1",
          T4_SESSION_BOX_JOB_CPUS: "96",
          T4_SESSION_BOX_JOB_MAX_JOBS: "50",
        });

        const clampedLowEnv = yield* runBootstrapCase({
          boxId: "box-jobs-clamp-lo",
          repoName: "usa-rs",
          env: {
            T4_DEVBOX: "aws-opt-in",
            T4_DEVBOX_JOB_CPUS: "1",
            T4_DEVBOX_MAX_JOBS: "0",
          },
        });
        expect(clampedLowEnv).toMatchObject({
          T4_SESSION_BOX_JOBS_ENABLED: "1",
          T4_SESSION_BOX_JOB_CPUS: "2",
          T4_SESSION_BOX_JOB_MAX_JOBS: "1",
        });
      }),
  );

  it.effect(
    "handleDevboxJob and openDevboxJobFetch validate inputs, enforce server-side fields, stream stdin to devboxBin, authorize fetch, reject symlinks, and mark fetched_by_box (AI-766)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
        const devboxStateDir = NodePath.join(f.tmp, "devbox-state");
        const jobsDir = NodePath.join(devboxStateDir, "jobs");
        NodeFS.mkdirSync(jobsDir, { recursive: true });

        const driverCalls: Array<T4SessionBoxManager.DevboxJobDriverInput> = [];
        let nextDriverResult: T4SessionBoxManager.DevboxJobDriverResult = {
          ok: true,
          state: "queued",
          activeJobs: 6,
          maxJobs: 6,
        };

        const layer = buildManagerLayer(f, {
          env: {
            HOME: f.homeDir,
            T4_DEVBOX_STATE: devboxStateDir,
          },
          devboxJobDriver: async (input) => {
            driverCalls.push(input);
            return nextDriverResult;
          },
        });

        const validPubKey =
          "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl job@box";

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;

          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-job-1",
              threadId: "t-job-owner",
              worktreePath: "/t3/worktrees/usa-3583",
              state: "running",
              sessionMetadataJson: JSON.stringify({ repoName: "usa-rs" }),
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-job-replacement",
              threadId: "t-job-owner",
              worktreePath: "/t3/worktrees/usa-3583",
              state: "running",
              sessionMetadataJson: JSON.stringify({ repoName: "usa-rs" }),
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-job-other",
              threadId: "t-other-thread",
              worktreePath: "/t3/worktrees/other",
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-job-term",
              threadId: "t-term",
              worktreePath: "/t3/worktrees/term",
              state: "terminated",
              terminatedAt: nowIso,
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          // 1. Unknown and terminated boxes return 404.
          expect(
            (yield* mgr.handleDevboxJob({ boxId: "box-missing", action: "list" })).status,
          ).toBe(404);
          expect(
            (yield* mgr.handleDevboxJob({ boxId: "box-job-term", action: "list" })).status,
          ).toBe(404);

          // 2. Reject invalid sshPublicKey (RSA, newlines, CR, NUL, leading flags, missing).
          for (const badKey of [
            "",
            "ssh-rsa AAAAB3NzaC1yc2EAAAADAQABAAABAQDf1234567890123456789012345678901234567890",
            `${validPubKey}\ncommand="id"`,
            `${validPubKey}\rcomment`,
            `${validPubKey}\0null`,
            `-o ProxyCommand=sh ${validPubKey}`,
            `command="sh" ${validPubKey}`,
          ]) {
            const res = yield* mgr.handleDevboxJob({
              boxId: "box-job-1",
              action: "start",
              sshPublicKey: badKey,
            });
            expect(res.status).toBe(400);
          }

          // 3. Reject out-of-bounds numeric/array args & bad jobId.
          expect(
            (yield* mgr.handleDevboxJob({
              boxId: "box-job-1",
              action: "start",
              sshPublicKey: validPubKey,
              cpus: 1,
            })).status,
          ).toBe(400);
          expect(
            (yield* mgr.handleDevboxJob({
              boxId: "box-job-1",
              action: "start",
              sshPublicKey: validPubKey,
              cpus: 97,
            })).status,
          ).toBe(400);
          expect(
            (yield* mgr.handleDevboxJob({
              boxId: "box-job-1",
              action: "start",
              sshPublicKey: validPubKey,
              diskGb: 19,
            })).status,
          ).toBe(400);
          expect(
            (yield* mgr.handleDevboxJob({
              boxId: "box-job-1",
              action: "start",
              sshPublicKey: validPubKey,
              maxHours: 24.5,
            })).status,
          ).toBe(400);
          expect(
            (yield* mgr.handleDevboxJob({
              boxId: "box-job-1",
              action: "start",
              sshPublicKey: validPubKey,
              cmd: Array.from({ length: 65 }, (_, i) => `arg-${i}`),
            })).status,
          ).toBe(400);
          expect(
            (yield* mgr.handleDevboxJob({
              boxId: "box-job-1",
              action: "status",
              jobId: "NOT-HEX-1234",
            })).status,
          ).toBe(400);
          expect(
            (yield* mgr.handleDevboxJob({
              boxId: "box-job-1",
              action: "log",
              jobId: "abcdef012345",
              offset: -1,
            })).status,
          ).toBe(400);
          expect(
            (yield* mgr.handleDevboxJob({
              boxId: "box-job-1",
              action: "log",
              jobId: "abcdef012345",
              maxBytes: 4_194_305,
            })).status,
          ).toBe(400);
          expect(driverCalls).toHaveLength(0);

          // 4. Forward all 8 actions with server-verified fields and correct timeouts (180s start, 30s others).
          const startQueued = yield* mgr.handleDevboxJob({
            boxId: "box-job-1",
            action: "start",
            sshPublicKey: validPubKey,
            cpus: 32,
            diskGb: 200,
            maxHours: 4,
            cmd: ["bash", "backend/api/data/usa3583_burst.sh", "two"],
            cwd: "/t3/worktrees/usa-3583",
          });
          expect(startQueued).toEqual({
            status: 200,
            body: { ok: true, state: "queued", activeJobs: 6, maxJobs: 6 },
          });
          expect(driverCalls[0]).toEqual({
            action: "start",
            timeoutMs: 180_000,
            payload: {
              sshPublicKey: validPubKey,
              cpus: 32,
              diskGb: 200,
              maxHours: 4,
              cmd: ["bash", "backend/api/data/usa3583_burst.sh", "two"],
              cwd: "/t3/worktrees/usa-3583",
              boxId: "box-job-1",
              threadId: "t-job-owner",
              worktree: "/t3/worktrees/usa-3583",
              repo: "usa-rs",
              client: "usa-rs",
            },
          });

          nextDriverResult = { ok: true, state: "running" };
          for (const req of [
            { boxId: "box-job-1", action: "status", jobId: "abcdef012345" },
            { boxId: "box-job-1", action: "heartbeat", jobId: "abcdef012345" },
            { boxId: "box-job-1", action: "started", jobId: "abcdef012345" },
            { boxId: "box-job-1", action: "list" },
            {
              boxId: "box-job-1",
              action: "log",
              jobId: "abcdef012345",
              offset: 128,
              maxBytes: 65536,
            },
            {
              boxId: "box-job-1",
              action: "finish",
              jobId: "abcdef012345",
              exitCode: 0,
              fetched: "worktree",
            },
            { boxId: "box-job-1", action: "cancel", jobId: "abcdef012345" },
          ] as const) {
            const res = yield* mgr.handleDevboxJob(req);
            expect(res.status).toBe(200);
            expect(driverCalls.at(-1)?.timeoutMs).toBe(30_000);
            expect(driverCalls.at(-1)?.action).toBe(req.action);
            expect(driverCalls.at(-1)?.payload).toMatchObject({
              boxId: "box-job-1",
              threadId: "t-job-owner",
              worktree: "/t3/worktrees/usa-3583",
              repo: "usa-rs",
              client: "usa-rs",
            });
          }

          // 5. Driver error status mapping (explicit status vs default 500).
          nextDriverResult = { ok: false, status: 403, error: "not owner" };
          expect(
            yield* mgr.handleDevboxJob({
              boxId: "box-job-1",
              action: "cancel",
              jobId: "abcdef012345",
            }),
          ).toEqual({ status: 403, body: { ok: false, status: 403, error: "not owner" } });

          nextDriverResult = { ok: false, error: "aws error" };
          expect(
            yield* mgr.handleDevboxJob({
              boxId: "box-job-1",
              action: "status",
              jobId: "abcdef012345",
            }),
          ).toEqual({ status: 500, body: { ok: false, error: "aws error" } });

          // 6. openDevboxJobFetch: streams zstd, allows same-thread replacement box, rejects cross-thread & symlinks, marks fetched_by_box.
          const zstJobId = "112233445566";
          const zstMetaPath = NodePath.join(jobsDir, `${zstJobId}.json`);
          const zstBytes = Buffer.from("fake-zstd-archive-bytes-0123456789", "utf8");
          NodeFS.writeFileSync(
            zstMetaPath,
            JSON.stringify({
              key: zstJobId,
              session_box_id: "box-job-1",
              thread: "t-job-owner",
            }),
            "utf8",
          );
          NodeFS.writeFileSync(NodePath.join(jobsDir, `${zstJobId}.fetched.tar.zst`), zstBytes);

          // Cross-thread box rejected with 403.
          const crossRes = yield* mgr.openDevboxJobFetch({
            boxId: "box-job-other",
            jobId: zstJobId,
          });
          expect(crossRes).toMatchObject({ ok: false, status: 403 });

          // Replacement box for the same thread succeeds and marks fetched_by_box after full drain.
          const replacementOpen = yield* mgr.openDevboxJobFetch({
            boxId: "box-job-replacement",
            jobId: zstJobId,
          });
          expect(replacementOpen.ok).toBe(true);
          if (replacementOpen.ok) {
            expect(replacementOpen.format).toBe("zstd");
            expect(replacementOpen.size).toBe(zstBytes.byteLength);
            const chunks = yield* Stream.runCollect(replacementOpen.stream);
            expect(Buffer.concat([...chunks])).toEqual(zstBytes);
          }
          const updatedMeta = JSON.parse(NodeFS.readFileSync(zstMetaPath, "utf8")) as Record<
            string,
            unknown
          >;
          expect(updatedMeta.fetched_by_box).toBe(true);
          expect(updatedMeta.fetched_by_box_at).toBe(BASE_TIME_MS / 1000);

          // Gzip fallback works too.
          const gzJobId = "665544332211";
          const gzBytes = Buffer.from("fake-gzip-archive-bytes", "utf8");
          NodeFS.writeFileSync(
            NodePath.join(jobsDir, `${gzJobId}.json`),
            JSON.stringify({ key: gzJobId, session_box_id: "box-job-1", thread: "t-job-owner" }),
            "utf8",
          );
          NodeFS.writeFileSync(NodePath.join(jobsDir, `${gzJobId}.fetched.tar.gz`), gzBytes);
          const gzOpen = yield* mgr.openDevboxJobFetch({ boxId: "box-job-1", jobId: gzJobId });
          expect(gzOpen.ok).toBe(true);
          if (gzOpen.ok) {
            expect(gzOpen.format).toBe("gzip");
            const chunks = yield* Stream.runCollect(gzOpen.stream);
            expect(Buffer.concat([...chunks])).toEqual(gzBytes);
          }

          // Symlink archive rejected with 403 (O_NOFOLLOW).
          const symJobId = "aabbccddeeff";
          const outsideSecret = NodePath.join(f.tmp, "outside-secret.txt");
          NodeFS.writeFileSync(outsideSecret, "TOP-SECRET", "utf8");
          NodeFS.writeFileSync(
            NodePath.join(jobsDir, `${symJobId}.json`),
            JSON.stringify({ key: symJobId, session_box_id: "box-job-1", thread: "t-job-owner" }),
            "utf8",
          );
          NodeFS.symlinkSync(outsideSecret, NodePath.join(jobsDir, `${symJobId}.fetched.tar.zst`));
          const symRes = yield* mgr.openDevboxJobFetch({ boxId: "box-job-1", jobId: symJobId });
          expect(symRes).toMatchObject({ ok: false, status: 403 });

          // Invalid traversal jobId rejected with 400; absent archive returns 404.
          expect(
            yield* mgr.openDevboxJobFetch({ boxId: "box-job-1", jobId: "../etc/passwd" }),
          ).toMatchObject({ ok: false, status: 400 });
          const emptyJobId = "001122334455";
          NodeFS.writeFileSync(
            NodePath.join(jobsDir, `${emptyJobId}.json`),
            JSON.stringify({ key: emptyJobId, session_box_id: "box-job-1" }),
            "utf8",
          );
          expect(
            yield* mgr.openDevboxJobFetch({ boxId: "box-job-1", jobId: emptyJobId }),
          ).toMatchObject({ ok: false, status: 404 });
        }).pipe(Effect.provide(layer));

        // 7. Default CLI driver passes only ["session-box-job", action] on argv and JSON on stdin.
        const fakeDevbox = NodePath.join(f.tmp, "fake-devbox.mjs");
        NodeFS.writeFileSync(
          fakeDevbox,
          [
            `#!${process.execPath}`,
            `import fs from "node:fs";`,
            `const stdin = fs.readFileSync(0, "utf8");`,
            `const payload = JSON.parse(stdin);`,
            `process.stdout.write(JSON.stringify({ ok: true, argv: process.argv.slice(2), payload }));`,
          ].join("\n"),
          { mode: 0o755 },
        );
        const cliLayer = buildManagerLayer(f, {
          config: { devboxBin: fakeDevbox },
          env: { HOME: f.homeDir, T4_DEVBOX_STATE: devboxStateDir },
        });
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-cli-stdin",
              threadId: "t-cli-stdin",
              worktreePath: "/t3/worktrees/cli-stdin",
              state: "running",
              sessionMetadataJson: JSON.stringify({ repoName: "usa-rs" }),
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          const cliRes = yield* mgr.handleDevboxJob({
            boxId: "box-cli-stdin",
            action: "start",
            sshPublicKey: validPubKey,
            cpus: 16,
            cmd: ["pytest", "-q"],
          });
          expect(cliRes.status).toBe(200);
          expect(cliRes.body).toEqual({
            ok: true,
            argv: ["session-box-job", "start"],
            payload: {
              sshPublicKey: validPubKey,
              cpus: 16,
              cmd: ["pytest", "-q"],
              boxId: "box-cli-stdin",
              threadId: "t-cli-stdin",
              worktree: "/t3/worktrees/cli-stdin",
              repo: "usa-rs",
              client: "usa-rs",
            },
          });
          expect(startedHere(fakeDevbox)).toEqual([]);
        }).pipe(Effect.provide(cliLayer));
      }),
  );

  it.effect(
    "sweepSessionBoxInfraFailures terminates empty boxes and calls retryPreparation (never deliver) for workspace_preparation_failed threads with backoff and 3/30m cap, leaving post-setup threads unchanged (AI-766)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* Effect.acquireRelease(
          Effect.sync(() => makeFixture()),
          (fixture) => Effect.sync(() => fixture.cleanup()),
        );
        const nowIso = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
        const agentNormal = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-post-setup",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-post-setup"),
              initialBootstrapped: true,
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set("box-post-setup", agentNormal);

        const layer = buildManagerLayer(f);
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;

          // Seed: (1) setup-failed thread with empty pre-worktree box, (2) setup-failed thread whose box
          // has a snapshot (must NOT be terminated), (3) normal post-setup thread with worktreePath !== null.
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-setup-empty",
              threadId: "t-setup-empty",
              worktreePath: "/t3/worktrees/usa-setup-1",
              instanceId: "i-setup-empty",
              state: "error",
              snapshotPath: null,
              error: "Session box launch failed: VolumeInitializationLimitExceeded",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-setup-with-snap",
              threadId: "t-setup-snap",
              worktreePath: "/t3/worktrees/usa-setup-snap",
              instanceId: "i-setup-snap",
              state: "error",
              snapshotPath: "/tmp/existing-snap.tar.zst",
              error: "Session box launch failed",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-post-setup",
              threadId: "t-post-setup",
              worktreePath: "/t3/worktrees/usa-post-setup",
              instanceId: "i-post-setup",
              privateIp: "172.31.10.90",
              directEndpoint: agentNormal.url,
              state: "running",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );

          const shells = new Map<string, T4SessionBoxManager.SessionBoxInfraFailureThreadShell>([
            [
              "t-setup-empty",
              {
                id: ThreadId.make("t-setup-empty"),
                projectId:
                  "p-1" as T4SessionBoxManager.SessionBoxInfraFailureThreadShell["projectId"],
                status: "failed",
                activeRunId: null,
                latestRunId: RunId.make("run-setup-empty-1"),
                deletedAt: null,
                archivedAt: null,
                settledOverride: null,
                settledAt: null,
                snoozedUntil: null,
                latestRunCompletedAt: DateTime.makeUnsafe(BASE_TIME_MS - 20_000),
                latestRunStopRequested: false,
                lastError: "Workspace preparation failed",
                lastErrorClass: null,
                worktreePath: null,
                updatedAt: DateTime.makeUnsafe(BASE_TIME_MS - 20_000),
              },
            ],
            [
              "t-setup-snap",
              {
                id: ThreadId.make("t-setup-snap"),
                projectId:
                  "p-1" as T4SessionBoxManager.SessionBoxInfraFailureThreadShell["projectId"],
                status: "failed",
                activeRunId: null,
                latestRunId: RunId.make("run-setup-snap-1"),
                deletedAt: null,
                archivedAt: null,
                settledOverride: null,
                settledAt: null,
                snoozedUntil: null,
                latestRunCompletedAt: DateTime.makeUnsafe(BASE_TIME_MS - 20_000),
                latestRunStopRequested: false,
                lastError: "Workspace preparation failed",
                lastErrorClass: null,
                worktreePath: null,
                updatedAt: DateTime.makeUnsafe(BASE_TIME_MS - 20_000),
              },
            ],
            [
              "t-post-setup",
              {
                id: ThreadId.make("t-post-setup"),
                projectId:
                  "p-1" as T4SessionBoxManager.SessionBoxInfraFailureThreadShell["projectId"],
                status: "failed",
                activeRunId: null,
                latestRunId: RunId.make("run-post-setup-1"),
                deletedAt: null,
                archivedAt: null,
                settledOverride: null,
                settledAt: null,
                snoozedUntil: null,
                latestRunCompletedAt: DateTime.makeUnsafe(BASE_TIME_MS - 20_000),
                latestRunStopRequested: false,
                lastError: "Claude exited",
                lastErrorClass: null,
                worktreePath: "/t3/worktrees/usa-post-setup",
                updatedAt: DateTime.makeUnsafe(BASE_TIME_MS - 20_000),
              },
            ],
          ]);

          const retriedCalls: Array<{
            readonly commandId: string;
            readonly threadId: string;
            readonly runId: string;
          }> = [];
          const deliveredThreads: Array<string> = [];
          let failRetryForEmpty = true;

          const runSweep = (nowMs: number) =>
            mgr.sweepSessionBoxInfraFailures({
              nowMs,
              findFailedThreads: failedAmong(shells),
              getThreadShell: (tid) => Effect.succeed(shells.get(tid) ?? null),
              getLatestFailureInfo: (thread) =>
                Effect.succeed(
                  thread.worktreePath === null
                    ? {
                        code: ORCHESTRATION_V2_WORKSPACE_PREPARATION_FAILURE_CODE,
                        message: "Session box launch failed (VolumeInitializationLimitExceeded)",
                      }
                    : {
                        code: "ERR_PROXY_TUNNEL",
                        message: "API Error: ERR_PROXY_TUNNEL proxy refused the tunnel",
                      },
                ),
              retryPreparation: (input) => {
                retriedCalls.push(input);
                if (input.threadId === "t-setup-empty" && failRetryForEmpty) {
                  return Effect.fail(
                    new T4SessionBoxManager.T4SessionBoxError({
                      operation: "retry-prep",
                      threadId: input.threadId,
                      reason: "temporary orchestrator busy",
                    }),
                  );
                }
                return Effect.void;
              },
              deliver: (input) =>
                Effect.sync(() => {
                  deliveredThreads.push(input.target.id);
                }),
            });

          // 1. First sweep:
          // - t-setup-empty: terminates empty box (i-setup-empty), calls retryPreparation (fails -> releases lastRunId), never calls deliver.
          // - t-setup-snap: does NOT terminate box (has snapshotPath), calls retryPreparation (succeeds), never calls deliver.
          // - t-post-setup: heals + calls deliver (never retryPreparation or terminateBox).
          const s1 = yield* runSweep(BASE_TIME_MS);
          expect(s1.recovered.toSorted()).toEqual(["t-post-setup", "t-setup-snap"]);
          expect(s1.failed).toEqual([
            { threadId: "t-setup-empty", reason: "retry_preparation_failed" },
          ]);
          expect(deliveredThreads).toEqual(["t-post-setup"]);
          expect(f.awsCalls).toContainEqual({
            op: "terminate",
            boxId: "box-setup-empty",
            instanceId: "i-setup-empty",
          });
          expect(
            f.awsCalls.some((c) => c.op === "terminate" && c.boxId === "box-setup-with-snap"),
          ).toBe(false);
          expect((yield* store.getByBoxId("box-setup-empty"))?.state).toBe("terminated");
          expect((yield* store.getByBoxId("box-setup-with-snap"))?.state).toBe("error");

          // 2. Backoff enforcement: 20s after attempt 1 (<45s backoff), t-setup-empty is skipped with backoff,
          //    and t-setup-snap is deduped as already_retried_run.
          const s2 = yield* runSweep(BASE_TIME_MS + 20_000);
          expect(s2.skipped).toContainEqual({ threadId: "t-setup-empty", reason: "backoff" });
          expect(s2.skipped).toContainEqual({
            threadId: "t-setup-snap",
            reason: "already_retried_run",
          });

          // 3. After 45s backoff: t-setup-empty retries attempt 2 even though box-setup-empty is already terminated!
          const s3 = yield* runSweep(BASE_TIME_MS + 45_000);
          expect(s3.failed).toEqual([
            { threadId: "t-setup-empty", reason: "retry_preparation_failed" },
          ]);
          expect(retriedCalls.filter((c) => c.threadId === "t-setup-empty")).toHaveLength(2);
          // Distinct commandId per attempt so Orchestrator CommandReceiptStore never dedups retries.
          const emptyCmdIds = retriedCalls
            .filter((c) => c.threadId === "t-setup-empty")
            .map((c) => c.commandId);
          expect(new Set(emptyCmdIds).size).toBe(2);

          // 4. Before 120s backoff for attempt 3 -> skipped with backoff.
          const s4 = yield* runSweep(BASE_TIME_MS + 45_000 + 60_000);
          expect(s4.skipped).toContainEqual({ threadId: "t-setup-empty", reason: "backoff" });

          // 5. After 120s backoff -> attempt 3 runs and succeeds; attempt 4 after a new failure hits 3/30m cap!
          failRetryForEmpty = false;
          const s5 = yield* runSweep(BASE_TIME_MS + 45_000 + 120_000);
          expect(s5.recovered).toEqual(["t-setup-empty"]);
          expect(deliveredThreads).toEqual(["t-post-setup"]);

          // Simulate a 4th setup failure inside the same 30m window on a newly provisioned empty box.
          const t4FailMs = BASE_TIME_MS + 45_000 + 125_000;
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-setup-empty-2",
              threadId: "t-setup-empty",
              worktreePath: "/t3/worktrees/usa-setup-1",
              instanceId: "i-setup-empty-2",
              state: "error",
              snapshotPath: null,
              error: "Session box launch failed",
              lastActiveAt: nowIso,
              createdAt: nowIso,
              updatedAt: nowIso,
            }),
          );
          shells.set("t-setup-empty", {
            ...shells.get("t-setup-empty")!,
            latestRunCompletedAt: DateTime.makeUnsafe(t4FailMs),
            updatedAt: DateTime.makeUnsafe(t4FailMs),
          });
          const s6 = yield* runSweep(t4FailMs + 180_000);
          expect(s6.skipped).toContainEqual({ threadId: "t-setup-empty", reason: "rate_limited" });
          expect(retriedCalls.filter((c) => c.threadId === "t-setup-empty")).toHaveLength(3);
          expect(deliveredThreads).toEqual(["t-post-setup"]);

          // 6. Post-terminate re-check hazards: neither a transient getThreadShell failure nor a
          //    temporary snooze after terminateBox may strand the setup-failed thread.
          const postTermBaseMs = t4FailMs + 300_000;
          const postTermIso = DateTime.formatIso(DateTime.makeUnsafe(postTermBaseMs));
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-setup-lookup-glitch",
              threadId: "t-setup-lookup-glitch",
              worktreePath: "/t3/worktrees/usa-setup-lookup",
              instanceId: "i-setup-lookup",
              state: "error",
              snapshotPath: null,
              error: "Session box launch failed",
              lastActiveAt: postTermIso,
              createdAt: postTermIso,
              updatedAt: postTermIso,
            }),
          );
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-setup-snooze-race",
              threadId: "t-setup-snooze-race",
              worktreePath: "/t3/worktrees/usa-setup-snooze",
              instanceId: "i-setup-snooze",
              state: "error",
              snapshotPath: null,
              error: "Session box launch failed",
              lastActiveAt: postTermIso,
              createdAt: postTermIso,
              updatedAt: postTermIso,
            }),
          );
          shells.set("t-setup-lookup-glitch", {
            id: ThreadId.make("t-setup-lookup-glitch"),
            projectId: "p-1" as T4SessionBoxManager.SessionBoxInfraFailureThreadShell["projectId"],
            status: "failed",
            activeRunId: null,
            latestRunId: RunId.make("run-setup-lookup-1"),
            deletedAt: null,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            snoozedUntil: null,
            latestRunCompletedAt: DateTime.makeUnsafe(postTermBaseMs - 20_000),
            latestRunStopRequested: false,
            lastError: "Workspace preparation failed",
            lastErrorClass: null,
            worktreePath: null,
            updatedAt: DateTime.makeUnsafe(postTermBaseMs - 20_000),
          });
          shells.set("t-setup-snooze-race", {
            id: ThreadId.make("t-setup-snooze-race"),
            projectId: "p-1" as T4SessionBoxManager.SessionBoxInfraFailureThreadShell["projectId"],
            status: "failed",
            activeRunId: null,
            latestRunId: RunId.make("run-setup-snooze-1"),
            deletedAt: null,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            snoozedUntil: null,
            latestRunCompletedAt: DateTime.makeUnsafe(postTermBaseMs - 20_000),
            latestRunStopRequested: false,
            lastError: "Workspace preparation failed",
            lastErrorClass: null,
            worktreePath: null,
            updatedAt: DateTime.makeUnsafe(postTermBaseMs - 20_000),
          });

          let lookupGlitchReads = 0;
          let snoozeRaceReads = 0;
          const snoozeUntil = DateTime.makeUnsafe(postTermBaseMs + 60_000);
          const runRaceSweep = (nowMs: number) =>
            mgr.sweepSessionBoxInfraFailures({
              nowMs,
              findFailedThreads: failedAmong(shells),
              getThreadShell: (tid) => {
                if (tid === "t-setup-lookup-glitch") {
                  lookupGlitchReads += 1;
                  if (lookupGlitchReads === 2) {
                    return Effect.fail(
                      new T4SessionBoxManager.T4SessionBoxError({
                        operation: "lookup",
                        threadId: tid,
                        reason: "transient sqlite busy",
                      }),
                    );
                  }
                }
                if (tid === "t-setup-snooze-race") {
                  snoozeRaceReads += 1;
                  const base = shells.get(tid)!;
                  // Second read (right after terminateBox) observes a 60s snooze.
                  if (snoozeRaceReads >= 2) {
                    return Effect.succeed({ ...base, snoozedUntil: snoozeUntil });
                  }
                }
                return Effect.succeed(shells.get(tid) ?? null);
              },
              getLatestFailureInfo: () =>
                Effect.succeed({
                  code: ORCHESTRATION_V2_WORKSPACE_PREPARATION_FAILURE_CODE,
                  message: "Session box launch failed (VolumeInitializationLimitExceeded)",
                }),
              retryPreparation: (input) =>
                Effect.sync(() => {
                  retriedCalls.push(input);
                }),
              deliver: (input) =>
                Effect.sync(() => {
                  deliveredThreads.push(input.target.id);
                }),
            });

          // Both empty boxes get terminated and hit thread_changed_during_heal on the post-terminate re-check.
          const race1 = yield* runRaceSweep(postTermBaseMs);
          expect(race1.skipped).toContainEqual({
            threadId: "t-setup-lookup-glitch",
            reason: "thread_changed_during_heal",
          });
          expect(race1.skipped).toContainEqual({
            threadId: "t-setup-snooze-race",
            reason: "thread_changed_during_heal",
          });
          expect((yield* store.getByBoxId("box-setup-lookup-glitch"))?.state).toBe("terminated");
          expect((yield* store.getByBoxId("box-setup-snooze-race"))?.state).toBe("terminated");

          // At +50s: lookup-glitch recovers via retryPreparation (past 45s backoff); snooze-race stays skipped as snoozed.
          const race2 = yield* runRaceSweep(postTermBaseMs + 50_000);
          expect(race2.recovered).toEqual(["t-setup-lookup-glitch"]);
          expect(race2.skipped).toContainEqual({
            threadId: "t-setup-snooze-race",
            reason: "snoozed",
          });

          // At +65s (snooze expired at +60s): snooze-race recovers cleanly via retryPreparation!
          const race3 = yield* runRaceSweep(postTermBaseMs + 65_000);
          expect(race3.recovered).toEqual(["t-setup-snooze-race"]);
          expect(retriedCalls.filter((c) => c.threadId === "t-setup-lookup-glitch")).toHaveLength(
            1,
          );
          expect(retriedCalls.filter((c) => c.threadId === "t-setup-snooze-race")).toHaveLength(1);
          expect(deliveredThreads).toEqual(["t-post-setup"]);
        }).pipe(Effect.provide(layer));
      }),
  );

  /** A box with a good snapshot that is as new as its last use, so its disk may be deleted. */
  const boxWithSnapshot = (f: ReturnType<typeof makeFixture>, boxId: string) => {
    const snapshotPath = NodePath.join(f.tmp, `${boxId}.tar.zst`);
    const bytes = Buffer.from(`snapshot of ${boxId}`);
    NodeFS.writeFileSync(snapshotPath, bytes);
    const now = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
    return makeBoxRow({
      boxId,
      threadId: `t-${boxId}`,
      worktreePath: `/t3/worktrees/${boxId}`,
      instanceId: `i-${boxId}`,
      state: "running",
      snapshotPath,
      snapshotSha256: NodeCrypto.createHash("sha256").update(bytes).digest("hex"),
      snapshotCreatedAt: now,
      sessionMetadataJson: JSON.stringify({ homeFoldersCopied: true, homeFilesListed: true }),
      lastActiveAt: now,
      createdAt: now,
      updatedAt: now,
    });
  };
  const makeFixtureScoped = Effect.acquireRelease(Effect.sync(makeFixture), (f) =>
    Effect.sync(() => f.cleanup()),
  );

  it.effect("ends only the empty boxes that a cut setup left to the thread itself", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(BASE_TIME_MS);
      const f = yield* makeFixtureScoped;
      const now = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
      let refused: string | null = null;
      const layer = buildManagerLayer(f, {
        awsDriver: {
          ...f.awsDriver,
          terminate: async (input) => {
            if (input.boxId === refused) throw new Error("UnauthorizedOperation");
            await f.awsDriver.terminate(input);
          },
        },
      });
      yield* Effect.gen(function* () {
        const store = yield* T4SessionBoxStore.T4SessionBoxStore;
        const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
        const row = (boxId: string, overrides: Partial<T4SessionBoxStore.T4SessionBoxRow> = {}) =>
          store.upsertBox(
            makeBoxRow({
              boxId,
              threadId: "t-cut",
              worktreePath: `/t3/worktrees/${boxId}`,
              state: "provisioning",
              instanceId: `i-${boxId}`,
              lastActiveAt: now,
              createdAt: now,
              updatedAt: now,
              ...overrides,
            }),
          );
        const ended = () =>
          f.awsCalls.flatMap((call) => (call.op === "terminate" ? [call.boxId] : [])).toSorted();
        yield* row("box-empty");
        yield* row("box-failed", { state: "error" });
        yield* row("box-no-machine", { instanceId: null });
        yield* row("box-copy", { state: "hibernated", snapshotPath: "/tmp/copy.tar.zst" });
        yield* row("box-shared", { attachedThreadsJson: JSON.stringify(["t-helper"]) });
        yield* row("box-other", { threadId: "t-other" });

        yield* mgr.endEmptyBoxes("t-cut");

        expect(ended()).toEqual(["box-empty", "box-failed"]);
        const states = Object.fromEntries(
          (yield* mgr.listBoxes({ includeTerminated: true })).map((box) => [box.boxId, box.state]),
        );
        expect(states).toEqual({
          "box-empty": "terminated",
          "box-failed": "terminated",
          "box-no-machine": "terminated",
          "box-copy": "hibernated",
          "box-shared": "provisioning",
          "box-other": "provisioning",
        });

        yield* row("box-refused");
        refused = "box-refused";
        const error = yield* mgr.endEmptyBoxes("t-cut").pipe(Effect.flip);
        // The sweep for failed setups knows it by this text and tries again.
        expect(error.message).toBe("Session box terminate failed (box-refused): terminate_failed");
        refused = null;
        yield* mgr.endEmptyBoxes("t-cut");
        expect((yield* mgr.getBoxById("box-refused"))?.state).toBe("terminated");
      }).pipe(Effect.provide(layer));
    }),
  );

  it.effect(
    "removes a saved copy after 30 days, but not that of a box opened again during the pass (AI-956)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* makeFixtureScoped;
        const asked = Promise.withResolvers<void>();
        const answer = Promise.withResolvers<void>();
        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const terminatedAt = DateTime.formatIso(
            DateTime.makeUnsafe(BASE_TIME_MS - 31 * 24 * 3_600_000),
          );
          const ended = { state: "terminated", instanceId: null, terminatedAt } as const;
          const old = { ...boxWithSnapshot(f, "box-old"), ...ended };
          const reopened = { ...boxWithSnapshot(f, "box-reopened"), ...ended };
          // The pass asks AWS about a stopped box after it read its own list of boxes.
          const stopped = {
            ...boxWithSnapshot(f, "box-stopped"),
            state: "stopped",
            pricingMode: "on-demand",
            stoppedAt: DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS)),
          } as const;
          for (const row of [old, reopened, stopped]) yield* store.upsertBox(row);

          const pass = yield* mgr.reap().pipe(Effect.forkChild);
          yield* Effect.promise(() => asked.promise);
          yield* mgr.reopenBox("box-reopened");
          answer.resolve();
          expect((yield* Fiber.join(pass)).prunedSnapshots).toBe(1);

          expect(NodeFS.existsSync(old.snapshotPath!)).toBe(false);
          expect(NodeFS.existsSync(reopened.snapshotPath!)).toBe(true);
          expect(yield* store.getByBoxId("box-reopened")).toMatchObject({
            state: "hibernated",
            terminatedAt: null,
            snapshotPath: reopened.snapshotPath,
            lastActiveAt: reopened.lastActiveAt,
          });
        }).pipe(
          Effect.provide(
            buildManagerLayer(f, {
              awsDriver: {
                ...f.awsDriver,
                describeAll: async () => {
                  asked.resolve();
                  await answer.promise;
                  return new Map();
                },
              },
            }),
          ),
        );
      }),
  );

  it.effect("keeps the disk of a box used after its snapshot when T3 crashes right after", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(BASE_TIME_MS);
      const f = yield* makeFixtureScoped;
      // Each start has its own memory over the same database file. None is shut down.
      const start = Effect.gen(function* () {
        const context = yield* Layer.build(
          buildManagerLayer(f, {
            sql: Layer.fresh(T4Sql.layer).pipe(
              Layer.provide(ServerConfig.layerTest("/work", NodePath.join(f.tmp, "t3"))),
              Layer.provide(PlatformNodeServices.layer),
              Layer.orDie,
            ),
          }),
        );
        return {
          store: Context.get(context, T4SessionBoxStore.T4SessionBoxStore),
          mgr: Context.get(context, T4SessionBoxManager.T4SessionBoxManager),
        };
      });

      const crashed = yield* start;
      yield* crashed.store.upsertBox(boxWithSnapshot(f, "box-used"));
      yield* crashed.store.upsertBox(boxWithSnapshot(f, "box-unused"));
      yield* TestClock.adjust("1 second");
      yield* crashed.mgr.touchActivity("box-used");

      const { store, mgr } = yield* start;
      for (const boxId of ["box-used", "box-unused"]) {
        yield* store.updateBox(boxId, {
          state: "stopped",
          updatedAt: DateTime.formatIso(yield* DateTime.now),
        });
      }
      expect(yield* mgr.hibernateBox("box-used")).toEqual({ ok: false, reason: "stale_snapshot" });
      expect(yield* mgr.hibernateBox("box-unused")).toEqual({ ok: true });
      expect(f.awsCalls).toEqual([
        { op: "terminate", boxId: "box-unused", instanceId: "i-box-unused" },
      ]);
    }),
  );

  it.effect("keeps the disk of a box that is used while its snapshot is read", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(BASE_TIME_MS);
      const f = yield* makeFixtureScoped;
      yield* Effect.gen(function* () {
        const store = yield* T4SessionBoxStore.T4SessionBoxStore;
        const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
        const row = boxWithSnapshot(f, "box-read");
        yield* store.upsertBox({ ...row, state: "stopped" });

        const reading = Promise.withResolvers<void>();
        const used = Promise.withResolvers<void>();
        const readFile = NodeFS.promises.readFile;
        yield* Effect.acquireRelease(
          Effect.sync(() =>
            vi.spyOn(NodeFS.promises, "readFile").mockImplementation((async (
              ...args: Parameters<typeof readFile>
            ) => {
              const content = await readFile(...args);
              if (args[0] === row.snapshotPath) {
                reading.resolve();
                await used.promise;
              }
              return content;
            }) as typeof readFile),
          ),
          (spy) => Effect.sync(() => spy.mockRestore()),
        );

        const hibernating = yield* Effect.forkChild(mgr.hibernateBox("box-read"));
        yield* Effect.promise(() => reading.promise);
        yield* store.touchBox(
          "box-read",
          DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS + 1_000)),
        );
        used.resolve();
        expect(yield* Fiber.join(hibernating)).toEqual({ ok: false, reason: "stale_snapshot" });
        expect((yield* store.getByBoxId("box-read"))?.state).toBe("stopped");
        expect(f.awsCalls).toEqual([]);
      }).pipe(Effect.provide(buildManagerLayer(f)));
    }),
  );

  it.effect(
    "keeps working while a listing of ~/artifacts hangs, one listing at a time (AI-937)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const f = yield* makeFixtureScoped;
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-slow-disk",
              client: "usa-rs",
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, "agent-slow-disk"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const artifactsDir = NodePath.join(f.homeDir, "artifacts");
        const [report, notes] = ["report.md", "notes.md"].map((name) =>
          NodePath.join(artifactsDir, name),
        ) as [string, string];
        NodeFS.mkdirSync(artifactsDir, { recursive: true });
        for (const file of [report, notes]) NodeFS.writeFileSync(file, file);

        const hanging = Promise.withResolvers<void>();
        const diskIsFree = Promise.withResolvers<void>();
        const readdir = NodeFS.promises.readdir;
        const listings = yield* Effect.acquireRelease(
          Effect.sync(() =>
            vi.spyOn(NodeFS.promises, "readdir").mockImplementation((async (
              ...args: Parameters<typeof readdir>
            ) => {
              hanging.resolve();
              await diskIsFree.promise;
              return readdir(...args);
            }) as typeof readdir),
          ),
          (spy) => Effect.sync(() => spy.mockRestore()),
        );

        yield* Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const now = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
          yield* store.upsertBox(
            makeBoxRow({
              boxId: "box-slow-disk",
              threadId: "t-slow-disk",
              worktreePath: "/t3/worktrees/slow-disk",
              instanceId: "i-slow-disk",
              directEndpoint: agent.url,
              state: "running",
              lastActiveAt: now,
              createdAt: now,
              updatedAt: now,
            }),
          );

          const first = yield* Effect.forkChild(
            mgr.stageReferencedArtifacts("t-slow-disk", [`See ${report}`]),
          );
          yield* Effect.raceFirst(
            Effect.promise(() => hanging.promise),
            Fiber.await(first),
          );
          expect(listings).toHaveBeenCalledTimes(1);

          const second = yield* Effect.forkChild(
            mgr.stageReferencedArtifacts("t-slow-disk", [`See ${notes}`]),
          );
          // Requests to a box are answered meanwhile, and the second message gets its chance to list.
          yield* mgr.ensureBoxReady("box-slow-disk");
          expect(agent.state.healthCalls).toBeGreaterThan(0);
          expect(listings).toHaveBeenCalledTimes(1);
          expect(agent.state.fsWriteCalls).toEqual([]);

          diskIsFree.resolve();
          expect((yield* Fiber.join(first)).staged).toEqual([report]);
          expect((yield* Fiber.join(second)).staged).toEqual([notes]);
          expect(listings).toHaveBeenCalledTimes(2);
        }).pipe(
          // Also after a failed assertion, or the manager waits for the disk and never closes.
          Effect.ensuring(Effect.sync(() => diskIsFree.resolve())),
          Effect.provide(buildManagerLayer(f)),
        );
      }),
  );

  it.effect("the failure sweep reads only the threads that failed", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(BASE_TIME_MS);
      const f = yield* makeFixtureScoped;
      yield* Effect.gen(function* () {
        const store = yield* T4SessionBoxStore.T4SessionBoxStore;
        const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
        for (const boxId of ["box-1", "box-2", "box-3"]) {
          yield* store.upsertBox({
            ...boxWithSnapshot(f, boxId),
            attachedThreadsJson: JSON.stringify([`t-${boxId}-attached`]),
          });
        }
        const asked: Array<ReadonlyArray<string>> = [];
        const read: Array<string> = [];
        const sweep = (
          findFailedThreads: T4SessionBoxManager.SweepSessionBoxInfraFailuresOptions["findFailedThreads"],
        ) =>
          mgr.sweepSessionBoxInfraFailures({
            findFailedThreads: (threadIds) => {
              asked.push(threadIds.toSorted());
              return findFailedThreads(threadIds);
            },
            getThreadShell: (threadId) =>
              Effect.sync(() => {
                read.push(threadId);
                return null;
              }),
            getLatestFailureInfo: () => Effect.succeed(null),
            retryPreparation: () => Effect.void,
            deliver: () => Effect.void,
          });
        const everyThread = ["box-1", "box-2", "box-3"].flatMap((boxId) => [
          `t-${boxId}`,
          `t-${boxId}-attached`,
        ]);

        const nothing = { ok: true, recovered: [], skipped: [], failed: [] };
        expect(yield* sweep(() => Effect.succeed([]))).toEqual(nothing);
        expect(read).toEqual([]);
        expect(yield* sweep(() => Effect.succeed(["t-box-1", "t-box-3-attached"]))).toEqual(
          nothing,
        );
        expect(read.toSorted()).toEqual(["t-box-1", "t-box-3-attached"]);
        expect(asked).toEqual([everyThread, everyThread]);

        const broken = yield* sweep(() =>
          Effect.fail(
            new T4SessionBoxManager.T4SessionBoxError({ operation: "lookup", reason: "busy" }),
          ),
        );
        expect(broken.skipped.map(({ threadId }) => threadId).toSorted()).toEqual(everyThread);
        expect(new Set(broken.skipped.map(({ reason }) => reason))).toEqual(
          new Set(["lookup_failed"]),
        );
        expect(read).toHaveLength(2);
      }).pipe(Effect.provide(buildManagerLayer(f)));
    }),
  );

  const homeFolders = ["private", "artifacts"] as const;
  const inBoth = (files: Record<string, string>) => ({ private: files, artifacts: files });

  /** A running box of a session, and what happens to its disk. Writes go to both home folders. */
  const startHomeBox = Effect.fnUntraced(function* (
    f: ReturnType<typeof makeFixture>,
    boxId: string,
    row: Partial<T4SessionBoxStore.T4SessionBoxRow> = {},
  ) {
    const store = yield* T4SessionBoxStore.T4SessionBoxStore;
    const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
    const fsRoot = NodePath.join(f.tmp, boxId);
    const agent = yield* Effect.acquireRelease(
      Effect.promise(() =>
        startMockSessionAgent({ boxId, client: "usa-rs", publicKey: f.pair.publicKey, fsRoot }),
      ),
      (started) => Effect.promise(() => started.close()),
    );
    f.agentByBoxId.set(boxId, agent);
    const now = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
    yield* store.upsertBox(
      makeBoxRow({
        boxId,
        threadId: `t-${boxId}`,
        worktreePath: `/t3/worktrees/${boxId}`,
        pricingMode: "on-demand",
        state: "hibernated",
        lastActiveAt: now,
        createdAt: now,
        updatedAt: now,
        ...row,
      }),
    );
    const wake = mgr.ensureBoxReady(boxId);
    yield* wake;
    const onBox = (folder: string) => NodePath.join(fsRoot, "home/max", folder);
    const startOnNewDisk = Effect.gen(function* () {
      NodeFS.rmSync(NodePath.join(fsRoot, "home"), { recursive: true, force: true });
      agent.simulateReboot();
      yield* wake;
    });
    return {
      agent,
      wake,
      stop: mgr
        .stopBox(boxId)
        .pipe(Effect.tap((stopped) => Effect.sync(() => expect(stopped).toEqual({ ok: true })))),
      /** T3 deletes the disk as it always does, after it compared it with mserv. */
      replaceDisk: mgr.hibernateBox(boxId).pipe(
        Effect.tap((done) => Effect.sync(() => expect(done).toEqual({ ok: true }))),
        Effect.andThen(startOnNewDisk),
      ),
      /** The machine is gone before T3 could look at its disk again. */
      loseDisk: store
        .updateBox(boxId, { state: "hibernated", instanceId: null, updatedAt: now })
        .pipe(Effect.andThen(startOnNewDisk)),
      /** T3 has sent all that had to follow the start. Until then its archive comes and goes. */
      hasRest: eventually(
        store
          .getByBoxId(boxId)
          .pipe(
            Effect.map(
              (box) =>
                box?.sessionMetadataJson?.includes('"artifactsRestorePending":true') !== true,
            ),
          ),
      ),
      write: (rel: string, text: string, minutesLater = 0) => {
        const mtimeMs = BASE_TIME_MS + minutesLater * 60_000;
        agent.writePrivateFile(rel, text, { mtimeMs });
        agent.writeArtifactFile(rel, text, { mtimeMs });
      },
      remove: (rel: string) => {
        for (const folder of homeFolders) NodeFS.rmSync(NodePath.join(onBox(folder), rel));
      },
      /** What the box does every ten seconds with a changed file. */
      send: (rel: string, minutesLater: number) =>
        sendFiles(
          mgr,
          boxId,
          homeFolders.map((folder) =>
            boxFile(
              folder,
              rel,
              NodeFS.readFileSync(NodePath.join(onBox(folder), rel), "utf8"),
              folder === "private" ? { mtimeMs: BASE_TIME_MS + minutesLater * 60_000 } : {},
            ),
          ),
        ),
      files: () => {
        const read = (folder: string) =>
          Object.fromEntries(
            (NodeFS.existsSync(onBox(folder))
              ? NodeFS.readdirSync(onBox(folder), { recursive: true, withFileTypes: true })
              : []
            )
              .filter((entry) => entry.isFile())
              .map((entry) => NodePath.join(entry.parentPath, entry.name))
              .map((path) => [
                NodePath.relative(onBox(folder), path),
                NodeFS.readFileSync(path, "utf8"),
              ]),
          );
        return { private: read("private"), artifacts: read("artifacts") };
      },
    };
  });
  const withHomeBoxes = <A, E, R>(
    test: (f: ReturnType<typeof makeFixture>) => Effect.Effect<A, E, R>,
    options: Parameters<typeof buildManagerLayer>[1] = {},
  ) =>
    Effect.gen(function* () {
      yield* TestClock.setTime(BASE_TIME_MS);
      const f = yield* makeFixtureScoped;
      yield* test(f).pipe(
        Effect.provide(
          buildManagerLayer(f, { healthPollIntervalMs: 10, homePullBackoffMs: 0, ...options }),
        ),
      );
    });

  it.effect(
    "gives a new disk every file its session had, in any folder, and no other session's (AI-944)",
    () =>
      withHomeBoxes((f) =>
        Effect.gen(function* () {
          const one = yield* startHomeBox(f, "box-one");
          const two = yield* startHomeBox(f, "box-two");
          one.write("az-review/one.txt", "one");
          one.write("az-review/both.txt", "one's text");
          one.write("notes.txt", "in the root");
          one.write("USA-1/other.txt", "an issue that is not linked");
          yield* one.stop;
          two.write("az-review/two.txt", "two");
          two.write("az-review/both.txt", "two's", 60);
          yield* two.replaceDisk;
          yield* one.replaceDisk;

          expect(one.files()).toEqual(
            inBoth({
              "az-review/one.txt": "one",
              "notes.txt": "in the root",
              "USA-1/other.txt": "an issue that is not linked",
            }),
          );
          expect(two.files()).toEqual(
            inBoth({ "az-review/two.txt": "two", "az-review/both.txt": "two's" }),
          );
        }),
      ),
  );

  it.effect(
    "sends a list over the start bundle after the start, carries on at the next one, and asks a disk that has it all for nothing (AI-944)",
    () =>
      withHomeBoxes(
        (f) =>
          Effect.gen(function* () {
            const box = yield* startHomeBox(f, "box-large");
            box.write("plain/keep.txt", "keep");
            box.write("plain/gone.txt", "gone");
            yield* box.stop;
            yield* box.wake;
            box.remove("plain/gone.txt");

            box.agent.state.fsWriteErrorStatus = 500;
            yield* box.replaceDisk;
            const bundles = box.agent.state.bootstraps.at(-1);
            expect([bundles?.privateBundleB64, bundles?.artifactsBundleB64]).toEqual([
              undefined,
              undefined,
            ]);
            expect(box.files()).toEqual(inBoth({}));
            yield* box.stop;

            box.agent.state.fsWriteErrorStatus = null;
            const kept = inBoth({ "plain/keep.txt": "keep" });
            yield* box.wake;
            yield* box.hasRest;
            expect(box.files()).toEqual(kept);
            yield* box.stop;

            const { fsListCalls, fsStatCalls, fsWriteCalls, spawns } = box.agent.state;
            for (const calls of [fsListCalls, fsStatCalls, fsWriteCalls, spawns]) calls.length = 0;
            yield* box.wake;
            expect([fsListCalls, fsStatCalls, fsWriteCalls, spawns]).toEqual([[], [], [], []]);

            // The thread waits 45 seconds for ~/private and then starts without the rest.
            const mayUnpack = NodePath.join(f.tmp, "may-unpack");
            box.agent.state.beforeCommand = (command, args) =>
              command === "sh" && args[1]?.includes("rsync")
                ? [
                    "bash",
                    "-c",
                    `until [ -e '${mayUnpack}' ]; do sleep 0.02; done; exec sh "$@"`,
                    "bash",
                    ...args,
                  ]
                : undefined;
            const starting = yield* Effect.forkChild(box.replaceDisk);
            yield* eventually(Effect.sync(() => spawns.some(({ command }) => command === "sh")));
            yield* TestClock.adjust("45 seconds");
            yield* Fiber.join(starting);
            expect(Object.keys(box.files().private)).not.toContain("plain/keep.txt");
            NodeFS.writeFileSync(mayUnpack, "");
            yield* box.hasRest;
            expect(box.files()).toEqual(kept);
          }),
        { maxPrivateBundleBytes: 1, maxArtifactsBundleBytes: 1 },
      ),
  );

  it.effect(
    "gives a session's next box what its last one had, until that box has a list of its own (AI-944)",
    () =>
      withHomeBoxes((f) =>
        Effect.gen(function* () {
          const mgr = yield* T4SessionBoxManager.T4SessionBoxManager;
          const first = yield* startHomeBox(f, "box-first", { threadId: "t-again" });
          first.write("plain/a.txt", "a");
          first.write("plain/b.txt", "b");
          expect(yield* mgr.terminateBox("box-first")).toEqual({ ok: true });

          const second = yield* startHomeBox(f, "box-second", { threadId: "t-again" });
          expect(second.files()).toEqual(inBoth({ "plain/a.txt": "a", "plain/b.txt": "b" }));
          yield* second.stop;
          yield* second.wake;
          second.remove("plain/b.txt");
          yield* second.replaceDisk;
          expect(second.files()).toEqual(inBoth({ "plain/a.txt": "a" }));
        }),
      ),
  );

  it.effect(
    "gives back what the session changed since its last stop when its disk is lost, and forgets nothing after a cut-off copy or a failed look (AI-944)",
    () =>
      withHomeBoxes((f) =>
        Effect.gen(function* () {
          const box = yield* startHomeBox(f, "box-lost");
          box.write("plain/x.txt", "first");
          yield* box.stop;
          yield* box.wake;
          box.write("plain/x.txt", "second text", 30);
          box.write("plain/new.txt", "new", 30);
          yield* box.send("plain/x.txt", 30);
          yield* box.send("plain/new.txt", 30);
          yield* box.loseDisk;
          const files = inBoth({ "plain/x.txt": "second text", "plain/new.txt": "new" });
          expect(box.files()).toEqual(files);

          // Made, sent and deleted on this disk: not one of the last disk's files.
          box.write("plain/short-lived.txt", "gone", 40);
          yield* box.send("plain/short-lived.txt", 40);
          box.remove("plain/short-lived.txt");
          yield* box.replaceDisk;
          expect(box.files()).toEqual(files);

          // The box lists nothing, then lists a changed file that mserv cannot get.
          const { state } = box.agent;
          yield* box.stop;
          yield* box.wake;
          state.beforeCommand = (command) => (command === "bash" ? ["false"] : undefined);
          for (const folder of homeFolders) state.failFsListPaths.add(`/home/max/${folder}`);
          yield* box.stop;
          state.beforeCommand = () => undefined;
          state.failFsListPaths.clear();
          yield* box.loseDisk;
          expect(box.files()).toEqual(files);
          box.write("plain/x.txt", "never reached mserv", 60);
          for (const folder of homeFolders) {
            state.failFsReadPaths.add(`/home/max/${folder}/plain/x.txt`);
          }
          yield* box.stop;
          state.failFsReadPaths.clear();
          yield* box.loseDisk;
          expect(box.files()).toEqual(files);

          // The list cannot be read while the new disk starts, so the next start sends the files.
          yield* box.stop;
          const list = homeListPath(f, "box-lost");
          NodeFS.renameSync(list, `${list}.aside`);
          NodeFS.mkdirSync(list);
          yield* box.loseDisk;
          expect(box.files()).toEqual(inBoth({}));
          NodeFS.rmdirSync(list);
          NodeFS.renameSync(`${list}.aside`, list);
          yield* box.stop;
          yield* box.wake;
          yield* box.hasRest;
          expect(box.files()).toEqual(files);
        }),
      ),
  );

  it.effect(
    "looks once more at a stopped box without a list before its disk goes, and still compares it when it starts (AI-944)",
    () =>
      withHomeBoxes((f) =>
        Effect.gen(function* () {
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const box = yield* startHomeBox(f, "box-before", { branch: "fix/ai-944" });
          box.write("plain/a.txt", "a");
          // As a box that stopped before T3 kept lists.
          const stopWithoutList = box.stop.pipe(
            Effect.andThen(
              store.updateBox("box-before", {
                sessionMetadataJson: JSON.stringify({ homeFoldersCopied: true }),
                updatedAt: DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS)),
              }),
            ),
            Effect.andThen(Effect.sync(() => NodeFS.rmSync(homeListPath(f, "box-before")))),
          );
          yield* stopWithoutList;
          const sent = NodePath.join(f.homeDir, "private/AI-944/from-parent.txt");
          NodeFS.mkdirSync(NodePath.dirname(sent), { recursive: true });
          NodeFS.writeFileSync(sent, "for the child");
          yield* box.wake;
          expect(box.files().private).toEqual({
            "plain/a.txt": "a",
            "AI-944/from-parent.txt": "for the child",
          });

          yield* stopWithoutList;
          f.awsCalls.length = 0;
          yield* box.replaceDisk;
          expect(
            f.awsCalls.map(({ op }) => op).filter((op) => op === "start" || op === "terminate"),
          ).toEqual(["start", "terminate"]);
          expect(box.files().artifacts).toEqual({ "plain/a.txt": "a" });
        }),
      ),
  );

  describe("a running box whose agent stops answering (AI-960)", () => {
    /** Running boxes, each with its own agent. `start` gives a T3 over the same database file. */
    const runBoxes = Effect.fn(function* (boxIds: ReadonlyArray<string>) {
      yield* TestClock.setTime(BASE_TIME_MS);
      const f = yield* makeFixtureScoped;
      const tokenFile = NodePath.join(f.tmp, "ai-proxy.token");
      NodeFS.writeFileSync(tokenFile, "token", { mode: 0o600 });
      for (const boxId of boxIds) {
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId,
              client: f.baseConfig.client,
              publicKey: f.pair.publicKey,
              fsRoot: NodePath.join(f.tmp, boxId),
              initialBootstrapped: true,
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        f.agentByBoxId.set(boxId, agent);
      }
      const agentOf = (boxId: string) => f.agentByBoxId.get(boxId)!;
      const start = Effect.gen(function* () {
        const context = yield* Layer.build(
          buildManagerLayer(f, {
            awsDriver: {
              ...f.awsDriver,
              restart: async ({ boxId, instanceId }) => {
                f.awsCalls.push({ op: "restart", boxId, instanceId });
                agentOf(boxId).simulateReboot();
                agentOf(boxId).state.hangs = false;
              },
            },
            env: { T4_AI_PROXY_TOKEN_FILE: tokenFile },
            answerTimeoutMs: 150,
            healthTimeoutMs: 150,
            sql: Layer.fresh(T4Sql.layer).pipe(
              Layer.provide(ServerConfig.layerTest("/work", NodePath.join(f.tmp, "t3"))),
              Layer.provide(PlatformNodeServices.layer),
              Layer.orDie,
            ),
          }),
        );
        return {
          store: Context.get(context, T4SessionBoxStore.T4SessionBoxStore),
          mgr: Context.get(context, T4SessionBoxManager.T4SessionBoxManager),
        };
      });
      const t3 = yield* start;
      const now = DateTime.formatIso(DateTime.makeUnsafe(BASE_TIME_MS));
      for (const boxId of boxIds) {
        yield* t3.store.upsertBox(
          makeBoxRow({
            boxId,
            threadId: `t-${boxId}`,
            worktreePath: `/t3/worktrees/${boxId}`,
            instanceId: `i-${boxId}`,
            privateIp: "172.31.10.20",
            directEndpoint: agentOf(boxId).url,
            state: "running",
            lastActiveAt: now,
            createdAt: now,
            updatedAt: now,
          }),
        );
      }
      const machineCalls = () =>
        f.awsCalls
          .filter(({ op }) => op !== "describe")
          .map(({ op, instanceId }) => `${op} ${instanceId}`);
      return { ...t3, start, agentOf, machineCalls };
    });

    /** What T3 does every 30 seconds, with a turn on `box-well` in between. */
    const looks = Effect.fn(function* (
      mgr: T4SessionBoxManager.T4SessionBoxManager["Service"],
      times: number,
    ) {
      for (let look = 0; look < times; look += 1) {
        yield* TestClock.adjust("30 seconds");
        yield* mgr.ensureBoxReady("box-well").pipe(Effect.ignore);
        yield* mgr.checkTroubledBoxes();
      }
    });

    it.effect("restarts the machine after 5 minutes, on its disk, and at most once an hour", () =>
      Effect.gen(function* () {
        const { mgr, store, start, agentOf, machineCalls } = yield* runBoxes([
          "box-hangs",
          "box-well",
        ]);
        const agent = agentOf("box-hangs");
        agent.state.hangs = true;
        expect(Exit.isFailure(yield* Effect.exit(mgr.ensureBoxReady("box-hangs")))).toBe(true);
        yield* looks(mgr, 9);
        expect(machineCalls()).toEqual([]);
        yield* looks(mgr, 1);
        expect(machineCalls()).toEqual(["restart i-box-hangs"]);

        yield* looks(mgr, 1);
        expect(agent.state.bootstraps).toHaveLength(1);
        expect(agent.state.bootstraps[0]?.snapshotB64).toBeUndefined();
        expect(yield* store.getByBoxId("box-hangs")).toMatchObject({
          state: "running",
          instanceId: "i-box-hangs",
        });

        // It hangs again within the hour, and a T3 that starts anew knows of the restart too.
        agent.state.hangs = true;
        yield* mgr.ensureBoxReady("box-hangs").pipe(Effect.ignore);
        yield* looks(mgr, 11);
        const next = yield* start;
        yield* next.mgr.ensureBoxReady("box-hangs").pipe(Effect.ignore);
        yield* looks(next.mgr, 11);
        expect(machineCalls()).toEqual(["restart i-box-hangs"]);
        yield* TestClock.adjust("50 minutes");
        yield* looks(next.mgr, 1);
        expect(machineCalls()).toEqual(["restart i-box-hangs", "restart i-box-hangs"]);
      }),
    );

    it.effect(
      "restarts no machine when every box is silent, or when one answers in between or late",
      () =>
        Effect.gen(function* () {
          const { mgr, store, agentOf, machineCalls } = yield* runBoxes(["box-hangs", "box-well"]);
          const both = ["box-hangs", "box-well"];
          for (const boxId of both) agentOf(boxId).state.hangs = true;
          yield* Effect.forEach(both, (boxId) => mgr.ensureBoxReady(boxId).pipe(Effect.ignore));
          yield* looks(mgr, 11);
          expect(machineCalls()).toEqual([]);

          for (const boxId of both) agentOf(boxId).state.hangs = false;
          for (const answered of [
            mgr.ensureBoxReady("box-hangs"),
            mgr.pollCredentialChangesAndBroadcast(),
          ]) {
            yield* answered;
            agentOf("box-hangs").state.hangs = true;
            yield* TestClock.adjust("16 seconds");
            yield* mgr.ensureBoxReady("box-hangs").pipe(Effect.ignore);
            yield* looks(mgr, 8);
            agentOf("box-hangs").state.hangs = false;
          }
          expect(machineCalls()).toEqual([]);

          // Its machine is busy, so the agent needs longer than a look waits.
          agentOf("box-hangs").state.answersAfterMs = 400;
          yield* looks(mgr, 12);
          expect(machineCalls()).toEqual([]);
          agentOf("box-hangs").state.answersAfterMs = 0;

          // The relay is down: nothing takes the connection, of this box or any other.
          for (const boxId of both) {
            yield* store.updateBox(boxId, {
              directEndpoint: "http://127.0.0.1:1",
              updatedAt: DateTime.formatIso(yield* DateTime.now),
            });
          }
          yield* TestClock.adjust("2 minutes");
          yield* mgr.ensureBoxReady("box-hangs").pipe(Effect.ignore);
          yield* looks(mgr, 11);
          expect(machineCalls()).toEqual([]);
        }),
    );

    it.effect("sets an idle box up again after its restart, so that it can save and stop", () =>
      Effect.gen(function* () {
        const { mgr, store, agentOf, machineCalls } = yield* runBoxes(["box-hangs", "box-well"]);
        const agent = agentOf("box-hangs");
        agent.state.rejectWhenUnbootstrapped = true;
        const idleStop = Effect.gen(function* () {
          return yield* mgr.stopBox("box-hangs", { idleBeforeMs: yield* Clock.currentTimeMillis });
        });
        const findSilent = Effect.gen(function* () {
          agent.state.hangs = true;
          yield* TestClock.adjust("16 seconds");
          yield* mgr.ensureBoxReady("box-hangs", { touchActivity: false }).pipe(Effect.ignore);
        });

        // Restarted by hand while T3 knew that it was silent.
        yield* findSilent;
        agent.simulateReboot();
        agent.state.hangs = false;
        yield* looks(mgr, 1);
        expect(agent.state.bootstraps).toHaveLength(1);

        yield* findSilent;
        yield* looks(mgr, 10);
        expect(machineCalls()).toEqual(["restart i-box-hangs"]);
        // The box answers by now, and has no copy to give until the next look.
        expect(yield* idleStop).toEqual({ ok: false, reason: "machine_restarted" });
        yield* looks(mgr, 1);
        expect(agent.state.bootstraps).toHaveLength(2);
        expect(yield* idleStop).toEqual({ ok: true });
        expect(agent.state.snapshotExports).toHaveLength(1);
        expect((yield* store.getByBoxId("box-hangs"))?.snapshotPath).not.toBeNull();
      }),
    );

    it.effect("restarts the only running box, found by the start of a turn or a secrets sync", () =>
      Effect.gen(function* () {
        type Manager = T4SessionBoxManager.T4SessionBoxManager["Service"];
        const finders = [
          {
            find: (mgr: Manager) => mgr.ensureBoxReady("box-alone").pipe(Effect.ignore),
            restartedAfter: 300_000,
          },
          // The first failed sync does not ask AWS yet.
          {
            find: (mgr: Manager) => mgr.pollCredentialChangesAndBroadcast(),
            restartedAfter: 330_000,
          },
        ];
        for (const { find, restartedAfter } of finders) {
          const { mgr, agentOf, machineCalls } = yield* runBoxes(["box-alone"]);
          const { state } = agentOf("box-alone");
          state.rejectWhenUnbootstrapped = true;
          state.hangs = true;
          yield* find(mgr);
          let afterMs = 0;
          while (machineCalls().length === 0 && afterMs < 600_000) {
            yield* TestClock.adjust("30 seconds");
            afterMs += 30_000;
            yield* find(mgr);
          }
          expect(afterMs).toBe(restartedAfter);
          yield* TestClock.adjust("30 seconds");
          yield* find(mgr);
          expect(machineCalls()).toEqual(["restart i-box-alone"]);
          expect(state.bootstraps).toHaveLength(1);
        }
      }),
    );

    it.effect(
      "resumes its sessions after the restart, also when their three tries are used up",
      () =>
        Effect.gen(function* () {
          const { mgr, store, agentOf, machineCalls } = yield* runBoxes(["box-hangs", "box-well"]);
          yield* store.updateBox("box-hangs", {
            attachedThreadsJson: JSON.stringify(["t-cut-off", "t-other-error"]),
            updatedAt: DateTime.formatIso(yield* DateTime.now),
          });
          const failedRun = (id: string, lastError: string, failedAtMs: number) =>
            [
              id,
              {
                id: ThreadId.make(id),
                projectId:
                  "p-1" as T4SessionBoxManager.SessionBoxInfraFailureThreadShell["projectId"],
                status: "failed",
                activeRunId: null,
                latestRunId: RunId.make(`run-${id}`),
                latestRunRequestedAt: DateTime.makeUnsafe(BASE_TIME_MS - 60_000),
                latestRunCompletedAt: DateTime.makeUnsafe(failedAtMs),
                latestRunStopRequested: false,
                deletedAt: null,
                archivedAt: null,
                settledOverride: null,
                settledAt: null,
                snoozedUntil: null,
                lastError,
                lastErrorClass: null,
                updatedAt: DateTime.makeUnsafe(failedAtMs),
              } satisfies T4SessionBoxManager.SessionBoxInfraFailureThreadShell,
            ] as const;
          const shells = new Map<string, T4SessionBoxManager.SessionBoxInfraFailureThreadShell>([
            failedRun("t-box-hangs", "Session box 'box-hangs' failed", BASE_TIME_MS - 20_000),
            failedRun("t-other-error", "The model was not found", BASE_TIME_MS - 20_000),
          ]);
          const told = new Map<string, string>();
          const sweep = mgr.sweepSessionBoxInfraFailures({
            findFailedThreads: failedAmong(shells),
            getThreadShell: (id) => Effect.succeed(shells.get(id) ?? null),
            deliver: ({ target, text }) => Effect.sync(() => void told.set(target.id, text)),
          });

          agentOf("box-hangs").state.hangs = true;
          const reasons: Array<string | undefined> = [];
          while (machineCalls().length === 0 && reasons.length < 20) {
            const { skipped } = yield* sweep;
            reasons.push(skipped.find(({ threadId }) => threadId === "t-box-hangs")?.reason);
            yield* looks(mgr, 1);
          }
          expect(machineCalls()).toEqual(["restart i-box-hangs"]);
          expect(reasons.at(-1)).toBe("rate_limited");

          // The restart also ended the command of a turn that was still waiting for it.
          const restartedAtMs = yield* Clock.currentTimeMillis;
          const [id, shell] = failedRun("t-cut-off", "exited with code 1", restartedAtMs + 5_000);
          shells.set(id, shell);
          yield* looks(mgr, 1);
          expect((yield* sweep).recovered.toSorted()).toEqual(["t-box-hangs", "t-cut-off"]);
          expect([...told.keys()].toSorted()).toEqual(["t-box-hangs", "t-cut-off"]);
          for (const text of told.values()) {
            expect(text).toContain("The machine of your Session Box was restarted");
          }
        }),
    );
  });
});
