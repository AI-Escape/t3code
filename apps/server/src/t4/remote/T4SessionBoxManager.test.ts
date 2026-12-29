// oxlint-disable effecttsgo/node-builtin-import -- temp dirs & files for live Session Box manager tests.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";
import { describe, expect, it } from "@effect/vitest";

import * as T4Sql from "../T4Sql.ts";
import {
  ensureSessionBoxKeyPair,
  isProjectOptedIn,
  loadSessionBoxConfig,
  type SessionBoxConfig,
} from "./sessionBoxConfig.ts";
import * as T4SessionBoxManager from "./T4SessionBoxManager.ts";
import * as T4SessionBoxStore from "./T4SessionBoxStore.ts";
import {
  startMockSessionAgent,
  type StartedMockSessionAgent,
} from "./SessionBoxMockAgent.testkit.ts";

interface RecordedAwsCall {
  readonly op: "launch" | "start" | "stop" | "terminate" | "describe";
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

  const previewProxyDriver: T4SessionBoxManager.PreviewProxyDriver = {
    register: async (input) => {
      proxyRegisters.push({ boxId: input.boxId, ports: input.ports });
    },
    unregister: async (input) => {
      proxyUnregisters.push(input.boxId);
    },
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

function buildManagerLayer(
  fixture: ReturnType<typeof makeFixture>,
  overrides: {
    readonly config?: Partial<SessionBoxConfig>;
    readonly env?: NodeJS.ProcessEnv;
  } = {},
) {
  const cfg: SessionBoxConfig = { ...fixture.baseConfig, ...overrides.config };
  const storeLayer = T4SessionBoxStore.layerWithOptions({
    activeIndexPath: cfg.activeIndexPath,
  }).pipe(Layer.provide(T4Sql.layerMemory));
  return T4SessionBoxManager.layerWithOptions({
    config: () => cfg,
    env: overrides.env ?? {},
    awsDriver: fixture.awsDriver,
    previewProxyDriver: fixture.previewProxyDriver,
    homeDir: fixture.homeDir,
    healthPollIntervalMs: 25,
    healthTimeoutMs: 5_000,
    slotPollIntervalMs: 25,
    slotWaitTimeoutMs: 2_000,
  }).pipe(Layer.provideMerge(storeLayer));
}

describe("t4 Session Box config, lifecycle, sync, ports & fail-closed reaper", () => {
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

          // Initialize credential watcher baseline.
          expect(yield* mgr.pollCredentialChangesAndBroadcast()).toBe(0);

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
          expect(agentA.state.secretSyncs).toHaveLength(0);
          expect(agentB.state.secretSyncs).toHaveLength(1);
          expect(agentB.state.secretSyncs[0]?.codexAccounts?.["fleet-1"]?.authJson).toBe(newerAuth);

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
          const nowMs = yield* Clock.currentTimeMillis;
          const r3 = yield* mgr.reap({ nowMs: nowMs + 31 * 24 * 3_600_000 });
          expect(r3.prunedSnapshots).toBe(1);
          expect(NodeFS.existsSync(okSnapPath!)).toBe(false);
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
});
