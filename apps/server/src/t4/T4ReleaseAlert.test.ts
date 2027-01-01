import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  AuthSessionId,
  ProjectId,
  ProviderInstanceId,
  ThreadId,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts";
import { describe, expect, it } from "@effect/vitest";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as TestClock from "effect/testing/TestClock";
import * as HttpRouter from "effect/http/HttpRouter";

import { EnvironmentAuth } from "../auth/EnvironmentAuth.ts";
import { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import { ProjectService } from "../project/ProjectService.ts";
import * as ScheduledTasks from "../scheduledTasks/ScheduledTaskService.ts";
import * as T4Config from "./T4Config.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Http from "./T4Http.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4ReleaseAlert from "./T4ReleaseAlert.ts";
import * as T4ReleaseGuard from "./T4ReleaseGuard.ts";
import * as T4RunWatch from "./T4RunWatch.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Store from "./T4Store.ts";

const MIN = 60_000;
const HOUR = 60 * MIN;
const BASE_MS = Date.parse("2026-12-19T11:04:00.000Z"); // 3:04 AM PT
const RESET_ISO = "2026-12-19T21:46:00.000Z"; // 1:46 PM PT

const makeShell = (
  overrides: Partial<OrchestrationV2ThreadShell> = {},
): OrchestrationV2ThreadShell =>
  ({
    id: ThreadId.make("t4-rm"),
    projectId: ProjectId.make("proj-1"),
    title: "Release manager — usa-rs",
    branch: null,
    worktreePath: null,
    providerInstanceId: ProviderInstanceId.make("codex"),
    modelSelection: {
      instanceId: ProviderInstanceId.make("codex"),
      model: "gpt-6.2-sol",
    },
    runtimeMode: "full-access",
    interactionMode: "default",
    status: "failed",
    activeRunId: null,
    latestRunId: null,
    latestRunRequestedAt: DateTime.makeUnsafe(BASE_MS),
    latestRunCompletedAt: DateTime.makeUnsafe(BASE_MS + 2_000),
    latestUserMessageAt: null,
    latestUserAuthoredMessageAt: null,
    lastVisitedAt: null,
    pendingRuntimeRequest: null,
    pendingBackgroundTasks: [],
    pullRequests: [],
    lastError: "You've hit your usage limit. Try again at 1:45 PM.",
    lastErrorClass: "usage_limit",
    usageLimitResetAt: RESET_ISO,
    limitRecovery: {
      runId: "run:1" as never,
      resetAt: RESET_ISO,
      autoResume: true,
      snooze: false,
    },
    createdAt: DateTime.makeUnsafe(BASE_MS - HOUR),
    updatedAt: DateTime.makeUnsafe(BASE_MS + 2_000),
    deletedAt: null,
    archivedAt: null,
    settledAt: null,
    settledOverride: null,
    snoozedUntil: null,
    pinned: false,
    lineage: { parentThreadId: null, relationshipToParent: null },
    ...overrides,
  }) as OrchestrationV2ThreadShell;

const makeOwner = (): OrchestrationV2ThreadShell =>
  makeShell({
    id: ThreadId.make("t4-owner"),
    title: "USA-5270 Append-only money ledger",
    status: "completed",
    lastError: null,
    lastErrorClass: null,
    usageLimitResetAt: null,
    limitRecovery: null,
  });

const makeQueueRow = (
  pr: number,
  state: T4Store.T4ReleaseRow["state"] = "queued",
): T4Store.T4ReleaseRow =>
  ({
    projectId: "proj-1",
    pr,
    state,
    title: `PR #${pr} fix`,
    issue: `USA-${pr}`,
    ownerThreadId: "t4-owner",
    ownerTitle: "USA-5270 Append-only money ledger",
    queuedAt: "2026-12-19T11:00:00.000Z",
    updatedAt: "2026-12-19T11:00:00.000Z",
  }) as unknown as T4Store.T4ReleaseRow;

const makeEnvHarness = (
  opts: {
    initialRm?: Partial<OrchestrationV2ThreadShell>;
    queue?: ReadonlyArray<T4Store.T4ReleaseRow>;
  } = {},
) => {
  let rm = makeShell(opts.initialRm);
  const owner = makeOwner();
  let queue: ReadonlyArray<T4Store.T4ReleaseRow> = opts.queue ?? [
    makeQueueRow(7146),
    makeQueueRow(7147),
  ];
  const meta = new Map<string, string>();
  const delivered: Array<{ text: string; createdBy?: string | undefined }> = [];

  const world = () => ({
    threads: [rm, owner],
    byId: new Map([
      [rm.id, rm],
      [owner.id, owner],
    ]),
    releaseManagers: new Set([rm.id]),
    open: [],
    live: [
      {
        id: "ask-1",
        kind: "handoff",
        projectId: "proj-1",
        createdAt: "2026-12-19T11:00:00.000Z",
        updatedAt: "2026-12-19T11:00:00.000Z",
        summary: "PR #7146",
        toThreadId: rm.id,
        fromThreadId: owner.id,
        fromTitle: owner.title,
        settledAt: null,
      },
    ],
  });

  const storeMock = Layer.mock(T4Store.T4Store)({
    releaseManagers: () => Effect.succeed(new Map([["proj-1", rm.id]])),
    releaseQueue: () => Effect.succeed(queue),
    metaValues: (keys) =>
      Effect.sync(() => {
        const out = new Map<string, string>();
        for (const k of keys) {
          const v = meta.get(k);
          if (v !== undefined) out.set(k, v);
        }
        return out;
      }),
    metaByPrefix: (prefix) =>
      Effect.sync(() => {
        const out = new Map<string, string>();
        for (const [k, v] of meta) {
          if (k.startsWith(prefix)) out.set(k, v);
        }
        return out;
      }),
    setMeta: (key, value) => Effect.sync(() => void meta.set(key, value)),
    deleteMeta: (prefix) =>
      Effect.sync(() => {
        for (const k of meta.keys()) {
          if (k.startsWith(prefix)) meta.delete(k);
        }
      }),
  });

  const ledgerMock = Layer.mock(T4Ledger.T4Ledger)({
    world: () => Effect.succeed(world() as never),
    worldForOpenHandoffs: () => Effect.succeed(world() as never),
    isReleaseManager: (_w, t) => t.id === rm.id,
    facts: () => ({ isReleaseManager: true, owes: 1, owedBy: 0 }),
  });

  const broken = { deliver: false };
  const deliveryMock = Layer.mock(T4Delivery.T4Delivery)({
    deliver: (input) =>
      Effect.suspend(() => {
        if (broken.deliver)
          return Effect.fail(new T4Delivery.T4DeliveryError({ message: "box asleep" }));
        delivered.push({ text: input.text, createdBy: input.createdBy });
        return Effect.succeed({
          messageId: "msg-1" as never,
          delivery: "started" as const,
          how: "delivered",
        });
      }),
  });

  const threadsMock = Layer.mock(ThreadManagementService)({
    getThreadShell: (id) => Effect.succeed(id === rm.id ? rm : id === owner.id ? owner : null),
    getShellSnapshot: () =>
      Effect.succeed({ threads: [rm, owner], archivedThreads: [], projects: [] } as never),
  });

  const projectMock = Layer.mock(ProjectService)({
    getById: (id) =>
      Effect.succeed(
        id === "proj-1" ? Option.some({ id, title: "usa-rs" } as never) : Option.none(),
      ),
  });

  const baseLayer = Layer.mergeAll(
    Layer.mock(EnvironmentAuth)({
      authenticateHttpRequest: () =>
        Effect.succeed({
          sessionId: AuthSessionId.make("dashboard"),
          subject: "dashboard",
          method: "bearer-access-token",
          scopes: [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
        }),
    }),
    storeMock,
    ledgerMock,
    deliveryMock,
    threadsMock,
    projectMock,
    Layer.mock(T4RunWatch.T4RunWatch)({ watchingThreads: Effect.succeed(new Set<string>()) }),
    Layer.mock(ScheduledTasks.ScheduledTaskService)({
      list: () => Effect.succeed({ tasks: [] } as never),
    }),
  );

  return {
    getRm: () => rm,
    setRm: (patch: Partial<OrchestrationV2ThreadShell>) => {
      rm = { ...rm, ...patch };
    },
    setQueue: (next: ReadonlyArray<T4Store.T4ReleaseRow>) => {
      queue = next;
    },
    meta,
    delivered,
    broken,
    baseLayer,
  };
};

describe("T4ReleaseAlert + T4ReleaseGuard + T4Http (AI-556)", () => {
  it.effect(
    "suppresses 2-hour follow-ups while limit-stopped, survives 2s blips, opens one card after 15m, and auto-clears on recovery",
    () =>
      Effect.gen(function* () {
        const h = makeEnvHarness();
        const layer = Layer.mergeAll(h.baseLayer, TestClock.layer());

        yield* Effect.gen(function* () {
          yield* TestClock.setTime(BASE_MS);

          // First sweep at 3:04 AM PT: records blockedSince, does NOT open card or send follow-up yet.
          yield* T4ReleaseGuard.sweep;
          expect(h.delivered).toEqual([]);
          const s0 = T4ReleaseAlert.parseBlockedState(
            h.meta.get(T4ReleaseAlert.rmAlertKey("t4-rm")),
          );
          expect(s0?.blockedSince).toBe(BASE_MS);
          expect(s0?.requestId).toBeNull();

          // Incoming handoff causes a 2-second running blip at +5 min: must NOT clear blockedSince!
          yield* TestClock.adjust(5 * MIN);
          h.setRm({
            status: "running",
            activeRunId: "run:blip" as never,
            latestRunRequestedAt: DateTime.makeUnsafe(BASE_MS + 5 * MIN - 2_000),
          });
          yield* T4ReleaseGuard.sweep;
          const sBlip = T4ReleaseAlert.parseBlockedState(
            h.meta.get(T4ReleaseAlert.rmAlertKey("t4-rm")),
          );
          expect(sBlip?.blockedSince).toBe(BASE_MS);
          expect(sBlip?.requestId).toBeNull();

          // Fails again right after blip; advance to +15 min -> opens ONE card!
          h.setRm({
            status: "failed",
            activeRunId: null,
            latestRunCompletedAt: DateTime.makeUnsafe(BASE_MS + 5 * MIN),
          });
          yield* TestClock.adjust(10 * MIN);
          yield* T4ReleaseGuard.sweep;
          const s15 = T4ReleaseAlert.parseBlockedState(
            h.meta.get(T4ReleaseAlert.rmAlertKey("t4-rm")),
          );
          expect(s15?.requestId).toBe(`t4:rm-blocked:t4-rm:${BASE_MS}`);
          expect(s15?.openedAt).toBe(BASE_MS + 15 * MIN);

          // Advance 3 hours: T4ReleaseGuard must NEVER send "No progress for 2 hours" into the dead RM!
          yield* TestClock.adjust(3 * HOUR);
          yield* T4ReleaseGuard.sweep;
          expect(h.delivered).toEqual([]);
          const s3h = T4ReleaseAlert.parseBlockedState(
            h.meta.get(T4ReleaseAlert.rmAlertKey("t4-rm")),
          );
          // Same single requestId (no duplicate cards).
          expect(s3h?.requestId).toBe(`t4:rm-blocked:t4-rm:${BASE_MS}`);

          // RM recovers (runs >30s cleanly) -> alert auto-clears!
          h.setRm({
            status: "running",
            activeRunId: "run:recovered" as never,
            latestRunRequestedAt: DateTime.makeUnsafe(BASE_MS + 3 * HOUR + 15 * MIN - 60_000),
          });
          yield* T4ReleaseGuard.sweep;
          expect(h.meta.has(T4ReleaseAlert.rmAlertKey("t4-rm"))).toBe(false);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "does not open a card when only held PRs exist or when a usage-limit reset is imminent (<=15m)",
    () =>
      Effect.gen(function* () {
        const heldOnly = makeEnvHarness({
          queue: [makeQueueRow(7146, "held")],
        });
        yield* Effect.gen(function* () {
          yield* TestClock.setTime(BASE_MS);
          yield* T4ReleaseGuard.sweep;
          yield* TestClock.adjust(30 * MIN);
          yield* T4ReleaseGuard.sweep;
          expect(heldOnly.meta.size).toBe(0);
        }).pipe(Effect.provide(Layer.mergeAll(heldOnly.baseLayer, TestClock.layer())));

        const imminentReset = makeEnvHarness({
          initialRm: {
            usageLimitResetAt: DateTime.formatIso(DateTime.makeUnsafe(BASE_MS + 25 * MIN)),
          },
        });
        yield* Effect.gen(function* () {
          yield* TestClock.setTime(BASE_MS);
          yield* T4ReleaseGuard.sweep;
          // At +15m, reset is only 10m away -> suppress card!
          yield* TestClock.adjust(15 * MIN);
          yield* T4ReleaseGuard.sweep;
          const s = T4ReleaseAlert.parseBlockedState(
            imminentReset.meta.get(T4ReleaseAlert.rmAlertKey("t4-rm")),
          );
          expect(s?.requestId).toBeNull();
        }).pipe(Effect.provide(Layer.mergeAll(imminentReset.baseLayer, TestClock.layer())));
      }),
  );

  it.effect(
    "serves the blocked-RM card via /api/t4/pending and /question, and handles Wait, Model-switch, Retry, and replay on /answer",
    () =>
      Effect.gen(function* () {
        const nowMs = yield* Clock.currentTimeMillis;
        const resetIso = DateTime.formatIso(DateTime.makeUnsafe(nowMs + 4 * HOUR));
        const h = makeEnvHarness({
          initialRm: {
            usageLimitResetAt: resetIso,
            limitRecovery: {
              runId: "run:1" as never,
              resetAt: resetIso,
              autoResume: true,
              snooze: false,
            },
          },
        });
        const requestId = `t4:rm-blocked:t4-rm:${nowMs - 20 * MIN}`;
        h.meta.set(
          T4ReleaseAlert.rmAlertKey("t4-rm"),
          JSON.stringify({
            blockedSince: nowMs - 20 * MIN,
            requestId,
            openedAt: nowMs - 5 * MIN,
            providerInstanceId: "codex",
            model: "gpt-6.2-sol",
            reason: "usage_limit",
            resetAt: resetIso,
            errorSnippet: "You've hit your usage limit.",
            acknowledgedAt: null,
            ackUntil: null,
            lastSubmissionId: null,
          }),
        );

        const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
        yield* Effect.addFinalizer(() => Effect.promise(dispose));
        const services = yield* Layer.build(h.baseLayer);
        const call = (method: string, path: string, body?: unknown) =>
          Effect.promise(async () => {
            const res = await handler(
              new Request(`http://t4.local${path}`, {
                method,
                headers: {
                  authorization: "Bearer fixture",
                  ...(body === undefined ? {} : { "content-type": "application/json" }),
                },
                ...(body === undefined ? {} : { body: JSON.stringify(body) }),
              }),
              Context.makeUnsafe(services.mapUnsafe),
            );
            return { status: res.status, body: (await res.json()) as Record<string, unknown> };
          });

        // 1. GET /api/t4/pending surfaces the card.
        const pendingRes = yield* call("GET", "/api/t4/pending");
        expect(pendingRes.status).toBe(200);
        const pending = pendingRes.body.pending as ReadonlyArray<Record<string, unknown>>;
        expect(pending).toHaveLength(1);
        expect(pending[0]?.requestId).toBe(requestId);
        expect(pending[0]?.kind).toBe("question");
        expect(String(pending[0]?.title)).toContain("usa-rs");
        expect(String(pending[0]?.title)).toContain("PT");

        // 2. GET /api/t4/threads/:id/question returns full structured brief with message responseMode.
        const qRes = yield* call(
          "GET",
          `/api/t4/threads/t4-rm/question?requestId=${encodeURIComponent(requestId)}`,
        );
        expect(qRes.status).toBe(200);
        expect(qRes.body.responseMode).toBe("message");
        expect((qRes.body.brief as { text: string }).text).toContain("#7146");
        expect((qRes.body.brief as { text: string }).text).toContain("Model");

        // 3. Answering "Wait until ..." acknowledges quietly without dispatching a failing turn.
        const firstOptions = pending[0]?.options;
        const waitLabel = Array.isArray(firstOptions) ? String(firstOptions[0] ?? "") : "";
        const waitRes = yield* call("POST", "/api/t4/threads/t4-rm/answer", {
          requestId,
          answer: waitLabel,
          submissionId: "sub-wait-12345678",
        });
        expect(waitRes).toEqual({ status: 200, body: { ok: true } });
        expect(h.delivered).toEqual([]);
        // Card disappears from /api/t4/pending.
        expect(((yield* call("GET", "/api/t4/pending")).body.pending as unknown[]).length).toBe(0);
        // Duplicate submissionId replays idempotently.
        expect(
          yield* call("POST", "/api/t4/threads/t4-rm/answer", {
            requestId,
            answer: waitLabel,
            submissionId: "sub-wait-12345678",
          }),
        ).toEqual({ status: 200, body: { ok: true, replayed: true } });

        // 4. Re-open a fresh alert and simulate CardModelFold switching Codex -> Claude before /answer
        //    (even when the user left option 1 "Wait until ..." selected!).
        const requestId2 = `t4:rm-blocked:t4-rm:${nowMs - 10 * MIN}`;
        h.meta.set(
          T4ReleaseAlert.rmAlertKey("t4-rm"),
          JSON.stringify({
            blockedSince: nowMs - 10 * MIN,
            requestId: requestId2,
            openedAt: nowMs - 2 * MIN,
            providerInstanceId: "codex",
            model: "gpt-6.2-sol",
            reason: "usage_limit",
            resetAt: resetIso,
            errorSnippet: "limit",
            acknowledgedAt: null,
            ackUntil: null,
            lastSubmissionId: null,
          }),
        );
        h.setRm({
          providerInstanceId: ProviderInstanceId.make("claudeAgent"),
          modelSelection: {
            instanceId: ProviderInstanceId.make("claudeAgent"),
            model: "claude-opus-5-5",
          },
        });
        const switchRes = yield* call("POST", "/api/t4/threads/t4-rm/answer", {
          requestId: requestId2,
          answer: waitLabel,
          submissionId: "sub-switch-12345678",
        });
        expect(switchRes).toEqual({ status: 200, body: { ok: true } });
        expect(h.delivered).toHaveLength(1);
        expect(h.delivered[0]?.text).toContain("claude-opus-5-5");

        // 5. Re-open another alert and tap "Retry now" (same model) -> clears and delivers retry.
        const requestId3 = `t4:rm-blocked:t4-rm:${nowMs - 5 * MIN}`;
        h.meta.set(
          T4ReleaseAlert.rmAlertKey("t4-rm"),
          JSON.stringify({
            blockedSince: nowMs - 5 * MIN,
            requestId: requestId3,
            openedAt: nowMs - MIN,
            providerInstanceId: "claudeAgent",
            model: "claude-opus-5-5",
            reason: "usage_limit",
            resetAt: resetIso,
            errorSnippet: "limit",
            acknowledgedAt: null,
            ackUntil: null,
            lastSubmissionId: null,
          }),
        );
        const retry = call("POST", "/api/t4/threads/t4-rm/answer", {
          requestId: requestId3,
          answer: "Retry now",
          submissionId: "sub-retry-12345678",
        });
        // An answer that could not be delivered leaves the card open (AI-837).
        h.broken.deliver = true;
        expect((yield* retry).status).toBe(503);
        h.broken.deliver = false;
        const retryRes = yield* retry;
        expect(retryRes).toEqual({ status: 200, body: { ok: true } });
        expect(h.delivered).toHaveLength(2);
        expect(h.delivered[1]?.text).toContain("retry now");
      }),
  );

  it.effect(
    "treats archived PR owners as paused with real T4Store and T4Ledger (no follow-ups or blocked-RM cards) while keeping snapshots scoped (AI-770)",
    () =>
      Effect.gen(function* () {
        const rm = makeShell({
          status: "failed",
          lastErrorClass: "provider_error",
          usageLimitResetAt: null,
          limitRecovery: null,
        });
        const healthyRm = makeShell({
          id: ThreadId.make("t4-rm-healthy"),
          projectId: ProjectId.make("proj-2"),
          title: "Release manager — proj-2",
          status: "completed",
          lastError: null,
          lastErrorClass: null,
          usageLimitResetAt: null,
          limitRecovery: null,
        });
        const archivedOwner = makeShell({
          id: ThreadId.make("t4-archived-owner"),
          title: "USA-770 Archived PR owner",
          status: "completed",
          lastError: null,
          lastErrorClass: null,
          usageLimitResetAt: null,
          limitRecovery: null,
          archivedAt: DateTime.makeUnsafe(BASE_MS - HOUR),
        });
        const soonArchivedOwner = makeShell({
          id: ThreadId.make("t4-soon-archived-owner"),
          projectId: ProjectId.make("proj-2"),
          title: "USA-771 Soon archived PR owner",
          status: "completed",
          lastError: null,
          lastErrorClass: null,
          usageLimitResetAt: null,
          limitRecovery: null,
          archivedAt: null,
        });
        const unrelatedArchived = makeShell({
          id: ThreadId.make("t4-unrelated-archived"),
          title: "USA-1 Unrelated archived",
          status: "completed",
          archivedAt: DateTime.makeUnsafe(BASE_MS - 10 * HOUR),
        });
        const byId = new Map<string, OrchestrationV2ThreadShell>(
          [rm, healthyRm, archivedOwner, soonArchivedOwner, unrelatedArchived].map((s) => [
            s.id,
            s,
          ]),
        );
        const snapshotCalls: Array<unknown> = [];
        const delivered: Array<{
          readonly targetId: string;
          readonly text: string;
          readonly stillCurrent?: Effect.Effect<boolean>;
        }> = [];

        const storeLayer = T4Store.layer.pipe(
          Layer.provide(Layer.merge(T4Sql.layerMemory, NodeCrypto.layer)),
        );
        const threadsLayer = Layer.mock(ThreadManagementService)({
          getThreadShell: (id) => Effect.succeed(byId.get(id) ?? null),
          getShellSnapshot: (options) =>
            Effect.sync(() => {
              snapshotCalls.push(options);
              const wanted = options?.threadIds ? new Set<string>(options.threadIds) : null;
              const shells = [...byId.values()];
              const match = (s: OrchestrationV2ThreadShell) =>
                (wanted === null || wanted.has(s.id)) &&
                (options?.titlePrefix === undefined || s.title.startsWith(options.titlePrefix));
              const active = shells.filter((s) => s.archivedAt === null && match(s));
              const archived = shells.filter((s) => s.archivedAt !== null && match(s));
              return {
                threads: options?.location === "archive" ? [] : active,
                archivedThreads: options?.location === "active" ? [] : archived,
              } as never;
            }),
        });
        const base = Layer.mergeAll(
          storeLayer,
          threadsLayer,
          Layer.succeed(T4Config.T4ServerConfig, T4Config.defaultT4ServerConfig),
          Layer.mock(T4Delivery.T4Delivery)({
            deliver: (d) =>
              Effect.sync(() => {
                delivered.push({
                  targetId: d.target.id,
                  text: d.text,
                  ...(d.stillCurrent === undefined ? {} : { stillCurrent: d.stillCurrent }),
                });
                return { delivery: "started", how: "delivered" } as never;
              }),
          }),
          Layer.mock(T4RunWatch.T4RunWatch)({ watchingThreads: Effect.succeed(new Set<string>()) }),
          Layer.mock(ScheduledTasks.ScheduledTaskService)({
            list: () => Effect.succeed({ tasks: [] } as never),
          }),
          TestClock.layer(),
        );
        const fullLayer = Layer.mergeAll(base, T4Ledger.layer.pipe(Layer.provide(base)));

        yield* Effect.gen(function* () {
          yield* TestClock.setTime(BASE_MS);
          const store = yield* T4Store.T4Store;
          const ledger = yield* T4Ledger.T4Ledger;
          yield* store.setReleaseManager("proj-1", rm.id);
          yield* store.setReleaseManager("proj-2", healthyRm.id);
          // Seed one queued PR and one held PR owned by the archived thread across failed + healthy RMs.
          yield* store.updateRelease({
            projectId: "proj-1",
            pr: 8101,
            state: "queued",
            ownerThreadId: archivedOwner.id,
            ownerTitle: archivedOwner.title,
            title: "PR #8101 queued",
            at: "2026-12-19T08:00:00.000Z",
          });
          yield* store.updateRelease({
            projectId: "proj-2",
            pr: 8102,
            state: "held",
            ownerThreadId: archivedOwner.id,
            ownerTitle: archivedOwner.title,
            title: "PR #8102 held",
            dependency: {
              blockedBy: { event: "migration-window" },
              nextAction: "Rebase and merge",
              managerThreadId: healthyRm.id,
            },
            at: "2026-12-19T08:00:00.000Z",
          });

          // T4ReleaseGuard.sweep must emit 0 follow-ups (healthy RM) and 0 rm-alert records (failed RM).
          yield* T4ReleaseGuard.sweep;
          yield* TestClock.adjust(3 * HOUR);
          yield* T4ReleaseGuard.sweep;
          expect(delivered).toEqual([]);
          expect((yield* store.metaByPrefix(T4ReleaseAlert.RM_ALERT_META_PREFIX)).size).toBe(0);

          // Verify stillCurrent drops a follow-up if the PR owner is archived while waiting to deliver.
          yield* store.updateRelease({
            projectId: "proj-2",
            pr: 8103,
            state: "held",
            ownerThreadId: soonArchivedOwner.id,
            ownerTitle: soonArchivedOwner.title,
            title: "PR #8103 held",
            dependency: {
              blockedBy: { event: "deploy-window" },
              nextAction: "Merge when ready",
              managerThreadId: healthyRm.id,
            },
            at: "2026-12-19T08:00:00.000Z",
          });
          yield* T4ReleaseGuard.sweep;
          expect(delivered).toHaveLength(1);
          expect(delivered[0]?.targetId).toBe(healthyRm.id);
          expect(delivered[0]?.stillCurrent).toBeDefined();
          expect(yield* delivered[0]!.stillCurrent!).toBe(true);
          byId.set(soonArchivedOwner.id, {
            ...soonArchivedOwner,
            archivedAt: DateTime.makeUnsafe(BASE_MS + 3 * HOUR),
          });
          expect(yield* delivered[0]!.stillCurrent!).toBe(false);

          // Even if a pre-existing rm-alert meta exists, pendingBlockedAlerts & readBlockedAlertQuestion return empty/null.
          const staleReqId = `t4:rm-blocked:${rm.id}:${BASE_MS}`;
          yield* store.setMeta(
            T4ReleaseAlert.rmAlertKey(rm.id),
            JSON.stringify({
              blockedSince: BASE_MS,
              requestId: staleReqId,
              openedAt: BASE_MS + 15 * MIN,
              providerInstanceId: "codex",
              model: "gpt-6.2-sol",
              reason: "error",
              resetAt: null,
              errorSnippet: "boom",
              acknowledgedAt: null,
              ackUntil: null,
              lastSubmissionId: null,
            }),
          );
          const cards = yield* T4ReleaseAlert.pendingBlockedAlerts({
            threads: [rm],
            store,
            ledger,
            projects: Option.none(),
            now: BASE_MS + 3 * HOUR,
          });
          expect(cards).toEqual([]);
          const question = yield* T4ReleaseAlert.readBlockedAlertQuestion({
            thread: rm,
            requestId: staleReqId,
            store,
            ledger,
            projects: Option.none(),
            now: BASE_MS + 3 * HOUR,
          });
          expect(question).toBeNull();

          // Every getShellSnapshot call was scoped (never an unscoped archive scan).
          expect(snapshotCalls.length).toBeGreaterThan(0);
          for (const call of snapshotCalls) {
            const opts = call as { titlePrefix?: string; threadIds?: ReadonlyArray<string> };
            expect(opts.titlePrefix !== undefined || opts.threadIds !== undefined).toBe(true);
            if (opts.threadIds !== undefined) {
              expect(opts.threadIds).not.toContain(unrelatedArchived.id);
            }
          }
        }).pipe(Effect.provide(fullLayer));
      }),
  );
});
