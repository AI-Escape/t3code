import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  AuthSessionId,
  ProjectId,
  ProviderInstanceId,
  ThreadId,
  type OrchestrationV2Command,
  type OrchestrationV2ThreadShell,
  type ServerProvider,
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
import { ProviderRegistry } from "../provider/ProviderRegistry.ts";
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
import { readRmModelAnswer } from "./rmModelAnswer.ts";
import { loadRmModels } from "./rmModels.ts";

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

const provider = (
  driver: string,
  now: number,
  models: ReadonlyArray<readonly [slug: string, name: string]>,
  windows: ReadonlyArray<{ usedPercent: number; resetsAt?: string; modelIds?: string[] }>,
) =>
  ({
    instanceId: driver,
    driver,
    enabled: true,
    installed: true,
    status: "ready",
    auth: { status: "authenticated" },
    models: models.map(([slug, name]) => ({
      slug,
      name,
      capabilities: {
        optionDescriptors: [
          {
            type: "select",
            id: driver === "codex" ? "reasoningEffort" : "effort",
            options: ["medium", "high"].map((id) => ({ id, label: id })),
          },
        ],
      },
    })),
    usageLimits: {
      checkedAt: DateTime.formatIso(DateTime.makeUnsafe(now)),
      windows: windows.map((window, index) => ({
        id: `w${index}`,
        kind: "weekly",
        label: "Weekly",
        ...window,
      })),
    },
  }) as unknown as ServerProvider;

/** Opus is used up, Fable on top of it has its own limit, and Gemini does not report its quota. */
const fixtureProviders = (now: number, resetIso: string, codexUsed = 20) => [
  provider(
    "claudeAgent",
    now,
    [
      ["claude-opus-5-6", "Claude Opus 5.6"],
      ["claude-fable-5-2", "Claude Fable 5.2"],
    ],
    [
      { usedPercent: 100, resetsAt: resetIso, modelIds: ["claude-opus-5-6"] },
      { usedPercent: 40, modelIds: ["claude-fable-5-2"] },
    ],
  ),
  provider(
    "codex",
    now,
    [
      ["gpt-6.3-astra", "GPT-6.3-Astra"],
      ["gpt-6.2-sol", "GPT-6.2-Sol"],
      ["gpt-5.6-sol", "GPT-5.6-Sol"],
    ],
    [{ usedPercent: codexUsed, resetsAt: resetIso }],
  ),
  provider("antigravity", now, [["gemini-4-neon", "Gemini Neon"]], []),
];

const LAUNCH_PRESETS = {
  ...T4Config.defaultT4ServerConfig,
  launchPresets: {
    claude: {
      instanceId: ProviderInstanceId.make("claudeAgent"),
      model: "claude-opus-5-6",
      options: [{ id: "effort", value: "high" }],
    },
    fable: {
      instanceId: ProviderInstanceId.make("claudeAgent"),
      model: "claude-fable-5-2",
      options: [{ id: "effort", value: "high" }],
    },
    codex: {
      instanceId: ProviderInstanceId.make("codex"),
      model: "gpt-6.3-astra",
      options: [{ id: "reasoningEffort", value: "high" }],
    },
    neon: { instanceId: ProviderInstanceId.make("antigravity"), model: "gemini-4-neon" },
  },
};

const makeEnvHarness = (
  opts: {
    initialRm?: Partial<OrchestrationV2ThreadShell>;
    queue?: ReadonlyArray<T4Store.T4ReleaseRow>;
    providers?: () => ReadonlyArray<ServerProvider>;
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
  const switches: Array<Extract<OrchestrationV2Command, { type: "thread.model-selection.set" }>> =
    [];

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
    dispatch: (command) =>
      Effect.sync(() => {
        if (command.type !== "thread.model-selection.set") throw new Error(command.type);
        switches.push(command);
        rm = {
          ...rm,
          providerInstanceId: command.modelSelection.instanceId,
          modelSelection: command.modelSelection,
        };
        return { sequence: switches.length } as never;
      }),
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
    Layer.succeed(T4Config.T4ServerConfig, LAUNCH_PRESETS),
    Layer.mock(ProviderRegistry)({
      getProviders: Effect.sync(() => opts.providers?.() ?? []),
    }),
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
    switches,
    broken,
    baseLayer,
  };
};

const callerOf = Effect.fnUntraced(function* (
  layer: ReturnType<typeof makeEnvHarness>["baseLayer"],
) {
  const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
  yield* Effect.addFinalizer(() => Effect.promise(dispose));
  const services = Context.add(yield* Layer.build(layer), Clock.Clock, yield* Clock.Clock);
  return (method: string, path: string, body?: unknown) =>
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
});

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
          expect(s15?.requestId).toBe(`t4:rm-blocked:v2:t4-rm:${BASE_MS}`);
          expect(s15?.openedAt).toBe(BASE_MS + 15 * MIN);

          // Advance 3 hours: T4ReleaseGuard must NEVER send "No progress for 2 hours" into the dead RM!
          yield* TestClock.adjust(3 * HOUR);
          yield* T4ReleaseGuard.sweep;
          expect(h.delivered).toEqual([]);
          const s3h = T4ReleaseAlert.parseBlockedState(
            h.meta.get(T4ReleaseAlert.rmAlertKey("t4-rm")),
          );
          // Same single requestId (no duplicate cards).
          expect(s3h?.requestId).toBe(`t4:rm-blocked:v2:t4-rm:${BASE_MS}`);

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

        const call = yield* callerOf(h.baseLayer);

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
        expect((qRes.body.brief as { text: string }).text).toContain("type another model's name");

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

  const OPUS = {
    instanceId: ProviderInstanceId.make("claudeAgent"),
    model: "claude-opus-5-6",
    options: [{ id: "effort", value: "high" }],
  };
  const stoppedOnOpus = (resetIso: string): Partial<OrchestrationV2ThreadShell> => ({
    providerInstanceId: OPUS.instanceId,
    modelSelection: OPUS,
    status: "failed",
    activeRunId: null,
    lastErrorClass: "usage_limit",
    usageLimitResetAt: resetIso,
  });

  it.effect("an answer moves the stopped release manager, or asks again and keeps the note", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(BASE_MS);
      let codexUsed = 20;
      const h = makeEnvHarness({
        initialRm: stoppedOnOpus(RESET_ISO),
        providers: () => fixtureProviders(BASE_MS, RESET_ISO, codexUsed),
      });
      const sweep = T4ReleaseGuard.sweep.pipe(Effect.provide(h.baseLayer));
      const call = yield* callerOf(h.baseLayer);
      const card = call("GET", "/api/t4/pending").pipe(
        Effect.map(({ body }) => (body.pending as ReadonlyArray<Record<string, unknown>>)[0]),
      );
      const answer = (body: Record<string, unknown>) =>
        call("POST", "/api/t4/threads/t4-rm/answer", body);
      let submission = 0;
      const nextSubmission = () => `submission-${++submission}`;
      const wait = "Wait until 1:46 PM PT (Recommended)";
      const ok = { status: 200, body: { ok: true } };

      yield* sweep;
      yield* TestClock.adjust(15 * MIN);
      yield* sweep;
      const first = yield* card;
      // Only the usual models with known quota left: not Opus (used up), Neon (unknown) or Sol.
      expect(first?.options).toEqual([
        wait,
        "Switch to Fable 5.2, high",
        "Switch to GPT-6.3 Astra, high",
        "Retry now",
      ]);

      // None of these asks for one model it could move to now.
      codexUsed = 100;
      let requestId = String(first?.requestId);
      const keepsOpen = Effect.fnUntraced(function* (
        body: Record<string, unknown>,
        reason: string,
      ) {
        const sent = { requestId, ...body, submissionId: nextSubmission() };
        expect(yield* answer(sent)).toEqual(ok);
        const again = yield* card;
        expect(again?.title).toContain(reason);
        expect(again?.requestId).toMatch(/^t4:rm-blocked:v2:/);
        expect(again?.requestId).not.toBe(requestId);
        expect(yield* answer(sent)).toEqual({ status: 200, body: { ok: true, replayed: true } });
        expect((yield* card)?.requestId).toBe(again?.requestId);
        requestId = String(again?.requestId);
      });
      yield* keepsOpen({ answer: "Retry now" }, "Opus 5.6 is used up until 1:46 PM PT.");
      yield* keepsOpen(
        { answer: "Switch to sol" },
        "GPT-6.2 Sol is used up until 1:46 PM PT. Nothing was switched.",
      );
      yield* keepsOpen({ answers: { "question-1": `${wait}\n\nShip #7147 first.` } }, "saved");
      yield* keepsOpen(
        { answer: "Should we switch to Fable?" },
        "not clearly a switch to one model",
      );
      codexUsed = 20;
      const staleId = String(first?.requestId);
      expect(yield* answer({ requestId: staleId, answer: "Switch to Fable 5.2, high" })).toEqual(
        ok,
      );
      expect((yield* card)?.title).toContain("Your answer came after this question had changed");
      requestId = String((yield* card)?.requestId);
      expect(h.switches).toEqual([]);
      expect(h.delivered).toEqual([]);

      // The preselected Wait does not beat a command typed below it.
      h.broken.deliver = true;
      const switchToSol = {
        requestId,
        answers: { "question-1": `${wait}\n\nSwitch to sol. Then ship #7146.` },
        submissionId: nextSubmission(),
      };
      expect((yield* answer(switchToSol)).status).toBe(503);
      h.broken.deliver = false;
      expect(yield* answer(switchToSol)).toEqual(ok);
      expect(h.switches.at(-1)).toMatchObject({
        moveQueued: true,
        modelSelection: {
          instanceId: "codex",
          model: "gpt-6.2-sol",
          options: [{ id: "reasoningEffort", value: "high" }],
        },
      });
      // One message: an instruction saved earlier is not read after the releases went on.
      expect(h.delivered.map(({ text }) => text)).toEqual([
        expect.stringMatching(
          /^You were switched to GPT-6\.2 Sol, high [^]*Then ship #7146\.[^]*Ship #7147 first\.[^]*Should we switch to Fable\?$/,
        ),
      ]);
      expect(yield* card).toBeUndefined();

      // The dashboard's own model list, on the next stop.
      h.delivered.length = 0;
      h.setRm(stoppedOnOpus(RESET_ISO));
      yield* sweep;
      yield* TestClock.adjust(15 * MIN);
      yield* sweep;
      requestId = String((yield* card)?.requestId);
      const note = { requestId, answer: "Hold #7146.", submissionId: nextSubmission() };
      expect(yield* answer(note)).toEqual(ok);
      expect(
        yield* answer({
          requestId: String((yield* card)?.requestId),
          answer: wait,
          submissionId: nextSubmission(),
        }),
      ).toEqual(ok);
      yield* sweep;
      expect(h.delivered).toEqual([]);
      // Its quota came back: the saved note arrives once.
      h.setRm({ status: "completed", lastErrorClass: null, usageLimitResetAt: null });
      yield* sweep;
      yield* sweep;
      expect(h.delivered.filter(({ text }) => text.includes("Hold #7146."))).toHaveLength(1);

      h.setRm(stoppedOnOpus(RESET_ISO));
      yield* sweep;
      yield* TestClock.adjust(15 * MIN);
      yield* sweep;
      const picked = {
        requestId: String((yield* card)?.requestId),
        answer: "Switch to Fable 5.2, high",
        rmModel: { model: "claude-fable-5-2", effort: "medium" },
        submissionId: nextSubmission(),
      };
      expect(yield* answer(picked)).toEqual(ok);
      expect(h.switches.at(-1)?.modelSelection).toEqual({
        instanceId: "claudeAgent",
        model: "claude-fable-5-2",
        options: [{ id: "effort", value: "medium" }],
      });
      expect(h.delivered.at(-1)?.text).toContain("Fable 5.2, medium");

      // After an error the old model could run, but nobody asked for it.
      h.delivered.length = 0;
      h.setRm({
        ...stoppedOnOpus(RESET_ISO),
        lastErrorClass: "provider_error",
        usageLimitResetAt: null,
      });
      yield* sweep;
      yield* TestClock.adjust(15 * MIN);
      yield* sweep;
      requestId = String((yield* card)?.requestId);
      yield* keepsOpen(
        { answers: { "question-1": "Retry now (Recommended)\n\nCan you switch to Fable?" } },
        "not clearly a switch to one model",
      );
      yield* sweep;
      expect(h.delivered).toEqual([]);
      const pickedWithNote = {
        requestId,
        answer: "Switch to Fable 5.2, high\n\nShip #7146 first. If it fails, tell me.",
        submissionId: nextSubmission(),
      };
      expect(yield* answer(pickedWithNote)).toEqual(ok);
      expect(h.delivered.map(({ text }) => text)).toEqual([
        expect.stringMatching(/switched to Fable 5\.2, high[^]*If it fails, tell me\.[^]*Can you/),
      ]);
    }).pipe(Effect.provide(TestClock.layer())),
  );

  it.effect("reads a switch only from one clear command", () =>
    Effect.gen(function* () {
      const models = yield* loadRmModels({
        projectId: ProjectId.make("proj-1"),
        current: "claude-opus-5-6",
        env: {},
      }).pipe(
        Effect.provide(
          Layer.mock(ProviderRegistry)({
            getProviders: Effect.succeed(fixtureProviders(0, RESET_ISO)),
          }),
        ),
      );
      const read = (text: string) => {
        const answer = readRmModelAnswer({ text, models });
        return [answer.kind === "pick" ? answer.pick.label : answer.kind, answer.note];
      };
      const sol = "GPT-6.2 Sol, high";
      const askFirst =
        "Before I answer your question, I need more context:\n\nWhy did it stop?\nSwitch to sol\n\nReply to this in plain words; your question stays open, so don't ask it again.";
      for (const [text, kind, note] of [
        ["Switch to sol", sol, ""],
        ["switch to gpt-6.2 sol, high", sol, ""],
        ["Please switch it to Sol now.", sol, ""],
        ["No, use Codex Sol on medium", "GPT-6.2 Sol, medium", ""],
        ["Switch to GPT-5.6 Sol", "GPT-5.6 Sol, high", ""],
        ["Switch to Fable 5.2, high", "Fable 5.2, high", ""],
        ["Neon 4", "Neon 4, high", ""],
        ["Switch to sol.\n\nDon't ship #12 yet.", sol, "Don't ship #12 yet."],
        ["Switch to sonnet", "refused", ""],
        ["Switch to Opus 4.1", "refused", ""],
        ["Switch to sol, max", "refused", ""],
        ["Switch to sol. Switch to astra.", "refused", ""],
        ["Switch to sol\nOnly ship #12.", sol, "Only ship #12."],
        ...["If #12 fails, tell me.", "Ship the Opus pricing switch last."].map(
          (below) => [`Switch to Fable 5.2, high\n\n${below}`, "Fable 5.2, high", below] as const,
        ),
        ["Switch to Fable 5.2, high\n\nSwitch to sol", "refused", ""],
        ["If #12 fails, tell me.", "none", "If #12 fails, tell me."],
        [askFirst, "none", askFirst],
        ...[
          "Don't switch to sol",
          "no switch to sol",
          "Should I switch to sol?",
          "Switch to sol or astra",
          "Switch to sol if it has quota",
          "Switch to sol. Actually, wait.",
          "Max said: switch to sol",
          'The log says "Switch to sol"\nSwitch to Fable? Not yet',
          "> Switch to sol\nWhy was this refused for Sol?",
          "The Sol PR #12 goes first",
        ].map((unclear) => [unclear, "unclear", unclear] as const),
      ] as const) {
        expect([text, ...read(text)]).toEqual([text, kind, note]);
      }
    }),
  );
});
