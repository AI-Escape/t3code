import { describe, expect, it } from "@effect/vitest";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ScheduledTasks from "../scheduledTasks/ScheduledTaskService.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4ReleaseGuard from "./T4ReleaseGuard.ts";
import * as T4RunWatch from "./T4RunWatch.ts";
import * as T4Store from "./T4Store.ts";

const HOUR = 3600_000;

const harness = (input: {
  watching?: boolean;
  wakeInMs?: number;
  prompt?: string;
  scheduledFor?: string;
  running?: boolean;
  awaiting?: boolean;
  queue?: ReadonlyArray<Partial<T4Store.T4ReleaseRow>>;
  answered?: boolean;
  outgoing?: ReadonlyArray<Partial<T4Store.T4Handoff>>;
  failures?: number;
  ownerPendingRuntimeRequest?: Record<string, unknown> | null;
}) => {
  const rm = {
    id: "t4-rm",
    title: "Release manager — app",
    status: input.running ? "running" : "completed",
    activeRunId: input.running ? "run" : null,
    pendingRuntimeRequest: null,
    archivedAt: null,
    deletedAt: null,
    settledOverride: null,
    settledAt: null,
    snoozedUntil: null,
    updatedAt: DateTime.makeUnsafe(0),
    createdAt: DateTime.makeUnsafe(0),
    latestRunCompletedAt: DateTime.makeUnsafe(0),
    latestUserMessageAt: null,
  } as never;
  const owner = {
    id: "t4-owner",
    title: "APP-1 Fix it",
    status: "completed",
    activeRunId: null,
    pendingRuntimeRequest: input.ownerPendingRuntimeRequest ?? null,
    archivedAt: null,
    deletedAt: null,
    settledOverride: null,
    settledAt: null,
    snoozedUntil: null,
    updatedAt: DateTime.makeUnsafe(0),
    createdAt: DateTime.makeUnsafe(0),
    latestRunCompletedAt: DateTime.makeUnsafe(0),
    latestUserMessageAt: null,
  } as never;
  const meta = new Map<string, string>();
  const delivered: Array<string> = [];
  const layer = Layer.mergeAll(
    Layer.mock(T4Ledger.T4Ledger)({
      world: () =>
        Effect.succeed({
          threads: [rm, owner],
          byId: new Map([
            ["t4-rm", rm],
            ["t4-owner", owner],
          ]),
          releaseManagers: new Set(["t4-rm"]),
          open: [],
          live: input.answered
            ? (input.outgoing ?? [])
            : [
                {
                  id: "ask1",
                  createdAt: "1970-01-01T00:00:00Z",
                  summary: "Release",
                  toThreadId: "t4-rm",
                  fromThreadId: "t4-owner",
                  fromTitle: "APP-1 Fix it",
                },
                ...(input.outgoing ?? []),
                ...(input.awaiting
                  ? [{ toThreadId: "t4-diag", fromThreadId: "t4-rm", fromTitle: "Release manager" }]
                  : []),
              ],
        } as never),
      isReleaseManager: (_world, thread) => thread.id === "t4-rm",
      facts: () => ({ isReleaseManager: true, owes: 1, owedBy: 0 }),
    }),
    Layer.mock(T4Store.T4Store)({
      releaseManagers: () => Effect.succeed(new Map<string, string>()),
      releaseQueue: () => Effect.succeed((input.queue ?? []) as never),
      metaValues: () => Effect.succeed(meta),
      meta: (key: string) => Effect.succeed(meta.get(key)),
      setMeta: (key: string, value: string) => Effect.sync(() => void meta.set(key, value)),
    }),
    Layer.mock(T4Delivery.T4Delivery)({
      deliver: (d) =>
        Effect.gen(function* () {
          if (input.failures && input.failures-- > 0)
            return yield* new T4Delivery.T4DeliveryError({ message: "offline" });
          if (d.stillCurrent && !(yield* d.stillCurrent))
            return yield* new T4Delivery.T4DeliveryError({ message: "changed" });
          delivered.push(d.text);
          return { delivery: "started", how: "" } as never;
        }),
    }),
    Layer.mock(ThreadManagementService.ThreadManagementService)({
      getThreadShell: () => Effect.succeed(rm),
    }),
    Layer.mock(T4RunWatch.T4RunWatch)({
      watchingThreads: Effect.succeed(new Set(input.watching ? ["t4-rm"] : [])),
    }),
    Layer.mock(ScheduledTasks.ScheduledTaskService)({
      list: () =>
        Effect.gen(function* () {
          const now = yield* Clock.currentTimeMillis;
          return {
            tasks:
              input.wakeInMs === undefined
                ? []
                : [
                    {
                      threadId: input.scheduledFor ?? "t4-rm",
                      enabled: true,
                      prompt: input.prompt,
                      nextRunAt: DateTime.formatIso(DateTime.makeUnsafe(now + input.wakeInMs)),
                    },
                  ],
          } as never;
        }),
    }),
    TestClock.layer(),
  );
  const run = (f: Effect.Effect<void, never, never>) => f.pipe(Effect.provide(layer));
  return { delivered, run };
};

describe("t4 release guard", () => {
  it("counts an owner unless every PR of theirs in the queue is explicitly user-paused", () => {
    expect(T4ReleaseGuard.onlyHeld([], "o")).toBe(false);
    expect(T4ReleaseGuard.onlyHeld([{ ownerThreadId: "o", state: "held" }], "o")).toBe(false);
    expect(
      T4ReleaseGuard.onlyHeld([{ ownerThreadId: "o", state: "held", userPause: true }], "o"),
    ).toBe(true);
    expect(
      T4ReleaseGuard.onlyHeld(
        [
          { ownerThreadId: "o", state: "held", userPause: true },
          { ownerThreadId: "o", state: "merged" },
        ],
        "o",
      ),
    ).toBe(false);
    expect(
      T4ReleaseGuard.onlyHeld(
        [
          { ownerThreadId: "o", state: "held", userPause: true },
          { ownerThreadId: "o", state: "shipped" },
        ],
        "o",
      ),
    ).toBe(true);
  });

  it.effect(
    "nudges an idle release manager that owes and has nothing to wake it, once an hour",
    () => {
      const h = harness({});
      return h.run(
        Effect.gen(function* () {
          yield* TestClock.adjust("20 minutes");
          yield* T4ReleaseGuard.sweep;
          yield* T4ReleaseGuard.sweep;
          expect(h.delivered).toHaveLength(1);
          expect(h.delivered[0]).toContain('you still owe 1 release ("APP-1 Fix it")');
          yield* TestClock.adjust(HOUR);
          yield* T4ReleaseGuard.sweep;
          expect(h.delivered).toHaveLength(2);
        }) as never,
      );
    },
  );

  it.effect(
    "leaves it alone while a run is watched, a wake is set, it waits on a thread, or it runs",
    () =>
      Effect.forEach(
        [
          { watching: true },
          { wakeInMs: 10 * 60_000 },
          { wakeInMs: 3 * 24 * HOUR },
          { awaiting: true },
          { running: true },
          { queue: [{ ownerThreadId: "t4-owner", state: "held" as const, userPause: true }] },
        ],
        (input) => {
          const h = harness(input);
          return h.run(
            Effect.gen(function* () {
              yield* TestClock.adjust("20 minutes");
              yield* T4ReleaseGuard.sweep;
              expect(h.delivered).toEqual([]);
            }) as never,
          );
        },
        { discard: true },
      ),
  );
});

it.effect(
  "retries cleared holds without debt, ignores unrelated watches and groups daily reminders",
  () => {
    const d = {
      managerThreadId: "t4-rm",
      nextAction: "Assign slot",
      since: "1970-01-01T00:00:00Z",
    };
    const queue: Partial<T4Store.T4ReleaseRow>[] = [
      ...[6305, 6332].map((pr) => ({
        pr,
        projectId: "app",
        ownerThreadId: "t4-owner",
        state: "held" as const,
        dependency: {
          ...d,
          id: String(pr),
          blockedBy: { pr: 6201, project: "app" },
          outcome: "shipped" as const,
        },
      })),
      { pr: 4424, state: "held", ownerThreadId: "t4-owner" },
      {
        pr: 5800,
        state: "held",
        dependency: { ...d, id: "scheduled", blockedBy: { event: "window" }, outcome: "cleared" },
      },
      {
        pr: 5001,
        state: "held",
        dependency: {
          ...d,
          id: "later",
          blockedBy: { event: "window", notBefore: "1971-01-01T00:00:00Z" },
        },
      },
      {
        pr: 6273,
        state: "held",
        dependency: { ...d, id: "uncleared", blockedBy: { event: "slot" } },
      },
    ];
    const h = harness({
      queue,
      answered: true,
      watching: true,
      wakeInMs: 24 * HOUR,
      prompt: "Resume #5800 tomorrow",
      failures: 1,
    });
    return h.run(
      Effect.gen(function* () {
        yield* T4ReleaseGuard.sweep;
        expect(h.delivered).toEqual([]);
        yield* T4ReleaseGuard.sweep;
        yield* T4ReleaseGuard.sweep;
        expect(h.delivered).toHaveLength(1);
        expect(h.delivered[0]).toContain("#6332: #6201 shipped");
        expect(h.delivered[0]).not.toContain("#6273");
        yield* TestClock.adjust("2 hours");
        yield* T4ReleaseGuard.sweep;
        yield* T4ReleaseGuard.sweep;
        expect(h.delivered).toHaveLength(2);
        expect(h.delivered[1]).toContain("#6273");
        queue[1] = { pr: 6332, state: "held" };
        yield* TestClock.adjust("22 hours");
        yield* T4ReleaseGuard.sweep;
        yield* TestClock.adjust("10 hours");
        yield* T4ReleaseGuard.sweep;
        expect(h.delivered).toHaveLength(3);
        expect(h.delivered[2]).toContain("#6305");
        expect(h.delivered[2]).toContain("#6273");
        expect(h.delivered[2]).not.toContain("#6332");
        expect(h.delivered.join(" ")).not.toMatch(/4424|5001|5800/);
      }) as never,
    );
  },
);

it.effect(
  "checks individual late handoffs during other work and rechecks the unresolved set daily",
  () => {
    const queue: Partial<T4Store.T4ReleaseRow>[] = [
      { pr: 6273, state: "merged", ownerThreadId: "t4-owner", updatedAt: "1970-01-01T00:00:00Z" },
      { pr: 6285, state: "queued", ownerThreadId: "t4-owner", updatedAt: "1970-01-01T01:00:00Z" },
      { pr: 6310, state: "held", userPause: true, ownerThreadId: "t4-owner" },
    ];
    const h = harness({ queue, running: true, watching: true, wakeInMs: HOUR, awaiting: true });
    return h.run(
      Effect.gen(function* () {
        yield* TestClock.adjust("2 hours");
        yield* T4ReleaseGuard.sweep;
        expect(h.delivered).toHaveLength(1);
        expect(h.delivered[0]).toContain("#6273");
        expect(h.delivered[0]).not.toContain("#6285");
        yield* TestClock.adjust("1 hour");
        yield* T4ReleaseGuard.sweep;
        expect(h.delivered[1]).toContain("#6285");
        expect(h.delivered[1]).not.toContain("#6273");
        yield* TestClock.adjust("23 hours");
        yield* T4ReleaseGuard.sweep;
        yield* T4ReleaseGuard.sweep;
        expect(h.delivered).toHaveLength(3);
        expect(h.delivered[2]).toContain("#6273");
        expect(h.delivered[2]).toContain("#6285");
        expect(h.delivered.join(" ")).not.toContain("#6310");
      }) as never,
    );
  },
);

it.effect(
  "checks only the outstanding release assignment for the current project, PR and owner",
  () => {
    const row = {
      projectId: "app",
      pr: 6273,
      state: "queued",
      ownerThreadId: "t4-owner",
      updatedAt: "1970-01-01T00:00:00Z",
    } as const;
    const assignment = {
      kind: "handoff",
      id: "out",
      fromThreadId: "t4-rm",
      toThreadId: "t4-owner",
      projectId: "app",
      summary: "PR #6273 slot assigned",
      createdAt: "1970-01-01T01:00:00Z",
    } as const;
    const queue: Partial<T4Store.T4ReleaseRow>[] = [row, { ...row, pr: 6285 }];
    const outgoing: Partial<T4Store.T4Handoff>[] = [assignment];
    const input = {
      answered: true,
      queue,
      outgoing,
      watching: true,
      wakeInMs: HOUR,
      prompt: "Resume #6273",
      scheduledFor: "t4-owner",
    };
    const h = harness(input);
    return h.run(
      Effect.gen(function* () {
        yield* TestClock.adjust("3 hours");
        yield* T4ReleaseGuard.sweep;
        input.scheduledFor = "t4-rm";
        yield* T4ReleaseGuard.sweep;
        input.prompt = "Check #62730";
        queue[0] = { ...row, state: "held" };
        yield* T4ReleaseGuard.sweep;
        queue[0] = row;
        for (const change of [
          { kind: "spawn" as const },
          { summary: "Check invoice" },
          { projectId: "other" },
          { toThreadId: "wrong" },
          { summary: "PR #100" },
        ]) {
          outgoing[0] = { ...assignment, ...change };
          yield* T4ReleaseGuard.sweep;
        }
        expect(h.delivered).toEqual([]);
        outgoing[0] = assignment;
        yield* T4ReleaseGuard.sweep;
        yield* T4ReleaseGuard.sweep;
        expect(h.delivered).toHaveLength(1);
        expect(h.delivered[0]).toContain("#6273");
        expect(h.delivered[0]).not.toContain("#6285");
        outgoing.length = 0;
        yield* TestClock.adjust("24 hours");
        yield* T4ReleaseGuard.sweep;
        expect(h.delivered).toHaveLength(1);
      }) as never,
    );
  },
);

it.effect("counts both handoff directions once from the latest assignment", () => {
  const h = harness({
    queue: [
      {
        projectId: "app",
        pr: 6285,
        state: "queued",
        ownerThreadId: "t4-owner",
        updatedAt: "1970-01-01T00:00:00Z",
      },
    ],
    outgoing: [
      {
        kind: "handoff",
        id: "out",
        fromThreadId: "t4-rm",
        toThreadId: "t4-owner",
        projectId: "app",
        summary: "Refresh https://github.com/example/app/pull/6285",
        createdAt: "1970-01-01T00:00:00Z",
        updatedAt: "1970-01-01T01:00:00Z",
      },
    ],
  });
  return h.run(
    Effect.gen(function* () {
      yield* TestClock.adjust("2 hours");
      yield* T4ReleaseGuard.sweep;
      expect(h.delivered).toEqual([]);
      yield* TestClock.adjust("1 hour");
      yield* T4ReleaseGuard.sweep;
      expect(h.delivered).toHaveLength(1);
      expect(h.delivered[0]?.match(/#6285/g)).toHaveLength(1);
    }) as never,
  );
});

it.effect(
  "wakes for ready holds and legacy bare holds even when the owner has an open secret or message card (AI-500)",
  () => {
    const queue: Partial<T4Store.T4ReleaseRow>[] = [
      {
        pr: 6736,
        projectId: "app",
        ownerThreadId: "t4-owner",
        state: "held",
        updatedAt: "1970-01-01T00:00:00Z",
        dependency: {
          id: "dep-6736",
          managerThreadId: "t4-rm",
          nextAction: "Check #6736 after #6605 ships",
          since: "1970-01-01T00:00:00Z",
          blockedBy: { pr: 6605, project: "app" },
          outcome: "shipped",
          resolvedAt: "1970-01-01T00:00:00Z",
        },
      },
      // Legacy bare-held PR with an open handoff and neither dependency nor userPause.
      {
        pr: 6480,
        projectId: "app",
        ownerThreadId: "t4-owner",
        state: "held",
        updatedAt: "1970-01-01T00:00:00Z",
      },
    ];
    const h = harness({
      queue,
      watching: true,
      ownerPendingRuntimeRequest: {
        id: "secret-1",
        kind: "user_input",
        blocking: true,
        userOnly: true,
      },
    });
    return h.run(
      Effect.gen(function* () {
        // Delayed by 16 hours before sweep runs: fires ready once, not immediately followed by reminder.
        yield* TestClock.adjust("16 hours");
        yield* T4ReleaseGuard.sweep;
        expect(h.delivered).toHaveLength(1);
        expect(h.delivered[0]).toContain("#6736: #6605 shipped");
        expect(h.delivered[0]).toContain(
          "Untracked hold: #6480 held without blockedBy or userPause",
        );
        yield* TestClock.adjust("1 minute");
        yield* T4ReleaseGuard.sweep;
        expect(h.delivered).toHaveLength(1);
        // 2 hours after ready was delivered, reminder fires once.
        yield* TestClock.adjust("2 hours");
        yield* T4ReleaseGuard.sweep;
        expect(h.delivered).toHaveLength(2);
      }) as never,
    );
  },
);

it.effect(
  "stops 2h churn for actively tracked PR-blocked holds while surfacing deadlocked bare-held blockers immediately (AI-500)",
  () => {
    const d = {
      managerThreadId: "t4-rm",
      nextAction: "Assign migration slot",
      since: "1970-01-01T00:00:00Z",
    };
    const queue: Partial<T4Store.T4ReleaseRow>[] = [
      {
        pr: 6346,
        projectId: "app",
        state: "queued",
        updatedAt: "1970-01-01T00:00:00Z",
      },
      // Blocked on an actively tracked PR: daily summary only, no 2h churn.
      {
        pr: 6351,
        projectId: "app",
        state: "held",
        updatedAt: "1970-01-01T00:00:00Z",
        dependency: { ...d, id: "dep-6351", blockedBy: { pr: 6346, project: "app" } },
      },
      // Legacy bare-held blocker deadlocking a downstream PR: wake immediately.
      {
        pr: 6537,
        projectId: "app",
        state: "held",
        updatedAt: "1970-01-01T00:00:00Z",
      },
      {
        pr: 6542,
        projectId: "app",
        state: "held",
        updatedAt: "1970-01-01T00:00:00Z",
        dependency: { ...d, id: "dep-6542", blockedBy: { pr: 6537, project: "app" } },
      },
    ];
    const h = harness({ queue, answered: true, watching: true });
    return h.run(
      Effect.gen(function* () {
        yield* T4ReleaseGuard.sweep;
        expect(h.delivered).toHaveLength(1);
        expect(h.delivered[0]).toContain("#6542");
        expect(h.delivered[0]).toContain("blocker #6537 is held without blockedBy or userPause");
        expect(h.delivered[0]).not.toContain("#6351");
        // Chain the bare-held blocker onto the active queue with an explicit dependency.
        queue[2] = {
          ...queue[2],
          dependency: { ...d, id: "dep-6537", blockedBy: { pr: 6351, project: "app" } },
        };
        // At 3 hours: actively tracked PR-blocked holds should not churn with 2h reminders.
        yield* TestClock.adjust("3 hours");
        yield* T4ReleaseGuard.sweep;
        expect(h.delivered).toHaveLength(1);
        // At 25 hours: grouped into the daily summary.
        yield* TestClock.adjust("22 hours");
        yield* T4ReleaseGuard.sweep;
        expect(h.delivered).toHaveLength(2);
        expect(h.delivered[1]).toContain("Open over 24 hours: #6351");
      }) as never,
    );
  },
);

it.effect(
  "tracks an unanswered release assignment even when another PR number appears earlier in the summary (AI-558)",
  () => {
    const h = harness({
      answered: true,
      watching: true,
      queue: [
        {
          projectId: "app",
          pr: 6734,
          state: "queued",
          ownerThreadId: "t4-owner",
          updatedAt: "1970-01-01T00:00:00Z",
        },
      ],
      outgoing: [
        {
          kind: "handoff",
          id: "f748ef9ba3",
          fromThreadId: "t4-rm",
          toThreadId: "t4-owner",
          projectId: "app",
          summary:
            "#6946 is on main at c4da2b2fc4 (fixes the CI hang). Include both fixes in #6734 and push.",
          createdAt: "1970-01-01T00:00:00Z",
        },
      ],
    });
    return h.run(
      Effect.gen(function* () {
        yield* TestClock.adjust("2 hours");
        yield* T4ReleaseGuard.sweep;
        expect(h.delivered).toHaveLength(1);
        expect(h.delivered[0]).toContain("#6734 unanswered release assignment");
        expect(h.delivered[0]).not.toContain("#6946");
      }) as never,
    );
  },
);
