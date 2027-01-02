// oxlint-disable effecttsgo/node-builtin-import -- tests write temporary escalation cache files.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";
import { type OrchestrationV2ThreadShell, ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ScheduledTasks from "../scheduledTasks/ScheduledTaskService.ts";
import * as T4Comms from "./T4Comms.ts";
import * as T4Config from "./T4Config.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4OwedGuard from "./T4OwedGuard.ts";
import * as T4ReplyWatch from "./T4ReplyWatch.ts";
import * as T4RunWatch from "./T4RunWatch.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Store from "./T4Store.ts";

const makeThread = (
  id: string,
  title: string,
  over: Partial<OrchestrationV2ThreadShell> = {},
): OrchestrationV2ThreadShell =>
  ({
    id,
    projectId: "proj-1",
    title,
    status: "completed",
    activeRunId: null,
    pendingRuntimeRequest: null,
    pullRequests: [],
    pendingBackgroundTasks: [],
    blockedOnThreadWait: false,
    archivedAt: null,
    deletedAt: null,
    settledOverride: null,
    settledAt: null,
    snoozedUntil: null,
    delegatedFrom: undefined,
    lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: id },
    updatedAt: DateTime.makeUnsafe(0),
    createdAt: DateTime.makeUnsafe(0),
    latestRunCompletedAt: DateTime.makeUnsafe(0),
    latestUserMessageAt: null,
    ...over,
  }) as unknown as OrchestrationV2ThreadShell;

const harness = (input: {
  readonly targetOver?: Partial<OrchestrationV2ThreadShell>;
  readonly senderId?: string;
  readonly senderIsRm?: boolean;
  readonly senderOver?: Partial<OrchestrationV2ThreadShell>;
  readonly handoffs?: Array<Partial<T4Store.T4Handoff>>;
  readonly releases?: ReadonlyArray<Partial<T4Store.T4ReleaseRow>>;
  readonly standingRoles?: ReadonlyMap<string, T4Ledger.T4StandingRole>;
  readonly scheduled?: ReadonlyArray<Record<string, unknown>>;
  readonly runWatches?: ReadonlyArray<{ threadId: string; runId: string; name: string | null }>;
  readonly replyWatches?: ReadonlyArray<{ threadId: string; who: string }> | "unreadable";
  readonly childTasks?: ReadonlyArray<Record<string, unknown>>;
  readonly escalationCachePath?: string;
}) => {
  const senderId = input.senderId ?? "t4-sender";
  const target = makeThread("t4-target", "USA-2603 Feature", input.targetOver);
  const sender = makeThread(
    senderId,
    input.senderIsRm ? "Release manager — app" : "USA-5135 Parent",
    input.senderOver,
  );
  const handoffs: Array<T4Store.T4Handoff> = (
    input.handoffs ?? [
      {
        id: "h1",
        kind: "handoff",
        fromThreadId: senderId,
        fromTitle: sender.title,
        toThreadId: target.id,
        projectId: "proj-1",
        summary: "PR #6734 please rebase and push",
        createdAt: "1970-01-01T00:00:00.000Z",
        updatedAt: "1970-01-01T00:00:00.000Z",
        settledAt: null,
      },
    ]
  ).map(
    (entry, idx) =>
      ({
        id: entry.id ?? `h-${idx}`,
        kind: entry.kind ?? "handoff",
        fromThreadId: entry.fromThreadId ?? senderId,
        fromTitle: entry.fromTitle ?? sender.title,
        toThreadId: entry.toThreadId ?? target.id,
        projectId: entry.projectId ?? "proj-1",
        summary: entry.summary ?? "Pending handoff",
        createdAt: entry.createdAt ?? "1970-01-01T00:00:00.000Z",
        updatedAt: entry.updatedAt ?? entry.createdAt ?? "1970-01-01T00:00:00.000Z",
        settledAt: entry.settledAt ?? null,
      }) as T4Store.T4Handoff,
  );
  const byId = new Map<string, OrchestrationV2ThreadShell>([
    [target.id, target],
    [sender.id, sender],
  ]);
  const meta = new Map<string, string>();
  const delivered: Array<{
    to: string;
    text: string;
    deliveryKey: string | undefined;
    notice: boolean;
  }> = [];

  const ownLooks: Array<string> = [];

  const makeWorld = () =>
    Effect.succeed({
      threads: [...byId.values()],
      byId,
      releaseManagers: new Set(input.senderIsRm ? [sender.id] : []),
      standingRoles: input.standingRoles ?? new Map(),
      open: handoffs,
      live: handoffs,
    } as never);

  const layer = Layer.mergeAll(
    Layer.mock(T4Ledger.T4Ledger)({
      world: makeWorld,
      worldForOpenHandoffs: makeWorld,
      isReleaseManager: (_world, thread) => input.senderIsRm === true && thread.id === sender.id,
      facts: () => ({ isReleaseManager: false, owes: 1, owedBy: 0 }),
    }),
    Layer.mock(T4Store.T4Store)({
      metaValues: (keys: ReadonlyArray<string>) =>
        Effect.succeed(
          new Map(keys.flatMap((k) => (meta.has(k) ? [[k, meta.get(k)!] as const] : []))),
        ),
      setMeta: (key: string, value: string) => Effect.sync(() => void meta.set(key, value)),
      openHandoffs: (threadIds?: ReadonlyArray<string>) =>
        Effect.succeed(
          threadIds === undefined
            ? handoffs
            : handoffs.filter(
                (entry) =>
                  threadIds.includes(entry.fromThreadId) || threadIds.includes(entry.toThreadId),
              ),
        ),
      wakes: () => Effect.succeed([]),
      releaseQueue: () => Effect.succeed((input.releases ?? []) as never),
      releaseWaiters: () => Effect.succeed([]),
      settleRequests: () => Effect.succeed(new Map()),
    }),
    Layer.mock(ThreadManagementService.ThreadManagementService)({
      getThreadShell: (id) => Effect.succeed(byId.get(id) ?? null),
      getThreadRecords: (id) =>
        Effect.sync(() => {
          ownLooks.push(id);
          return { subagents: input.childTasks ?? [] } as never;
        }),
    }),
    Layer.mock(T4Delivery.T4Delivery)({
      deliver: (d) =>
        Effect.gen(function* () {
          if (d.stillCurrent && !(yield* d.stillCurrent)) {
            return yield* new T4Delivery.T4DeliveryError({ message: "changed" });
          }
          delivered.push({
            to: d.target.id,
            text: d.text,
            deliveryKey: d.deliveryKey,
            notice: d.notice === true,
          });
          return { delivery: "started", how: "" } as never;
        }),
    }),
    Layer.mock(ScheduledTasks.ScheduledTaskService)({
      pendingWakes: () => Effect.succeed((input.scheduled ?? []) as never),
    }),
    Layer.mock(T4RunWatch.T4RunWatch)({
      watches: Effect.succeed((input.runWatches ?? []) as never),
    }),
    Layer.mock(T4ReplyWatch.T4ReplyWatch)({
      watches:
        input.replyWatches === "unreadable"
          ? Effect.fail(new T4ReplyWatch.T4ReplyWatchError({ message: "unreadable" }))
          : Effect.succeed((input.replyWatches ?? []) as never),
    }),
    TestClock.layer(),
  );

  const sweep = T4OwedGuard.sweepWith({
    escalationCachePath: input.escalationCachePath ?? "/nonexistent/t4-escalations/open.json",
  });
  const run = (effect: Effect.Effect<void, never, never>) => effect.pipe(Effect.provide(layer));
  return { target, sender, handoffs, delivered, ownLooks, sweep, run };
};

describe("T4OwedGuard (AI-558)", () => {
  it.effect(
    "nudges a cleanly idle thread once at 30m, does not loop, and escalates to a non-RM sender at 2h",
    () => {
      const h = harness({});
      return h.run(
        Effect.gen(function* () {
          yield* TestClock.adjust("29 minutes");
          yield* h.sweep;
          expect(h.delivered).toEqual([]);

          // 30m: nudges stalled thread once.
          yield* TestClock.adjust("1 minute");
          yield* h.sweep;
          yield* h.sweep;
          expect(h.delivered).toHaveLength(1);
          expect(h.delivered[0]!.to).toBe("t4-target");
          expect(h.delivered[0]!.text).toContain('owe "USA-5135 Parent"');
          expect(h.delivered[0]!.text).toContain("watch_pull_request");
          expect(h.delivered[0]!.text).toContain(
            "or answer with `t3_handoff` (`done: true`; omit `to` to hand off a PR to the release manager, or pass `to` for a direct reply).",
          );

          // Even if the thread runs a turn and goes idle again without clearing the handoff,
          // the same handoff fingerprint is never nudged a second time.
          (h.target as { latestRunCompletedAt: unknown }).latestRunCompletedAt =
            DateTime.makeUnsafe(31 * 60_000);
          yield* TestClock.adjust("60 minutes");
          yield* h.sweep;
          expect(h.delivered).toHaveLength(1);

          // 90m after nudge (120m total): notifies non-RM sender once, then stays silent.
          yield* TestClock.adjust("30 minutes");
          yield* h.sweep;
          yield* h.sweep;
          expect(h.delivered).toHaveLength(2);
          expect(h.delivered[1]!.to).toBe("t4-sender");
          expect(h.delivered[1]!.notice).toBe(true);
          expect(h.delivered[1]!.text).toContain('Thread "USA-2603 Feature"');
          expect(h.delivered[1]!.text).toContain("did not recover after a t4 nudge");
          const looks = h.ownLooks.length;
          yield* h.sweep;
          expect(h.ownLooks).toHaveLength(looks);

          // A fresh update to the handoff resets the fingerprint and allows one new nudge after 30m.
          h.handoffs[0] = {
            ...h.handoffs[0]!,
            updatedAt: "1970-01-01T02:00:00.000Z",
          };
          yield* TestClock.adjust("30 minutes");
          yield* h.sweep;
          expect(h.delivered).toHaveLength(3);
          expect(h.delivered[2]!.to).toBe("t4-target");
        }) as never,
      );
    },
  );

  it.effect(
    "nudges a thread owing a release manager at 30m but does not duplicate RM escalation",
    () => {
      const h = harness({
        senderId: "t4-rm",
        senderIsRm: true,
        releases: [{ ownerThreadId: "t4-target", pr: 6734, state: "queued" }],
      });
      return h.run(
        Effect.gen(function* () {
          yield* TestClock.adjust("30 minutes");
          yield* h.sweep;
          expect(h.delivered).toHaveLength(1);
          expect(h.delivered[0]!.to).toBe("t4-target");

          // 2h total: RM is skipped (T4ReleaseGuard owns RM follow-ups).
          yield* TestClock.adjust("95 minutes");
          yield* h.sweep;
          expect(h.delivered).toHaveLength(1);
        }) as never,
      );
    },
  );

  it.effect(
    "skips threads with active wake sources, open cards, non-idle status, snooze, roles, or stale age",
    () => {
      const cases: ReadonlyArray<{
        readonly name: string;
        readonly opts: Parameters<typeof harness>[0];
        readonly looksOnItsOwn?: boolean;
      }> = [
        {
          name: "running",
          opts: { targetOver: { status: "running", activeRunId: "r1" } as any },
        },
        { name: "failed (usage-limited)", opts: { targetOver: { status: "failed" } as any } },
        { name: "interrupted", opts: { targetOver: { status: "interrupted" } as any } },
        { name: "cancelled", opts: { targetOver: { status: "cancelled" } as any } },
        {
          name: "blocking card",
          opts: {
            targetOver: {
              pendingRuntimeRequest: { id: "q1", kind: "user_input", blocking: true } as any,
            },
          },
        },
        {
          name: "message-mode / secret card",
          opts: {
            targetOver: {
              pendingRuntimeRequest: {
                id: "q2",
                kind: "user_input",
                blocking: false,
                userOnly: true,
              } as any,
            },
          },
        },
        {
          name: "snoozed",
          opts: { targetOver: { snoozedUntil: DateTime.makeUnsafe(24 * 3600_000) } as any },
        },
        {
          name: "archived",
          opts: { targetOver: { archivedAt: DateTime.makeUnsafe(1000) } as any },
        },
        {
          name: "settled",
          opts: { targetOver: { settledAt: DateTime.makeUnsafe(1000) } as any },
        },
        {
          name: "delegated",
          opts: { targetOver: { delegatedFrom: { threadId: "parent" } as any } },
        },
        {
          name: "subagent",
          opts: {
            targetOver: {
              lineage: {
                parentThreadId: "parent",
                relationshipToParent: "subagent",
                rootThreadId: "parent",
              } as any,
            },
          },
        },
        {
          name: "standing role",
          opts: {
            standingRoles: new Map([
              ["t4-target", { id: "r1", kind: "sentry", title: "Sentry" } as any],
            ]),
          },
        },
        {
          name: "active PR watch",
          opts: {
            targetOver: {
              pullRequests: [{ number: 6734, watch: { startedAt: "1970-01-01T00:00:00Z" } } as any],
            },
          },
        },
        {
          name: "scheduled wake",
          opts: {
            scheduled: [
              {
                threadId: "t4-target",
                nextRunAt: "1970-01-02T00:00:00Z",
                title: "recheck",
              },
            ],
          },
        },
        {
          name: "reply watch",
          opts: { replyWatches: [{ threadId: "t4-target", who: "Dolma" }] },
        },
        {
          name: "merged release in flight",
          opts: { releases: [{ ownerThreadId: "t4-target", pr: 6734, state: "merged" }] },
        },
        {
          name: "helper at work",
          opts: {
            childTasks: [
              { origin: "app_owned", completionWake: "always", status: "running", title: "review" },
            ],
          },
          looksOnItsOwn: true,
        },
        {
          name: "reply watches that cannot be read",
          opts: { replyWatches: "unreadable" },
          looksOnItsOwn: true,
        },
      ];
      return Effect.forEach(
        cases,
        ({ name, opts, looksOnItsOwn = false }) => {
          const h = harness(opts);
          return h.run(
            Effect.gen(function* () {
              yield* TestClock.adjust("45 minutes");
              yield* h.sweep;
              expect(h.delivered, `expected ${name} to be skipped`).toEqual([]);
              expect(h.ownLooks, name).toHaveLength(looksOnItsOwn ? 1 : 0);
            }) as never,
          );
        },
        { discard: true },
      );
    },
  );

  it.effect("skips threads waiting on an open t4 escalation or older than 14 days", () => {
    const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-owed-guard-"));
    const cachePath = NodePath.join(dir, "open.json");
    NodeFS.writeFileSync(cachePath, JSON.stringify({ "t4-target": [{ id: "esc-1" }] }), "utf8");
    const escalated = harness({ escalationCachePath: cachePath });
    const stale = harness({});
    return Effect.gen(function* () {
      try {
        yield* escalated.run(
          Effect.gen(function* () {
            yield* TestClock.adjust("45 minutes");
            yield* escalated.sweep;
            expect(escalated.delivered).toEqual([]);
          }) as never,
        );
        yield* stale.run(
          Effect.gen(function* () {
            yield* TestClock.adjust("15 days");
            yield* stale.sweep;
            expect(stale.delivered).toEqual([]);
          }) as never,
        );
      } finally {
        NodeFS.rmSync(dir, { recursive: true, force: true });
      }
    });
  });

  it.effect(
    "nudges a thread whose only PR watch is settled checks-only with a passive monitor task (AI-572)",
    () => {
      const h = harness({
        targetOver: {
          pullRequests: [
            {
              number: 65,
              snapshot: { state: "open" },
              watch: { startedAt: "1970-01-01T00:00:00Z", checksPending: false },
            } as any,
          ],
          pendingBackgroundTasks: [
            {
              taskId: "pull-request-watch:github.com/acme/app#65",
              kind: "monitor",
              description: "Watching pull request #65",
            } as any,
          ],
        },
      });
      return h.run(
        Effect.gen(function* () {
          yield* TestClock.adjust("30 minutes");
          yield* h.sweep;
          expect(h.delivered).toHaveLength(1);
          expect(h.delivered[0]!.to).toBe("t4-target");
        }) as never,
      );
    },
  );

  it.effect(
    "T4OwedGuard and T4Comms scope getShellSnapshot to open-handoff / role participants without scanning unrelated threads (AI-770)",
    () => {
      const sender = makeThread("t4-sender", "Parent PM");
      const target = makeThread("t4-target", "Stalled owner");
      const unrelated = makeThread("t4-unrelated", "Unrelated active");
      const archived = makeThread("t4-archived", "Unrelated archived", {
        archivedAt: DateTime.makeUnsafe(1000),
      });
      const byId = new Map<string, OrchestrationV2ThreadShell>([
        [sender.id, sender],
        [target.id, target],
        [unrelated.id, unrelated],
        [archived.id, archived],
      ]);
      const snapshotCalls: Array<unknown> = [];
      const delivered: Array<string> = [];

      const storeLayer = T4Store.layer.pipe(
        Layer.provide(Layer.merge(T4Sql.layerMemory, NodeCrypto.layer)),
      );
      const threadMgmt = Layer.mock(ThreadManagementService.ThreadManagementService)({
        getShellSnapshot: (options) =>
          Effect.sync(() => {
            snapshotCalls.push(options);
            const wanted = options?.threadIds ? new Set<string>(options.threadIds) : null;
            return {
              threads: [...byId.values()].filter(
                (t) => t.archivedAt === null && (!wanted || wanted.has(t.id)),
              ),
              archivedThreads: [...byId.values()].filter(
                (t) => t.archivedAt !== null && (!wanted || wanted.has(t.id)),
              ),
            } as never;
          }),
        getThreadShell: (id) => Effect.succeed(byId.get(id) ?? null),
        getThreadRecords: () => Effect.succeed({ subagents: [] } as never),
      });
      const base = Layer.mergeAll(
        storeLayer,
        threadMgmt,
        Layer.succeed(T4Config.T4ServerConfig, T4Config.defaultT4ServerConfig),
        Layer.mock(T4Delivery.T4Delivery)({
          deliver: (d) =>
            Effect.gen(function* () {
              if (d.stillCurrent && !(yield* d.stillCurrent)) {
                return yield* new T4Delivery.T4DeliveryError({ message: "changed" });
              }
              delivered.push(d.target.id);
              return { delivery: "started", how: "" } as never;
            }),
        }),
        Layer.mock(ScheduledTasks.ScheduledTaskService)({
          pendingWakes: () => Effect.succeed([]),
        }),
        Layer.mock(T4RunWatch.T4RunWatch)({ watches: Effect.succeed([] as never) }),
        Layer.mock(T4ReplyWatch.T4ReplyWatch)({ watches: Effect.succeed([] as never) }),
        TestClock.layer(),
      );
      const fullLayer = Layer.mergeAll(base, T4Ledger.layer.pipe(Layer.provide(base)));

      return Effect.gen(function* () {
        const store = yield* T4Store.T4Store;
        // T4Comms with no comms role enabled makes 0 getShellSnapshot calls.
        yield* T4Comms.sweep;
        expect(snapshotCalls).toEqual([]);

        // T4OwedGuard with 0 open handoffs makes 0 getShellSnapshot calls.
        yield* T4OwedGuard.sweepWith({ escalationCachePath: "/nonexistent/open.json" });
        expect(snapshotCalls).toEqual([]);

        // Record one open handoff and advance 30 minutes: sweepWith + stillStalled only fetch participants.
        yield* store.recordHandoff({
          kind: "handoff",
          fromThreadId: sender.id,
          fromTitle: sender.title,
          toThreadId: target.id,
          projectId: "proj-1",
          summary: "Finish PR",
          at: "1970-01-01T00:00:00.000Z",
        });
        yield* TestClock.adjust("30 minutes");
        yield* T4OwedGuard.sweepWith({ escalationCachePath: "/nonexistent/open.json" });
        expect(delivered).toEqual([target.id]);
        expect(snapshotCalls.length).toBeGreaterThanOrEqual(2);
        for (const call of snapshotCalls) {
          const opts = call as { location?: string; threadIds?: ReadonlyArray<ThreadId> };
          expect(opts.location).toBe("active");
          expect(opts.threadIds).toBeDefined();
          expect(opts.threadIds).not.toContain(unrelated.id);
          expect(opts.threadIds).not.toContain(archived.id);
        }
      }).pipe(Effect.provide(fullLayer));
    },
  );
});
