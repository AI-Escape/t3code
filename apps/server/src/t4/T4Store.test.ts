import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerConfig from "../config.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as Project from "../project/ProjectService.ts";
import * as T4Delivery from "./T4Delivery.ts";
import { releaseManagerBriefFor } from "./rmBrief.ts";
import * as T4Releases from "./T4Releases.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Store from "./T4Store.ts";
import { restartToolCallsNote } from "./toolCallLog.ts";

const layer = T4Store.layer.pipe(
  Layer.provideMerge(T4Sql.layerMemory),
  Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);

describe("T4Store", () => {
  it.effect(
    "reopens release work, retries only unsent notices and routes a cleared hold to the new manager",
    () => {
      const db = T4Store.layer.pipe(Layer.provide(T4Sql.layer));
      const sent: string[] = [];
      const attempts: string[] = [];
      const services = Layer.mergeAll(
        Layer.mock(ThreadManagementService.ThreadManagementService)({
          getThreadShell: (id) =>
            Effect.succeed({
              id,
              archivedAt: null,
              deletedAt: null,
              settledAt: null,
              settledOverride: null,
            } as never),
        }),
        Layer.mock(Project.ProjectService)({
          getById: () => Effect.succeedSome({ title: "api" } as never),
        }),
        Layer.mock(T4Delivery.T4Delivery)({
          deliver: (d) =>
            Effect.gen(function* () {
              if (d.stillCurrent) assert.isTrue(yield* d.stillCurrent);
              if (d.target.id === "owner") {
                attempts.push(d.deliveryKey!);
                if (attempts.length === 1)
                  return yield* new T4Delivery.T4DeliveryError({ message: "offline" });
              }
              sent.push(d.target.id);
              return { delivery: "started" } as never;
            }),
        }),
      );
      const blocker = { projectId: "api", pr: 6201 };
      const hold = {
        projectId: "app",
        pr: 6332,
        state: "held",
        dependency: {
          managerThreadId: "old",
          nextAction: "Assign migration slot",
          blockedBy: { project: "api", pr: 6201 },
        },
      } as const;
      return Effect.gen(function* () {
        yield* Effect.gen(function* () {
          const store = yield* T4Store.T4Store;
          yield* store.setReleaseManager("app", "old");
          const first = yield* store.updateRelease(hold);
          yield* store.updateRelease({ ...blocker, projectId: "app", state: "shipped" });
          const repeat = yield* store.updateRelease(hold);
          assert.deepEqual(repeat.dependency, first.dependency);
          assert.isUndefined(repeat.dependency?.outcome);
          yield* store.setReleaseManager("api", "api-rm");
          yield* store.recordHandoff({
            kind: "handoff",
            projectId: "api",
            fromThreadId: "owner",
            toThreadId: "api-rm",
            fromTitle: "API",
            summary: "Ship #6201",
          });
          for (const threadId of ["waiter", "cancelled"])
            yield* store.waitForRelease({ ...blocker, threadId });
          const shipment = {
            ...blocker,
            state: "shipped",
            ownerThreadId: "owner",
            notice: { batch: "first" },
          } as const;
          yield* store.updateRelease(shipment);
          yield* store.updateRelease({ ...shipment, notice: { batch: "repeat" } });
          yield* store.removeReleaseWaiter({ ...blocker, threadId: "cancelled" });
          yield* T4Releases.deliverReleases();
          assert.deepEqual(sent, ["waiter"]);
          assert.lengthOf(yield* store.openHandoffs(), 1);
          assert.lengthOf(yield* store.pendingReleaseNotices(), 1);
          assert.isEmpty(yield* store.releaseWaiters({}));
          yield* store.setReleaseManager("app", "new");
        }).pipe(Effect.provide(db));
        yield* Effect.gen(function* () {
          const store = yield* T4Store.T4Store;
          assert.isEmpty(yield* store.releaseQueue({ wakeThreadId: "old" }));
          const rows = yield* store.releaseQueue({ wakeThreadId: "new" });
          assert.equal(rows[0]?.dependency?.outcome, "shipped");
          assert.equal(rows[0]?.pr, 6332);
          for (let pr = 1; pr <= 9; pr++)
            yield* store.updateRelease({ projectId: "app", pr, state: "held" });
          const brief = yield* releaseManagerBriefFor({ id: "new", projectId: "app" }, {
            live: [],
          } as never);
          assert.include(brief, "10 open - #6332 held");
          assert.include(brief, "Assign migration slot");
          assert.include(
            brief,
            "Gate: green PR checks + user holds/named deps only; never review diffs, audit Shows, or demand skipped CI jobs.",
          );
          assert.equal(yield* store.waitForRelease({ ...blocker, threadId: "late" }), "shipped");
          yield* store.reconcileReleaseWaiters;
          yield* T4Releases.deliverReleases();
          yield* T4Releases.deliverReleases();
          assert.deepEqual(sent, ["waiter", "owner"]);
          assert.deepEqual(attempts, [
            "release:first:shipped:1:6201",
            "release:first:shipped:1:6201",
          ]);
          assert.isEmpty(yield* store.openHandoffs());
          const current = yield* store.updateRelease({
            projectId: "app",
            pr: 6332,
            state: "queued",
          });
          yield* store.updateRelease({ projectId: "app", pr: 6332, state: "held" });
          const stale = yield* store.updateRelease({
            projectId: "app",
            pr: 6332,
            state: "shipped",
            observed: current,
            notice: { batch: "old" },
          });
          assert.equal(stale.state, "held");
          assert.isEmpty(yield* store.pendingReleaseNotices());
          assert.isEmpty(yield* store.releaseQueue({ wakeThreadId: "new" }));
        }).pipe(Effect.provide(db));
      }).pipe(
        Effect.provide(
          Layer.merge(services, ServerConfig.layerTest("/work", { prefix: "t4-release-" })).pipe(
            Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
          ),
        ),
      );
    },
  );

  it.effect("keeps T3 running while a t4.sqlite write waits (AI-827)", () =>
    Effect.gen(function* () {
      const { dbPath } = yield* ServerConfig.ServerConfig;
      const path = yield* Path.Path;
      const filename = path.join(path.dirname(dbPath), "t4.sqlite");
      yield* Effect.gen(function* () {
        const store = yield* T4Store.T4Store;
        yield* store.setMeta("who", "nobody");
        const other = yield* Layer.build(NodeSqliteClient.layer({ filename })).pipe(
          Effect.map((context) => Context.get(context, SqlClient.SqlClient)),
        );
        yield* other`BEGIN IMMEDIATE`;
        const write = yield* Effect.forkChild(store.setMeta("who", "t4"), {
          startImmediately: true,
        });
        // A write on the event loop sleeps in SQLite here, and so does the commit it waits for.
        // oxlint-disable-next-line t3code/no-real-time-wait-in-tests -- one turn of the event loop, not a wait for time
        yield* Effect.promise(() => new Promise<void>((resolve) => setImmediate(resolve)));
        yield* other`COMMIT`;
        yield* Fiber.join(write);
        assert.equal(yield* store.meta("who"), "t4");
      }).pipe(Effect.provide(T4Store.layer.pipe(Layer.provide(T4Sql.layer))));
    }).pipe(
      Effect.scoped,
      Effect.provide(
        ServerConfig.layerTest("/work", { prefix: "t4-writer-" }).pipe(
          Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        ),
      ),
    ),
  );

  it.effect(
    "resolves explicit subscriptions to silent shipments and dropped unqueued blockers",
    () =>
      Effect.gen(function* () {
        const store = yield* T4Store.T4Store;
        const one = { projectId: "app", pr: 1, threadId: "listener" };
        const two = { ...one, pr: 2 };
        for (const pr of [1, 2, 12])
          yield* store.setMeta(T4Store.releaseWatchKey({ projectId: "app", pr }), "looked up");
        yield* store.waitForRelease(one);
        yield* store.waitForRelease(two);
        yield* store.updateRelease({
          projectId: "app",
          pr: 3,
          state: "held",
          dependency: {
            managerThreadId: "manager",
            nextAction: "Recheck sequencing",
            blockedBy: { pr: 2, project: "app" },
          },
        });
        yield* store.updateRelease({ ...one, state: "shipped", ownerThreadId: "silent" });
        yield* store.dropRelease(two);
        yield* store.reconcileReleaseWaiters;
        const pending = yield* store.pendingReleaseNotices();
        assert.deepEqual(
          pending.map((r) => [r.threadId, r.state]),
          [
            ["listener", "shipped"],
            ["listener", "dropped"],
          ],
        );
        assert.equal((yield* store.releaseQueue())[0]?.dependency?.outcome, "dropped");
        // What the release watch looked up goes with the result, also when a person recorded it.
        assert.deepEqual(
          [...(yield* store.metaByPrefix("release-watch:")).keys()],
          [T4Store.releaseWatchKey({ projectId: "app", pr: 12 })],
        );
        assert.equal(yield* store.waitForRelease(one), "shipped");
        assert.lengthOf(yield* store.pendingReleaseNotices(), 1);
      }).pipe(Effect.provide(layer)),
  );

  it.effect(
    "preserves historical completion and recovery meta keys without disturbing store reads (AI-451)",
    () =>
      Effect.gen(function* () {
        const store = yield* T4Store.T4Store;
        const legacyKeys = [
          "completion-open:t4-usa-4977",
          "completion-baseline:t4-usa-4977",
          "completion-fork:t4-usa-4977",
          "completion-armed:t4-usa-4977",
          "completion-request:t4-usa-4977",
          "recovery:incident-1",
          "recovery-armed:t4-usa-4977",
          "recovery-open",
          "recovery-from",
          "recovery-invalid-watches",
          "recovery-oversize-warning",
        ];
        for (const key of legacyKeys) {
          yield* store.setMeta(key, "legacy-history");
        }
        yield* store.setMeta("workflow-commit-watches", JSON.stringify([{ threadId: "c" }]));
        yield* store.setKeepOpen("t4-kept", { at: "2026-12-14T00:00:00Z", by: "user" });
        yield* store.linkIssue({
          threadId: "t4-usa-4977",
          provider: "linear",
          identifier: "USA-4977",
          url: "https://linear.app/usa/issue/USA-4977",
          title: "Separate domains",
          linkedAt: "2026-12-14T00:00:00Z",
        });

        for (const key of legacyKeys) {
          assert.equal(yield* store.meta(key), "legacy-history", `expected ${key} preserved`);
        }
        assert.equal(
          yield* store.meta("workflow-commit-watches"),
          JSON.stringify([{ threadId: "c" }]),
        );
        assert.isTrue((yield* store.keepOpen()).has("t4-kept"));
        assert.deepEqual(
          (yield* store.issueLinks("t4-usa-4977")).map((link) => link.identifier),
          ["USA-4977"],
        );
      }).pipe(Effect.provide(layer)),
  );

  it.effect("keeps one open handoff per (from, to) and settles it", () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const first = yield* store.recordHandoff({
        kind: "handoff",
        fromThreadId: "owner",
        fromTitle: "USA-1 thing",
        toThreadId: "rm",
        projectId: "p",
        summary: "PR #1 ready",
      });
      const again = yield* store.recordHandoff({
        kind: "handoff",
        fromThreadId: "owner",
        fromTitle: "USA-1 thing",
        toThreadId: "rm",
        projectId: "p",
        summary: "staging verified",
      });
      assert.isFalse(first.updated);
      assert.isTrue(again.updated);
      assert.equal(again.id, first.id);
      const open = yield* store.openHandoffs();
      assert.equal(open.length, 1);
      assert.equal(open[0]?.summary, "staging verified");
      assert.equal(yield* store.settleHandoffs({ fromThreadId: "owner", toThreadId: "rm" }), 1);
      assert.equal((yield* store.openHandoffs()).length, 0);
      assert.equal(yield* store.settleHandoffs({ fromThreadId: "owner", toThreadId: "rm" }), 0);
    }).pipe(Effect.provide(layer)),
  );

  it.effect("keeps thread roles and who launched whom", () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      yield* store.setThreadRole("pm-1", "pm");
      yield* store.setThreadRole("t2", "pm");
      yield* store.setThreadRole("t2", "owner");
      assert.deepEqual([...(yield* store.threadRoles()).entries()].sort(), [
        ["pm-1", "pm"],
        ["t2", "owner"],
      ]);
      yield* store.recordHandoff({
        kind: "spawn",
        fromThreadId: "pm-1",
        fromTitle: "AI-1 PM",
        toThreadId: "child",
        projectId: "p",
        summary: "build it",
      });
      const parents = yield* store.spawnParents();
      assert.equal(parents.get("child"), "pm-1");
      assert.isUndefined(parents.get("pm-1"));
    }).pipe(Effect.provide(layer)),
  );

  it.effect("remembers notices, release managers, issue links, settle requests and wakes", () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      yield* store.addNotice("m1");
      assert.deepEqual([...(yield* store.noticeIds(["m1", "m2"]))], ["m1"]);

      yield* store.setReleaseManager("p", "rm-1");
      yield* store.setReleaseManager("p", "rm-2");
      assert.equal((yield* store.releaseManagers()).get("p"), "rm-2");

      const link = {
        threadId: "t1",
        provider: "linear",
        identifier: "USA-9",
        url: null,
        title: null,
        linkedAt: "2026-10-17T00:00:00.000Z",
      };
      assert.isTrue(yield* store.linkIssue(link));
      assert.isFalse(yield* store.linkIssue(link));
      assert.equal((yield* store.issueLinksFor("linear", "USA-9")).length, 1);
      assert.isTrue(
        yield* store.unlinkIssue({ threadId: "t1", provider: "linear", identifier: "USA-9" }),
      );
      assert.equal((yield* store.issueLinks("t1")).length, 0);

      yield* store.setSettleRequest("t1", "2026-10-17T00:00:00.000Z");
      assert.equal((yield* store.settleRequests()).get("t1"), "2026-10-17T00:00:00.000Z");
      yield* store.clearSettleRequest("t1");
      assert.equal((yield* store.settleRequests()).size, 0);

      const id = yield* store.insertWake({
        threadId: "t1",
        threadTitle: "T1",
        byThreadId: "t1",
        note: "check CI",
        schedule: { kind: "in", spec: "2h" },
        due: "2026-10-17T02:00:00.000Z",
        createdAt: "2026-10-17T00:00:00.000Z",
        fired: 0,
      });
      const wake = yield* store.wake(id);
      assert.deepEqual(wake?.schedule, { kind: "in", spec: "2h" });
      yield* store.deleteWake(id);
      assert.isUndefined(yield* store.wake(id));
    }).pipe(Effect.provide(layer)),
  );
  it.effect("keeps a release queue: owners queue PRs, the release manager moves them", () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const owner = { ownerThreadId: "owner", ownerTitle: "USA-9 Fix", title: "USA-9 Fix" };
      yield* store.queueRelease({ projectId: "p", pr: 12, ...owner, at: "2026-11-09T10:00:00Z" });
      const merged = yield* store.updateRelease({
        projectId: "p",
        pr: 12,
        state: "merged",
        commitSha: "abc1234",
        at: "2026-11-09T10:05:00Z",
      });
      assert.equal(merged.mergedAt, "2026-11-09T10:05:00Z");
      assert.equal(merged.ownerThreadId, "owner");
      // A second handoff while it is in flight does not reset it.
      const again = yield* store.queueRelease({ projectId: "p", pr: 12, ...owner });
      assert.equal(again.state, "merged");
      const staged = yield* store.updateRelease({
        projectId: "p",
        pr: 12,
        state: "staging",
        at: "2026-11-09T10:40:00Z",
      });
      assert.equal(staged.stagedAt, "2026-11-09T10:40:00Z");
      assert.equal(staged.mergedAt, "2026-11-09T10:05:00Z");
      yield* store.updateRelease({
        projectId: "p",
        pr: 12,
        state: "shipped",
        at: "2026-11-09T11:30:00Z",
      });
      assert.equal((yield* store.releaseQueue({ projectId: "p" })).length, 0);
      const recent = yield* store.releaseQueue({ shippedSince: "2026-11-09T00:00:00Z" });
      assert.equal(recent[0]?.shippedAt, "2026-11-09T11:30:00Z");
      yield* store.queueRelease({ projectId: "other", pr: 13, ...owner });
      yield* store.queueRelease({ projectId: "p", pr: 14, ownerThreadId: "sibling" });
      const mine = { shippedSince: "2026-11-09", ownerThreadId: "owner" };
      assert.sameMembers(
        (yield* store.releaseQueue(mine)).map((row) => row.pr),
        [12, 13],
      );
      assert.deepEqual(yield* store.releaseQueue({ ...mine, projectId: "p" }), recent);
      assert.deepEqual(yield* store.releaseQueue({ ...mine, ownerThreadId: "stranger" }), []);
      // Handed off again after it shipped: a fresh entry.
      const requeued = yield* store.queueRelease({
        projectId: "p",
        pr: 12,
        ...owner,
        at: "2026-11-10T09:00:00Z",
      });
      assert.equal(requeued.state, "queued");
      assert.isNull(requeued.mergedAt);
      assert.isNull(requeued.shippedAt);
    }).pipe(Effect.provide(layer)),
  );

  it.effect("retains pre-upgrade batches and shared revisions across exclusive history pages", () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const old = { projectId: "t4", state: "shipped" } as const;
      for (let i = 0; i < 8; i++) {
        yield* store.updateRelease({
          ...old,
          pr: 321 + i,
          commitSha: (321 + i).toString(16).padStart(40, "0"),
          at: `2026-11-09T10:05:42.00${i}Z`,
        });
      }
      for (const pr of [12, 13]) {
        yield* store.updateRelease({
          ...old,
          pr,
          commitSha: "abcdef1234",
          at: `2026-11-09T10:05:${pr}Z`,
        });
      }
      yield* store.updateRelease({ ...old, pr: 14, at: "2026-11-09T10:05:11.100Z" });
      yield* store.updateRelease({
        ...old,
        projectId: "other",
        pr: 12,
        commitSha: "abcdef1234",
        at: "2026-11-09T10:05:13Z",
      });
      for (const [i, state] of (
        ["queued", "held", "merged", "staging", "failed"] as const
      ).entries()) {
        yield* store.updateRelease({
          projectId: "t4",
          pr: 100 + i,
          state,
          at: "2026-12-12T12:00:00Z",
        });
      }
      const first = yield* store.releaseHistory({ limit: 1 });
      assert.isTrue(first.hasMore);
      assert.equal(first.releases.length, 1);
      assert.equal(first.releases[0]?.at, "2026-11-09T10:05:42.007Z");
      assert.isTrue(first.releases[0]?.confirmed);
      assert.deepEqual(
        first.releases[0]?.items.map((item) => item.pr),
        [321, 322, 323, 324, 325, 326, 327, 328],
      );
      const second = yield* store.releaseHistory({ limit: 1, before: first.releases[0]?.at });
      assert.isTrue(second.hasMore);
      assert.deepEqual(
        second.releases.map((release) => release.items.map((item) => item.pr)),
        [[12], [12, 13]],
      );
      const last = yield* store.releaseHistory({ limit: 1, before: second.releases[0]?.at });
      assert.isFalse(last.hasMore);
      assert.deepEqual(last.releases[0]?.items, [{ pr: 14, issue: null, ownerThreadId: null }]);
      assert.equal((yield* store.releaseQueue({ shippedSince: "2026-12-09" })).length, 5);
    }).pipe(Effect.provide(layer)),
  );

  it.effect("transfers only Linear issues that were linked when the fork was created", () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const issue = {
        threadId: "source",
        provider: "linear",
        identifier: "AI-205",
        url: "https://linear.app/example/issue/AI-205",
        title: "Fork continuity",
        linkedAt: "2026-12-04T20:00:00.000Z",
      };
      const fork = {
        sourceThreadId: "source",
        targetThreadId: "fork",
        forkedAt: "2026-12-04T20:05:00.000Z",
      };
      const otherTracker = { ...issue, provider: "github" };
      const relink = { ...issue, linkedAt: "2026-12-04T20:10:00.000Z", identifier: "AI-210" };
      yield* store.linkIssue(issue);
      yield* store.linkIssue(otherTracker);
      yield* store.transferLinearIssues(fork);
      yield* store.linkIssue(relink);
      yield* store.transferLinearIssues(fork);
      assert.deepEqual(yield* store.issueLinks("source"), [otherTracker, relink]);
      assert.deepEqual(yield* store.issueLinks("fork"), [{ ...issue, threadId: "fork" }]);
    }).pipe(Effect.provide(layer)),
  );

  it.effect("keeps release waiters per PR and per thread", () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const waiter = { projectId: "theme", pr: 306, threadId: "usa-455" };
      assert.isTrue(yield* store.addReleaseWaiter(waiter));
      assert.isFalse(yield* store.addReleaseWaiter(waiter));
      yield* store.addReleaseWaiter({ ...waiter, threadId: "usa-756" });
      assert.deepEqual(
        (yield* store.releaseWaiters({ projectId: "theme", pr: 306 })).map((w) => w.threadId),
        ["usa-455", "usa-756"],
      );
      assert.deepEqual(yield* store.releaseWaiters({ threadId: "usa-455" }), [waiter]);
      assert.isTrue(yield* store.removeReleaseWaiter(waiter));
      assert.isFalse(yield* store.removeReleaseWaiter(waiter));
      assert.deepEqual(yield* store.releaseWaiters({ threadId: "usa-455" }), []);
    }).pipe(Effect.provide(layer)),
  );

  it.effect("tells a thread once which tool calls a restart cut and which finished", () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const sql = yield* SqlClient.SqlClient;
      const at = "2026-11-13T22:00:00.000Z";
      // Rows an earlier server process left: one never finished, one finished unseen.
      yield* sql`
        INSERT INTO t4_tool_calls (id, thread_id, tool, summary, boot, started_at, finished_at, result)
        VALUES
          ('a', 'owner', 't3_thread_launch', 't3_thread_launch (title: USA-2086 fix)', 'old', ${at}, NULL, NULL),
          ('b', 'owner', 'schedule_task', 'schedule_task (title: check CI)', 'old', ${at}, ${at}, 'done'),
          ('c', 'other', 'schedule_task', 'schedule_task (title: theirs)', 'old', ${at}, NULL, NULL)
      `;
      // A call this process is running is not cut.
      yield* store.startToolCall({
        id: "d",
        threadId: "owner",
        tool: "release_queue",
        summary: "now",
      });
      const note = yield* restartToolCallsNote("owner");
      assert.include(note, "still running when T3 restarted");
      assert.include(note, "- t3_thread_launch (title: USA-2086 fix)");
      assert.include(note, "finished before the restart");
      assert.include(note, "- schedule_task (title: check CI): done");
      assert.notInclude(note, "now");
      assert.notInclude(note, "theirs");
      assert.equal(yield* restartToolCallsNote("owner"), "");
      // Still found by its key afterwards (a retried handoff), marked cut.
      assert.equal((yield* store.toolCall("a"))?.result, T4Store.CUT_RESULT);
    }).pipe(Effect.provide(layer)),
  );

  it("stamps no staging time on a hold", () => {
    const held = T4Store.applyReleaseUpdate(
      undefined,
      { projectId: "p", pr: 1, state: "held", note: "waits on the user's promotion" },
      "2026-11-09T10:00:00Z",
    );
    assert.isNull(held.stagedAt);
    assert.isNull(held.mergedAt);
    assert.equal(held.note, "waits on the user's promotion");
  });

  it.effect(
    "closes the release-manager handoff when a PR ships even with older feature-branch merged rows, but keeps it open for concurrent or active PRs (AI-470)",
    () =>
      Effect.gen(function* () {
        const store = yield* T4Store.T4Store;
        const sql = yield* SqlClient.SqlClient;
        // Historical feature-branch PR merged 5 days earlier (USA-4413 pattern).
        yield* store.updateRelease({
          projectId: "p",
          pr: 5891,
          state: "merged",
          ownerThreadId: "owner",
          ownerTitle: "USA-4413",
          at: "2026-12-10T02:57:02Z",
        });
        // Later handoff created after the historical feature-branch merge.
        yield* store.insertHandoffRow({
          id: "h-new",
          kind: "handoff",
          fromThreadId: "owner",
          fromTitle: "USA-4413",
          toThreadId: "rm",
          projectId: "p",
          summary: "PR #6643",
          createdAt: "2026-12-15T15:15:52Z",
          updatedAt: null,
          settledAt: null,
        });
        yield* store.updateRelease({
          projectId: "p",
          pr: 6643,
          state: "shipped",
          ownerThreadId: "owner",
          ownerTitle: "USA-4413",
          at: "2026-12-15T16:18:27Z",
          notice: { batch: "b1", sender: "rm" },
        });
        const notices = yield* store.pendingReleaseNotices("b1");
        yield* store.finishReleaseNotices(notices, "rm");
        assert.deepEqual(yield* store.openHandoffs(["owner"]), []);

        // Concurrent merged PR updated after the handoff's createdAt still keeps the handoff open.
        yield* store.insertHandoffRow({
          id: "h-two",
          kind: "handoff",
          fromThreadId: "owner2",
          fromTitle: "USA-5000",
          toThreadId: "rm",
          projectId: "p",
          summary: "PR #7001 and #7002",
          createdAt: "2026-12-15T17:00:00Z",
          updatedAt: null,
          settledAt: null,
        });
        yield* store.updateRelease({
          projectId: "p",
          pr: 7001,
          state: "merged",
          ownerThreadId: "owner2",
          at: "2026-12-15T17:05:00Z",
        });
        yield* store.updateRelease({
          projectId: "p",
          pr: 7002,
          state: "shipped",
          ownerThreadId: "owner2",
          at: "2026-12-15T17:10:00Z",
          notice: { batch: "b2", sender: "rm" },
        });
        const notices2 = yield* store.pendingReleaseNotices("b2");
        yield* store.finishReleaseNotices(notices2, "rm");
        assert.equal((yield* store.openHandoffs(["owner2"])).length, 1);

        // And a queued/staging PR created earlier still keeps a newer handoff open.
        yield* sql`DELETE FROM t4_release_queue WHERE pr = 7001`;
        yield* store.updateRelease({
          projectId: "p",
          pr: 7000,
          state: "staging",
          ownerThreadId: "owner2",
          at: "2026-12-14T10:00:00Z",
        });
        yield* store.updateRelease({
          projectId: "p",
          pr: 7003,
          state: "shipped",
          ownerThreadId: "owner2",
          at: "2026-12-15T17:20:00Z",
          notice: { batch: "b3", sender: "rm" },
        });
        yield* store.finishReleaseNotices(yield* store.pendingReleaseNotices("b3"), "rm");
        assert.equal((yield* store.openHandoffs(["owner2"])).length, 1);
      }).pipe(Effect.provide(layer)),
  );

  it.effect(
    "preserves dependency id, clock, and outcome when nextAction or note is edited on the same blocker, and persists explicit userPause (AI-500)",
    () =>
      Effect.gen(function* () {
        const store = yield* T4Store.T4Store;
        const first = yield* store.updateRelease({
          projectId: "p",
          pr: 6480,
          state: "held",
          ownerThreadId: "owner",
          at: "2026-12-16T00:00:00Z",
          note: "Initial note",
          dependency: {
            managerThreadId: "rm",
            blockedBy: { pr: 6486, project: "p" },
            nextAction: "Check head and assign slot",
          },
        });
        assert.isDefined(first.dependency);
        const origId = first.dependency!.id;

        // Rewording nextAction for the same blocker keeps id and since (no 2h timer reset).
        const reworded = yield* store.updateRelease({
          projectId: "p",
          pr: 6480,
          state: "held",
          ownerThreadId: "owner",
          at: "2026-12-16T02:00:00Z",
          dependency: {
            managerThreadId: "rm",
            blockedBy: { pr: 6486, project: "p" },
            nextAction: "Read live DB head, refresh main, assign slot",
          },
        });
        assert.equal(reworded.dependency?.id, origId);
        assert.equal(reworded.dependency?.since, "2026-12-16T00:00:00Z");
        assert.equal(
          reworded.dependency?.nextAction,
          "Read live DB head, refresh main, assign slot",
        );

        // Editing note alone on a held row preserves its existing dependency.
        const noteOnly = yield* store.updateRelease({
          projectId: "p",
          pr: 6480,
          state: "held",
          note: "Updated dashboard note",
          at: "2026-12-16T03:00:00Z",
        });
        assert.equal(noteOnly.dependency?.id, origId);
        assert.equal(noteOnly.note, "Updated dashboard note");
        assert.isUndefined(noteOnly.userPause);

        // Explicit userPause replaces dependency and persists across reads.
        const paused = yield* store.updateRelease({
          projectId: "p",
          pr: 6480,
          state: "held",
          userPause: true,
          note: "Paused at Max's request",
          at: "2026-12-16T04:00:00Z",
        });
        assert.isUndefined(paused.dependency);
        assert.equal(paused.userPause, true);
        const listed = yield* store.releaseQueue({ projectId: "p" });
        assert.equal(listed.find((r) => r.pr === 6480)?.userPause, true);

        // Moving back to queued clears userPause.
        const resumed = yield* store.updateRelease({
          projectId: "p",
          pr: 6480,
          state: "queued",
          at: "2026-12-16T05:00:00Z",
        });
        assert.isUndefined(resumed.userPause);
      }).pipe(Effect.provide(layer)),
  );

  it.effect("metaByPrefix returns only keys matching the prefix via PK range scan", () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      yield* store.setMeta("rm-alert:t1", "v1");
      yield* store.setMeta("rm-alert:t2", "v2");
      yield* store.setMeta("rm-alert;sibling", "nope");
      yield* store.setMeta("rm-aler", "nope");
      yield* store.setMeta("other:t1", "nope");

      const matched = yield* store.metaByPrefix("rm-alert:");
      assert.deepEqual([...matched.entries()].toSorted(), [
        ["rm-alert:t1", "v1"],
        ["rm-alert:t2", "v2"],
      ]);
      assert.equal((yield* store.metaByPrefix("missing:")).size, 0);
    }).pipe(Effect.provide(layer)),
  );

  it.effect(
    "sessionBoxOwners reads box ownership from t4_session_boxes and tolerates a missing table",
    () =>
      Effect.gen(function* () {
        const store = yield* T4Store.T4Store;
        const sql = yield* SqlClient.SqlClient;
        yield* sql`
          INSERT INTO t4_session_boxes (
            box_id, thread_id, project_id, worktree_path, pricing_mode, state,
            last_active_at, created_at, updated_at
          ) VALUES (
            'box-42', 't-owner', 'p-usa', '/t3/worktrees/x', 'spot-first', 'running',
            '2026-12-30T00:00:00Z', '2026-12-30T00:00:00Z', '2026-12-30T00:00:00Z'
          )
        `;
        const owners = yield* store.sessionBoxOwners();
        assert.deepEqual(owners.get("box-42"), { threadId: "t-owner", projectId: "p-usa" });

        // Older test DBs lacking t4_session_boxes return an empty map without failing.
        yield* sql`DROP TABLE t4_session_boxes`;
        assert.equal((yield* store.sessionBoxOwners()).size, 0);
      }).pipe(Effect.provide(layer)),
  );
});
