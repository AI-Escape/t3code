import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerConfig from "../config.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as Project from "../project/ProjectService.ts";
import * as T4Delivery from "./T4Delivery.ts";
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
          const brief = yield* T4Releases.releaseManagerBriefFor({ id: "new", projectId: "app" }, {
            live: [],
          } as never);
          assert.include(brief, "10 open - #6332 held");
          assert.include(brief, "Assign migration slot");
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

  it.effect(
    "resolves explicit subscriptions to silent shipments and dropped unqueued blockers",
    () =>
      Effect.gen(function* () {
        const store = yield* T4Store.T4Store;
        const one = { projectId: "app", pr: 1, threadId: "listener" };
        const two = { ...one, pr: 2 };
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
        assert.equal(yield* store.waitForRelease(one), "shipped");
        assert.lengthOf(yield* store.pendingReleaseNotices(), 1);
      }).pipe(Effect.provide(layer)),
  );

  it.effect("stops both recovery cursors at an unknown key inside a long chain", () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const link = (fromThreadId: string, toThreadId: string) =>
        store.recordHandoff({
          kind: "handoff",
          fromThreadId,
          toThreadId,
          projectId: "p",
          fromTitle: "",
          summary: "",
        });
      const id = (n: number) => "a-" + String(n).padStart(3, "0");
      for (let i = 0; i < 256; i++) {
        yield* link(id(i), id(i + 1));
        yield* store.setMeta("completion-open:" + id(i), "pending");
      }
      yield* link("a-010-x", "peer");
      yield* store.setMeta("completion-open:a-010-y", "pending");
      const first = yield* store.recoveryPage();
      assert.isTrue(first.overflow);
      assert.isEmpty(first.ids);
      assert.equal(yield* store.meta("recovery-from"), "a-010");
      assert.equal(yield* store.meta("recovery-open"), "completion-open:a-010");
      const next = yield* store.recoveryPage();
      assert.isTrue(next.overflow);
      assert.deepEqual(next.ids.toSorted(), ["a-010-x", "a-010-y", "peer"]);
    }).pipe(Effect.provide(layer)),
  );

  it.effect("walks complete families past held pages and skips an oversized component", () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      for (let i = 0; i < 258; i++) {
        yield* store.recordHandoff({
          kind: "spawn",
          fromThreadId: "a",
          toThreadId: "branch-" + i,
          fromTitle: "",
          projectId: "p",
          summary: "",
        });
      }
      for (const [from, to] of [
        ["b", "c"],
        ["c", "d"],
        ["d", "b"],
        ["z", "y"],
      ] as const) {
        yield* store.recordHandoff({
          kind: "handoff",
          fromThreadId: from,
          toThreadId: to,
          fromTitle: "",
          projectId: "p",
          summary: "",
        });
      }
      for (const id of ["a", "b", "c", "d", "out", "outcome"]) {
        yield* store.setMeta("completion-open:" + id, "pending");
      }
      yield* store.setMeta("completion-open:out", "");
      assert.isUndefined(yield* store.meta("completion-open:out"));
      yield* store.compareSetMeta("completion-open:already-cleared", undefined, "");
      const first = yield* store.recoveryPage();
      assert.isTrue(first.overflow);
      assert.deepEqual(first.ids.toSorted(), ["b", "c", "d"]);
      assert.deepEqual((yield* store.recoveryPage()).ids.toSorted(), ["outcome", "y", "z"]);
      for (let i = 0; i < 3; i++) {
        yield* store.settleHandoffs({ fromThreadId: "a", toThreadId: "branch-" + i });
      }
      const backInRange = yield* store.recoveryPage();
      assert.isFalse(backInRange.overflow);
      assert.include(backInRange.ids, "a");
      assert.lengthOf(backInRange.ids, 256);
      assert.include((yield* store.recoveryPage()).ids, "c");
      yield* store.setMeta("workflow-commit-watches", JSON.stringify([{ threadId: "c" }]));
      const { waiting, ciWatches, invalidWatchLists } = yield* store.recoveryWaits(["b", "c"]);
      assert.deepEqual([...ciWatches], ["c"]);
      assert.equal(waiting.size, 0);
      assert.isEmpty(invalidWatchLists);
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
});
