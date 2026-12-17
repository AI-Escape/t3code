import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import { NodeId, ProjectId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Store from "./T4Store.ts";
import { type WakeInputs, wakeSourcesFor, wakeSourcesOf } from "./T4WakeSources.ts";

const shell = (over: Partial<WakeInputs["shell"]> = {}): WakeInputs["shell"] =>
  ({
    id: "t1",
    archivedAt: null,
    lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: "t1" },
    pendingRuntimeRequest: null,
    pullRequests: [],
    pendingBackgroundTasks: [],
    blockedOnThreadWait: false,
    ...over,
  }) as WakeInputs["shell"];

const inputs = (over: Partial<WakeInputs> = {}): WakeInputs => ({
  shell: shell(),
  scheduled: [],
  legacyWakes: 0,
  childTasks: [],
  runWatches: [],
  replyWatches: [],
  handoffs: [],
  releases: [],
  waitingOn: [],
  settling: false,
  ...over,
});

const kinds = (input: WakeInputs) => wakeSourcesOf(input).sources.map((s) => s.kind);

it.effect("reports an open release-manager handoff even without a watched or queued PR", () => {
  const projectId = ProjectId.make("p");
  const layer = Layer.mergeAll(
    T4Store.layer.pipe(
      Layer.provide(T4Sql.layerMemory),
      Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
    ),
    Layer.mock(ThreadManagementService.ThreadManagementService)({
      getThreadShell: (id) => Effect.succeed({ ...shell({ id }), projectId } as never),
      getThreadRecords: () => Effect.succeed({ subagents: [] } as never),
    }),
  );
  return Effect.gen(function* () {
    const store = yield* T4Store.T4Store;
    yield* store.setReleaseManager(projectId, "rm");
    yield* store.recordHandoff({
      kind: "handoff",
      fromThreadId: "t1",
      fromTitle: "Owner",
      toThreadId: "rm",
      projectId,
      summary: "Release verification complete",
    });
    assert.deepStrictEqual((yield* wakeSourcesFor("t1"))?.sources, [
      { kind: "handoff", detail: "handoff: Release verification complete" },
    ]);
    assert.deepStrictEqual((yield* wakeSourcesFor("rm"))?.sources, []);
    yield* store.settleHandoffs({ fromThreadId: "t1", toThreadId: "rm" });
    assert.deepStrictEqual((yield* wakeSourcesFor("t1"))?.sources, []);
    const hold = { projectId, ownerThreadId: "t1", pr: 6332, state: "held" } as const;
    yield* store.updateRelease({
      ...hold,
      dependency: {
        managerThreadId: "rm",
        blockedBy: { pr: 6201, project: projectId },
        nextAction: "Assign slot",
      },
    });
    assert.deepStrictEqual((yield* wakeSourcesFor("rm"))?.sources, [
      { kind: "release", detail: "#6332 Assign slot" },
    ]);
    // Editing note alone preserves the operational hold; explicit userPause clears it (AI-500).
    yield* store.updateRelease({ ...hold, note: "Still waiting on #6201" });
    assert.deepStrictEqual((yield* wakeSourcesFor("rm"))?.sources, [
      { kind: "release", detail: "#6332 Assign slot" },
    ]);
    yield* store.updateRelease({ ...hold, userPause: true });
    assert.deepStrictEqual((yield* wakeSourcesFor("rm"))?.sources, []);
    assert.deepStrictEqual((yield* wakeSourcesFor("t1"))?.sources, []);
    yield* store.setMeta("completion-open:t1", "pending");
    yield* store.setMeta("recovery-armed:t1", "1");
    const afterLegacyMeta = yield* wakeSourcesFor("t1");
    assert.deepStrictEqual(afterLegacyMeta?.sources, []);
    assert.isFalse("completion" in (afterLegacyMeta ?? {}));
    assert.equal(yield* store.meta("completion-open:t1"), "pending");
  }).pipe(Effect.provide(layer));
});

describe("wakeSourcesOf", () => {
  it("finds nothing for a thread with nothing set", () => {
    const result = wakeSourcesOf(inputs());
    assert.deepStrictEqual(result.sources, []);
    assert.equal(result.exempt, null);
  });

  it("counts only this thread's own wakes, watches and debts", () => {
    const result = kinds(
      inputs({
        scheduled: [
          { threadId: "t1", enabled: true, nextRunAt: "2026-12-01T17:00:00Z", title: "check prod" },
          { threadId: "t1", enabled: false, nextRunAt: "2026-12-01T17:00:00Z", title: "paused" },
          { threadId: "t2", enabled: true, nextRunAt: "2026-12-01T17:00:00Z", title: "other" },
        ],
        runWatches: [
          { threadId: "t1", runId: "1", name: "deploy" },
          { threadId: "t2", runId: "2", name: null },
        ],
        replyWatches: [{ threadId: "t2", who: "Dolma" }],
        // t1 asked the release manager (t9): t9 owes t1. t1 owing t3 is not a wake.
        handoffs: [
          { fromThreadId: "t1", toThreadId: "t9", kind: "handoff", summary: "PR #5" },
          { fromThreadId: "t3", toThreadId: "t1", kind: "handoff", summary: "answer me" },
        ],
      }),
    );
    assert.deepStrictEqual(result, ["wake", "run-watch", "handoff"]);
  });

  it("reads cards, PR watches, background work and thread waits off the shell", () => {
    const result = kinds(
      inputs({
        shell: shell({
          pendingRuntimeRequest: { id: "r", kind: "user_input" } as never,
          pullRequests: [{ number: 7, watch: { startedAt: "x" } } as never, { number: 8 } as never],
          pendingBackgroundTasks: [
            { taskId: "b", kind: "command", description: "check.sh" },
          ] as never,
          blockedOnThreadWait: true,
        }),
      }),
    );
    assert.deepStrictEqual(result, ["card", "pr-watch", "background", "thread-wait"]);
  });

  it("counts unfinished async delegated tasks, not completed siblings or native tasks", () => {
    const task = {
      origin: "app_owned",
      completionWake: "always",
      title: "Build sibling",
      id: NodeId.make("child-1"),
      status: "running",
    } as const;
    assert.deepStrictEqual(
      wakeSourcesOf(
        inputs({
          childTasks: [
            task,
            { ...task, status: "completed" },
            { ...task, origin: "provider_native" },
            { ...task, completionWake: "settled_only" },
          ],
        }),
      ).sources,
      [{ kind: "child-task", detail: "Build sibling" }],
    );
  });

  it("counts a PR on its way to production, not one shipped", () => {
    assert.deepStrictEqual(
      kinds(
        inputs({
          releases: [
            { ownerThreadId: "t1", pr: 1, state: "staging" },
            { ownerThreadId: "t1", pr: 2, state: "shipped" },
            { ownerThreadId: "t2", pr: 3, state: "queued" },
            { ownerThreadId: "t1", pr: 5, state: "held" },
          ],
          waitingOn: [{ pr: 4 }],
        }),
      ),
      ["release", "release"],
    );
  });

  it("advertises the slot assignment to its manager even after the handoff was answered", () => {
    const dependency = {
      id: "hold",
      managerThreadId: "t1",
      blockedBy: { pr: 6201, project: "app" },
      nextAction: "Assign a slot",
      since: "2026-12-01",
    };
    assert.deepStrictEqual(
      wakeSourcesOf(
        inputs({
          releases: [
            { ownerThreadId: "t2", pr: 6332, state: "held", dependency },
            { ownerThreadId: "t2", pr: 4424, state: "held" },
          ],
        }),
      ).sources,
      [{ kind: "release", detail: "#6332 Assign a slot" }],
    );
  });

  it("exempts delegated children and subagents, and reports a pending settle", () => {
    assert.equal(
      wakeSourcesOf(inputs({ shell: shell({ delegatedFrom: { threadId: "p" } as never }) })).exempt,
      "delegated",
    );
    assert.equal(
      wakeSourcesOf(
        inputs({
          shell: shell({
            lineage: {
              parentThreadId: "p",
              relationshipToParent: "subagent",
              rootThreadId: "p",
            } as never,
          }),
        }),
      ).exempt,
      "subagent",
    );
    assert.equal(wakeSourcesOf(inputs({ settling: true })).settling, true);
  });
});
