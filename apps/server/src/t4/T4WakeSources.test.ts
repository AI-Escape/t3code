import { assert, describe, it } from "@effect/vitest";

import { type WakeInputs, wakeSourcesOf } from "./T4WakeSources.ts";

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
  runWatches: [],
  replyWatches: [],
  handoffs: [],
  releases: [],
  waitingOn: [],
  settling: false,
  ...over,
});

const kinds = (input: WakeInputs) => wakeSourcesOf(input).sources.map((s) => s.kind);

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

  it("counts a PR on its way to production, not one shipped", () => {
    assert.deepStrictEqual(
      kinds(
        inputs({
          releases: [
            { ownerThreadId: "t1", pr: 1, state: "staging" },
            { ownerThreadId: "t1", pr: 2, state: "shipped" },
            { ownerThreadId: "t2", pr: 3, state: "queued" },
          ],
          waitingOn: [{ pr: 4 }],
        }),
      ),
      ["release", "release"],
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
