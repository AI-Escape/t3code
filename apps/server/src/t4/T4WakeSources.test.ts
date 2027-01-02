import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import { NodeId, ProjectId, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";

import { makeScheduledTaskServiceLayer } from "../../testkit/ScheduledTaskHarness.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Store from "./T4Store.ts";
import {
  type WakeInputs,
  wakeSourcesFor,
  wakeSourcesInLists,
  wakeSourcesOf,
} from "./T4WakeSources.ts";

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

/** A look at one thread, which finds the same as the look at many. */
const look = Effect.fnUntraced(function* (id: string) {
  const own = yield* wakeSourcesFor(id);
  assert.deepStrictEqual((yield* wakeSourcesInLists())(shell({ id: ThreadId.make(id) })), own);
  return own;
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
    assert.deepStrictEqual((yield* look("t1"))?.sources, [
      { kind: "handoff", detail: "handoff: Release verification complete" },
    ]);
    assert.deepStrictEqual((yield* look("rm"))?.sources, []);
    yield* store.settleHandoffs({ fromThreadId: "t1", toThreadId: "rm" });
    assert.deepStrictEqual((yield* look("t1"))?.sources, []);
    const hold = { projectId, ownerThreadId: "t1", pr: 6332, state: "held" } as const;
    yield* store.updateRelease({
      ...hold,
      dependency: {
        managerThreadId: "rm",
        blockedBy: { pr: 6201, project: projectId },
        nextAction: "Assign slot",
      },
    });
    assert.deepStrictEqual((yield* look("rm"))?.sources, [
      { kind: "release", detail: "#6332 Assign slot" },
    ]);
    // Editing note alone preserves the operational hold; explicit userPause clears it (AI-500).
    yield* store.updateRelease({ ...hold, note: "Still waiting on #6201" });
    assert.deepStrictEqual((yield* look("rm"))?.sources, [
      { kind: "release", detail: "#6332 Assign slot" },
    ]);
    yield* store.updateRelease({ ...hold, userPause: true });
    assert.deepStrictEqual((yield* look("rm"))?.sources, []);
    assert.deepStrictEqual((yield* look("t1"))?.sources, []);
    yield* store.setMeta("completion-open:t1", "pending");
    yield* store.setMeta("recovery-armed:t1", "1");
    const afterLegacyMeta = yield* look("t1");
    assert.deepStrictEqual(afterLegacyMeta?.sources, []);
    assert.isFalse("completion" in (afterLegacyMeta ?? {}));
    assert.equal(yield* store.meta("completion-open:t1"), "pending");
    const at = "2026-12-01T17:00:00.000Z";
    yield* store.addReleaseWaiter({ projectId, pr: 6400, threadId: "t1" });
    yield* store.insertWake({
      threadId: "t1",
      threadTitle: "Owner",
      byThreadId: "t1",
      note: "Look again",
      schedule: { kind: "at", spec: at },
      due: at,
      createdAt: at,
      fired: 0,
    });
    yield* store.setSettleRequest("t1", at);
    assert.deepStrictEqual(yield* look("t1"), {
      threadId: "t1",
      sources: [
        { kind: "wake", detail: "1 t4 wake(s)" },
        { kind: "release", detail: "waiting on PR #6400" },
      ],
      exempt: null,
      settling: true,
    });
    const other = yield* look("rm");
    assert.deepStrictEqual(other?.sources, []);
    assert.isFalse(other?.settling);
  }).pipe(Effect.provide(layer));
});

it.effect("finds only the scheduled wakes that will still reach this thread", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const at = "2026-12-01T17:00:00.000Z";
    const later = "2099-01-01T00:00:00.000Z";
    for (const [id, threadId, enabled, nextRunAt] of [
      ["pending", "t1", 1, later],
      ["finished", "t1", 1, null],
      ["switched off", "t1", 0, later],
      ["another thread's", "t2", 1, later],
    ] as const) {
      yield* sql`INSERT INTO scheduled_tasks ${sql.insert({
        task_id: id,
        title: id,
        prompt: "Check it",
        enabled,
        schedule_json: `{"type":"once","runAt":"${nextRunAt ?? at}"}`,
        project_id: "p",
        thread_id: threadId,
        workspace_strategy_json: '{"type":"root"}',
        model_selection_json: '{"instanceId":"codex","model":"gpt-5"}',
        runtime_mode: "full-access",
        interaction_mode: "default",
        created_by: "agent",
        creation_source: "mcp",
        created_at: at,
        updated_at: at,
        next_run_at: nextRunAt,
        last_run_at: null,
        last_run_status: "never",
        last_run_error: null,
        run_count: 0,
      })}`;
    }
    const layer = Layer.mergeAll(
      makeScheduledTaskServiceLayer({ sql }),
      Layer.mock(T4Store.T4Store)({
        wakes: () => Effect.succeed([]),
        openHandoffs: () => Effect.succeed([]),
        releaseQueue: () => Effect.succeed([]),
        releaseWaiters: () => Effect.succeed([]),
        settleRequests: () => Effect.succeed(new Map()),
      }),
      Layer.mock(ThreadManagementService.ThreadManagementService)({
        getThreadShell: (id) => Effect.succeed(shell({ id }) as never),
        getThreadRecords: () => Effect.succeed({ subagents: [] } as never),
      }),
    );
    yield* Effect.gen(function* () {
      assert.deepStrictEqual((yield* look("t1"))?.sources, [{ kind: "wake", detail: "pending" }]);
      // A list that cannot be read counts as no wake.
      yield* sql`DROP TABLE scheduled_tasks`;
      assert.deepStrictEqual((yield* look("t1"))?.sources, []);
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

describe("wakeSourcesOf", () => {
  it("finds nothing for a thread with nothing set", () => {
    const result = wakeSourcesOf(inputs());
    assert.deepStrictEqual(result.sources, []);
    assert.equal(result.exempt, null);
  });

  it("counts this thread's wakes, and only its own watches and debts", () => {
    const result = kinds(
      inputs({
        scheduled: [{ title: "check prod" }],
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

  it("excludes settled checks-only PR watches and their non-awaited monitor tasks (AI-572)", () => {
    // Settled checks-only watch + its passive monitor task: zero wake sources.
    assert.deepStrictEqual(
      wakeSourcesOf(
        inputs({
          shell: shell({
            pullRequests: [
              {
                number: 65,
                snapshot: { state: "open" },
                watch: { startedAt: "x", checksPending: false },
              } as never,
              {
                number: 66,
                snapshot: { state: "open" },
                watch: { startedAt: "x", checksPending: false, until: "checks" },
              } as never,
              {
                number: 67,
                source: "stack-dismissed",
                snapshot: { state: "open" },
                watch: { startedAt: "x", checksPending: true },
              } as never,
            ],
            pendingBackgroundTasks: [
              {
                taskId: "pull-request-watch:github.com/acme/app#65",
                kind: "monitor",
                description: "Watching pull request #65",
              },
            ] as never,
          }),
        }),
      ).sources,
      [],
    );

    // Active watches (pending checks, until merged, merged awaiting read) and awaited/non-PR tasks stay active.
    assert.deepStrictEqual(
      wakeSourcesOf(
        inputs({
          shell: shell({
            pullRequests: [
              {
                number: 70,
                snapshot: { state: "open" },
                watch: { startedAt: "x", checksPending: true },
              } as never,
              {
                number: 71,
                snapshot: { state: "open" },
                watch: { startedAt: "x", checksPending: false, until: "merged" },
              } as never,
              {
                number: 72,
                snapshot: { state: "merged" },
                watch: { startedAt: "x", checksPending: false },
              } as never,
            ],
            pendingBackgroundTasks: [
              {
                taskId: "pull-request-watch:github.com/acme/app#70",
                kind: "monitor",
                description: "Watching pull request #70",
                awaited: true,
              },
              {
                taskId: "monitor-logs",
                kind: "monitor",
                description: "tail deploy logs",
              },
              {
                taskId: "cmd-1",
                kind: "command",
                description: "pytest",
              },
            ] as never,
          }),
        }),
      ).sources,
      [
        { kind: "pr-watch", detail: "#70" },
        { kind: "pr-watch", detail: "#71" },
        { kind: "pr-watch", detail: "#72" },
        { kind: "background", detail: "Watching pull request #70" },
        { kind: "background", detail: "tail deploy logs" },
        { kind: "background", detail: "pytest" },
      ],
    );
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

  it("counts a PR on its way to production, not one queued or shipped (AI-558)", () => {
    assert.deepStrictEqual(
      kinds(
        inputs({
          releases: [
            { ownerThreadId: "t1", pr: 1, state: "staging" },
            { ownerThreadId: "t1", pr: 2, state: "shipped" },
            { ownerThreadId: "t1", pr: 6, state: "queued" },
            { ownerThreadId: "t2", pr: 3, state: "queued" },
            { ownerThreadId: "t1", pr: 5, state: "held" },
          ],
          waitingOn: [{ pr: 4 }],
        }),
      ),
      ["release", "release"],
    );
    // A PR handed back by the release manager stays queued, and the owner owes the RM (incoming
    // handoff): zero wake sources until the owner sets watch_pull_request or hands back again.
    assert.deepStrictEqual(
      wakeSourcesOf(
        inputs({
          releases: [{ ownerThreadId: "t1", pr: 6734, state: "queued" }],
          handoffs: [
            { fromThreadId: "rm", toThreadId: "t1", kind: "handoff", summary: "PR #6734" },
          ],
        }),
      ).sources,
      [],
    );
    // While the owner waits on the RM (outgoing handoff), the handoff itself is the wake source.
    assert.deepStrictEqual(
      kinds(
        inputs({
          releases: [{ ownerThreadId: "t1", pr: 6734, state: "queued" }],
          handoffs: [
            { fromThreadId: "t1", toThreadId: "rm", kind: "handoff", summary: "PR #6734" },
          ],
        }),
      ),
      ["handoff"],
    );
  });

  it("suppresses an owner's release-hold wake source while the release manager has an open handoff to that owner (AI-558)", () => {
    const dependency = {
      id: "hold-7186",
      managerThreadId: "rm",
      blockedBy: { pr: 6201, project: "app" },
      nextAction: "Merge once #6201 ships",
      since: "2026-12-01",
    };
    // When RM holds the ball (no RM -> owner handoff), the owner has a release wake source.
    assert.deepStrictEqual(
      wakeSourcesOf(
        inputs({
          releases: [{ ownerThreadId: "t1", pr: 7186, state: "held", dependency }],
        }),
      ).sources,
      [{ kind: "release", detail: "PR #7186 held" }],
    );
    // When RM hands the held PR back to the owner to act, the hold does not mask missing watches.
    assert.deepStrictEqual(
      wakeSourcesOf(
        inputs({
          releases: [{ ownerThreadId: "t1", pr: 7186, state: "held", dependency }],
          handoffs: [
            { fromThreadId: "rm", toThreadId: "t1", kind: "handoff", summary: "PR #7186" },
          ],
        }),
      ).sources,
      [],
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
