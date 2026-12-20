// @effect-diagnostics processEnvInEffect:off -- t4 account tests swap the container's Claude account env.
// @effect-diagnostics nodeBuiltinImport:off - the test writes Claude account files in a temp folder.
import * as Scheduler from "../scheduling/Scheduler.ts";
import { cronRetryAt } from "../t4/scheduleRetry.ts";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeUtil from "node:util";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  ProjectId,
  ProviderInstanceId,
  ScheduledTaskError,
  ScheduledTaskId,
  type ScheduledTaskUpsertInput,
  SecretRef,
  ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Option from "effect/Option";
import * as SqlClient from "effect/sql/SqlClient";

import * as Fiber from "effect/Fiber";
import * as Stream from "effect/Stream";
import * as Deferred from "effect/Deferred";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";

import * as ThreadLaunchService from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ScheduledTaskService from "./ScheduledTaskService.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import { resetClaudeAccountState } from "../t4/claudeAccounts.ts";
import { resetCodexAccountState } from "../t4/codexAccounts.ts";

const isScheduledTaskError = Schema.is(ScheduledTaskError);

const threadShell = (
  projectId: ProjectId,
  state: { archivedAt?: string | null; deletedAt?: string | null } = {},
) => ({ projectId, archivedAt: null, deletedAt: null, ...state }) as never;

const insertRow = (
  sql: SqlClient.SqlClient,
  row: {
    id: string | null;
    next: string | null;
    enabled: number;
    status: string;
    scheduleJson?: string;
    prompt?: string;
    modelJson?: string;
  },
  now: string,
) =>
  sql`INSERT INTO scheduled_tasks ${sql.insert({
    task_id: row.id,
    title: "task",
    prompt: row.prompt ?? "Run task",
    enabled: row.enabled,
    schedule_json: row.scheduleJson ?? '{"type":"interval","everyMs":60000}',
    project_id: "project:test",
    thread_id: null,
    workspace_strategy_json: '{"type":"root"}',
    model_selection_json: row.modelJson ?? '{"instanceId":"codex","model":"gpt-5"}',
    runtime_mode: "full-access",
    interaction_mode: "default",
    created_by: "user",
    creation_source: "web",
    created_at: now,
    updated_at: now,
    next_run_at: row.next,
    last_run_at: null,
    last_run_status: row.status,
    last_run_error: null,
    run_count: 0,
  })}`;

it.effect("loads only due tasks and skips corrupt due rows without decoding settled tasks", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const now = "2026-09-09T12:00:00.000Z";
    const secret = "PROMPT-SECRET-DO-NOT-LOG";
    const credential = "CREDENTIAL-SECRET-DO-NOT-LOG";
    for (const row of [
      { id: "due-now", next: now, enabled: 1, status: "never" },
      { id: "", next: now, enabled: 1, status: "never" },
      { id: "   ", next: now, enabled: 1, status: "never" },
      { id: null, next: now, enabled: 1, status: "never" },
      {
        id: "due-earlier",
        next: "2026-09-09T11:00:00.000Z",
        enabled: 1,
        status: "failed",
      },
      { id: "due-bad-date", next: "", enabled: 1, status: "never" },
      {
        id: "due-corrupt",
        next: now,
        enabled: 1,
        status: "never",
        scheduleJson: "broken",
      },
      {
        id: "due-cred",
        next: now,
        enabled: 1,
        status: "never",
        scheduleJson: `{"type":"interval","everyMs":"${credential}"}`,
      },
      { id: "disabled", next: now, enabled: 0, status: "never", scheduleJson: "broken" },
      {
        id: "future",
        next: "2026-09-09T12:00:00.001Z",
        enabled: 1,
        status: "never",
        scheduleJson: "broken",
      },
      {
        id: "unscheduled",
        next: null,
        enabled: 1,
        status: "never",
        scheduleJson: "broken",
      },
      { id: "running", next: now, enabled: 1, status: "running", scheduleJson: "broken" },
    ]) {
      yield* insertRow(sql, { ...row, prompt: secret }, now);
    }
    const warnings: unknown[] = [];
    const tasks = yield* ScheduledTaskService.listDueTasks(DateTime.makeUnsafe(now)).pipe(
      Effect.provide(
        Logger.layer([
          Logger.make(({ message }) => {
            warnings.push(message);
          }),
        ]),
      ),
    );
    assert.deepEqual(
      tasks.map((task) => task.id),
      ["due-earlier", "due-now"],
    );
    assert.equal(warnings.length, 6);
    const annotations = warnings.map(
      (warning) => (warning as ReadonlyArray<unknown>)[1] as Record<string, unknown>,
    );
    assert.deepEqual(
      annotations.map((annotation) => annotation.taskId),
      ["due-bad-date", null, "", "   ", "due-corrupt", "due-cred"],
    );
    const causes = annotations.map((annotation) => annotation.cause);
    assert.deepEqual(
      causes.map((cause) => (isScheduledTaskError(cause) ? cause.taskId : undefined)),
      [undefined, undefined, undefined, undefined, "due-corrupt", "due-cred"],
    );
    for (const cause of causes) {
      if (cause !== undefined) assert.isTrue(isScheduledTaskError(cause));
    }
    const rendered = NodeUtil.inspect(annotations, { depth: null });
    assert.isFalse(rendered.includes(secret));
    assert.isFalse(rendered.includes(credential));
    const running = yield* sql<{
      last_run_status: string;
    }>`SELECT last_run_status FROM scheduled_tasks WHERE task_id = 'running'`;
    assert.equal(running[0]?.last_run_status, "running");
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect(
  "releases interrupted runs on startup and still executes due tasks, skipping corrupt rows",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const now = "2026-09-09T12:00:00.000Z";
      const hugeInterval = '{"type":"interval","everyMs":9000000000000000}';
      for (const row of [
        { id: "stuck-valid", next: now, status: "running" },
        { id: "stuck-corrupt", next: now, status: "running", scheduleJson: "broken" },
        { id: "stuck-huge", next: now, status: "running", scheduleJson: hugeInterval },
        { id: null, next: now, status: "running" },
        { id: "due-bad-date", next: "", status: "never" },
        { id: "due-healthy", next: now, status: "never" },
        { id: "due-huge", next: now, status: "never", scheduleJson: hugeInterval },
        { id: "due-second", next: now, status: "never" },
        { id: "due-third", next: now, status: "never" },
      ]) {
        yield* insertRow(sql, { ...row, enabled: 1 }, now);
      }

      yield* TestClock.setTime(Date.parse(now) + 1_000);
      const dispatched = yield* Ref.make(0);
      const lastDispatched = yield* Deferred.make<void>();
      const releaseLast = yield* Deferred.make<void>();
      yield* Effect.scoped(
        Effect.gen(function* () {
          yield* Layer.build(
            Layer.provideMerge(
              ScheduledTaskService.layer,
              Layer.mergeAll(
                ManagedPolicy.layerTest(),
                Layer.mock(ThreadLaunchService.ThreadLaunchService)({
                  launch: () =>
                    Ref.updateAndGet(dispatched, (n) => n + 1).pipe(
                      Effect.andThen((n) =>
                        n === 4
                          ? Deferred.succeed(lastDispatched, undefined).pipe(
                              Effect.andThen(Deferred.await(releaseLast)),
                            )
                          : Effect.void,
                      ),
                      Effect.andThen(Effect.die(new Error("test launch failure"))),
                    ),
                }),
                Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
                  namedProjectsRoot: "/projects",
                  isScratchProject: () => Effect.succeed(false),
                }),
                Layer.mock(ThreadManagementService.ThreadManagementService)({}),
                Layer.mock(SecretRequests.SecretRequests)({}),
                NodeCrypto.layer,
                Scheduler.layer,
              ),
            ),
          );
          // The poll delays before its first pass; advance the frozen clock once.
          yield* TestClock.adjust("6 seconds");
          yield* Deferred.await(lastDispatched);
          const inflight = yield* sql<{
            last_run_status: string;
          }>`SELECT last_run_status FROM scheduled_tasks WHERE task_id = 'due-third'`;
          assert.equal(inflight[0]?.last_run_status, "running");
          yield* Deferred.succeed(releaseLast, undefined);
        }),
      );

      const rows = yield* sql<{
        task_id: string | null;
        last_run_status: string;
        last_run_error: string | null;
        next_run_at: string | null;
        run_count: number;
      }>`SELECT task_id, last_run_status, last_run_error, next_run_at, run_count
       FROM scheduled_tasks ORDER BY task_id`;
      const byId = new Map(rows.map((row) => [row.task_id, row]));
      assert.equal(rows.length, 9);
      assert.equal(byId.get("stuck-valid")?.last_run_status, "failed");
      assert.isNotNull(byId.get("stuck-valid")?.next_run_at);
      assert.equal(byId.get("stuck-corrupt")?.last_run_status, "failed");
      assert.equal(byId.get(null)?.last_run_status, "failed");
      const stuckHuge = byId.get("stuck-huge");
      assert.equal(stuckHuge?.last_run_status, "failed");
      assert.isNull(stuckHuge?.next_run_at);
      for (const id of ["stuck-valid", "stuck-corrupt", "stuck-huge", null]) {
        const row = byId.get(id);
        assert.equal(row?.last_run_error, "Run was interrupted by a server restart.");
        assert.equal(row?.run_count, 1);
      }
      for (const id of ["due-healthy", "due-huge", "due-second"]) {
        const row = byId.get(id);
        assert.equal(row?.last_run_status, "failed");
        assert.isTrue(row?.last_run_error?.includes("test launch failure") === true);
        assert.equal(row?.run_count, 1);
      }
      assert.isNull(byId.get("due-huge")?.next_run_at);
      assert.equal(byId.get("due-bad-date")?.last_run_status, "never");
      assert.equal(byId.get("due-bad-date")?.run_count, 0);
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

const restartAfterInterruptedOnceRun = (accepted: boolean) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const runAt = "2026-09-09T12:00:00.000Z";
    const startedAt = "2026-09-09T12:00:01.000Z";
    yield* insertRow(
      sql,
      {
        id: "once-interrupted",
        next: runAt,
        enabled: 1,
        status: "running",
        scheduleJson: `{"type":"once","runAt":"${runAt}"}`,
      },
      runAt,
    );
    yield* sql`UPDATE scheduled_tasks SET last_run_at = ${startedAt} WHERE task_id = 'once-interrupted'`;
    if (accepted) {
      yield* sql`
        INSERT INTO orchestration_command_receipts
          (command_id, aggregate_kind, aggregate_id, command_type, accepted_at, result_sequence, status, error)
        VALUES (${`scheduled-task:once-interrupted:${Date.parse(startedAt)}:scheduled`}, 'thread',
          'thread:once', 'thread.launch', ${startedAt}, 1, 'accepted', NULL)
      `;
    }

    yield* TestClock.setTime(Date.parse(startedAt) + 60_000);
    const launches = yield* Ref.make<ReadonlyArray<string>>([]);
    yield* Effect.scoped(
      Effect.gen(function* () {
        yield* Layer.build(
          Layer.provideMerge(
            ScheduledTaskService.layer,
            Layer.mergeAll(
              ManagedPolicy.layerTest(),
              Layer.mock(ThreadLaunchService.ThreadLaunchService)({
                launch: (input) =>
                  Ref.update(launches, (all) => [...all, input.initialMessage?.text ?? ""]).pipe(
                    Effect.as({
                      threadId: ThreadId.make("thread:once"),
                      resumed: false,
                    } as never),
                  ),
              }),
              Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
                namedProjectsRoot: "/projects",
                isScratchProject: () => Effect.succeed(false),
              }),
              Layer.mock(ThreadManagementService.ThreadManagementService)({}),
              Layer.mock(SecretRequests.SecretRequests)({}),
              NodeCrypto.layer,
              Scheduler.layer,
            ),
          ),
        );
        yield* TestClock.adjust("6 seconds");
      }),
    );

    const [row] = yield* sql<{
      last_run_status: string;
      next_run_at: string | null;
    }>`SELECT last_run_status, next_run_at FROM scheduled_tasks WHERE task_id = 'once-interrupted'`;
    return { launches: yield* Ref.get(launches), row };
  }).pipe(Effect.provide(SqlitePersistence.layerMemory));

it.effect("a one-time run a restart interrupted before dispatch still sends its prompt", () =>
  Effect.gen(function* () {
    const { launches, row } = yield* restartAfterInterruptedOnceRun(false);
    assert.deepEqual(launches, ["Run task"]);
    assert.notEqual(row?.last_run_status, "failed");
  }),
);

it.effect("a one-time run a restart interrupted after dispatch is not sent again", () =>
  Effect.gen(function* () {
    const { launches, row } = yield* restartAfterInterruptedOnceRun(true);
    assert.deepEqual(launches, []);
    assert.equal(row?.next_run_at, null);
  }),
);

const restartAfterInterruptedFixedTimeRun = (options: {
  readonly accepted: boolean;
  readonly slotAlreadyCompleted?: boolean;
}) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const at = (hour: number, minute: number, day: number, second = 0) =>
      DateTime.makeZonedUnsafe(
        { year: 2026, month: 9, day, hour, minute, second, millisecond: 0 },
        { timeZone: DateTime.zoneMakeLocal(), adjustForTimeZone: true },
      );
    const slot = at(9, 0, 9);
    const nextSlot = at(9, 0, 10);
    const startedAt = options.slotAlreadyCompleted ? at(9, 2, 9) : at(9, 0, 9, 1);
    const slotIso = DateTime.formatIso(DateTime.toUtc(slot));
    const nextSlotIso = DateTime.formatIso(DateTime.toUtc(nextSlot));
    const startedAtIso = DateTime.formatIso(DateTime.toUtc(startedAt));
    const initialRunCount = options.slotAlreadyCompleted ? 1 : 0;
    yield* insertRow(
      sql,
      {
        id: "fixed-interrupted",
        next: options.slotAlreadyCompleted ? nextSlotIso : slotIso,
        enabled: 1,
        status: "running",
        scheduleJson: '{"type":"fixed_time","timeOfDay":"09:00"}',
      },
      slotIso,
    );
    yield* sql`
      UPDATE scheduled_tasks
      SET last_run_at = ${startedAtIso}, run_count = ${initialRunCount}
      WHERE task_id = 'fixed-interrupted'
    `;
    if (options.accepted) {
      yield* sql`
        INSERT INTO orchestration_command_receipts
          (command_id, aggregate_kind, aggregate_id, command_type, accepted_at, result_sequence, status, error)
        VALUES (${`scheduled-task:fixed-interrupted:${DateTime.toEpochMillis(startedAt)}:scheduled`}, 'thread',
          'thread:fixed', 'thread.launch', ${startedAtIso}, 1, 'accepted', NULL)
      `;
    }

    yield* TestClock.setTime(DateTime.toEpochMillis(startedAt) + 60_000);
    const launches = yield* Ref.make<ReadonlyArray<string>>([]);
    yield* Effect.scoped(
      Effect.gen(function* () {
        yield* Layer.build(
          Layer.provideMerge(
            ScheduledTaskService.layer,
            Layer.mergeAll(
              ManagedPolicy.layerTest(),
              Layer.mock(ThreadLaunchService.ThreadLaunchService)({
                launch: (input) =>
                  Ref.update(launches, (all) => [...all, input.initialMessage?.text ?? ""]).pipe(
                    Effect.as({
                      threadId: ThreadId.make("thread:fixed"),
                      resumed: false,
                    } as never),
                  ),
              }),
              Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
                namedProjectsRoot: "/projects",
                isScratchProject: () => Effect.succeed(false),
              }),
              Layer.mock(ThreadManagementService.ThreadManagementService)({}),
              Layer.mock(SecretRequests.SecretRequests)({}),
              NodeCrypto.layer,
              Scheduler.layer,
            ),
          ),
        );
        yield* TestClock.adjust("6 seconds");
      }),
    );

    const [row] = yield* sql<{
      last_run_status: string;
      next_run_at: string | null;
      run_count: number;
    }>`SELECT last_run_status, next_run_at, run_count FROM scheduled_tasks WHERE task_id = 'fixed-interrupted'`;
    return { launches: yield* Ref.get(launches), row, nextSlotIso };
  }).pipe(Effect.provide(SqlitePersistence.layerMemory));

it.effect(
  "a fixed-time run a restart interrupted before dispatch still sends its prompt within the grace period",
  () =>
    Effect.gen(function* () {
      const { launches, row, nextSlotIso } = yield* restartAfterInterruptedFixedTimeRun({
        accepted: false,
      });
      assert.deepEqual(launches, ["Run task"]);
      assert.equal(row?.last_run_status, "succeeded");
      assert.equal(row?.next_run_at, nextSlotIso);
      assert.equal(row?.run_count, 1);
    }),
);

it.effect("a fixed-time run a restart interrupted after dispatch is not sent again", () =>
  Effect.gen(function* () {
    const { launches, row, nextSlotIso } = yield* restartAfterInterruptedFixedTimeRun({
      accepted: true,
    });
    assert.deepEqual(launches, []);
    assert.equal(row?.last_run_status, "failed");
    assert.equal(row?.next_run_at, nextSlotIso);
    assert.equal(row?.run_count, 1);
  }),
);

it.effect(
  "a fixed-time manual run interrupted before dispatch does not re-fire an already-completed slot",
  () =>
    Effect.gen(function* () {
      const { launches, row, nextSlotIso } = yield* restartAfterInterruptedFixedTimeRun({
        accepted: false,
        slotAlreadyCompleted: true,
      });
      assert.deepEqual(launches, []);
      assert.equal(row?.last_run_status, "failed");
      assert.equal(row?.next_run_at, nextSlotIso);
      assert.equal(row?.run_count, 2);
    }),
);

it.effect("thread cleanup notifies subscribers and a finishing run cannot recreate the task", () =>
  Effect.gen(function* () {
    const started = yield* Deferred.make<void>();
    const release = yield* Deferred.make<void>();
    const subscribed = yield* Deferred.make<void>();
    const running = yield* Deferred.make<void>();
    const removed = yield* Deferred.make<void>();
    const layer = ScheduledTaskService.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          ManagedPolicy.layerTest(),
          Layer.mock(ThreadLaunchService.ThreadLaunchService)({}),
          Layer.mock(ThreadManagementService.ThreadManagementService)({
            sendToThread: () =>
              Deferred.succeed(started, undefined).pipe(
                Effect.andThen(Deferred.await(release)),
                Effect.andThen(Effect.die("test dispatch failure")),
              ),
            getThreadShell: () => Effect.succeed(threadShell(ProjectId.make("project:test"))),
          }),
          Layer.mock(SecretRequests.SecretRequests)({}),
          Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
            namedProjectsRoot: "/projects",
            isScratchProject: () => Effect.succeed(false),
          }),
          NodeCrypto.layer,
          Scheduler.layer,
        ),
      ),
    );
    yield* Effect.gen(function* () {
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const threadId = ThreadId.make("thread:deleted-during-run");
      const { task } = yield* service.upsert({
        id: ScheduledTaskId.make("task:deleted-during-run"),
        title: "Check orchestration",
        prompt: "Check progress",
        enabled: true,
        schedule: { type: "interval", everyMs: 60_000 },
        projectId: ProjectId.make("project:test"),
        threadId,
        workspaceStrategy: { type: "root" },
        modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
        runtimeMode: "full-access",
        interactionMode: "default",
      });
      yield* service.subscribeList().pipe(
        Stream.runForEach(({ tasks }) => {
          const current = tasks.find((candidate) => candidate.id === task.id);
          if (current === undefined) return Deferred.succeed(removed, undefined);
          return current.lastRunStatus === "running"
            ? Deferred.succeed(running, undefined)
            : Deferred.succeed(subscribed, undefined);
        }),
        Effect.forkChild,
      );
      yield* Deferred.await(subscribed);
      const run = yield* service.runNow({ id: task.id }).pipe(Effect.forkChild);
      yield* Deferred.await(started);
      yield* Deferred.await(running);
      const refused = yield* service.runNow({ id: task.id }).pipe(Effect.flip);
      assert.equal(refused.message, "Schedule task is already running.");
      yield* service.deleteForThread(threadId);
      yield* Deferred.await(removed);
      yield* Deferred.succeed(release, undefined);
      yield* Fiber.join(run);
      assert.lengthOf((yield* service.list()).tasks, 0);
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect.each([
  { status: "failed", error: "Weekly usage limit reached", heldWarning: false },
  { status: "interrupted", error: "The run was stopped.", heldWarning: false },
  { status: "completed", error: null, heldWarning: true },
] as const)("an accepted run that ends $status (held: $heldWarning) records it", (outcome) =>
  Effect.gen(function* () {
    const projectId = ProjectId.make("project:test");
    const ended = yield* Deferred.make<void>();
    const sent = yield* Ref.make("");
    const run = { id: "run:2", status: outcome.status, rootNodeId: "node:root" };
    const layer = ScheduledTaskService.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          ManagedPolicy.layerTest(),
          Layer.mock(ThreadLaunchService.ThreadLaunchService)({}),
          Layer.mock(ThreadManagementService.ThreadManagementService)({
            sendToThread: (input) => Ref.set(sent, input.messageId).pipe(Effect.as({} as never)),
            getThreadShell: () => Effect.succeed(threadShell(projectId)),
            getProjectThreadRecords: () =>
              Effect.map(
                Ref.get(sent),
                (userMessageId) =>
                  ({
                    runs: [{ ...run, userMessageId }],
                    messages: [
                      {
                        id: userMessageId,
                        runId: "messageRunId" in outcome ? outcome.messageRunId : "run:2",
                      },
                    ],
                    turnItems: [
                      {
                        type: "error",
                        status: "failed",
                        runId: "run:2",
                        nodeId: "node:root",
                        failure: { message: "Weekly usage limit reached" },
                      },
                    ],
                  }) as never,
              ),
            waitForThread: (input) =>
              Deferred.await(ended).pipe(
                Effect.as({
                  threadId: input.threadId,
                  run: { ...run, id: input.runId, userMessageId: "" },
                  timedOut: false,
                } as never),
              ),
          }),
          Layer.mock(SecretRequests.SecretRequests)({}),
          Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
            namedProjectsRoot: "/projects",
            isScratchProject: () => Effect.succeed(false),
          }),
          NodeCrypto.layer,
          Scheduler.layer,
        ),
      ),
    );
    yield* Effect.gen(function* () {
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const { task } = yield* service.upsert({
        id: ScheduledTaskId.make("task:quota"),
        title: "Quota bookkeeping",
        prompt: "Update the notes",
        enabled: true,
        schedule: { type: "interval", everyMs: 60_000 },
        projectId,
        threadId: ThreadId.make("thread:quota"),
        workspaceStrategy: { type: "root" },
        modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
        runtimeMode: "full-access",
        interactionMode: "default",
      });
      yield* service.runNow({ id: task.id });
      if (outcome.heldWarning) {
        const sql = yield* SqlClient.SqlClient;
        yield* sql`UPDATE scheduled_tasks SET last_run_status = 'failed',
          last_run_error = 'A previous occurrence is held in the thread queue. Resume or remove it to run this task again.'
          WHERE task_id = ${task.id}`;
      }
      const failed = yield* service.subscribeList().pipe(
        Stream.map(({ tasks }) => tasks.find((candidate) => candidate.id === task.id)),
        Stream.filter((current) => current?.lastRunError === outcome.error),
        Stream.runHead,
        Effect.forkChild,
      );
      yield* Deferred.succeed(ended, undefined);
      const recorded = Option.getOrUndefined(yield* Fiber.join(failed));
      assert.equal(recorded?.lastRunError, outcome.error);
      assert.equal(recorded?.runCount, 1);
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect(
  "only a completed automatic resume of the last occurrence clears its failure (AI-547)",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const started = "2026-12-19T15:00:02.978Z";
      const next = "2026-12-20T15:00:00.000Z";
      for (const id of ["task:triage", "task:other"]) {
        yield* insertRow(
          sql,
          {
            id,
            next,
            enabled: 1,
            status: "failed",
            scheduleJson: '{"type":"cron","expression":"0 7 * * *"}',
          },
          started,
        );
        yield* sql`UPDATE scheduled_tasks
          SET last_run_at = ${started}, last_run_error = 'Quota', run_count = 2
          WHERE task_id = ${id}`;
      }
      for (const [task, thread, at] of [
        ["triage", "yesterday", "2026-12-18T15:00:01.170Z"],
        ["triage", "today", started],
        ["other", "separate", started],
      ] as const) {
        const message = `scheduled-task-message:task:${task}:${Date.parse(at)}:scheduled`;
        yield* sql`INSERT INTO orchestration_v2_projection_messages
          (message_id, thread_id, run_id, role, streaming, created_at, updated_at, payload_json)
          VALUES (${message}, ${thread}, ${thread}, 'user', 0, ${at}, ${at}, '{}')`;
        yield* sql`INSERT INTO orchestration_v2_projection_runs
          (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
          VALUES (${thread}, ${thread}, 1, 'antigravity', 'failed', ${at}, ${JSON.stringify({ userMessageId: message })})`;
      }
      yield* sql`INSERT INTO orchestration_v2_projection_runs
        (run_id, thread_id, ordinal, provider, status, requested_at, payload_json) VALUES
        ('old', 'yesterday', 2, 'antigravity', 'completed', ${started}, '{"usageLimitContinuationOfRunId":"yesterday"}'),
        ('again', 'today', 2, 'antigravity', 'failed', ${started}, '{"usageLimitContinuationOfRunId":"today"}'),
        ('manual', 'separate', 2, 'antigravity', 'completed', ${started}, '{}')`;
      const before = (yield* service.list()).tasks;
      const failed = before.find((task) => task.id === "task:triage");
      const other = before.find((task) => task.id === "task:other");
      assert.isDefined(failed);
      assert.isDefined(other);
      assert.equal(failed.lastRunStatus, "failed");
      assert.equal(failed.lastRunError, "Quota");
      assert.equal(other.lastRunStatus, "failed");
      yield* sql`INSERT INTO orchestration_v2_projection_runs
        (run_id, thread_id, ordinal, provider, status, requested_at, payload_json) VALUES
        ('resumed', 'today', 3, 'antigravity', 'completed', ${started}, '{"usageLimitContinuationOfRunId":"again"}')`;
      const after = (yield* service.list()).tasks;
      assert.deepEqual(
        after.find((task) => task.id === failed.id),
        {
          ...failed,
          lastRunStatus: "succeeded",
          lastRunError: null,
        },
      );
      assert.deepEqual(
        after.find((task) => task.id === other.id),
        other,
      );
    }).pipe(
      Effect.provide(
        ScheduledTaskService.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              ManagedPolicy.layerTest(),
              Layer.mock(ThreadLaunchService.ThreadLaunchService)({}),
              Layer.mock(ThreadManagementService.ThreadManagementService)({}),
              Layer.mock(SecretRequests.SecretRequests)({}),
              Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
                namedProjectsRoot: "/projects",
              }),
              NodeCrypto.layer,
              Scheduler.layer,
            ),
          ),
          Layer.provideMerge(SqlitePersistence.layerMemory),
        ),
      ),
    ),
);

it.effect("a one-time task is removed once its turn completes", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(Date.parse("2026-11-01T07:00:00.000Z"));
    const projectId = ProjectId.make("project:test");
    const ended = yield* Deferred.make<void>();
    const sent = yield* Ref.make("");
    const run = { id: "run:1", status: "completed", rootNodeId: "node:root" };
    const layer = ScheduledTaskService.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          ManagedPolicy.layerTest(),
          Layer.mock(ThreadLaunchService.ThreadLaunchService)({}),
          Layer.mock(ThreadManagementService.ThreadManagementService)({
            sendToThread: (input) => Ref.set(sent, input.messageId).pipe(Effect.as({} as never)),
            getThreadShell: () => Effect.succeed(threadShell(projectId)),
            getProjectThreadRecords: () =>
              Effect.map(
                Ref.get(sent),
                (userMessageId) => ({ runs: [{ ...run, userMessageId }] }) as never,
              ),
            waitForThread: (input) =>
              Deferred.await(ended).pipe(
                Effect.as({ threadId: input.threadId, run, timedOut: false } as never),
              ),
          }),
          Layer.mock(SecretRequests.SecretRequests)({}),
          Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
            namedProjectsRoot: "/projects",
            isScratchProject: () => Effect.succeed(false),
          }),
          NodeCrypto.layer,
          Scheduler.layer,
        ),
      ),
    );
    yield* Effect.gen(function* () {
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const { task } = yield* service.upsert({
        id: ScheduledTaskId.make("task:once"),
        title: "Release notes",
        prompt: "Draft the release notes",
        enabled: true,
        schedule: { type: "once", runAt: "2026-11-01T07:01:00.000Z" },
        projectId,
        threadId: ThreadId.make("thread:once"),
        workspaceStrategy: { type: "root" },
        modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
        runtimeMode: "full-access",
        interactionMode: "default",
      });
      const dispatched = service.subscribeList().pipe(
        Stream.map(({ tasks }) => tasks.find((candidate) => candidate.id === task.id)),
        Stream.filter((current) => current?.lastRunStatus === "succeeded"),
        Stream.runHead,
      );
      const removed = service.subscribeList().pipe(
        Stream.filter(({ tasks }) => tasks.every((candidate) => candidate.id !== task.id)),
        Stream.runHead,
      );
      const recorded = yield* Effect.forkChild(dispatched);
      const gone = yield* Effect.forkChild(removed);
      yield* TestClock.adjust("2 minutes");
      // The dispatch alone keeps it: the turn can still fail.
      assert.isNull(Option.getOrThrow(yield* Fiber.join(recorded))?.nextRunAt);
      yield* Deferred.succeed(ended, undefined);
      yield* Fiber.join(gone);
      assert.lengthOf((yield* service.list()).tasks, 0);
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect.each([
  { status: "cancelled", failureClass: undefined, error: "The run was cancelled.", retry: true },
  {
    status: "failed",
    failureClass: "usage_limit",
    error: "Weekly usage limit reached",
    retry: true,
  },
  { status: "failed", failureClass: "unknown", error: "Provider failed", retry: false },
] as const)("a one-time task records $error and retries only eligible failures", (outcome) =>
  Effect.gen(function* () {
    yield* TestClock.setTime(Date.parse("2026-11-01T07:00:00.000Z"));
    const projectId = ProjectId.make("project:test");
    const ended = yield* Deferred.make<void>();
    const sent = yield* Ref.make<ReadonlyArray<string>>([]);
    const run = { id: "run:1", status: outcome.status, rootNodeId: "node:root" };
    const layer = ScheduledTaskService.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          ManagedPolicy.layerTest(),
          Layer.mock(ThreadLaunchService.ThreadLaunchService)({}),
          Layer.mock(ThreadManagementService.ThreadManagementService)({
            sendToThread: (input) =>
              Ref.update(sent, (all) => [...all, input.messageId]).pipe(Effect.as({} as never)),
            getThreadShell: () => Effect.succeed(threadShell(projectId)),
            getProjectThreadRecords: () =>
              Effect.map(Ref.get(sent), (all) => {
                const userMessageId = all.at(-1) ?? "";
                return {
                  runs: [{ ...run, userMessageId }],
                  messages: [{ id: userMessageId, runId: run.id }],
                  turnItems:
                    outcome.failureClass === undefined
                      ? []
                      : [
                          {
                            type: "error",
                            status: "failed",
                            runId: run.id,
                            nodeId: run.rootNodeId,
                            failure: { class: outcome.failureClass, message: outcome.error },
                          },
                        ],
                } as never;
              }),
            waitForThread: (input) =>
              Deferred.await(ended).pipe(
                Effect.as({ threadId: input.threadId, run, timedOut: false } as never),
              ),
          }),
          Layer.mock(SecretRequests.SecretRequests)({}),
          Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
            namedProjectsRoot: "/projects",
            isScratchProject: () => Effect.succeed(false),
          }),
          NodeCrypto.layer,
          Scheduler.layer,
        ),
      ),
    );
    yield* Effect.gen(function* () {
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const { task } = yield* service.upsert({
        id: ScheduledTaskId.make("task:once-cancelled"),
        title: "Verify in production",
        prompt: "Check the deploy",
        enabled: true,
        schedule: { type: "once", runAt: "2026-11-01T07:01:00.000Z" },
        projectId,
        threadId: ThreadId.make("thread:once"),
        workspaceStrategy: { type: "root" },
        modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
        runtimeMode: "full-access",
        interactionMode: "default",
      });
      const retried = service.subscribeList().pipe(
        Stream.map(({ tasks }) => tasks.find((candidate) => candidate.id === task.id)),
        Stream.filter((current) => current?.lastRunStatus === "failed"),
        Stream.runHead,
      );
      const recorded = yield* Effect.forkChild(retried);
      yield* TestClock.adjust("2 minutes");
      assert.lengthOf(yield* Ref.get(sent), 1);
      yield* Deferred.succeed(ended, undefined);
      const due = Option.getOrThrow(yield* Fiber.join(recorded));
      assert.equal(due?.lastRunError, outcome.error);
      assert.equal(due?.nextRunAt, outcome.retry ? "2026-11-01T07:04:00.000Z" : null);
      assert.equal(due?.runCount, 1);
      yield* TestClock.adjust("3 minutes");
      assert.lengthOf(yield* Ref.get(sent), outcome.retry ? 2 : 1);
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it("cronRetryAt enforces enabled, attempt cap, valid nextRunAt, and strict < boundary (AI-232)", () => {
  const base = Date.parse("2026-11-15T07:00:00.000Z");
  const task = {
    enabled: true,
    schedule: { type: "cron" },
    nextRunAt: "2026-11-15T08:00:00.000Z",
  };
  assert.equal(cronRetryAt(task, 0, base), "2026-11-15T07:02:00.000Z");
  assert.equal(cronRetryAt(task, 1, base), "2026-11-15T07:05:00.000Z");
  assert.equal(cronRetryAt(task, 2, base), "2026-11-15T07:10:00.000Z");
  assert.isNull(cronRetryAt(task, 3, base));
  assert.isNull(cronRetryAt({ ...task, enabled: false }, 0, base));
  assert.isNull(cronRetryAt({ ...task, nextRunAt: null }, 0, base));
  assert.isNull(cronRetryAt({ ...task, schedule: { type: "once" } }, 0, base));
  // Exact collision with the next regular cron occurrence is rejected.
  assert.isNull(cronRetryAt({ ...task, nextRunAt: "2026-11-15T07:02:00.000Z" }, 0, base));
});

it.effect.each([
  { status: "cancelled", failureClass: undefined, error: "The run was cancelled.", retry: true },
  {
    status: "failed",
    failureClass: "usage_limit",
    error: "Weekly usage limit reached",
    retry: true,
  },
  { status: "failed", failureClass: "unknown", error: "Provider failed", retry: false },
  // AI-539: a limit still on at the retry would only open another thread beside the stopped one.
  {
    status: "failed",
    failureClass: "usage_limit",
    error: "You have reached your Antigravity quota for this period.",
    resetAt: "2026-11-17T13:55:00.000Z",
    retry: false,
  },
  {
    status: "failed",
    failureClass: "usage_limit",
    error: "Rate limit resets in a minute",
    resetAt: "2026-11-15T07:01:00.000Z",
    retry: true,
  },
] as const)(
  "a recurring cron task retries $error with bounded backoff and cap without crossing next tick (AI-232)",
  (outcome) =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-11-15T06:59:55.000Z"));
      const projectId = ProjectId.make("project:test");
      const sent = yield* Ref.make<ReadonlyArray<string>>([]);
      const gates = yield* Ref.make<ReadonlyArray<Deferred.Deferred<void>>>([]);
      const outcomes = yield* Ref.make<
        ReadonlyArray<{
          readonly status: "completed" | "cancelled" | "failed";
          readonly failureClass?: string | undefined;
          readonly error?: string | undefined;
          readonly resetAt?: string | undefined;
        }>
      >([outcome, outcome, outcome, outcome, { status: "completed" }, outcome]);
      const layer = ScheduledTaskService.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            ManagedPolicy.layerTest(),
            Layer.mock(ThreadLaunchService.ThreadLaunchService)({}),
            Layer.mock(ThreadManagementService.ThreadManagementService)({
              sendToThread: (input) =>
                Effect.gen(function* () {
                  const gate = yield* Deferred.make<void>();
                  yield* Ref.update(sent, (all) => [...all, input.messageId]);
                  yield* Ref.update(gates, (all) => [...all, gate]);
                  return {} as never;
                }),
              getThreadShell: () => Effect.succeed(threadShell(projectId)),
              getThreadRecords: () =>
                Effect.succeed({ runs: [], messages: [], providerThreads: [] } as never),
              getProjectThreadRecords: (_thread, _fields, filter) =>
                Effect.gen(function* () {
                  const all = yield* Ref.get(sent);
                  const queue = yield* Ref.get(outcomes);
                  const targetMsg = filter?.scheduledRunMessageId ?? filter?.messageIds?.[0];
                  const index = Math.max(0, targetMsg ? all.indexOf(targetMsg) : all.length - 1);
                  const current = queue[index] ?? outcome;
                  const runId = `run:${index + 1}`;
                  const userMessageId = all[index] ?? "";
                  return {
                    runs: [
                      { id: runId, status: current.status, rootNodeId: "node:root", userMessageId },
                    ],
                    messages: [{ id: userMessageId, runId }],
                    turnItems:
                      current.failureClass === undefined
                        ? []
                        : [
                            {
                              type: "error",
                              status: "failed",
                              runId,
                              nodeId: "node:root",
                              failure: {
                                class: current.failureClass,
                                message: current.error,
                                ...(current.resetAt === undefined
                                  ? {}
                                  : { resetAt: current.resetAt }),
                              },
                            },
                          ],
                  } as never;
                }),
              waitForThread: (input) =>
                Effect.gen(function* () {
                  const index = Math.max(0, Number(String(input.runId).split(":")[1] ?? "1") - 1);
                  const gate = (yield* Ref.get(gates))[index];
                  if (gate !== undefined) yield* Deferred.await(gate);
                  const current = (yield* Ref.get(outcomes))[index] ?? outcome;
                  return {
                    threadId: input.threadId,
                    run: { id: input.runId, status: current.status, rootNodeId: "node:root" },
                    timedOut: false,
                  } as never;
                }),
            }),
            Layer.mock(SecretRequests.SecretRequests)({}),
            Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
              namedProjectsRoot: "/projects",
              isScratchProject: () => Effect.succeed(false),
            }),
            NodeCrypto.layer,
            Scheduler.layer,
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const { task } = yield* service.upsert({
          id: ScheduledTaskId.make("task:cron-retry"),
          title: "Hourly triage",
          prompt: "Run triage",
          enabled: true,
          schedule: { type: "cron", expression: "0 * * * *" },
          projectId,
          threadId: ThreadId.make("thread:cron"),
          workspaceStrategy: { type: "root" },
          modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
          runtimeMode: "full-access",
          interactionMode: "default",
        });

        const finishAndWait = (expectedIndex: number, expectedStatus: "failed" | "succeeded") =>
          Effect.gen(function* () {
            const waiter = yield* Effect.forkChild(
              service.subscribeList().pipe(
                Stream.map(({ tasks }) => tasks.find((candidate) => candidate.id === task.id)),
                Stream.filter(
                  (current) =>
                    current !== undefined &&
                    current.runCount === expectedIndex + 1 &&
                    current.lastRunStatus === expectedStatus,
                ),
                Stream.runHead,
              ),
            );
            const gate = (yield* Ref.get(gates))[expectedIndex]!;
            yield* Deferred.succeed(gate, undefined);
            return Option.getOrThrow(yield* Fiber.join(waiter));
          });

        // Initial tick fires at 07:00; advance 5s past due so the forked poll completes.
        yield* TestClock.adjust("10 seconds");
        assert.lengthOf(yield* Ref.get(sent), 1);
        const first = yield* finishAndWait(0, "failed");
        assert.equal(first?.lastRunError, outcome.error);
        if (!outcome.retry) {
          assert.equal(first?.nextRunAt, "2026-11-15T08:00:00.000Z");
          yield* TestClock.adjust("15 minutes");
          assert.lengthOf(yield* Ref.get(sent), 1);
          return;
        }
        // Retry 1: +2 min from 07:00:05 -> 07:02:05.
        assert.equal(first?.nextRunAt, "2026-11-15T07:02:05.000Z");
        yield* TestClock.adjust("125 seconds");
        assert.lengthOf(yield* Ref.get(sent), 2);
        const second = yield* finishAndWait(1, "failed");
        // Retry 2: +5 min from 07:02:10 -> 07:07:10.
        assert.equal(second?.nextRunAt, "2026-11-15T07:07:10.000Z");
        yield* TestClock.adjust("305 seconds");
        assert.lengthOf(yield* Ref.get(sent), 3);
        const third = yield* finishAndWait(2, "failed");
        // Retry 3: +10 min from 07:07:15 -> 07:17:15.
        assert.equal(third?.nextRunAt, "2026-11-15T07:17:15.000Z");
        yield* TestClock.adjust("605 seconds");
        assert.lengthOf(yield* Ref.get(sent), 4);
        const fourth = yield* finishAndWait(3, "failed");
        // Attempt cap reached: reverts to regular next cron tick (08:00:00).
        assert.equal(fourth?.nextRunAt, "2026-11-15T08:00:00.000Z");

        // Next regular tick (08:00:00) succeeds and resets retry state.
        yield* TestClock.adjust("2565 seconds");
        assert.lengthOf(yield* Ref.get(sent), 5);
        yield* Deferred.succeed((yield* Ref.get(gates))[4]!, undefined);
        // Following tick (09:00:00) gets a fresh +2 min retry when it fails again.
        yield* TestClock.adjust("60 minutes");
        assert.lengthOf(yield* Ref.get(sent), 6);
        const afterReset = yield* finishAndWait(5, "failed");
        assert.equal(afterReset?.nextRunAt, "2026-11-15T09:02:05.000Z");
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect(
  "a cron retry never crosses or collides with the next regular cron occurrence (AI-232)",
  () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-11-15T06:59:55.000Z"));
      const projectId = ProjectId.make("project:test");
      const sent = yield* Ref.make<ReadonlyArray<string>>([]);
      const gates = yield* Ref.make<ReadonlyArray<Deferred.Deferred<void>>>([]);
      const layer = ScheduledTaskService.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            ManagedPolicy.layerTest(),
            Layer.mock(ThreadLaunchService.ThreadLaunchService)({}),
            Layer.mock(ThreadManagementService.ThreadManagementService)({
              sendToThread: (input) =>
                Effect.gen(function* () {
                  const gate = yield* Deferred.make<void>();
                  yield* Ref.update(sent, (all) => [...all, input.messageId]);
                  yield* Ref.update(gates, (all) => [...all, gate]);
                  return {} as never;
                }),
              getThreadShell: () => Effect.succeed(threadShell(projectId)),
              getThreadRecords: () =>
                Effect.succeed({ runs: [], messages: [], providerThreads: [] } as never),
              getProjectThreadRecords: (_thread, _fields, filter) =>
                Effect.map(Ref.get(sent), (all) => {
                  const targetMsg = filter?.scheduledRunMessageId ?? filter?.messageIds?.[0];
                  const index = Math.max(0, targetMsg ? all.indexOf(targetMsg) : all.length - 1);
                  const runId = `run:${index + 1}`;
                  const userMessageId = all[index] ?? "";
                  return {
                    runs: [{ id: runId, status: "failed", rootNodeId: "node:root", userMessageId }],
                    messages: [{ id: userMessageId, runId }],
                    turnItems: [
                      {
                        type: "error",
                        status: "failed",
                        runId,
                        nodeId: "node:root",
                        failure: { class: "usage_limit", message: "Rate limit" },
                      },
                    ],
                  } as never;
                }),
              waitForThread: (input) =>
                Effect.gen(function* () {
                  const index = Math.max(0, Number(String(input.runId).split(":")[1] ?? "1") - 1);
                  const gate = (yield* Ref.get(gates))[index];
                  if (gate !== undefined) yield* Deferred.await(gate);
                  return {
                    threadId: input.threadId,
                    run: { id: input.runId, status: "failed", rootNodeId: "node:root" },
                    timedOut: false,
                  } as never;
                }),
            }),
            Layer.mock(SecretRequests.SecretRequests)({}),
            Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
              namedProjectsRoot: "/projects",
              isScratchProject: () => Effect.succeed(false),
            }),
            NodeCrypto.layer,
            Scheduler.layer,
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const { task } = yield* service.upsert({
          id: ScheduledTaskId.make("task:cron-5m"),
          title: "Every 5 minutes",
          prompt: "Ping",
          enabled: true,
          schedule: { type: "cron", expression: "*/5 * * * *" },
          projectId,
          threadId: ThreadId.make("thread:cron-5m"),
          workspaceStrategy: { type: "root" },
          modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
          runtimeMode: "full-access",
          interactionMode: "default",
        });
        const finish = (expectedIndex: number) =>
          Effect.gen(function* () {
            const waiter = yield* Effect.forkChild(
              service.subscribeList().pipe(
                Stream.map(({ tasks }) => tasks.find((candidate) => candidate.id === task.id)),
                Stream.filter(
                  (current) =>
                    current !== undefined &&
                    current.runCount === expectedIndex + 1 &&
                    current.lastRunStatus === "failed",
                ),
                Stream.runHead,
              ),
            );
            yield* Deferred.succeed((yield* Ref.get(gates))[expectedIndex]!, undefined);
            return Option.getOrThrow(yield* Fiber.join(waiter));
          });

        // Fires at 07:00; +2m retry (07:02:05) fits before regular 07:05:00 tick.
        yield* TestClock.adjust("10 seconds");
        const first = yield* finish(0);
        assert.equal(first?.nextRunAt, "2026-11-15T07:02:05.000Z");

        // Retry fires at 07:02:05; +5m retry (07:07:10) would cross 07:05:00, so keep 07:05:00.
        yield* TestClock.adjust("125 seconds");
        const second = yield* finish(1);
        assert.equal(second?.nextRunAt, "2026-11-15T07:05:00.000Z");
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect("a run for an archived thread unarchives it and is sent (AI-167)", () =>
  Effect.gen(function* () {
    const projectId = ProjectId.make("project:test");
    const threadId = ThreadId.make("thread:archived-wake");
    const archived = yield* Ref.make(true);
    const sent = yield* Ref.make(0);
    const layer = ScheduledTaskService.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          ManagedPolicy.layerTest(),
          Layer.mock(ThreadLaunchService.ThreadLaunchService)({}),
          Layer.mock(ThreadManagementService.ThreadManagementService)({
            getThreadShell: () => Effect.succeed(threadShell(projectId)),
            dispatch: (command) =>
              command.type === "thread.unarchive"
                ? Ref.set(archived, false).pipe(Effect.as({ sequence: 1 } as never))
                : Effect.die(`unexpected ${command.type}`),
            sendToThread: () =>
              Ref.get(archived).pipe(
                Effect.flatMap((isArchived) =>
                  isArchived
                    ? Effect.fail(
                        new ThreadManagementService.ThreadManagementThreadArchivedError({
                          threadId,
                        }),
                      )
                    : Ref.update(sent, (n) => n + 1).pipe(Effect.as({} as never)),
                ),
              ),
            getProjectThreadRecords: () => Effect.succeed({ runs: [] } as never),
          }),
          Layer.mock(SecretRequests.SecretRequests)({}),
          Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
            namedProjectsRoot: "/projects",
            isScratchProject: () => Effect.succeed(false),
          }),
          NodeCrypto.layer,
          Layer.succeed(Scheduler.Scheduler, { register: () => Effect.void }),
        ),
      ),
    );
    yield* Effect.gen(function* () {
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const { task } = yield* service.upsert({
        id: ScheduledTaskId.make("task:archived-wake"),
        title: "Check-in",
        prompt: "Check the queue",
        enabled: true,
        schedule: { type: "interval", everyMs: 60_000 },
        projectId,
        threadId,
        workspaceStrategy: { type: "root" },
        modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
        runtimeMode: "full-access",
        interactionMode: "default",
      });
      // Archived after the task was saved, as auto-archive or the user does.
      const result = yield* service.runNow({ id: task.id });
      assert.equal(result.task.lastRunStatus, "succeeded");
      assert.isFalse(yield* Ref.get(archived));
      assert.equal(yield* Ref.get(sent), 1);
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect("a fresh-session task launches one thread, then starts each later run fresh in it", () =>
  Effect.gen(function* () {
    const launches = yield* Ref.make(0);
    const sends = yield* Ref.make<Array<{ threadId: ThreadId; freshContext?: boolean }>>([]);
    const launched = ThreadId.make("thread:fresh-session-task");
    const layer = ScheduledTaskService.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          ManagedPolicy.layerTest(),
          Layer.mock(ThreadLaunchService.ThreadLaunchService)({
            launch: () =>
              Ref.update(launches, (n) => n + 1).pipe(
                Effect.as({ threadId: launched, resumed: false } as never),
              ),
          }),
          Layer.mock(ThreadManagementService.ThreadManagementService)({
            getThreadShell: () =>
              Effect.succeed({
                deletedAt: null,
                archivedAt: null,
                projectId: ProjectId.make("project:test"),
              } as never),
            sendToThread: (input) =>
              Ref.update(sends, (all) => [
                ...all,
                {
                  threadId: input.threadId,
                  ...(input.freshContext === undefined ? {} : { freshContext: input.freshContext }),
                },
              ]).pipe(Effect.as({} as never)),
          }),
          Layer.mock(SecretRequests.SecretRequests)({}),
          Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
            namedProjectsRoot: "/projects",
            isScratchProject: () => Effect.succeed(false),
          }),
          NodeCrypto.layer,
          Layer.succeed(Scheduler.Scheduler, { register: () => Effect.void }),
        ),
      ),
    );
    yield* Effect.gen(function* () {
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const input = {
        id: ScheduledTaskId.make("task:fresh-session"),
        title: "Triage",
        prompt: "Triage new issues",
        enabled: true,
        schedule: { type: "interval", everyMs: 60_000 },
        projectId: ProjectId.make("project:test"),
        workspaceStrategy: { type: "root" },
        modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
        runtimeMode: "full-access",
        interactionMode: "default",
      } as const;
      yield* service.upsert({ ...input, threadMode: "fresh_session" });

      assert.equal((yield* service.runNow({ id: input.id })).threadId, launched);
      // A form opened before the first run saves no thread; the binding stays.
      const { task } = yield* service.upsert({
        ...input,
        threadId: null,
        threadMode: "fresh_session",
      });
      assert.equal(task.threadId, launched);
      assert.equal(task.threadMode, "fresh_session");
      // A client that predates thread modes sends neither; both stay.
      const legacy = yield* service.upsert({ ...input, threadId: null });
      assert.equal(legacy.task.threadId, launched);
      assert.equal(legacy.task.threadMode, "fresh_session");
      yield* service.runNow({ id: input.id });

      assert.equal(yield* Ref.get(launches), 1);
      assert.deepEqual(yield* Ref.get(sends), [{ threadId: launched, freshContext: true }]);
      // Its thread stays in the old project, so moving the task leaves it for a new one.
      const moved = yield* service.upsert({
        ...input,
        projectId: ProjectId.make("project:moved"),
        threadId: launched,
      });
      assert.equal(moved.task.threadId, null);
      assert.equal(moved.task.threadMode, "fresh_session");
      const unbound = yield* service.upsert({ ...input, threadMode: "new_thread" });
      assert.equal(unbound.task.threadId, null);
      // Clearing the thread keeps the mode, so the next run starts a thread for later runs.
      yield* service.upsert({ ...input, threadId: launched, threadMode: "continue" });
      const cleared = yield* service.upsert({
        ...input,
        threadId: null,
        unbindThread: true,
        threadMode: "continue",
      });
      assert.equal(cleared.task.threadId, null);
      assert.equal(cleared.task.threadMode, "continue");
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect("a launch that fails because the project is gone records that reason", () =>
  Effect.gen(function* () {
    const layer = ScheduledTaskService.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          ManagedPolicy.layerTest(),
          Layer.mock(ThreadLaunchService.ThreadLaunchService)({
            launch: (input) =>
              Effect.fail(
                new ThreadLaunchService.ThreadLaunchError({
                  operation: "resolve-project",
                  commandId: input.commandId,
                  projectId: input.projectId,
                  cause: "Project no longer exists.",
                }),
              ),
          }),
          Layer.mock(ThreadManagementService.ThreadManagementService)({}),
          Layer.mock(SecretRequests.SecretRequests)({}),
          Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
            namedProjectsRoot: "/projects",
            isScratchProject: () => Effect.succeed(false),
          }),
          NodeCrypto.layer,
          Layer.succeed(Scheduler.Scheduler, { register: () => Effect.void }),
        ),
      ),
    );
    yield* Effect.gen(function* () {
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const id = ScheduledTaskId.make("task:orphaned");
      yield* service.upsert({
        id,
        title: "Nightly triage",
        prompt: "Triage new issues",
        enabled: true,
        schedule: { type: "interval", everyMs: 60_000 },
        projectId: ProjectId.make("project:removed"),
        workspaceStrategy: { type: "root" },
        modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
        runtimeMode: "full-access",
        interactionMode: "default",
        threadMode: "new_thread",
      } as const);
      const { task } = yield* service.runNow({ id });

      assert.equal(task.lastRunStatus, "failed");
      assert.equal(task.lastRunError, "Project no longer exists.");
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect("refuses saving an enabled task above the policy ceiling", () =>
  Effect.gen(function* () {
    const layer = ScheduledTaskService.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          ManagedPolicy.layerTest({
            schemaVersion: 1,
            organization: "Example Corp",
            limits: { maxRuntimeMode: "auto-accept-edits" },
          }),
          Layer.mock(ThreadLaunchService.ThreadLaunchService)({}),
          Layer.mock(ThreadManagementService.ThreadManagementService)({
            getThreadShell: () => Effect.succeed(threadShell(ProjectId.make("project:test"))),
          }),
          Layer.mock(SecretRequests.SecretRequests)({}),
          Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
            namedProjectsRoot: "/projects",
            isScratchProject: () => Effect.succeed(false),
          }),
          NodeCrypto.layer,
          Scheduler.layer,
        ),
      ),
    );
    yield* Effect.gen(function* () {
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const save = (enabled: boolean) =>
        service.upsert({
          id: ScheduledTaskId.make("task:above-ceiling"),
          title: "Nightly",
          prompt: "Check progress",
          enabled,
          schedule: { type: "interval", everyMs: 60_000 },
          projectId: ProjectId.make("project:test"),
          workspaceStrategy: { type: "root" },
          modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
          runtimeMode: "full-access",
          interactionMode: "default",
        });
      const refused = yield* save(true).pipe(Effect.flip);
      assert.equal(refused.message, "Example Corp limits threads to Auto-accept edits.");
      assert.lengthOf((yield* service.list()).tasks, 0);
      // A disabled task does not run, so it can still be saved.
      yield* save(false);
      assert.lengthOf((yield* service.list()).tasks, 1);
      // Nor can it be switched back on while its mode is above the ceiling.
      const reenabled = yield* service
        .setEnabled({ id: ScheduledTaskId.make("task:above-ceiling"), enabled: true })
        .pipe(Effect.flip);
      assert.equal(reenabled.message, "Example Corp limits threads to Auto-accept edits.");
      // A task bound to a thread runs in that thread's mode, so its own is not checked.
      const bound = {
        id: ScheduledTaskId.make("task:bound"),
        title: "Follow up",
        prompt: "Check progress",
        enabled: true,
        schedule: { type: "interval", everyMs: 60_000 },
        projectId: ProjectId.make("project:test"),
        workspaceStrategy: { type: "root" },
        modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
        runtimeMode: "full-access",
        interactionMode: "default",
      } as const;
      yield* service.upsert({ ...bound, threadId: ThreadId.make("thread:bound") });
      // Nor when an edit omits the thread it stays bound to.
      yield* service.upsert(bound);
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect("checks a task's destination thread only when the destination changes", () =>
  Effect.gen(function* () {
    const project = ProjectId.make("project:test");
    const otherProject = ProjectId.make("project:other");
    const destination = ThreadId.make("thread:destination");
    const archivedAt = "2026-11-05T00:00:00.000Z";
    const shells = yield* Ref.make<ReadonlyMap<ThreadId, never>>(
      new Map([
        [destination, threadShell(project)],
        [ThreadId.make("thread:archived"), threadShell(project, { archivedAt })],
        [ThreadId.make("thread:deleted"), threadShell(project, { deletedAt: archivedAt })],
        [ThreadId.make("thread:other-project"), threadShell(otherProject)],
      ]),
    );
    const consumed = yield* Ref.make(0);
    const layer = ScheduledTaskService.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          ManagedPolicy.layerTest(),
          Layer.mock(ThreadLaunchService.ThreadLaunchService)({}),
          Layer.mock(ThreadManagementService.ThreadManagementService)({
            getThreadShell: (threadId) =>
              Ref.get(shells).pipe(Effect.map((all) => all.get(threadId) ?? null)),
          }),
          Layer.mock(SecretRequests.SecretRequests)({
            consume: () => Ref.update(consumed, (count) => count + 1).pipe(Effect.as("secret")),
          }),
          Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
            namedProjectsRoot: "/projects",
            isScratchProject: () => Effect.succeed(false),
          }),
          NodeCrypto.layer,
          Scheduler.layer,
        ),
      ),
    );
    yield* Effect.gen(function* () {
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const id = ScheduledTaskId.make("task:destination");
      const save = (
        threadId: ThreadId,
        schedule: ScheduledTaskUpsertInput["schedule"] = { type: "interval", everyMs: 60_000 },
      ) =>
        service.upsert({
          id,
          title: "Follow up",
          prompt: "Check progress",
          enabled: true,
          schedule,
          projectId: project,
          threadId,
          workspaceStrategy: { type: "root" },
          modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
          runtimeMode: "full-access",
          interactionMode: "default",
        });

      for (const [threadId, message] of [
        ["thread:missing", "That thread no longer exists."],
        ["thread:deleted", "That thread no longer exists."],
        ["thread:archived", "That thread is archived. Unarchive it or pick another destination."],
        ["thread:other-project", "That thread belongs to a different project."],
      ] as const) {
        const refused = yield* save(ThreadId.make(threadId)).pipe(Effect.flip);
        assert.equal(refused.message, message);
      }
      assert.lengthOf((yield* service.list()).tasks, 0);

      // A rejected save must not burn a one-shot secret.
      yield* save(ThreadId.make("thread:missing"), {
        type: "webhook",
        signature: {
          header: "x-signature",
          encoding: "hex",
          prefix: "",
          secretRef: SecretRef.make("secret-ref:00000000000000000000000000000001"),
        },
      }).pipe(Effect.flip);
      assert.equal(yield* Ref.get(consumed), 0);

      yield* save(destination);
      // A task whose thread was archived later stays editable.
      yield* Ref.update(shells, (all) =>
        new Map(all).set(destination, threadShell(project, { archivedAt })),
      );
      assert.equal((yield* save(destination)).task.threadId, destination);
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect(
  "holds a Claude run while every Claude account is used up, then runs it once one frees",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const now = "2026-11-09T12:00:00.000Z";
      const nowMs = Date.parse(now);
      const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-held-"));
      NodeFS.writeFileSync(NodePath.join(dir, "1.token"), "token-one");
      const state = NodePath.join(dir, "state.json");
      const markUsedUp = (until: number, mtimeSec: number) => {
        NodeFS.writeFileSync(state, JSON.stringify({ exhaustedUntil: { "1": until } }));
        NodeFS.utimesSync(state, mtimeSec, mtimeSec);
      };
      markUsedUp(nowMs + 3_600_000, 1_000);
      yield* Effect.acquireRelease(
        Effect.sync(() => {
          process.env.T4_CLAUDE_ACCOUNTS = NodePath.join(dir, "1.token");
          process.env.CLAUDE_CONFIG_DIR = dir; // no main login here
          resetClaudeAccountState();
        }),
        () =>
          Effect.sync(() => {
            delete process.env.T4_CLAUDE_ACCOUNTS;
            delete process.env.CLAUDE_CONFIG_DIR;
            resetClaudeAccountState();
          }),
      );
      yield* insertRow(
        sql,
        {
          id: "claude-wake",
          next: "2026-11-09T11:59:00.000Z",
          enabled: 1,
          status: "never",
          modelJson: '{"instanceId":"claudeAgent","model":"claude-opus-5-5"}',
        },
        now,
      );
      yield* insertRow(sql, { id: "codex-wake", next: now, enabled: 1, status: "never" }, now);

      yield* TestClock.setTime(nowMs + 1_000);
      const launched = yield* Ref.make<Array<string>>([]);
      const codexLaunched = yield* Deferred.make<void>();
      const claudeLaunched = yield* Deferred.make<void>();
      yield* Effect.scoped(
        Effect.gen(function* () {
          const services = yield* Layer.build(
            Layer.provideMerge(
              ScheduledTaskService.layer,
              Layer.mergeAll(
                Layer.mock(ThreadLaunchService.ThreadLaunchService)({
                  launch: (input) =>
                    Effect.gen(function* () {
                      const instance = input.modelSelection.instanceId;
                      yield* Ref.update(launched, (all) => [...all, instance]);
                      yield* Deferred.succeed(
                        instance === "codex" ? codexLaunched : claudeLaunched,
                        undefined,
                      );
                      return { threadId: ThreadId.make(`thread:${instance}`) } as never;
                    }),
                }),
                Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
                  namedProjectsRoot: "/projects",
                  isScratchProject: () => Effect.succeed(false),
                }),
                Layer.mock(ThreadManagementService.ThreadManagementService)({}),
                Layer.mock(SecretRequests.SecretRequests)({}),
                ManagedPolicy.layerTest(),
                NodeCrypto.layer,
                Scheduler.layer,
              ),
            ),
          );
          yield* TestClock.adjust("6 seconds");
          // The Claude run is due first; the Codex run after it went out, so it was held.
          yield* Deferred.await(codexLaunched);
          assert.deepEqual(yield* Ref.get(launched), ["codex"]);
          const service = Context.get(services, ScheduledTaskService.ScheduledTaskService);
          const { tasks } = yield* service.list();
          assert.equal(
            tasks.find((task) => task.id === "claude-wake")?.heldReason,
            "Waiting for a Claude account to become available.",
          );
          assert.isUndefined(tasks.find((task) => task.id === "codex-wake")?.heldReason);

          markUsedUp(0, 2_000); // the dashboard cleared the mark
          yield* TestClock.adjust("5 seconds");
          yield* Deferred.await(claudeLaunched);
          assert.deepEqual(yield* Ref.get(launched), ["codex", "claudeAgent"]);
          assert.isUndefined(
            (yield* service.list()).tasks.find((task) => task.id === "claude-wake")?.heldReason,
          );
        }),
      );
    }).pipe(Effect.scoped, Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect(
  "holds a scheduled Codex run while every Codex account is used up, then fires when cleared",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const now = "2026-11-09T12:00:00.000Z";
      const nowMs = Date.parse(now);
      const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-codex-held-"));
      const home1 = NodePath.join(dir, "home-1");
      NodeFS.mkdirSync(home1, { recursive: true });
      NodeFS.writeFileSync(
        NodePath.join(home1, "auth.json"),
        JSON.stringify({ tokens: { access_token: "tok-1" } }),
      );
      const listFile = NodePath.join(dir, "accounts.json");
      NodeFS.writeFileSync(
        listFile,
        JSON.stringify({ accounts: [{ key: "fleet-1", home: home1 }] }),
      );
      const state = NodePath.join(dir, "state.json");
      const markUsedUp = (until: number, mtimeSec: number) => {
        NodeFS.writeFileSync(state, JSON.stringify({ exhaustedUntil: { "fleet-1": until } }));
        NodeFS.utimesSync(state, mtimeSec, mtimeSec);
      };
      markUsedUp(nowMs + 3_600_000, 1_000);
      yield* Effect.acquireRelease(
        Effect.sync(() => {
          process.env.T4_CODEX_ACCOUNTS_FILE = listFile;
          resetCodexAccountState();
        }),
        () =>
          Effect.sync(() => {
            delete process.env.T4_CODEX_ACCOUNTS_FILE;
            resetCodexAccountState();
          }),
      );
      yield* insertRow(
        sql,
        {
          id: "codex-wake",
          next: "2026-11-09T11:59:00.000Z",
          enabled: 1,
          status: "never",
          modelJson: '{"instanceId":"codex","model":"gpt-5.4"}',
        },
        now,
      );
      yield* insertRow(
        sql,
        {
          id: "claude-wake",
          next: now,
          enabled: 1,
          status: "never",
          modelJson: '{"instanceId":"claudeAgent","model":"claude-opus-5-5"}',
        },
        now,
      );

      yield* TestClock.setTime(nowMs + 1_000);
      const launched = yield* Ref.make<Array<string>>([]);
      const claudeLaunched = yield* Deferred.make<void>();
      const codexLaunched = yield* Deferred.make<void>();
      yield* Effect.scoped(
        Effect.gen(function* () {
          const services = yield* Layer.build(
            Layer.provideMerge(
              ScheduledTaskService.layer,
              Layer.mergeAll(
                Layer.mock(ThreadLaunchService.ThreadLaunchService)({
                  launch: (input) =>
                    Effect.gen(function* () {
                      const instance = input.modelSelection.instanceId;
                      yield* Ref.update(launched, (all) => [...all, instance]);
                      yield* Deferred.succeed(
                        instance === "claudeAgent" ? claudeLaunched : codexLaunched,
                        undefined,
                      );
                      return { threadId: ThreadId.make(`thread:${instance}`) } as never;
                    }),
                }),
                Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
                  namedProjectsRoot: "/projects",
                  isScratchProject: () => Effect.succeed(false),
                }),
                Layer.mock(ThreadManagementService.ThreadManagementService)({}),
                Layer.mock(SecretRequests.SecretRequests)({}),
                ManagedPolicy.layerTest(),
                NodeCrypto.layer,
                Scheduler.layer,
              ),
            ),
          );
          yield* TestClock.adjust("6 seconds");
          yield* Deferred.await(claudeLaunched);
          assert.deepEqual(yield* Ref.get(launched), ["claudeAgent"]);
          const service = Context.get(services, ScheduledTaskService.ScheduledTaskService);
          const { tasks } = yield* service.list();
          assert.equal(
            tasks.find((task) => task.id === "codex-wake")?.heldReason,
            "Waiting for a Codex account to become available.",
          );
          assert.isUndefined(tasks.find((task) => task.id === "claude-wake")?.heldReason);

          markUsedUp(0, 2_000);
          yield* TestClock.adjust("5 seconds");
          yield* Deferred.await(codexLaunched);
          assert.deepEqual(yield* Ref.get(launched), ["claudeAgent", "codex"]);
          assert.isUndefined(
            (yield* service.list()).tasks.find((task) => task.id === "codex-wake")?.heldReason,
          );
        }),
      );
    }).pipe(Effect.scoped, Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect(
  "one-shot wakes in continue mode send with auto mode, while recurring and fresh-session tasks stay queued (AI-421)",
  () =>
    Effect.gen(function* () {
      const projectId = ProjectId.make("project:test");
      const threadId = ThreadId.make("thread:wake-mode");
      const sends = yield* Ref.make<
        Array<{ readonly taskId: string | undefined; readonly mode: string }>
      >([]);
      const layer = ScheduledTaskService.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            ManagedPolicy.layerTest(),
            Layer.mock(ThreadLaunchService.ThreadLaunchService)({}),
            Layer.mock(ThreadManagementService.ThreadManagementService)({
              getThreadShell: () => Effect.succeed(threadShell(projectId)),
              getProjectThreadRecords: () => Effect.succeed({ runs: [] } as never),
              sendToThread: (input) =>
                Ref.update(sends, (all) => [
                  ...all,
                  { taskId: input.scheduledTaskId, mode: input.mode },
                ]).pipe(Effect.as({} as never)),
            }),
            Layer.mock(SecretRequests.SecretRequests)({}),
            Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
              namedProjectsRoot: "/projects",
              isScratchProject: () => Effect.succeed(false),
            }),
            NodeCrypto.layer,
            Layer.succeed(Scheduler.Scheduler, { register: () => Effect.void }),
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const base = {
          prompt: "Check progress",
          enabled: true,
          projectId,
          threadId,
          workspaceStrategy: { type: "root" as const },
          modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
        };
        const onceContinue = ScheduledTaskId.make("task:once-continue");
        const onceFresh = ScheduledTaskId.make("task:once-fresh");
        const cronContinue = ScheduledTaskId.make("task:cron-continue");
        const intervalContinue = ScheduledTaskId.make("task:interval-continue");

        yield* service.upsert({
          ...base,
          id: onceContinue,
          title: "One-shot wake",
          schedule: { type: "once", runAt: "2026-11-01T07:01:00.000Z" },
          threadMode: "continue",
        });
        yield* service.upsert({
          ...base,
          id: onceFresh,
          title: "Fresh one-shot",
          schedule: { type: "once", runAt: "2026-11-01T07:01:00.000Z" },
          threadMode: "fresh_session",
        });
        yield* service.upsert({
          ...base,
          id: cronContinue,
          title: "Recurring cron",
          schedule: { type: "cron", expression: "0 * * * *" },
          threadMode: "continue",
        });
        yield* service.upsert({
          ...base,
          id: intervalContinue,
          title: "Recurring interval",
          schedule: { type: "interval", everyMs: 60_000 },
          threadMode: "continue",
        });

        yield* service.runNow({ id: onceContinue });
        yield* service.runNow({ id: onceFresh });
        yield* service.runNow({ id: cronContinue });
        yield* service.runNow({ id: intervalContinue });

        assert.deepEqual(yield* Ref.get(sends), [
          { taskId: onceContinue, mode: "auto" },
          { taskId: onceFresh, mode: "queue" },
          { taskId: cronContinue, mode: "queue" },
          { taskId: intervalContinue, mode: "queue" },
        ]);
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect.each([
  { status: "completed", failureClass: undefined, error: null, retry: false, removed: true },
  {
    status: "failed",
    failureClass: "usage_limit",
    error: "Weekly usage limit reached",
    retry: true,
    removed: false,
  },
] as const)(
  "recordRunOutcome follows a steered one-shot wake via runForMessageId when active run ends $status (AI-421)",
  (outcome) =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-11-01T07:00:00.000Z"));
      const projectId = ProjectId.make("project:test");
      const activeRunId = "run:active-5";
      const ended = yield* Deferred.make<void>();
      const sent = yield* Ref.make<ReadonlyArray<string>>([]);
      const steeredRun = {
        id: activeRunId,
        status: outcome.status,
        rootNodeId: "node:root",
        userMessageId: "message:earlier-user-turn",
      };
      const layer = ScheduledTaskService.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            ManagedPolicy.layerTest(),
            Layer.mock(ThreadLaunchService.ThreadLaunchService)({}),
            Layer.mock(ThreadManagementService.ThreadManagementService)({
              sendToThread: (input) =>
                Ref.update(sent, (all) => [...all, input.messageId]).pipe(Effect.as({} as never)),
              getThreadShell: () => Effect.succeed(threadShell(projectId)),
              getProjectThreadRecords: (_thread, _fields, filter) =>
                Effect.map(Ref.get(sent), (all) => {
                  const messageId = all.at(-1) ?? "";
                  // Steered wake is NOT the active run's opening userMessageId, so
                  // scheduledRunMessageId misses and runForMessageId finds the active run.
                  if (filter?.scheduledRunMessageId !== undefined) {
                    return { runs: [] } as never;
                  }
                  if (filter?.runForMessageId === messageId) {
                    return { runs: [steeredRun] } as never;
                  }
                  return {
                    runs: [steeredRun],
                    messages: [{ id: messageId, runId: activeRunId }],
                    turnItems:
                      outcome.failureClass === undefined
                        ? []
                        : [
                            {
                              type: "error",
                              status: "failed",
                              runId: activeRunId,
                              nodeId: "node:root",
                              failure: { class: outcome.failureClass, message: outcome.error },
                            },
                          ],
                  } as never;
                }),
              waitForThread: (input) =>
                Deferred.await(ended).pipe(
                  Effect.as({
                    threadId: input.threadId,
                    run: steeredRun,
                    timedOut: false,
                  } as never),
                ),
            }),
            Layer.mock(SecretRequests.SecretRequests)({}),
            Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
              namedProjectsRoot: "/projects",
              isScratchProject: () => Effect.succeed(false),
            }),
            NodeCrypto.layer,
            Scheduler.layer,
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const { task } = yield* service.upsert({
          id: ScheduledTaskId.make("task:steered-once"),
          title: "Phase 1 check",
          prompt: "Verify backup",
          enabled: true,
          schedule: { type: "once", runAt: "2026-11-01T07:01:00.000Z" },
          projectId,
          threadId: ThreadId.make("thread:steered"),
          workspaceStrategy: { type: "root" },
          modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
          runtimeMode: "full-access",
          interactionMode: "default",
        });
        const settled = yield* Effect.forkChild(
          service.subscribeList().pipe(
            Stream.filter(({ tasks }) => {
              const current = tasks.find((candidate) => candidate.id === task.id);
              return outcome.removed ? current === undefined : current?.lastRunStatus === "failed";
            }),
            Stream.runHead,
          ),
        );
        yield* TestClock.adjust("2 minutes");
        assert.lengthOf(yield* Ref.get(sent), 1);
        yield* Deferred.succeed(ended, undefined);
        yield* Fiber.join(settled);
        const listed = (yield* service.list()).tasks;
        if (outcome.removed) {
          assert.lengthOf(listed, 0);
        } else {
          assert.lengthOf(listed, 1);
          assert.equal(listed[0]?.lastRunError, outcome.error);
          assert.equal(listed[0]?.nextRunAt, outcome.retry ? "2026-11-01T07:04:00.000Z" : null);
        }
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect(
  "recordRunOutcome follows a steered one-shot wake re-dispatched onto a follow-up run after decline (AI-421)",
  () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-11-01T07:00:00.000Z"));
      const projectId = ProjectId.make("project:test");
      const firstRunEnded = yield* Deferred.make<void>();
      const followUpEnded = yield* Deferred.make<void>();
      const sent = yield* Ref.make("");
      const watchedRuns = yield* Ref.make<Array<string>>([]);
      const firstRun = {
        id: "run:active-declined",
        status: "completed",
        rootNodeId: "node:root",
        userMessageId: "message:earlier-user-turn",
      };
      const layer = ScheduledTaskService.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            ManagedPolicy.layerTest(),
            Layer.mock(ThreadLaunchService.ThreadLaunchService)({}),
            Layer.mock(ThreadManagementService.ThreadManagementService)({
              sendToThread: (input) => Ref.set(sent, input.messageId).pipe(Effect.as({} as never)),
              getThreadShell: () => Effect.succeed(threadShell(projectId)),
              getProjectThreadRecords: (_thread, _fields, filter) =>
                Effect.map(Ref.get(sent), (messageId) => {
                  const followUpRun = {
                    id: "run:followup",
                    status: "completed",
                    rootNodeId: "node:root",
                    userMessageId: messageId,
                  };
                  if (filter?.scheduledRunMessageId !== undefined) return { runs: [] } as never;
                  if (filter?.runForMessageId === messageId) return { runs: [firstRun] } as never;
                  if (filter?.runIds?.includes("run:followup" as never)) {
                    return { runs: [followUpRun] } as never;
                  }
                  return {
                    runs: [followUpRun],
                    // After decline, Orchestrator moved `messageId` to `run:followup`.
                    messages: [{ id: messageId, runId: "run:followup" }],
                    turnItems: [],
                  } as never;
                }),
              waitForThread: (input) =>
                Effect.gen(function* () {
                  yield* Ref.update(watchedRuns, (all) => [...all, String(input.runId)]);
                  if (String(input.runId) === firstRun.id) {
                    yield* Deferred.await(firstRunEnded);
                    return { threadId: input.threadId, run: firstRun, timedOut: false } as never;
                  }
                  yield* Deferred.await(followUpEnded);
                  const messageId = yield* Ref.get(sent);
                  return {
                    threadId: input.threadId,
                    run: {
                      id: "run:followup",
                      status: "completed",
                      rootNodeId: "node:root",
                      userMessageId: messageId,
                    },
                    timedOut: false,
                  } as never;
                }),
            }),
            Layer.mock(SecretRequests.SecretRequests)({}),
            Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
              namedProjectsRoot: "/projects",
              isScratchProject: () => Effect.succeed(false),
            }),
            NodeCrypto.layer,
            Scheduler.layer,
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const { task } = yield* service.upsert({
          id: ScheduledTaskId.make("task:declined-steer"),
          title: "Declined steer wake",
          prompt: "Check backup",
          enabled: true,
          schedule: { type: "once", runAt: "2026-11-01T07:01:00.000Z" },
          projectId,
          threadId: ThreadId.make("thread:declined-steer"),
          workspaceStrategy: { type: "root" },
          modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
          runtimeMode: "full-access",
          interactionMode: "default",
        });
        const removed = yield* Effect.forkChild(
          service.subscribeList().pipe(
            Stream.filter(({ tasks }) => tasks.every((candidate) => candidate.id !== task.id)),
            Stream.runHead,
          ),
        );
        yield* TestClock.adjust("2 minutes");
        yield* Deferred.succeed(firstRunEnded, undefined);
        // Task must still exist while follow-up run is executing.
        yield* TestClock.adjust("1 second");
        assert.lengthOf((yield* service.list()).tasks, 1);
        yield* Deferred.succeed(followUpEnded, undefined);
        yield* Fiber.join(removed);
        assert.lengthOf((yield* service.list()).tasks, 0);
        assert.deepEqual(yield* Ref.get(watchedRuns), [firstRun.id, "run:followup"]);
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect(
  "recordRunOutcome follows a queued one-shot wake promoted to steer onto an active run (AI-421)",
  () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-11-01T07:00:00.000Z"));
      const projectId = ProjectId.make("project:test");
      const queuedCancelled = yield* Deferred.make<void>();
      const activeCompleted = yield* Deferred.make<void>();
      const sent = yield* Ref.make("");
      const watchedRuns = yield* Ref.make<Array<string>>([]);
      const activeRun = {
        id: "run:active",
        status: "completed",
        rootNodeId: "node:root",
        userMessageId: "message:earlier-user-turn",
      };
      const layer = ScheduledTaskService.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            ManagedPolicy.layerTest(),
            Layer.mock(ThreadLaunchService.ThreadLaunchService)({}),
            Layer.mock(ThreadManagementService.ThreadManagementService)({
              sendToThread: (input) => Ref.set(sent, input.messageId).pipe(Effect.as({} as never)),
              getThreadShell: () => Effect.succeed(threadShell(projectId)),
              getProjectThreadRecords: (_thread, _fields, filter) =>
                Effect.map(Ref.get(sent), (messageId) => {
                  const queuedRun = {
                    id: "run:queued",
                    status: "cancelled",
                    rootNodeId: "node:root",
                    userMessageId: messageId,
                  };
                  if (filter?.scheduledRunMessageId === messageId) {
                    return { runs: [queuedRun] } as never;
                  }
                  if (filter?.runIds?.includes("run:active" as never)) {
                    return { runs: [activeRun] } as never;
                  }
                  return {
                    runs: [activeRun],
                    messages: [{ id: messageId, runId: "run:active" }],
                    turnItems: [],
                  } as never;
                }),
              waitForThread: (input) =>
                Effect.gen(function* () {
                  yield* Ref.update(watchedRuns, (all) => [...all, String(input.runId)]);
                  if (String(input.runId) === "run:queued") {
                    yield* Deferred.await(queuedCancelled);
                    const messageId = yield* Ref.get(sent);
                    return {
                      threadId: input.threadId,
                      run: {
                        id: "run:queued",
                        status: "cancelled",
                        rootNodeId: "node:root",
                        userMessageId: messageId,
                      },
                      timedOut: false,
                    } as never;
                  }
                  yield* Deferred.await(activeCompleted);
                  return { threadId: input.threadId, run: activeRun, timedOut: false } as never;
                }),
            }),
            Layer.mock(SecretRequests.SecretRequests)({}),
            Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
              namedProjectsRoot: "/projects",
              isScratchProject: () => Effect.succeed(false),
            }),
            NodeCrypto.layer,
            Scheduler.layer,
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const { task } = yield* service.upsert({
          id: ScheduledTaskId.make("task:promoted-once"),
          title: "Promoted wake",
          prompt: "Check backup",
          enabled: true,
          schedule: { type: "once", runAt: "2026-11-01T07:01:00.000Z" },
          projectId,
          threadId: ThreadId.make("thread:promoted"),
          workspaceStrategy: { type: "root" },
          modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
          runtimeMode: "full-access",
          interactionMode: "default",
        });
        const removed = yield* Effect.forkChild(
          service.subscribeList().pipe(
            Stream.filter(({ tasks }) => tasks.every((candidate) => candidate.id !== task.id)),
            Stream.runHead,
          ),
        );
        yield* TestClock.adjust("2 minutes");
        yield* Deferred.succeed(queuedCancelled, undefined);
        yield* TestClock.adjust("1 second");
        assert.lengthOf((yield* service.list()).tasks, 1);
        yield* Deferred.succeed(activeCompleted, undefined);
        yield* Fiber.join(removed);
        assert.lengthOf((yield* service.list()).tasks, 0);
        assert.deepEqual(yield* Ref.get(watchedRuns), ["run:queued", "run:active"]);
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);
