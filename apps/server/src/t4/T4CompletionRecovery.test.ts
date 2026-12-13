import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  MessageId,
  type OrchestrationV2ServerCommand,
  type OrchestrationV2ThreadShell,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as Arr from "effect/Array";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as References from "effect/References";
import * as Schema from "effect/Schema";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";

import { idleThreadProjection, liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import {
  OrchestratorDispatchError,
  OrchestratorProjectionError,
  T4RecoveryCheck,
} from "../orchestration-v2/Orchestrator.ts";
import * as Threads from "../orchestration-v2/ThreadManagementService.ts";
import * as Receipts from "../persistence/OrchestrationCommandReceipts.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import * as ProcessRunner from "../processRunner.ts";
import {
  decideCompletion,
  recovery,
  ReleaseVerifier,
  T4CompletionCheck,
  type VerificationEvidence,
} from "./T4Completion.ts";
import * as T4Config from "./T4Config.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Ledger from "./T4Ledger.ts";
import { selectRecoveries, sweep } from "./T4Recovery.ts";
import * as T4Settle from "./T4Settle.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Store from "./T4Store.ts";
import { compactionContextText, readThreadContext } from "./T4ThreadContext.ts";
import { wakeSourcesFor } from "./T4WakeSources.ts";

const idle = (id: string): OrchestrationV2ThreadShell => ({
  ...liveThreadShell(ThreadId.make(id), { activeRunId: null }),
  status: "idle",
});
const pm = idle("pm");
const owner = idle("owner");
const rm = idle("rm");
const ci = idle("ci");
type Wake = Extract<OrchestrationV2ServerCommand, { type: "message.dispatch" }>;
const database = Receipts.layer.pipe(Layer.provideMerge(Sqlite.layerMemory));
const readRequest = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.Struct({ issues: Schema.Array(Schema.String) })),
);

function fixture() {
  const issue = {
    identifier: "TEST-1",
    completed: true,
    total: 1,
    checked: 1,
    openChildren: 0,
    revision: "3836a99c820e58976931925bf40954ae970375a7fb36668db8a5529af8d062c1",
    outcomes: ["ZJHD0g05Rzta4mYStwlrzg"],
  };
  const issues = [issue];
  const shells = new Map([pm, owner, rm].map((t) => [t.id, t]));
  const closed: string[] = [];
  const notices: string[] = [];
  const attempts: Wake[] = [];
  const accepted: Wake[] = [];
  const faults = {
    read: false,
    dispatch: false,
    evidenceTimeout: false,
    race: Effect.void,
    afterRecheck: Effect.void,
    loseReply: undefined as ((command: Wake) => Effect.Effect<void>) | undefined,
  };
  const base = Layer.mergeAll(
    NodeServices.layer,
    NodeCrypto.layer,
    Layer.mock(ProcessRunner.ProcessRunner)({
      run: ({ stdin }) =>
        Effect.succeed({
          stdout: JSON.stringify({
            version: 1,
            status: "ok",
            issues: readRequest(stdin).issues.map((id) =>
              issues.find((row) => row.identifier === id),
            ),
          }),
          stderr: "",
          code: ChildProcessSpawner.ExitCode(0),
          timedOut: faults.evidenceTimeout,
          stdoutTruncated: false,
          stdoutInvalidUtf8: false,
          stderrTruncated: false,
          stderrInvalidUtf8: false,
        }),
    }),
    Layer.succeed(T4Config.T4ServerConfig, T4Config.defaultT4ServerConfig),
    Layer.mock(Threads.ThreadManagementService)({
      getShellSnapshot: (query) =>
        faults.read
          ? Effect.fail(new OrchestratorProjectionError({ threadId: owner.id }))
          : Effect.succeed({
              schemaVersion: 1,
              snapshotSequence: 0,
              threads: [...shells.values()].filter(
                (t) => !query?.threadIds || query.threadIds.includes(t.id),
              ),
              archivedThreads: [],
            }),
      getThreadShell: (id) => Effect.succeed(shells.get(id) ?? null),
      getThreadRecords: (id) => Effect.succeed(idleThreadProjection(shells.get(id)!)),
      dispatch: Effect.fnUntraced(function* (command: OrchestrationV2ServerCommand) {
        const failed = new OrchestratorDispatchError({
          commandId: command.commandId,
          commandType: command.type,
        });
        // Run the job's own final check after a change at the simulated command boundary.
        yield* faults.race;
        if (command.type === "message.dispatch") {
          attempts.push(command);
          const check = yield* T4RecoveryCheck;
          if (check?.commandId === command.commandId) {
            if (!(yield* check.current)) return yield* failed;
            yield* faults.afterRecheck;
            const shell = shells.get(command.threadId);
            if (!shell || !check.eligible(shell)) return yield* failed;
          }
          if (faults.dispatch) return yield* failed;
          accepted.push(command);
          if (faults.loseReply) {
            yield* faults.loseReply(command);
            return yield* failed;
          }
        } else {
          if (command.type !== "thread.settle" || faults.dispatch) return yield* failed;
          const check = yield* T4CompletionCheck;
          if (
            !command.commandId.startsWith("t4:settle:") ||
            check?.commandId !== command.commandId ||
            !(yield* check.current)
          )
            return yield* failed;
          const thread = shells.get(command.threadId)!;
          closed.push(thread.id);
          shells.set(thread.id, { ...thread, settledOverride: "settled" });
        }
        return { sequence: closed.length + accepted.length, storedEvents: [] };
      }),
    }),
    Layer.mock(T4Delivery.T4Delivery)({
      deliver: (input) =>
        Effect.sync(() => {
          notices.push(input.target.id);
          return { messageId: MessageId.make("notice"), delivery: "started", how: "delivered" };
        }),
    }),
    T4Store.layer.pipe(Layer.provide(Layer.merge(T4Sql.layerMemory, NodeCrypto.layer))),
  );
  const layer = T4Settle.layer.pipe(Layer.provideMerge(T4Ledger.layer), Layer.provideMerge(base));
  return { layer, shells, closed, notices, faults, attempts, accepted, issue, issues };
}

function closureViolations(decide: typeof decideCompletion) {
  const evidence = ["clear", "open", "unknown"] as const;
  const errors = [];
  for (let mask = 0; mask < 64; mask++) {
    for (const scope of evidence) {
      for (const verification of evidence) {
        const facts = {
          role: !!(mask & 1),
          paused: !!(mask & 2),
          incoming: !!(mask & 4),
          outgoing: !!(mask & 8),
          release: !!(mask & 16),
          wait: !!(mask & 32),
          scope,
          verification,
        };
        const safe = mask === 0 && scope === "clear" && verification === "clear";
        if ((decide(facts).state === "clear") !== safe) errors.push({ mask, scope, verification });
      }
    }
  }
  return errors;
}

it("allows only proven completion across 576 fact combinations and detects ignored scope", () => {
  assert.deepEqual(closureViolations(decideCompletion), []);
  assert.deepEqual(
    closureViolations((f) => decideCompletion({ ...f, scope: "clear" })),
    [
      { mask: 0, scope: "open", verification: "clear" },
      { mask: 0, scope: "unknown", verification: "clear" },
    ],
  );
});

const edges = {
  question: [owner, pm],
  assignment: [pm, owner],
  release: [pm, rm],
  independent: [rm, owner],
  checks: [pm, ci],
} as const;

function recoveryViolations(select: typeof selectRecoveries) {
  const errors = [];
  const assignment = { id: "assignment", fromThreadId: pm.id, toThreadId: owner.id };
  const question = { id: "question", fromThreadId: owner.id, toThreadId: pm.id };
  // Enumerate both directions independently. Each row gives the sole accountable thread
  // with no external progress, then with just the PM, just the owner, or both protected.
  for (const [handoffs, expected] of [
    [[], [null, null, null, null]],
    [[assignment], [owner.id, null, null, null]],
    [[question], [pm.id, null, null, null]],
    [
      [assignment, question],
      [pm.id, null, null, null],
    ],
  ] as const) {
    for (const [index, target] of expected.entries()) {
      const threads = [
        { id: pm.id, pm: true, blocked: index === 1 || index === 3 },
        { id: owner.id, blocked: index >= 2 },
      ];
      const trace = JSON.stringify({ threads, handoffs });
      const result = select({ threads, handoffs });
      if (result.length !== (target ? 1 : 0) || (result[0]?.threadId ?? null) !== target) {
        errors.push({ edges: handoffs.map((h) => h.id), index, target });
      }
      assert.deepEqual(
        select({ threads: threads.toReversed(), handoffs: handoffs.toReversed() }),
        result,
        trace,
      );
    }
  }
  return errors;
}

it("selects one accountable owner in either order and detects a missed cycle", () => {
  assert.deepEqual(recoveryViolations(selectRecoveries), []);
  assert.deepEqual(
    recoveryViolations((f) => selectRecoveries(f).filter((r) => r.reason !== "cycle")),
    [{ edges: ["assignment", "question"], index: 0, target: pm.id }],
  );
});

const conditions = ["question", "assignment", "release", "hold"] as const;
const change = (store: T4Store.T4StoreShape, name: keyof typeof edges | "hold", open: boolean) => {
  if (name === "hold") {
    return store.setKeepOpen(pm.id, open ? { by: "user", at: "2026-01-01T00:00:00Z" } : null);
  }
  const [from, to] = edges[name];
  const pair = { fromThreadId: from.id, toThreadId: to.id };
  return open
    ? store.recordHandoff({
        ...pair,
        kind: name === "assignment" ? "spawn" : "handoff",
        fromTitle: from.title,
        projectId: from.projectId,
        summary: name,
      })
    : store.settleHandoffs(pair);
};

function* interleave<T>(...chains: T[][]): Generator<T[]> {
  if (chains.every((chain) => chain.length === 0)) yield [];
  for (const [index, chain] of chains.entries()) {
    if (chain.length === 0) continue;
    for (const tail of interleave(...chains.with(index, chain.slice(1))))
      yield [chain[0]!, ...tail];
  }
}

function* schedules() {
  for (const [index, a] of conditions.entries()) {
    for (const b of conditions.slice(index + 1)) {
      for (const order of interleave<string>(
        [a, "end " + a],
        [b, "end " + b],
        ["request", "apply"],
      )) {
        const apply = order.indexOf("apply");
        if (order.indexOf(a) < apply && order.indexOf(b) < apply) yield { order, pair: [a, b] };
      }
    }
  }
}

const request = (settle: T4Settle.T4SettleShape) => Effect.isSuccess(settle.request(pm));
const refusal = (settle: T4Settle.T4SettleShape, thread = pm) =>
  settle
    .request(thread)
    .pipe(Effect.match({ onFailure: (error) => error.refused, onSuccess: () => undefined }));
const start = TestClock.setTime(Date.parse("2026-01-01T01:00:00Z"));

// Six pairs × 66 orders. Both obligations must start before the first sweep.
it.effect(
  "checks both closure decisions and the outstanding results in every two-condition order",
  () =>
    Effect.gen(function* () {
      const runs = new Set<string>();
      const failures = new Map<string, string[]>();
      let transitions = 0;
      for (const { order, pair } of schedules()) {
        runs.add(order.join(","));
        const h = fixture();
        yield* Effect.gen(function* () {
          const store = yield* T4Store.T4Store;
          const settle = yield* T4Settle.T4Settle;
          const ledger = yield* T4Ledger.T4Ledger;
          yield* store.setReleaseManager(pm.projectId, rm.id);
          // The oracle uses only event positions, independent of the ledger and any decision.
          const active = (i: number) =>
            pair.filter((c) => order.indexOf(c) < i && order.indexOf("end " + c) > i);
          const permitted = active(order.indexOf("request")).length === 0;
          const shouldClose = permitted && active(order.indexOf("apply")).length === 0;
          const trace: string[] = [];
          const check = (ok: boolean, property: string) => {
            if (!ok && (failures.get(property)?.length ?? Infinity) > trace.length) {
              failures.set(property, [...trace]);
            }
          };
          for (const [i, event] of order.entries()) {
            trace.push(event);
            if (event === "request") {
              check((yield* request(settle)) === permitted, "request");
              check(h.closed.length === 0, "closed before sweep");
              check((yield* store.settleRequests()).has(pm.id) === permitted, "pending");
            } else if (event === "apply") {
              yield* settle.sweep;
              check(
                h.closed.join() === (shouldClose ? pm.id : ""),
                active(i).length ? "closed while blocked" : "apply",
              );
              const world = yield* ledger.world();
              const expected = active(i)
                .filter((c) => c !== "hold")
                .sort();
              for (const key of ["open", "live"] as const) {
                check(
                  world[key]
                    .map((row) => row.summary)
                    .sort()
                    .join() === expected.join(),
                  key,
                );
              }
              trace.push("replay");
              const previous = h.closed.length;
              yield* settle.sweep;
              check(h.closed.length === previous, "replay");
            } else {
              const condition = pair.find((c) => event === c || event === "end " + c)!;
              yield* change(store, condition, event === condition);
            }
          }
          if (!shouldClose) {
            trace.push("retry");
            check(yield* request(settle), "retry");
            trace.push("apply");
            yield* settle.sweep;
          }
          check(h.closed.join() === pm.id, "eventual closure");
          transitions += trace.length;
        }).pipe(Effect.provide(h.layer));
      }
      assert.equal(runs.size, 396);
      assert.equal(transitions, 3396);
      assert.deepEqual([...failures], [], "shortest failing prefixes");
    }).pipe(Effect.provideService(References.MinimumLogLevel, "Warning")),
);

it.effect.each(conditions)(
  "rejects a late %s at the final close check and permits a fresh request",
  (event) => {
    const h = fixture();
    return Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const settle = yield* T4Settle.T4Settle;
      yield* store.setReleaseManager(pm.projectId, rm.id);
      yield* settle.request(pm);
      h.faults.race = change(store, event, true).pipe(Effect.asVoid, Effect.orDie);
      yield* settle.sweep;
      assert.isEmpty(h.closed, "request → dispatch → " + event);
      if (event === "hold") {
        assert.isTrue((yield* store.keepOpen()).has(pm.id));
      } else {
        const world = yield* (yield* T4Ledger.T4Ledger).world();
        assert.deepEqual(
          world.live.map((entry) => entry.summary),
          [event],
        );
      }
      h.faults.race = Effect.void;
      yield* change(store, event, false);
      yield* settle.request(pm);
      yield* settle.sweep;
      yield* settle.sweep;
      assert.deepEqual(h.closed, [pm.id], event + " → resolve → retry → replay");
    }).pipe(Effect.provide(h.layer));
  },
);

it.effect(
  "refuses unreadable obligations and rechecks them after a failed dispatch and restart",
  () => {
    const h = fixture();
    return Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const settle = yield* T4Settle.T4Settle;
      const restart = T4Settle.T4Settle.pipe(Effect.provide(Layer.fresh(T4Settle.layer)));
      yield* change(store, "question", true);
      h.faults.read = true;
      assert.isFalse(yield* request(settle), "question → failed read → request");
      h.faults.read = false;
      yield* change(store, "question", false);
      assert.isTrue(yield* request(settle));
      h.faults.dispatch = true;
      yield* settle.sweep;
      assert.isTrue((yield* store.settleRequests()).has(pm.id));
      h.faults.dispatch = false;
      yield* change(store, "assignment", true);
      h.faults.read = true;
      yield* (yield* restart).sweep;
      assert.deepEqual(h.closed, [], "failed dispatch → assignment → restart → failed read");
      assert.deepEqual(h.notices, [pm.id], "notify the responsible owner of the unreadable check");
      h.faults.read = false;
      yield* change(store, "assignment", false);
      const fresh = yield* restart;
      assert.isTrue(yield* request(fresh));
      yield* fresh.sweep;
      yield* (yield* restart).sweep;
      assert.deepEqual(h.closed, [pm.id], "resolve → retry → restart → replay");
    }).pipe(Effect.provide(h.layer));
  },
);

// The cycle is quiet initially. Once the PM answers, only the assignment remains.
// One final fair scan after the hold lifts must recover that owner, even after restart.
it.effect("checks both incidents in all 30 orders of a hold, an answer and two scans", () =>
  Effect.gen(function* () {
    const runs = new Set<string>();
    let shortest: string[] | undefined;
    for (const order of interleave(["hold", "lift"], ["answer"], ["scan", "scan"])) {
      runs.add(order.join());
      const h = fixture();
      yield* Effect.gen(function* () {
        yield* start;
        const store = yield* T4Store.T4Store;
        yield* store.setThreadRole(pm.id, "pm");
        yield* change(store, "assignment", true);
        yield* change(store, "question", true);
        yield* TestClock.adjust("11 minutes");
        const expected = new Set<ThreadId>();
        const trace = [...order, "restart and scan", "replay"];
        for (const [i, event] of trace.entries()) {
          if (event === "answer") yield* change(store, "question", false);
          else if (event === "hold" || event === "lift")
            yield* change(store, "hold", event === "hold");
          else {
            if (i < order.indexOf("hold") || i > order.indexOf("lift")) {
              expected.add(i < order.indexOf("answer") ? pm.id : owner.id);
            }
            yield* event === "restart and scan"
              ? sweep.pipe(Effect.provide(Layer.fresh(T4Ledger.layer)))
              : sweep;
            const delivered = h.accepted.map((c) => c.threadId);
            if (delivered.join() !== [...expected].join() || h.attempts.length !== expected.size) {
              if (!shortest || i + 1 < shortest.length) shortest = trace.slice(0, i + 1);
              break;
            }
          }
        }
      }).pipe(Effect.provide(h.layer));
    }
    assert.equal(runs.size, 30);
    assert.isUndefined(shortest, "shortest unexpected or missed recovery");
  }).pipe(Effect.provide(database), Effect.provideService(References.MinimumLogLevel, "Error")),
);

// One two-thread component fits on every scan. After the quiet period the scheduler
// visits it at each expired lease. At most two dispatch failures precede success.
it.effect(
  "recovers once per obligation through retry, lost acknowledgement, restart and replay",
  () =>
    Effect.gen(function* () {
      for (const cycle of [false, true]) {
        for (const fault of ["none", "two failures", "lost reply", "outage"] as const) {
          const h = fixture();
          yield* Effect.gen(function* () {
            const store = yield* T4Store.T4Store;
            const receipts = yield* Receipts.OrchestrationCommandReceiptRepository;
            const trace = [cycle ? "cycle" : "assignment", fault];
            yield* start;
            yield* store.setThreadRole(pm.id, "pm");
            yield* change(store, "assignment", true);
            if (cycle) yield* change(store, "question", true);
            yield* sweep;
            assert.isEmpty(h.attempts, trace.join(" → "));
            if (fault === "lost reply") {
              h.faults.loseReply = (c) =>
                receipts
                  .upsert({
                    commandId: c.commandId,
                    aggregateKind: "thread",
                    aggregateId: c.threadId,
                    commandType: c.type,
                    acceptedAt: "2026-01-01T01:11:00Z",
                    resultSequence: 1,
                    status: "accepted",
                    error: null,
                  })
                  .pipe(Effect.orDie);
            }
            const failures = fault === "outage" ? 3 : fault === "two failures" ? 2 : 0;
            for (const [i, minutes] of [11, 2, 4, 8].entries()) {
              yield* TestClock.adjust(minutes * 60_000);
              h.faults.dispatch = i < failures;
              trace.push("+" + minutes + "m scan");
              yield* sweep.pipe(Effect.provide(Layer.fresh(T4Ledger.layer)));
              yield* sweep;
              const detail = trace.join(" → ");
              assert.equal(h.attempts.length, Math.min(i + 1, failures + 1, 3), detail);
              assert.deepEqual(
                h.accepted.map((c) => c.threadId),
                i >= failures && failures < 3 ? [cycle ? pm.id : owner.id] : [],
                detail,
              );
              assert.equal(new Set(h.attempts.map((c) => c.commandId)).size, 1, detail);
              assert.equal(new Set(h.attempts.map((c) => c.messageId)).size, 1, detail);
            }
            if (failures < 3) {
              const sent = h.accepted[0]!;
              assert.match(sent.text, /t3_owed/, trace.join(" → "));
              assert.equal(sent.dispatchMode.type, "start_immediately", trace.join(" → "));
              assert.equal(sent.createdBy, "system");
              assert.equal(sent.creationSource, "server");
              assert.match(sent.commandId, /^t4:recovery:[0-9a-f]{64}$/);
              assert.equal(sent.messageId, "message:" + sent.commandId);
            }
          }).pipe(Effect.provide(h.layer));
        }
      }
    }).pipe(Effect.provide(database), Effect.provideService(References.MinimumLogLevel, "Error")),
);

it("distinguishes a separate CI wait from a dependency and requires every endpoint", () => {
  for (const scenario of [
    "siblings",
    "cycle",
    "chain",
    "no PM",
    "PM watching",
    "held sibling",
  ] as const) {
    const threads = [
      { id: pm.id, pm: scenario !== "no PM", blocked: false, ciWatch: scenario === "PM watching" },
      { id: owner.id, blocked: false },
      { id: ci.id, ciWatch: true, blocked: scenario === "held sibling" },
    ];
    const handoffs = [
      { id: "a", fromThreadId: scenario === "chain" ? ci.id : pm.id, toThreadId: owner.id },
      { id: "b", fromThreadId: pm.id, toThreadId: ci.id },
    ];
    if (scenario === "cycle") handoffs.push({ id: "c", fromThreadId: owner.id, toThreadId: pm.id });
    for (const missing of [null, pm.id, owner.id, ci.id]) {
      const visible = threads.filter((t) => t.id !== missing);
      const result = selectRecoveries({ threads: visible, handoffs });
      const trace = JSON.stringify({ scenario, missing });
      assert.deepEqual(
        result.map((r) => [r.threadId, r.reason]),
        scenario === "siblings" && !missing ? [[owner.id, "handoff"]] : [],
        trace,
      );
      assert.deepEqual(
        selectRecoveries({ threads: visible.toReversed(), handoffs: handoffs.toReversed() }),
        result,
        trace,
      );
    }
  }
});

it.effect("rechecks independent CI, new dependencies and missing facts before delivery", () =>
  Effect.gen(function* () {
    for (const scenario of [
      "independent",
      "cycle",
      "late cycle",
      "PM watching",
      "held sibling",
      "missing peer",
      "unknown watch",
    ] as const) {
      const h = fixture();
      h.shells.set(ci.id, ci);
      yield* Effect.gen(function* () {
        const store = yield* T4Store.T4Store;
        yield* start;
        yield* store.setThreadRole(pm.id, "pm");
        yield* change(store, "assignment", true);
        yield* change(store, "checks", true);
        if (scenario === "cycle") yield* change(store, "question", true);
        yield* store.setMeta("workflow-run-watches", JSON.stringify([{ threadId: ci.id }]));
        yield* TestClock.adjust("11 minutes");
        h.faults.race = Effect.gen(function* () {
          if (scenario === "late cycle") yield* change(store, "question", true);
          if (scenario === "PM watching")
            yield* store.setMeta("workflow-commit-watches", JSON.stringify([{ threadId: pm.id }]));
          if (scenario === "held sibling")
            yield* store.setKeepOpen(ci.id, {
              by: "user",
              at: DateTime.formatIso(yield* DateTime.now),
            });
          if (scenario === "missing peer") h.shells.delete(ci.id);
          if (scenario === "unknown watch") yield* store.setMeta("workflow-run-watches", "[{}]");
        }).pipe(Effect.orDie);
        yield* sweep;
        assert.equal(h.attempts.length, scenario === "cycle" ? 0 : 1, scenario);
        h.faults.race = Effect.void;
        yield* TestClock.adjust("11 minutes");
        yield* sweep;
        const delivered = () => h.accepted.map((c) => c.threadId);
        assert.deepEqual(delivered(), scenario === "independent" ? [owner.id] : [], scenario);
        h.shells.set(ci.id, ci);
        if (scenario === "PM watching") yield* store.setMeta("workflow-commit-watches", "[]");
        if (scenario === "held sibling") yield* store.setKeepOpen(ci.id, null);
        yield* store.setMeta("workflow-run-watches", "[]");
        const cycle = scenario === "cycle" || scenario === "late cycle";
        if (cycle) {
          yield* sweep;
          yield* sweep;
          assert.deepEqual(delivered(), [ci.id], scenario + " → CI finished → result still due");
        }
        yield* change(store, "checks", false);
        yield* TestClock.adjust("11 minutes");
        yield* sweep;
        yield* sweep;
        assert.deepEqual(
          delivered(),
          cycle ? [ci.id, pm.id] : [owner.id],
          scenario + " → CI answered → replay",
        );
      }).pipe(Effect.provide(h.layer));
    }
  }).pipe(Effect.provide(database), Effect.provideService(References.MinimumLogLevel, "Error")),
);

it.effect("withdraws stale recovery at dispatch and wakes the current owner once when safe", () =>
  Effect.gen(function* () {
    for (const event of [
      "hold",
      "active",
      "new run completed",
      "release wait",
      "read failure",
      "reassign",
      "answered",
    ] as const) {
      const h = fixture();
      yield* Effect.gen(function* () {
        const store = yield* T4Store.T4Store;
        yield* start;
        yield* change(store, "assignment", true);
        yield* TestClock.adjust("11 minutes");
        const waiter = { threadId: owner.id, projectId: owner.projectId, pr: 17 };
        h.faults.race = Effect.gen(function* () {
          if (event === "new run completed") {
            h.faults.afterRecheck = Effect.gen(function* () {
              h.shells.set(owner.id, {
                ...owner,
                status: "completed",
                latestRunId: RunId.make("later"),
                latestRunCompletedAt: yield* DateTime.now,
              });
            });
          } else if (event === "hold") yield* change(store, "hold", true);
          else if (event === "active") h.shells.set(owner.id, liveThreadShell(owner.id));
          else if (event === "release wait") yield* store.addReleaseWaiter(waiter);
          else if (event === "read failure") h.faults.read = true;
          else {
            yield* change(store, "assignment", false);
            if (event === "reassign") yield* change(store, "question", true);
          }
        }).pipe(Effect.orDie);
        const trace = "assignment → claim → " + event;
        yield* sweep;
        assert.equal(h.attempts.length, 1, trace);
        assert.isEmpty(h.accepted, trace);
        h.faults.race = Effect.void;
        h.faults.afterRecheck = Effect.void;
        yield* TestClock.adjust("3 minutes");
        yield* sweep;
        assert.isEmpty(h.accepted, trace + " → still blocked");
        if (event === "hold") yield* change(store, "hold", false);
        if (event === "release wait") yield* store.removeReleaseWaiter(waiter);
        if (event === "active") h.shells.set(owner.id, owner);
        h.faults.read = false;
        yield* TestClock.adjust("11 minutes");
        yield* sweep;
        yield* sweep;
        const expected = event === "answered" ? [] : [event === "reassign" ? pm.id : owner.id];
        assert.deepEqual(
          h.accepted.map((c) => c.threadId),
          expected,
          trace + " → stable → scan → replay",
        );
      }).pipe(Effect.provide(h.layer));
    }
  }).pipe(Effect.provide(database), Effect.provideService(References.MinimumLogLevel, "Error")),
);

it.effect("recovers an idle goal only while the refused objective is still active", () => {
  const h = fixture();
  const goal = (objective: string, status: "active" | "paused" | "complete") => {
    const shell = { ...pm, goal: { objective, status } };
    h.shells.set(pm.id, shell);
    return shell;
  };
  return Effect.gen(function* () {
    yield* start;
    const store = yield* T4Store.T4Store;
    const settle = yield* T4Settle.T4Settle;
    const first = goal("Prepare the export", "active");
    yield* change(store, "question", true);
    yield* TestClock.adjust("11 minutes");
    yield* sweep;
    assert.isEmpty(h.attempts, "active goal with only an unanswered handoff");
    yield* change(store, "question", false);
    assert.equal(yield* refusal(settle, first), recovery.scope);
    goal(first.goal.objective, "paused");
    yield* TestClock.adjust("11 minutes");
    yield* sweep;
    assert.isEmpty(h.attempts, "refused → paused");
    h.shells.set(pm.id, first);
    yield* TestClock.adjust("11 minutes");
    h.faults.race = Effect.sync(() => {
      goal("Verify the export", "active");
    });
    yield* sweep;
    h.faults.race = Effect.void;
    assert.equal(h.attempts.length, 1, "resumed → claim");
    yield* TestClock.adjust("11 minutes");
    yield* sweep.pipe(Effect.provide(Layer.fresh(T4Ledger.layer)));
    assert.isEmpty(h.accepted, "claim → changed objective → restart");
    const fresh = yield* T4Settle.T4Settle.pipe(Effect.provide(Layer.fresh(T4Settle.layer)));
    assert.equal(yield* refusal(fresh, h.shells.get(pm.id)!), recovery.scope);
    yield* TestClock.adjust("11 minutes");
    yield* sweep;
    yield* sweep;
    assert.deepEqual(
      h.accepted.map((c) => c.threadId),
      [pm.id],
      "new refusal → scan → replay",
    );
    assert.notEqual(h.accepted[0]!.commandId, h.attempts[0]!.commandId);
    yield* fresh.request(goal("Verify the export", "complete"));
    yield* fresh.sweep;
    assert.deepEqual(h.closed, [pm.id]);
  }).pipe(Effect.provide(h.layer.pipe(Layer.provideMerge(database))));
});

function turnItem(ordinal: number, text: string, card: boolean) {
  const id = "user-" + ordinal;
  // Put each message after the preceding observation and beyond the recovery quiet period.
  const at = DateTime.formatIso(
    DateTime.makeUnsafe(Date.parse("2026-01-01T00:00:00Z") + ordinal * 11 * 60_000),
  );
  const base = {
    id,
    threadId: pm.id,
    status: "completed",
    ordinal,
    startedAt: at,
    updatedAt: at,
    completedAt: at,
    runId: null,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    title: null,
    driver: null,
  };
  const payload = card
    ? {
        ...base,
        type: "user_input_request",
        requestId: id,
        questions: [
          {
            id: "q",
            header: "Question",
            question: "Any changes?",
            options: [{ label: "Acknowledged", description: "No changes" }],
          },
        ],
        questionAnswer: { requestId: id, answers: { q: text }, attachmentsByQuestionId: {} },
      }
    : {
        ...base,
        type: "user_message",
        inputIntent: "turn_start",
        messageId: id,
        createdBy: "user",
        creationSource: "web",
        text,
        attachments: [],
      };
  return {
    turn_item_id: id,
    thread_id: pm.id,
    ordinal,
    type: payload.type,
    status: "completed",
    updated_at: at,
    payload_json: JSON.stringify(payload),
  };
}

const say = Effect.fnUntraced(function* (ordinal: number, input: string | string[], card = false) {
  const rows = (typeof input === "string" ? [input] : input).map((text, i) =>
    turnItem(ordinal + i, text, card),
  );
  if (!Arr.isArrayNonEmpty(rows)) return;
  yield* TestClock.setTime(Date.parse(Arr.lastNonEmpty(rows).updated_at));
  const sql = yield* SqlClient.SqlClient;
  yield* sql`INSERT INTO orchestration_v2_projection_turn_items ${sql.insert(rows)}`;
});

const release = { projectId: pm.projectId, ownerThreadId: pm.id, pr: 17 };
const link = {
  threadId: pm.id,
  provider: "linear",
  identifier: "TEST-1",
  url: null,
  title: null,
  linkedAt: "2026-01-01T00:01:00Z",
};
const linkResearch = Effect.fnUntraced(function* (
  history: "captured" | "legacy" | "timeout",
  identifiers = [link.identifier],
) {
  yield* say(0, "Research the options.");
  yield* TestClock.setTime(Date.parse(link.linkedAt));
  const store = yield* T4Store.T4Store;
  for (const identifier of identifiers) yield* store.linkIssue({ ...link, identifier });
  if (history !== "legacy") yield* T4Settle.captureLinked({ ...link, identifiers });
});
const expanded = "Deliver all five milestones and verify them after deployment.";
const confirm = "I confirm TEST-1 covers all requested outcomes.";
const tasks =
  "- [ ] Research the options.\n- [ ] Implement the remaining milestones.\n- [ ] Verify the deployed outcomes.";
// Independent fixtures from the t4 evidence helper with each task checked.
const allMilestones = {
  total: 5,
  revision: "73452cad677225ab2628bcc67e997609beb21ca2fe2abcb0febc464422c9d78a",
  outcomes: [
    "ZJHD0g05Rzta4mYStwlrzg",
    "ckgb7Q0HqhPIkzpKwySZ3Q",
    "o5o6kryCxifbwWh3SS3oPA",
    "o7CzYMnBXuJvUGrzg3sz2A",
    "tOrhHzSyV6B_8QNbPUdqWA",
  ],
};
const unrelatedAddition = {
  total: 2,
  checked: 2,
  revision: "a4f61b213283d2be7256493c8bfc7882393b08987ac9bc7bf56ea15a5e42f838",
  outcomes: ["V7tZ3SEg3ab7tFTbQTcfHg", "ZJHD0g05Rzta4mYStwlrzg"],
};
const revised = {
  total: 3,
  checked: 3,
  revision: "ac210ae3c2b9bf7cb3b67b965bf46a9c0d45c37445f41ded4c6d1233a6c99762",
  outcomes: ["ZJHD0g05Rzta4mYStwlrzg", "o7CzYMnBXuJvUGrzg3sz2A", "tOrhHzSyV6B_8QNbPUdqWA"],
};
const example = {
  identifier: "TEST-2",
  revision: "ac9025a214beaf542cf4d4e03897c0a0c3b1b307c17a0e3ddd02916683786186",
  outcomes: ["CVGvlf3tWvfwLEJNQt3NHQ"],
};

it.effect(
  "matches a directly specified task set on the first request only for the named issue",
  () =>
    Effect.gen(function* () {
      for (const [id, prior] of [
        ["TEST-1", false],
        ["TEST-2", true],
        ["TEST-2", false],
      ] as const) {
        const h = fixture();
        yield* Effect.gen(function* () {
          yield* linkResearch("captured");
          if (prior) yield* say(2, "Implement and verify the remaining milestones for TEST-1.");
          yield* say(3, id + "\n" + tasks);
          Object.assign(h.issue, revised);
          const settle = yield* T4Settle.T4Settle;
          const initial = yield* request(settle);
          if (id !== link.identifier && !prior) {
            yield* TestClock.adjust("1 minute");
            const assigned = { ...h.issue, ...example, total: 1, checked: 1 };
            h.issues.push(assigned);
            const linkedAt = DateTime.formatIso(yield* DateTime.now);
            yield* (yield* T4Store.T4Store).linkIssue({ ...link, identifier: id, linkedAt });
            yield* T4Settle.captureLinked({ threadId: pm.id, identifiers: [id], linkedAt });
            const different = yield* request(settle);
            Object.assign(assigned, revised);
            const reconciled = yield* request(settle);
            yield* settle.sweep;
            assert.deepEqual(
              [initial, different, reconciled, h.closed],
              [false, false, true, [pm.id]],
              "TEST-2 unlinked → linked with different tasks → linked with matching tasks → sweep",
            );
          } else {
            yield* settle.sweep;
            assert.equal(initial, id === link.identifier, (prior ? "expand TEST-1 → " : "") + id);
            assert.deepEqual(h.closed, id === link.identifier ? [pm.id] : [], id);
          }
        }).pipe(Effect.provide(h.layer.pipe(Layer.provideMerge(database))));
      }
    }),
);

it.effect(
  "does not infer an assignment from a reference, a quotation or a session without Linear",
  () =>
    Effect.gen(function* () {
      for (const linked of [true, false]) {
        const h = fixture();
        yield* Effect.gen(function* () {
          if (linked) {
            yield* linkResearch("captured");
            yield* say(2, "Another owner is responsible for TEST-2.");
            yield* say(3, "For reference, this is their list.\nTEST-2\n" + tasks);
          } else {
            yield* say(0, "TEST-2\n" + tasks);
          }
          const settle = yield* T4Settle.T4Settle;
          yield* settle.request(pm);
          yield* settle.sweep;
          assert.deepEqual(h.closed, [pm.id]);
        }).pipe(Effect.provide(h.layer.pipe(Layer.provideMerge(database))));
      }
    }),
);

it.effect("preserves the assignment when an instruction mentions a format or a comparison", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const failures: string[] = [];
    const status = "Any update on TEST-1?";
    const neutral = [
      status,
      "How are we doing?",
      "Is this done yet?",
      "Did this ship?",
      "Thanks for the quick update!",
      "👍",
      "Another owner is responsible for REF-9.",
    ];
    // Substitute formats in the same request, including an unfamiliar code and a mixed pair.
    const work = [
      ...[
        "Unicode",
        "UTF-8",
        "SHA-256",
        "ISO-8601",
        "RFC-3339",
        "WIRE-731",
        "WIRE-731 and UTF-8",
      ].map((format) => "Also add support for " + format + " in the exporter."),
      "Implement the exporter here. Compare with REF-9.",
      "Implement the exporter here. See https://example.invalid/issue/REF-9/details",
      "Ship our exporter too, similar to REF-9.",
      "Implement our exporter. Leave REF-9 alone.",
      "For TEST-1 also verify SHA-256 checksums.",
      status + " Also add support for WIRE-731.",
      "Did this ship? Also implement the exporter.",
    ];
    for (const prior of [false, true]) {
      for (const text of [...neutral, ...work]) {
        const h = fixture();
        yield* Effect.gen(function* () {
          yield* linkResearch("captured");
          const store = yield* T4Store.T4Store;
          yield* store.linkIssue({ ...link, threadId: owner.id, identifier: "REF-9" });
          h.issues.push({ ...h.issue, identifier: "REF-9", completed: false });
          const settle = yield* T4Settle.T4Settle;
          if (prior) {
            yield* say(2, "Implement the remaining milestones and verify the deployed outcomes.");
            Object.assign(h.issue, revised);
            assert.equal(yield* settle.refusal(pm), recovery.scope);
            yield* say(3, confirm);
            assert.isUndefined(yield* settle.refusal(pm));
          }
          yield* say(4, text);
          const allowed = neutral.includes(text);
          const result = yield* refusal(settle);
          const fresh = yield* T4Settle.T4Settle.pipe(Effect.provide(Layer.fresh(T4Settle.layer)));
          yield* fresh.sweep;
          yield* fresh.sweep;
          if (
            result !== (allowed ? undefined : recovery.scope) ||
            h.closed.join() !== (allowed ? pm.id : "")
          )
            failures.push(
              [
                prior ? "confirmed" : "research",
                text,
                result === recovery.scope ? "scope" : (result ?? "accepted"),
                h.closed.length + " closes",
              ].join(" → "),
            );
        }).pipe(Effect.provide(h.layer));
        yield* sql`DELETE FROM orchestration_v2_projection_turn_items WHERE thread_id = ${pm.id}`;
      }
    }
    assert.deepEqual(failures, []);
  }).pipe(Effect.provide(database), Effect.provideService(References.MinimumLogLevel, "Warning")),
);

it.effect("recovers once again for genuinely new work on the same unchecked issue", () => {
  const h = fixture();
  h.issue.checked = 0;
  return Effect.gen(function* () {
    yield* linkResearch("captured");
    for (const [ordinal, text, count] of [
      [2, expanded, 1],
      [3, "Thanks!", 1],
      [4, "Also verify every milestone on mobile.", 2],
    ] as const) {
      yield* say(ordinal, text);
      const fresh = yield* T4Settle.T4Settle.pipe(Effect.provide(Layer.fresh(T4Settle.layer)));
      assert.equal(yield* refusal(fresh), recovery.scope);
      yield* sweep;
      yield* sweep;
      assert.equal(h.accepted.length, count, text);
      assert.equal(new Set(h.accepted.map((c) => c.commandId)).size, count, text);
    }
    assert.deepEqual(
      h.accepted.map((c) => c.threadId),
      [pm.id, pm.id],
    );
    assert.isEmpty(h.closed);
  }).pipe(Effect.provide(h.layer.pipe(Layer.provideMerge(database))));
});

function* issueHistories() {
  const a = "TEST-1\n" + tasks;
  const b = "TEST-2\n- [ ] Fix the example.";
  const one = "For TEST-1 implement all remaining stages and verify the release.";
  const both = "Implement and verify the remaining work in both TEST-1 and TEST-2.";
  const defer = "Defer TEST-1.";
  const resume = "Please restart the implementation for TEST-1 and verify the remaining stages.";
  for (const inspect of [false, true]) {
    for (const [instruction, list, evidence, complete] of [
      [one, b, "research", false],
      [both, b, "research", false],
      ["For TEST-1 support WIRE-731. Compare with TEST-2.", b, "research", false],
      ["For TEST-2 fix the example, similar to TEST-1.", b, "research", true],
      [one, b, "revised", false],
      [both, b, "revised", false],
      [defer, resume, "research", false],
      [defer, resume, "unchecked", false],
      [one, a, "revised", true],
      [both, a + "\n" + b, "revised", true],
      [both, b + "\n" + a, "revised", true],
    ] as const) {
      yield {
        instruction,
        evidence,
        complete,
        inspect,
        later: [list],
        first: instruction === defer ? undefined : recovery.scope,
      };
    }
  }
  // Moving TEST-1 into an older page cannot make an instruction about TEST-2 resolve or resume it.
  for (const gap of [0, 12, 13, 14, 15, 16, 32, 64]) {
    const proceed = "Please continue TEST-2.";
    for (const [instruction, followup, evidence, complete] of [
      [null, proceed, "research", true],
      [one, proceed, "research", false],
      [defer, proceed, "unchecked", true],
      [a, proceed, "revised", true],
      [one, "Please implement TEST-2.", "research", false],
    ] as const) {
      const later = [...Array.from({ length: gap }, () => "Any updates?"), followup, b];
      yield { instruction, evidence, complete, inspect: false, later, first: undefined };
    }
  }
}

it.effect("keeps both requested outcomes across partial lists, deferral and restart", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const failures: string[] = [];
    for (const history of ["captured", "legacy"] as const) {
      for (const { instruction, evidence, complete, inspect, later, first } of issueHistories()) {
        const h = fixture();
        h.issues.push({ ...h.issue, ...example });
        yield* Effect.gen(function* () {
          yield* linkResearch(history, ["TEST-1", "TEST-2"]);
          if (instruction) yield* say(2, instruction);
          if (inspect)
            assert.equal(
              yield* (yield* T4Settle.T4Settle).refusal(pm),
              first,
              instruction ?? undefined,
            );
          if (evidence !== "research") Object.assign(h.issue, revised);
          if (evidence === "unchecked") h.issue.checked = 1;
          yield* say(3, later);
          const fresh = yield* T4Settle.T4Settle.pipe(Effect.provide(Layer.fresh(T4Settle.layer)));
          const result = yield* refusal(fresh);
          yield* fresh.sweep;
          if (
            result !== (complete ? undefined : recovery.scope) ||
            h.closed.join() !== (complete ? pm.id : "")
          ) {
            const steps = [
              history,
              instruction,
              inspect && "inspect",
              evidence,
              later.length > 2 && later.length - 2 + " updates",
              ...later.slice(-2),
            ];
            failures.push(steps.filter(Boolean).join(" → ") + " → " + (result ?? h.closed.join()));
          }
        }).pipe(Effect.provide(h.layer));
        yield* sql`DELETE FROM orchestration_v2_projection_turn_items WHERE thread_id = ${pm.id}`;
      }
    }
    assert.deepEqual(failures, []);
  }).pipe(Effect.provide(database), Effect.provideService(References.MinimumLogLevel, "Warning")),
);

it.effect(
  "requires reconciliation even when all five outcomes are checked before the first close",
  () =>
    Effect.gen(function* () {
      for (const history of ["captured", "legacy", "timeout"] as const) {
        const h = fixture();
        yield* Effect.gen(function* () {
          h.faults.evidenceTimeout = history === "timeout";
          yield* linkResearch(history);
          h.faults.evidenceTimeout = false;
          yield* say(2, expanded);
          Object.assign(h.issue, { ...allMilestones, checked: 5 });
          const fresh = yield* T4Settle.T4Settle.pipe(Effect.provide(Layer.fresh(T4Settle.layer)));
          const trace = history + " → expanded → checked";
          assert.isFalse(yield* request(fresh), trace);
          assert.isFalse(yield* request(fresh), trace + " → retry");
          yield* fresh.sweep;
          assert.isEmpty(h.closed, trace);
          yield* say(3, "I confirm TEST-2 covers all requested outcomes.");
          assert.isFalse(yield* request(fresh), trace + " → wrong issue");
          yield* say(4, confirm);
          assert.isTrue(yield* request(fresh), trace + " → confirmed");
          yield* fresh.sweep;
          assert.deepEqual(h.closed, [pm.id], trace);
        }).pipe(Effect.provide(h.layer.pipe(Layer.provideMerge(database))));
      }
    }),
);

// No intermediate inspection may remember the instruction for the restarted reader.
it.effect("preserves scope, pauses, stops and deferrals through neutral messages and cards", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const shortest = new Map<string, number>();
    const messages = [
      "Any news?",
      "Understood.",
      "How is it going?",
      "Sounds good!",
      "Where are we at with this?",
      "Thanks!",
    ];
    const cards = ["Acknowledged", "Any updates?", "Thanks!", "Where are we at with this?"];
    for (const [name, instruction, expected] of [
      ["ordinary", null, undefined],
      ["broaden", expanded, recovery.scope],
      ["pause", "Pause this project.", recovery.pause],
      ["stop", "Stop this project.", undefined],
      ["defer", "Defer TEST-1.", undefined],
    ] as const) {
      for (const channel of ["chat", "card"] as const) {
        const neutral = channel === "card" ? cards : messages;
        for (const count of [0, 8, 9, 15, 16, 17, 31, 32, 33, 64, 65, 128, 129, 144]) {
          const h = fixture();
          yield* Effect.gen(function* () {
            yield* linkResearch("captured");
            h.issue.completed = name === "ordinary" || name === "broaden";
            if (instruction) yield* say(2, instruction, channel === "card" && name === "broaden");
            yield* say(
              3,
              Array.from({ length: count }, (_, i) => neutral[i % neutral.length]!),
              channel === "card",
            );
            const fresh = yield* T4Settle.T4Settle.pipe(
              Effect.provide(Layer.fresh(T4Settle.layer)),
            );
            const trace = name + " → neutral " + channel + " → restart";
            if ((yield* fresh.refusal(pm)) !== expected && !shortest.has(trace))
              shortest.set(trace, count);
            if ((count === 65 || count === 144) && !h.issue.completed) {
              yield* say(count + 3, name === "defer" ? "Resume TEST-1." : "Resume this project.");
              assert.equal(
                yield* fresh.refusal(pm),
                recovery.scope,
                trace + " → resume unfinished work",
              );
            }
          }).pipe(Effect.provide(h.layer));
          // Only the T3 projection database is shared between these isolated, in-memory histories.
          yield* sql`DELETE FROM orchestration_v2_projection_turn_items WHERE thread_id = ${pm.id}`;
        }
      }
    }
    assert.deepEqual([...shortest], [], "shortest neutral suffix changing each decision");
  }).pipe(Effect.provide(database), Effect.provideService(References.MinimumLogLevel, "Warning")),
);

it.effect("isolates an unreadable history and honors a newer direct pause and stop", () => {
  const h = fixture();
  return Effect.gen(function* () {
    const store = yield* T4Store.T4Store;
    yield* linkResearch("captured");
    yield* say(2, expanded);
    assert.equal(yield* (yield* T4Settle.T4Settle).refusal(pm), recovery.scope);
    yield* say(3, "Pause this project.");
    // Distinct decisions for other issues exhaust eight pages of sixteen. None lifts the pause.
    yield* say(
      4,
      Array.from({ length: 144 }, (_, i) => "Defer TEST-" + (i + 2) + "."),
    );
    yield* change(store, "independent", true);
    yield* TestClock.adjust("11 minutes");
    const fresh = yield* T4Settle.T4Settle.pipe(Effect.provide(Layer.fresh(T4Settle.layer)));
    assert.equal((yield* Effect.flip(fresh.request(pm))).refused, recovery.unavailable);
    yield* fresh.sweep;
    assert.isEmpty(h.closed);
    yield* sweep;
    yield* sweep;
    assert.deepEqual(
      h.attempts.map((c) => c.threadId),
      [owner.id],
    );
    assert.deepEqual(
      h.accepted.map((c) => c.threadId),
      [owner.id],
    );
    yield* say(148, "Pause this project.");
    assert.equal(yield* fresh.refusal(pm), recovery.pause);
    yield* sweep;
    yield* say(149, "Stop this project.");
    yield* sweep;
    assert.equal(h.attempts.length, 1);
    yield* fresh.request(pm);
    yield* fresh.sweep;
    assert.deepEqual(h.closed, [pm.id]);
  }).pipe(Effect.provide(h.layer.pipe(Layer.provideMerge(database))));
});

it.effect.each(["choice", "text", "chat"] as const)(
  "resumes and reconciles observed work after 144 neutral replies via %s",
  (channel) => {
    const h = fixture();
    return Effect.gen(function* () {
      yield* linkResearch("captured");
      yield* say(2, expanded);
      yield* say(3, "Pause this project.");
      yield* say(
        4,
        Array.from({ length: 144 }, (_, i) =>
          channel === "choice"
            ? "Acknowledged"
            : channel === "text"
              ? "Any updates?"
              : "Thanks" + " ".repeat(i) + "!",
        ),
        channel !== "chat",
      );
      const fresh = yield* T4Settle.T4Settle.pipe(Effect.provide(Layer.fresh(T4Settle.layer)));
      assert.equal(yield* fresh.refusal(pm), recovery.pause);
      yield* say(148, "Resume this project.");
      Object.assign(h.issue, revised);
      assert.equal(yield* fresh.refusal(pm), recovery.scope);
      yield* TestClock.adjust("11 minutes");
      yield* sweep;
      yield* sweep;
      assert.deepEqual(
        h.accepted.map((c) => c.threadId),
        [pm.id],
      );
      yield* say(149, confirm);
      yield* fresh.request(pm);
      yield* fresh.sweep;
      assert.deepEqual(h.closed, [pm.id]);
    }).pipe(Effect.provide(h.layer.pipe(Layer.provideMerge(database))));
  },
);

it.effect("binds confirmation to an observed checklist and the current request", () => {
  const h = fixture();
  return Effect.gen(function* () {
    yield* linkResearch("captured");
    const settle = yield* T4Settle.T4Settle;
    yield* say(2, "Where are we at with this? Also implement the remaining milestones.");
    assert.isFalse(yield* request(settle), "status with new work");
    Object.assign(h.issue, unrelatedAddition);
    assert.isFalse(yield* request(settle), "checked but irrelevant addition");
    Object.assign(h.issue, {
      revision: "f836e93874c5dd04d468379c496f1c16905de650b463e77cc21cd5e4d7404994",
      outcomes: ["V7tZ3SEg3ab7tFTbQTcfHg", "otLKXfu7GuGAAfFmW_ebZw"],
    });
    assert.isFalse(yield* request(settle), "two replacements for the original tasks");
    yield* say(3, confirm);
    Object.assign(h.issue, { ...allMilestones, checked: 5 });
    assert.isFalse(yield* request(settle), "confirmation before observing new tasks");
    yield* say(4, confirm);
    assert.isTrue(yield* request(settle));
    Object.assign(h.issue, {
      revision: "d22a379408ead68f647a291c32593a3fd24d7c975133bb1032c3abe38936185d",
      outcomes: [
        "9rfGZE2e9prtpiEZBx6eog",
        "ZJHD0g05Rzta4mYStwlrzg",
        "o5o6kryCxifbwWh3SS3oPA",
        "o7CzYMnBXuJvUGrzg3sz2A",
        "tOrhHzSyV6B_8QNbPUdqWA",
      ],
    });
    yield* settle.sweep;
    assert.isEmpty(h.closed, "tasks edited after confirmation");
    assert.isFalse(yield* request(settle), "same count, different tasks");
    yield* say(5, confirm);
    yield* settle.request(pm);
    yield* say(6, "Also verify on each supported operating system.");
    yield* settle.sweep;
    assert.isEmpty(h.closed, "new instruction after confirmation");
    assert.isFalse(yield* request(settle));
  }).pipe(Effect.provide(h.layer.pipe(Layer.provideMerge(database))));
});

it.effect("keeps a pause quiet and honors an explicit stop once the assignment is resolved", () => {
  const h = fixture();
  h.issue.completed = false;
  return Effect.gen(function* () {
    const store = yield* T4Store.T4Store;
    const settle = yield* T4Settle.T4Settle;
    yield* say(0, "Finish the entire project.");
    yield* TestClock.setTime(Date.parse(link.linkedAt));
    yield* store.linkIssue(link);
    assert.isFalse(yield* request(settle));
    yield* say(2, "Pause this work.");
    assert.equal((yield* settle.inspect(pm)).state, "held");
    yield* say(3, "Thanks!");
    yield* say(4, "Where are we at with this?");
    assert.equal((yield* settle.inspect(pm)).state, "held");
    assert.isFalse(yield* request(settle));
    yield* sweep;
    assert.isEmpty(h.attempts, "scope marker → user pause");
    yield* say(5, "Stop after this milestone.");
    assert.equal(yield* settle.refusal(pm), recovery.scope, "the retained milestone is unfinished");
    h.issue.completed = true;
    assert.isUndefined(yield* settle.refusal(pm), "the retained milestone is done");
    h.issue.completed = false;
    yield* change(store, "assignment", true);
    yield* say(6, "Stop this project.");
    yield* TestClock.adjust("11 minutes");
    yield* sweep;
    assert.isEmpty(h.attempts, "explicit stop → quiet assignment");
    assert.isFalse(yield* request(settle), "the outstanding result still binds");
    yield* change(store, "assignment", false);
    assert.isTrue(yield* request(settle));
    yield* settle.sweep;
    yield* sweep;
    assert.isEmpty(h.attempts);
    assert.deepEqual(h.closed, [pm.id]);
  }).pipe(Effect.provide(h.layer.pipe(Layer.provideMerge(database))));
});

it.effect(
  "keeps a Done milestone with no assignments open across compaction and shipment until scope is met",
  () => {
    const h = fixture();
    return Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const settle = yield* T4Settle.T4Settle;
      yield* linkResearch("captured");
      yield* say(2, expanded);
      assert.isEmpty(yield* store.openHandoffs());
      const refused = yield* Effect.flip(settle.request(pm));
      assert.match(refused.refused, /scope|criteria|outcome/i);
      assert.include(compactionContextText(yield* readThreadContext(pm.id)), expanded);
      yield* store.updateRelease({ ...release, state: "merged" });
      const fresh = yield* T4Settle.T4Settle.pipe(Effect.provide(Layer.fresh(T4Settle.layer)));
      assert.isFalse(yield* request(fresh));
      yield* sweep;
      assert.isEmpty(h.attempts, "genuine release in progress");
      yield* store.updateRelease({ ...release, state: "shipped", releaseId: "first" });
      assert.isFalse(yield* request(fresh), "stale research still checked");
      const wake = yield* wakeSourcesFor(pm.id);
      assert.equal(wake?.completion?.reason, "scope");
      yield* sweep;
      yield* store.updateRelease({ ...release, state: "shipped", releaseId: "first" });
      yield* sweep;
      assert.deepEqual(
        h.accepted.map((c) => c.threadId),
        [pm.id],
      );
      assert.match(h.accepted[0]!.text, /scope|outcome/i);
      Object.assign(h.issue, allMilestones);
      assert.isFalse(yield* request(fresh), "one of five completed");
      h.issue.checked = 5;
      assert.isFalse(yield* request(fresh), "all five checked without reconciliation");
      yield* say(3, confirm);
      assert.isTrue(yield* request(fresh), "all five completed and confirmed");
      yield* fresh.sweep;
      assert.deepEqual(h.closed, [pm.id]);
      assert.isNotOk(yield* store.meta("completion-open:" + pm.id));
    }).pipe(Effect.provide(h.layer.pipe(Layer.provideMerge(database))));
  },
);

// A run fork inherits the source history. Its own projection contains no copies of those items.
const acceptFork = Effect.fnUntraced(function* (shells: ReturnType<typeof fixture>["shells"]) {
  const now = yield* DateTime.now;
  const target: OrchestrationV2ThreadShell = {
    ...owner,
    createdAt: now,
    updatedAt: now,
    lineage: { parentThreadId: pm.id, rootThreadId: pm.id, relationshipToParent: "fork" },
    forkedFrom: { type: "run", threadId: pm.id, runId: RunId.make("fork-point") },
  };
  shells.set(target.id, target);
  const store = yield* T4Store.T4Store;
  const fork = {
    sourceThreadId: pm.id,
    targetThreadId: target.id,
    forkedAt: DateTime.formatIso(now),
  };
  yield* store.transferLinearIssues(fork);
  assert.isEmpty(yield* store.issueLinks(pm.id));
  assert.deepEqual(
    (yield* store.issueLinks(target.id)).map((item) => item.identifier),
    [link.identifier],
  );
  return { target, fork };
});

it.effect.each(["ordinary", "expanded", "paused"] as const)(
  "preserves %s work when an accepted fork precedes the first close request",
  (scenario) => {
    const h = fixture();
    return Effect.gen(function* () {
      yield* linkResearch("captured");
      if (scenario !== "ordinary")
        yield* say(2, scenario === "paused" ? "Pause this project." : expanded);
      yield* TestClock.adjust("1 minute");
      const store = yield* T4Store.T4Store;
      const { target } = yield* acceptFork(h.shells);
      const fresh = yield* T4Settle.T4Settle.pipe(Effect.provide(Layer.fresh(T4Settle.layer)));
      const result = yield* refusal(fresh, target);
      yield* fresh.sweep;
      const reason =
        scenario === "paused"
          ? recovery.pause
          : scenario === "expanded"
            ? recovery.scope
            : undefined;
      assert.deepEqual(
        [result, h.closed],
        [reason, reason ? [] : [target.id]],
        scenario + " → fork → restart → close",
      );
      if (scenario === "paused") yield* change(store, "independent", true);
      yield* TestClock.adjust("11 minutes");
      yield* sweep;
      yield* sweep;
      assert.deepEqual(
        h.accepted.map((command) => command.threadId),
        scenario === "expanded" ? [target.id] : [],
        scenario + " → fork → restart → recovery",
      );
    }).pipe(Effect.provide(h.layer.pipe(Layer.provideMerge(database))));
  },
);

it.effect.each(["link only", "direct instruction"] as const)(
  "recovers the accepted fork just once after transfer replay with %s",
  (history) => {
    const h = fixture();
    h.issue.checked = 0;
    return Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const settle = yield* T4Settle.T4Settle;
      if (history === "direct instruction") yield* linkResearch("captured");
      else {
        yield* TestClock.setTime(Date.parse(link.linkedAt));
        yield* store.linkIssue(link);
        yield* settle.capture(pm.id, [link.identifier], link.linkedAt);
      }
      h.shells.set(ci.id, ci);
      yield* change(store, "checks", true);
      yield* change(store, "checks", false);
      assert.isFalse(yield* request(settle), "answering a handoff did not move the issue");
      yield* TestClock.adjust("4 minutes");
      const { target, fork } = yield* acceptFork(h.shells);
      yield* settle.request(pm);
      yield* settle.sweep;
      assert.deepEqual(h.closed, [pm.id]);
      yield* TestClock.adjust("11 minutes");
      yield* sweep;
      const delivered = () => h.accepted.map((command) => command.threadId);
      assert.deepEqual(delivered(), [owner.id], "refused → accepted transfer → scan");
      yield* store.transferLinearIssues(fork);
      const fresh = yield* T4Settle.T4Settle.pipe(Effect.provide(Layer.fresh(T4Settle.layer)));
      assert.equal((yield* Effect.flip(fresh.request(target))).refused, recovery.scope);
      yield* sweep;
      assert.deepEqual(delivered(), [owner.id], "replay → restart → same refusal → scan");
      h.issue.checked = 1;
      yield* fresh.request(target);
      yield* fresh.sweep;
      assert.deepEqual(h.closed, [pm.id, owner.id]);
    }).pipe(Effect.provide(h.layer.pipe(Layer.provideMerge(database))));
  },
);

const first = {
  ...release,
  state: "shipped" as const,
  releaseId: "first",
  deployedSha: "a".repeat(40),
  at: "2026-01-01T00:10:00Z",
};
const verifiedAt = "2026-01-01T00:30:00Z";

it.effect("rechecks which outcomes are still due after a deferral, including at dispatch", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const failures: string[] = [];
    for (const [scenario, state, reason, due] of [
      ["last issue", "clear", "none", undefined],
      ["at dispatch", "clear", "none", undefined],
      ["other completed", "unknown", "unavailable", undefined],
      ["other completed and card resume", "unknown", "unavailable", undefined],
      ["other unfinished", "blocked", "scope", recovery.scope],
      ["other deferred", "blocked", "scope", recovery.scope],
      ["resume", "blocked", "scope", recovery.scope],
      ["new request", "blocked", "scope", recovery.scope],
      ["card answer", "blocked", "scope", recovery.scope],
      ["assignment", "blocked", "incoming", recovery.incoming],
      ["verification", "blocked", "verification", recovery.verification],
    ] as const) {
      const h = fixture();
      const armed = scenario === "verification";
      h.issue.checked = armed ? 1 : 0;
      if (
        scenario === "other completed" ||
        scenario === "other completed and card resume" ||
        scenario === "other unfinished"
      )
        h.issues.push({ ...h.issue, ...example, checked: scenario === "other unfinished" ? 0 : 1 });
      yield* Effect.gen(function* () {
        const store = yield* T4Store.T4Store;
        yield* linkResearch(
          "captured",
          h.issues.map((i) => i.identifier),
        );
        if (armed) yield* store.updateRelease(first);
        const settle = yield* T4Settle.T4Settle;
        assert.equal(
          yield* refusal(settle),
          armed ? recovery.verification : recovery.scope,
          scenario,
        );
        assert.isOk(yield* store.meta("completion-open:" + pm.id), scenario);
        const defer = scenario === "other deferred" ? "Defer TEST-2." : "Defer TEST-1.";
        if (scenario === "at dispatch") {
          const item = turnItem(2, defer, false);
          yield* TestClock.setTime(Date.parse(item.updated_at));
          h.faults.race =
            sql`INSERT INTO orchestration_v2_projection_turn_items ${sql.insert([item])}`.pipe(
              Effect.asVoid,
              Effect.orDie,
            );
        } else yield* say(2, defer, scenario === "card answer");
        if (scenario === "new request") yield* say(3, "Implement the remaining stages for TEST-1.");
        if (scenario === "resume") yield* say(3, "Resume TEST-1.");
        if (scenario === "other completed and card resume") yield* say(3, "Resume TEST-1.", true);
        if (scenario === "assignment") yield* change(store, "question", true);
        yield* TestClock.adjust("11 minutes");
        // Check Stop guidance before a new closure request can refresh the stored obligation.
        const guidance = { version: 1, state, reason } as const;
        const trace = "refusal → " + scenario + " → scan";
        yield* sweep;
        h.faults.race = Effect.void;
        assert.deepEqual(yield* settle.inspect(pm), guidance, trace);
        if (scenario === "at dispatch") assert.equal(h.attempts.length, 1);
        const firstScan = h.accepted.map((c) => c.threadId);
        yield* TestClock.adjust("1 day");
        yield* sweep.pipe(Effect.provide(Layer.fresh(T4Ledger.layer)));
        const fresh = yield* T4Settle.T4Settle.pipe(Effect.provide(Layer.fresh(T4Settle.layer)));
        assert.deepEqual(yield* fresh.inspect(pm), guidance, trace + " → replay → restart");
        const sent = h.accepted.map((c) => c.threadId);
        if (firstScan.join() !== (due ? pm.id : ""))
          failures.push(trace + " → " + JSON.stringify(firstScan));
        else if (sent.join() !== firstScan.join())
          failures.push(trace + " → replay → " + JSON.stringify(sent));
        else if (due) {
          const notice = armed
            ? /verification/i
            : scenario === "assignment"
              ? /t3_owed/
              : /scope|outcome/i;
          assert.match(h.accepted[0]!.text, notice, trace);
        }
        if (scenario === "at dispatch") {
          // A later resume must revive the original obligation without a new close attempt.
          yield* say(144, "Resume TEST-1.");
          yield* TestClock.adjust("11 minutes");
          yield* sweep;
          yield* sweep;
          const resumed = h.accepted.slice(sent.length).map((c) => c.threadId);
          if (resumed.join() !== pm.id)
            failures.push(
              trace + " → restart → resume → scan → replay → " + JSON.stringify(resumed),
            );
          yield* say(146, defer);
        }
        assert.equal(yield* refusal(fresh), due, scenario);
        yield* fresh.sweep;
        assert.deepEqual(h.closed, due ? [] : [pm.id], scenario);
      }).pipe(Effect.provide(h.layer));
      yield* sql`DELETE FROM orchestration_v2_projection_turn_items WHERE thread_id = ${pm.id}`;
    }
    assert.deepEqual(failures, []);
  }).pipe(
    Effect.provideService(ReleaseVerifier, {
      supports: () => true,
      resolve: () => Effect.succeed(null),
    }),
    Effect.provide(database),
  ),
);

it.effect("keeps new work open after every previous issue was deferred", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const failures: string[] = [];
    const csv = "Please add a CSV export and verify it.";
    const confirmation = "I confirm TEST-2 covers all requested outcomes.";
    for (const prior of [false, true]) {
      for (const [scenario, text, clear] of [
        ["direct", csv, false],
        ["both deferred", csv, false],
        ["format", "Also add support for UTF-8 text files and verify it.", false],
        ["after stop", csv, false],
        ["card", "Resume TEST-1.", true],
        ["direct resume", "Resume TEST-1.", false],
        ["status", "Any updates?", true],
        ["link only", csv, false],
        ["too early", csv, false],
        ["changed tasks", csv, false],
        ["wrong issue", csv, false],
        ["confirmed", csv, true],
        ["checklist", csv, true],
      ] as const) {
        const h = fixture();
        h.issue.checked = 0;
        if (scenario === "both deferred") h.issues.push({ ...h.issue, ...example });
        yield* Effect.gen(function* () {
          const ids = h.issues.map((i) => i.identifier);
          yield* linkResearch("captured", ids);
          if (prior) assert.equal(yield* refusal(yield* T4Settle.T4Settle), recovery.scope);
          yield* say(2, "Defer " + ids.join(" and ") + ".");
          if (scenario === "after stop") yield* say(3, "Stop this project.");
          yield* say(4, text, scenario === "card");
          if (scenario === "too early") yield* say(5, confirmation);
          if (
            [
              "link only",
              "too early",
              "changed tasks",
              "wrong issue",
              "confirmed",
              "checklist",
            ].includes(scenario)
          ) {
            yield* TestClock.adjust("1 minute");
            const linkedAt = DateTime.formatIso(yield* DateTime.now);
            const replacement = {
              ...h.issue,
              identifier: "TEST-2",
              total: 2,
              checked: 2,
              // Checked tasks “Add a CSV export” and “Verify the export”.
              revision: "7736e30e8188886866c3d85fce0b99e9ed5b4945373b6bf9f54a758f9f8d36b3",
              outcomes: ["7hEw9wAEunnsVw815QPIjA", "TIj17xmJt9ld-iumANjbUw"],
            };
            h.issues.push(replacement);
            yield* (yield* T4Store.T4Store).linkIssue({ ...link, identifier: "TEST-2", linkedAt });
            yield* T4Settle.captureLinked({ threadId: pm.id, identifiers: ["TEST-2"], linkedAt });
            if (
              scenario === "confirmed" ||
              scenario === "changed tasks" ||
              scenario === "wrong issue"
            ) {
              assert.equal(yield* refusal(yield* T4Settle.T4Settle), recovery.scope, scenario);
              yield* say(5, scenario === "wrong issue" ? confirm : confirmation);
              if (scenario === "changed tasks") Object.assign(replacement, unrelatedAddition);
            }
            if (scenario === "checklist")
              yield* say(5, "TEST-2\n- [ ] Add a CSV export.\n- [ ] Verify the export.");
          }
          const fresh = yield* T4Settle.T4Settle.pipe(Effect.provide(Layer.fresh(T4Settle.layer)));
          const result = yield* refusal(fresh);
          yield* fresh.sweep;
          yield* TestClock.adjust("11 minutes");
          yield* sweep;
          yield* sweep;
          const sent = h.accepted.map((c) => c.threadId);
          if (
            result !== (clear ? undefined : recovery.scope) ||
            h.closed.join() !== (clear ? pm.id : "") ||
            sent.join() !== (clear ? "" : pm.id)
          )
            failures.push(
              [
                prior ? "refused" : "linked",
                "defer",
                scenario,
                h.closed.length + " closes",
                sent.length + " wakes",
              ].join(" → "),
            );
        }).pipe(Effect.provide(h.layer));
        yield* sql`DELETE FROM orchestration_v2_projection_turn_items WHERE thread_id = ${pm.id}`;
      }
    }
    assert.deepEqual(failures, []);
  }).pipe(Effect.provide(database), Effect.provideService(References.MinimumLogLevel, "Warning")),
);

it.effect("distinguishes three histories with identical final release and checklist records", () =>
  Effect.gen(function* () {
    const snapshots = new Set<string>();
    for (const order of [
      ["merge", "check", "ship"],
      ["merge", "ship", "check"],
      ["merge", "ship", "verify", "check"],
    ]) {
      const h = fixture();
      h.issue.checked = 0;
      let verified = false;
      const verifier = Layer.succeed(ReleaseVerifier, {
        supports: () => true,
        resolve: (target) =>
          Effect.succeed(verified ? { ...target, success: true, verifiedAt } : null),
      });
      yield* Effect.gen(function* () {
        yield* start;
        const store = yield* T4Store.T4Store;
        const settle = yield* T4Settle.T4Settle;
        yield* store.linkIssue(link);
        const trace: string[] = [];
        for (const event of order) {
          trace.push(event);
          if (event === "merge")
            yield* store.updateRelease({ ...release, state: "merged", at: "2026-01-01T00:05:00Z" });
          if (event === "ship") yield* store.updateRelease(first);
          if (event === "check") h.issue.checked = 1;
          if (event === "verify") verified = true;
          const safe = trace.includes("verify") && trace.includes("check");
          assert.equal(yield* request(settle), safe, trace.join(" → "));
        }
        const rows = yield* store.releaseQueue({ shippedSince: "" });
        assert.lengthOf(rows, 1);
        assert.equal(rows[0]!.state, "shipped");
        snapshots.add(JSON.stringify([rows, h.issue]));
        yield* settle.sweep;
        assert.deepEqual(h.closed, order.includes("verify") ? [pm.id] : [], trace.join(" → "));
      }).pipe(Effect.provide(h.layer.pipe(Layer.provide(verifier))));
    }
    assert.equal(snapshots.size, 1);
  }).pipe(Effect.provide(database)),
);

it.effect("rechecks ownership after verifier I/O, including a failed read and unrelated work", () =>
  Effect.gen(function* () {
    for (const event of ["reassigned", "owed", "read fault", "unrelated"] as const) {
      const h = fixture();
      let beforeReply = Effect.void;
      let proof: VerificationEvidence | undefined;
      const verifier = Layer.succeed(ReleaseVerifier, {
        supports: () => true,
        resolve: (target) => {
          proof ??= { ...target, success: true, verifiedAt };
          return beforeReply.pipe(Effect.as(proof));
        },
      });
      yield* Effect.gen(function* () {
        yield* start;
        const store = yield* T4Store.T4Store;
        const settle = yield* T4Settle.T4Settle;
        yield* store.updateRelease(first);
        assert.isTrue(yield* request(settle));
        const pair = { fromThreadId: event === "unrelated" ? rm.id : pm.id, toThreadId: owner.id };
        beforeReply = Effect.gen(function* () {
          if (event === "reassigned") {
            yield* store.updateRelease({ ...first, ownerThreadId: owner.id });
          } else {
            yield* store.recordHandoff({
              ...pair,
              kind: "handoff",
              fromTitle: pair.fromThreadId,
              projectId: pm.projectId,
              summary: "review",
            });
            h.faults.read = event === "read fault";
          }
        }).pipe(Effect.orDie);
        yield* settle.sweep;
        const trace = "verified → request → verifier → " + event;
        assert.deepEqual(h.closed, event === "unrelated" ? [pm.id] : [], trace);
        if (event !== "reassigned") assert.lengthOf(yield* store.openHandoffs(), 1, trace);
        if (event === "unrelated") return;
        beforeReply = Effect.void;
        h.faults.read = false;
        if (event === "read fault") assert.deepEqual(h.notices, [pm.id], trace);
        if (event === "reassigned") {
          assert.isFalse(yield* Effect.isSuccess(settle.request(owner)), trace + " → old proof");
          proof = undefined;
          yield* settle.request(owner);
        } else {
          yield* change(store, "assignment", false);
          yield* settle.request(pm);
        }
        yield* settle.sweep;
        assert.deepEqual(h.closed, [event === "reassigned" ? owner.id : pm.id], trace + " → retry");
      }).pipe(Effect.provide(h.layer.pipe(Layer.provide(verifier))));
    }
  }).pipe(Effect.provide(database)),
);

it.effect("rejects changed scope and a new deployment even when the PR stays the same", () => {
  const h = fixture();
  let proof: VerificationEvidence | null = null;
  let supported = true;
  let current: boolean | undefined;
  const verifier = ReleaseVerifier.of({
    supports: () => supported,
    resolve: (target) => {
      if (current !== undefined) proof = { ...target, success: current, verifiedAt };
      return Effect.succeed(proof);
    },
  });
  return Effect.gen(function* () {
    yield* start;
    const store = yield* T4Store.T4Store;
    const settle = yield* T4Settle.T4Settle;
    yield* store.linkIssue(link);
    yield* store.updateRelease(first);
    assert.isFalse(yield* request(settle), "missing evidence");
    supported = false;
    assert.isFalse(yield* request(settle), "resolver no longer available");
    supported = true;
    current = false;
    assert.isFalse(yield* request(settle), "failed verification");
    current = true;
    assert.isTrue(yield* request(settle), "first verified");
    current = undefined;
    yield* store.updateRelease(first);
    assert.isTrue(yield* request(settle), "duplicate report");
    Object.assign(h.issue, {
      total: 2,
      checked: 2,
      revision: "96287f98cb1cab06d98ea4863b443f885fa94ffdb7033bb8503d91379e9516fd",
      outcomes: ["2C1OFLlzdMWjA8vQbJIIGg", "ZJHD0g05Rzta4mYStwlrzg"],
    });
    yield* settle.sweep;
    assert.isEmpty(h.closed, "checked criteria changed after request");
    assert.isFalse(yield* request(settle), "proof for the previous scope");
    current = true;
    assert.isTrue(yield* request(settle), "new scope verified");
    current = undefined;
    yield* store.queueRelease({ ...release, at: "2026-01-01T00:15:00Z" });
    yield* store.updateRelease({
      ...first,
      releaseId: "second",
      deployedSha: "b".repeat(40),
      at: "2026-01-01T00:20:00Z",
    });
    yield* settle.sweep;
    assert.isEmpty(h.closed, "second deployment after request");
    assert.isFalse(yield* request(settle), "first proof cannot cover second");
    assert.equal((yield* settle.inspect(pm)).reason, "verification");
    current = true;
    assert.isTrue(yield* request(settle));
    yield* settle.sweep;
    assert.deepEqual(h.closed, [pm.id]);
  }).pipe(
    Effect.provide(h.layer),
    Effect.provideService(ReleaseVerifier, verifier),
    Effect.provide(database),
  );
});
