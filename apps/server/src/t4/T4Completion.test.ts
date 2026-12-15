// @effect-diagnostics nodeBuiltinImport:off -- tests write temporary host provenance files.
// @effect-diagnostics processEnvInEffect:off -- tests set T4_SYSTEM_MESSAGES_FILE.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  AuthOrchestrationReadScope,
  AuthSessionId,
  type CardReconciliationBinding,
  type OrchestrationV2ThreadShell,
  ProjectId,
  ProviderThreadId,
  ThreadId,
} from "@t3tools/contracts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as HttpRouter from "effect/http/HttpRouter";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";

import { EnvironmentAuth } from "../auth/EnvironmentAuth.ts";
import { liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as ProcessRunner from "../processRunner.ts";
import { resetSystemMessagesCache } from "./systemMessages.ts";
import {
  isScopeRefusal,
  recovery,
  ReleaseVerifier,
  type VerificationEvidence,
} from "./T4Completion.ts";
import * as T4Config from "./T4Config.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Http from "./T4Http.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4Settle from "./T4Settle.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Store from "./T4Store.ts";
import { cardFeedbackAnswerDigest } from "./T4ThreadContext.ts";

const id = ThreadId.make("pm:demo");
const expectScope = (reason: string | undefined, detail?: string | RegExp) => {
  expect(isScopeRefusal(reason), String(reason)).toBe(true);
  if (typeof detail === "string") expect(reason).toContain(detail);
  else if (detail) expect(reason).toMatch(detail);
};
const peer = ThreadId.make("child:demo");
const projectId = ProjectId.make("t4:isolated");
const at = (hour: number) =>
  DateTime.formatIso(DateTime.makeUnsafe(Date.parse("2026-12-13T00:00:00Z") + hour * 3600000));
const readInput = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.Struct({ issues: Schema.Array(Schema.String) })),
);
const encode = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const delivery = {
  projectId,
  pr: 408,
  ownerThreadId: id,
  releaseId: "manual:isolated-408",
  deployedSha: "a".repeat(40),
  at: at(18),
  state: "shipped",
} as const;

// Checked lists from the isolated Linear helper, with each task bound to its own outcome.
const milestones = {
  total: 3,
  checked: 3,
  revision: "9ab4b8ca3a4903a85a24e9b3171911425702f5b36e76fa1a455a00498864719f",
  outcomes: ["k00ltAP5P22sOVXn0He-sQ", "o7CzYMnBXuJvUGrzg3sz2A", "qdzCkZ-9YwBHqySow02pTA"],
};
const firstTwo = {
  total: 2,
  checked: 2,
  revision: "9a66be3dc50c81bf7f0922c5815c53d852379181d9eea39c2da9b85751a30a0d",
  outcomes: ["k00ltAP5P22sOVXn0He-sQ", "o7CzYMnBXuJvUGrzg3sz2A"],
};
const withoutVerification = {
  total: 3,
  checked: 3,
  revision: "91a2596942d29d700e73109369ac02aa762e4d92104ec4d623efaf9ec4ec7cb8",
  outcomes: ["V7tZ3SEg3ab7tFTbQTcfHg", "k00ltAP5P22sOVXn0He-sQ", "o7CzYMnBXuJvUGrzg3sz2A"],
};

const fixture = Effect.fn("completion.fixture")(function* () {
  yield* TestClock.setTime(Date.parse(at(23)));
  const store = yield* T4Store.T4Store;
  const sql = yield* SqlClient.SqlClient;
  yield* sql`CREATE TABLE orchestration_v2_projection_turn_items (
    thread_id TEXT, ordinal INTEGER, type TEXT, status TEXT, payload_json TEXT
  )`;
  yield* sql`CREATE TABLE orchestration_v2_projection_messages (
    thread_id TEXT, message_id TEXT, role TEXT, updated_at TEXT
  )`;
  const event = (
    hour: number,
    text: string,
    mode: "user" | "agent" | "system" | "answer" = "user",
    target = id,
    messageId?: string,
  ) => {
    const base = {
      id: `event-${hour}`,
      threadId: target,
      runId: null,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: hour,
      status: "completed",
      title: null,
      startedAt: at(hour),
      updatedAt: at(hour),
      completedAt: at(hour),
    };
    const item =
      mode === "answer"
        ? {
            ...base,
            type: "user_input_request",
            requestId: "choice",
            questions: [
              {
                id: "q",
                header: "Plan",
                question: "Continue?",
                options: [{ label: "Approve", description: "Continue" }],
              },
            ],
            questionAnswer: {
              requestId: "choice",
              answers: { q: text },
              attachmentsByQuestionId: {},
            },
          }
        : {
            ...base,
            type: "user_message",
            messageId: messageId ?? `msg-${hour}`,
            inputIntent: "steer",
            text,
            createdBy: mode,
            creationSource: mode === "user" ? "web" : mode === "system" ? "server" : "mcp",
            attachments: [],
          };
    return sql`INSERT INTO orchestration_v2_projection_turn_items VALUES
      (${target}, ${hour}, ${item.type}, 'completed', ${encode(item)})`;
  };
  const card = (
    hour: number,
    header: string,
    question: string,
    options: ReadonlyArray<string>,
    answer: string | ReadonlyArray<string>,
    target = id,
    answeredBy?: "user" | "agent",
    reconciliation?: CardReconciliationBinding,
  ) => {
    const item = {
      id: `card-${hour}`,
      threadId: target,
      runId: null,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: hour,
      status: "completed",
      title: null,
      startedAt: at(hour),
      updatedAt: at(hour),
      completedAt: at(hour),
      type: "user_input_request",
      requestId: `req-${hour}`,
      questions: [
        {
          id: "q",
          header,
          question,
          options: options.map((label) => ({ label, description: label })),
        },
      ],
      questionAnswer: {
        requestId: `req-${hour}`,
        answers: { q: answer },
        attachmentsByQuestionId: {},
        ...(answeredBy ? { answeredBy } : {}),
        ...(reconciliation ? { reconciliation } : {}),
      },
    };
    return sql`INSERT INTO orchestration_v2_projection_turn_items VALUES
      (${target}, ${hour}, 'user_input_request', 'completed', ${encode(item)})`;
  };
  const shell = (threadId: ThreadId): OrchestrationV2ThreadShell => ({
    ...liveThreadShell(threadId, { activeRunId: null }),
    projectId,
    status: "completed",
  });
  const issue = {
    identifier: "DEMO-1",
    completed: true,
    total: 1,
    checked: 1,
    openChildren: 0,
    revision: "2129113f6d20b093ab1073c48255c3013e9e0d8c9cdb68c8e36b641a3e150ee4",
    outcomes: ["k00ltAP5P22sOVXn0He-sQ"],
  };
  const state = {
    retired: 0,
    shared: false,
    reopen: false,
    shell: shell(id),
    issue,
    evidence: null as VerificationEvidence | null,
    batch: undefined as ((ids: ReadonlyArray<string>) => string) | undefined,
    stdout: undefined as string | undefined,
    calls: 0,
    dispatched: 0,
    duringRead: Effect.void as Effect.Effect<void>,
    failRead: false,
    answers: [] as string[],
  };
  const dependencies = Layer.mergeAll(
    Layer.succeed(T4Store.T4Store, store),
    Layer.succeed(SqlClient.SqlClient, sql),
    NodeCrypto.layer,
    NodeServices.layer,
    FileSystem.layerNoop({
      readDirectory: () => Effect.succeed(["dev-retire"]),
      exists: () => Effect.succeed(true),
    }),
    Layer.succeed(T4Config.T4ServerConfig, {
      ...T4Config.defaultT4ServerConfig,
      devRetireGlob: "scripts/*dev-retire",
    }),
    Layer.mock(ThreadManagement.ThreadManagementService)({
      getThreadShell: (target) =>
        state.failRead
          ? Effect.fail(new Error("unavailable") as never)
          : Effect.succeed(target === id ? state.shell : shell(target)),
      getShellSnapshot: (options) => {
        expect(options?.location).toBe("active");
        if (options?.worktreePath === "/isolated") {
          const others = state.shared ? [shell(peer)] : [];
          const result = { threads: [state.shell, ...others], archivedThreads: [] };
          if (state.reopen) state.shell = shell(id);
          return Effect.succeed(result as never);
        }
        expect(options?.threadIds).toEqual([peer]);
        return Effect.succeed({ threads: [shell(peer)], archivedThreads: [] } as never);
      },
      getThreadRecords: () => Effect.succeed({ subagents: [] } as never),
      dispatch: (command) =>
        Effect.sync(() => {
          expect(command.type).toBe("thread.settle");
          state.dispatched++;
          state.shell = { ...state.shell, settledOverride: "settled" };
          return { sequence: 1 } as never;
        }),
    }),
    Layer.mock(T4Delivery.T4Delivery)({
      deliver: ({ text }) =>
        Effect.sync(() => {
          state.answers.push(text);
          return {} as never;
        }),
    }),
    Layer.mock(ProcessRunner.ProcessRunner)({
      run: (input) =>
        Effect.gen(function* () {
          if (input.command === "/isolated/scripts/dev-retire") {
            expect(state.dispatched).toBe(1);
            state.retired++;
            return { code: 0 } as never;
          }
          expect(input).toMatchObject({
            command: "/defaults/bin/t4-completion-evidence",
            args: [],
            cwd: "/",
            timeout: "6 seconds",
            maxOutputBytes: 65536,
            env: { PATH: "/usr/local/bin:/usr/bin:/bin" },
          });
          const inputIds = readInput(input.stdin).issues;
          expect(inputIds.length > 0 && inputIds.length <= 16).toBe(true);
          state.calls++;
          yield* state.duringRead;
          return {
            code: 0,
            timedOut: false,
            stdout:
              state.batch?.(inputIds) ??
              state.stdout ??
              encode({ version: 1, status: "ok", issues: [state.issue] }),
          } as never;
        }),
    }),
    Layer.mock(EnvironmentAuth)({
      authenticateHttpRequest: () =>
        Effect.succeed({
          sessionId: AuthSessionId.make("dashboard"),
          subject: "dashboard",
          method: "bearer-access-token",
          scopes: [AuthOrchestrationReadScope],
        }),
    }),
  );
  const boot = (armed = false) =>
    Layer.build(
      Layer.fresh(T4Settle.layer).pipe(
        Layer.provideMerge(T4Ledger.layer),
        Layer.provideMerge(
          armed
            ? Layer.succeed(ReleaseVerifier, {
                supports: (project) => project === projectId,
                resolve: () => Effect.succeed(state.evidence),
              })
            : Layer.empty,
        ),
        Layer.provideMerge(dependencies),
      ),
    );
  const service = Effect.fn("completion.service")(function* (armed = false) {
    return Context.get(yield* boot(armed), T4Settle.T4Settle);
  });
  const link = store.linkIssue({
    threadId: id,
    provider: "linear",
    identifier: issue.identifier,
    linkedAt: at(12),
    title: null,
    url: null,
  });
  const ask = (fromThreadId: string, toThreadId: string) =>
    store.recordHandoff({
      fromThreadId,
      toThreadId,
      kind: "spawn",
      projectId,
      fromTitle: "Demo",
      summary: "private",
    });
  return { store, sql, state, boot, service, event, card, link, ask, shell };
});

const layer = Layer.mergeAll(
  T4Store.layer.pipe(Layer.provide(T4Sql.layerMemory)),
  NodeSqliteClient.layer({ filename: ":memory:" }),
).pipe(Layer.provide(NodeCrypto.layer), Layer.provide(NodeServices.layer));

it.effect(
  "keeps a broadened, checked research brief open through shipment, restart and compaction",
  () =>
    Effect.gen(function* () {
      const { store, state, service, event, link } = yield* fixture();
      yield* TestClock.setTime(Date.parse(at(21)));
      yield* event(11, "Research how to make this project easier to change.");
      yield* link;
      yield* event(
        13,
        "Carry the whole project through implementation and verification across all milestones, including the remaining four after the first release.",
      );
      yield* store.updateRelease(delivery);
      yield* event(19, "Stop this project", "agent");
      yield* event(20, "Approve", "answer");
      const guard = yield* service();
      expectScope(
        (yield* guard.request(state.shell).pipe(Effect.flip)).refused,
        "later user request",
      );
      const marker = yield* store.meta(`completion-open:${id}`);
      expect(marker).toMatch(/"reason":"scope"/);
      expect(marker).not.toContain("milestones");
      yield* event(21, "Any update?");
      const restarted = yield* service();
      expectScope(yield* restarted.refusal(state.shell), "later user request");
      expect(yield* store.meta(`completion-open:${id}`)).toBe(marker);
      Object.assign(state.issue, {
        total: 5,
        revision: "6780d588898d3276ebbafe1e904676910b5f494013f37b460cdeb8ef5bd1df32",
        outcomes: [
          "V7tZ3SEg3ab7tFTbQTcfHg",
          "k00ltAP5P22sOVXn0He-sQ",
          "o7CzYMnBXuJvUGrzg3sz2A",
          "otLKXfu7GuGAAfFmW_ebZw",
          "qdzCkZ-9YwBHqySow02pTA",
        ],
      });
      expectScope(yield* restarted.refusal(state.shell), "4 of 5 criteria unchecked");
      state.issue.checked = 5;
      state.issue.openChildren = 1;
      expectScope(yield* restarted.refusal(state.shell), "1 open child");
      state.issue.openChildren = 0;
      expectScope(yield* restarted.refusal(state.shell), "later user request");
      yield* TestClock.setTime(Date.parse(at(22)));
      yield* event(22, "I confirm DEMO-1 covers all requested outcomes.");
      yield* restarted.request(state.shell);
      yield* restarted.sweep;
      expect(state.dispatched).toBe(1);
      expect(yield* store.meta(`completion-open:${id}`)).toBeFalsy();
    }).pipe(Effect.provide(layer)),
);

it.effect(
  "compares the original outcomes with the latest request before the first close, even after a restart",
  () =>
    Effect.gen(function* () {
      const { state, service, event, link, store } = yield* fixture();
      yield* event(11, "Research the problem.");
      yield* link;
      const original = yield* service();
      yield* original.capture(id, ["DEMO-1"], at(12));
      const tasks =
        "DEMO-1\n- [ ] Research the problem.\n- [ ] Implement the remaining milestones.\n- [ ] Verify each deployed outcome.";
      yield* event(13, tasks);
      const revised = { ...state.issue, ...milestones };
      state.issue = revised;
      yield* original.capture(id, ["DEMO-1"], at(12));
      expect(state.calls).toBe(1);
      const guard = yield* service();
      expect(yield* guard.refusal(state.shell)).toBeUndefined();
      yield* guard.request(state.shell);
      state.issue = { ...revised, ...withoutVerification };
      yield* guard.sweep;
      expect(state.dispatched).toBe(0);
      yield* event(14, "Where are we at with this? Also cover the remaining environments.");
      expectScope(yield* guard.refusal(state.shell), "later user request");
      state.issue = { ...revised, ...firstTwo };
      expectScope(yield* guard.refusal(state.shell), "1 previously recorded outcome missing");
      const other = {
        identifier: "DEMO-2",
        provider: "linear",
        threadId: id,
        linkedAt: at(15),
        title: null,
        url: null,
      };
      yield* store.linkIssue(other);
      const unrelated = {
        ...revised,
        identifier: other.identifier,
        total: 4,
        checked: 4,
        revision: "c11794e7bf9fdf8e76f48d75eba6c1eb59d6e91c4f09e87f46d7118dadea8fa7",
        outcomes: [
          "V7tZ3SEg3ab7tFTbQTcfHg",
          "k00ltAP5P22sOVXn0He-sQ",
          "o7CzYMnBXuJvUGrzg3sz2A",
          "qdzCkZ-9YwBHqySow02pTA",
        ],
      };
      state.stdout = encode({ version: 1, status: "ok", issues: [revised, unrelated] });
      expectScope(yield* guard.refusal(state.shell), "DEMO-1");
      yield* store.unlinkIssue({ ...other, identifier: "DEMO-1" });
      state.stdout = encode({ version: 1, status: "ok", issues: [unrelated] });
      expectScope(yield* guard.refusal(state.shell), "Previously linked issue(s) unlinked");
    }).pipe(Effect.provide(layer)),
);

it.effect(
  "keeps legacy requirements through retries until the exact checklist can be upgraded",
  () =>
    Effect.gen(function* () {
      const { store, state, service, link, event } = yield* fixture();
      yield* event(11, "Research the problem and implement the remaining milestones.");
      yield* link;
      const key = "completion-baseline:" + id;
      const original = {
        identifier: state.issue.identifier,
        total: firstTwo.total,
        revision: firstTwo.revision,
        observedAt: at(12),
        scopeAt: "",
        confirmed: false,
      };
      yield* store.setMeta(key, encode({ original: [original.identifier], items: [original] }));
      const guard = yield* service();
      state.issue = { ...state.issue, ...milestones };
      expectScope(yield* guard.refusal(state.shell), "previously recorded outcome missing");
      const restarted = yield* service();
      expectScope(yield* restarted.refusal(state.shell), "previously recorded outcome missing");
      state.issue = { ...state.issue, ...firstTwo };
      expect(yield* restarted.refusal(state.shell)).toBeUndefined();
      const upgraded = yield* store.meta(key);
      state.issue = { ...state.issue, ...milestones, checked: 2 };
      expectScope(yield* restarted.refusal(state.shell), "1 of 3 criteria unchecked");
      expect(
        yield* store.writeCompletion({
          threadId: id,
          links: yield* store.issueLinks(id),
          expected: upgraded,
          baseline: "",
        }),
      ).toBe(false);
      state.issue = { ...state.issue, ...firstTwo };
      expectScope(
        yield* (yield* service()).refusal(state.shell),
        "1 previously recorded outcome missing",
      );
      yield* event(
        24,
        "DEMO-1\n- [ ] Research the problem.\n- [ ] Implement the remaining milestones.",
      );
      yield* TestClock.setTime(Date.parse(at(24)));
      yield* restarted.request(state.shell);
      yield* restarted.sweep;
      expect(state.dispatched).toBe(1);
    }).pipe(Effect.provide(layer)),
);

it.effect("moves only the accepted checklist on a partial fork into existing work", () =>
  Effect.gen(function* () {
    const { store, state, service, link, shell, event } = yield* fixture();
    const guard = yield* service();
    const assignment =
      "DEMO-1:\n- [ ] Research the problem.\n- [ ] Implement the remaining milestones.\n- [ ] Verify each deployed outcome.";
    yield* event(11, assignment);
    yield* link;
    const tasks = new Map([
      ["DEMO-1", milestones],
      ["DEMO-2", firstTwo],
      ["DEMO-3", withoutVerification],
    ]);
    state.batch = (ids) =>
      encode({
        version: 1,
        status: "ok",
        issues: ids.map((identifier) => ({ ...state.issue, identifier, ...tasks.get(identifier) })),
      });
    yield* guard.capture(id, ["DEMO-1"], at(12));
    for (const [threadId, identifier] of [
      [id, "DEMO-2"],
      [peer, "DEMO-3"],
    ] as const) {
      yield* store.linkIssue({
        threadId,
        identifier,
        linkedAt: at(14),
        provider: "linear",
        title: null,
        url: null,
      });
      yield* guard.capture(threadId, [identifier], at(14));
    }
    tasks.set("DEMO-1", { ...milestones, checked: 2 });
    tasks.set("DEMO-3", { ...withoutVerification, checked: 1 });
    expectScope(yield* guard.refusal(state.shell));
    expectScope(yield* guard.refusal(shell(peer)));
    const key = "completion-open:" + peer;
    const previous = yield* store.meta(key);
    const fork = { sourceThreadId: id, targetThreadId: peer, forkedAt: at(13) };
    yield* store.transferLinearIssues(fork);
    const combined = yield* store.meta(key);
    expect(combined).not.toBe(previous);
    yield* store.transferLinearIssues(fork);
    const fresh = yield* service();
    expectScope(yield* fresh.refusal(shell(peer)));
    expect(yield* store.meta(key)).toBe(combined);
    tasks.set("DEMO-3", withoutVerification);
    tasks.set("DEMO-1", withoutVerification);
    expectScope(yield* fresh.refusal(shell(peer)));
    expect(yield* fresh.refusal(state.shell)).toBeUndefined();
    tasks.set("DEMO-1", milestones);
    tasks.set("DEMO-3", firstTwo);
    expectScope(yield* fresh.refusal(shell(peer)));
    tasks.set("DEMO-3", withoutVerification);
    expect(yield* fresh.refusal(shell(peer))).toBeUndefined();
    yield* event(16, assignment);
    yield* store.transferLinearIssues(fork);
    expectScope(yield* fresh.refusal(state.shell), "Assigned issue(s) not linked");
    yield* event(17, "Defer DEMO-1.");
    expect(yield* fresh.refusal(state.shell)).toBeUndefined();
    yield* event(18, "Also verify the new export on mobile.");
    expectScope(yield* fresh.refusal(state.shell), "later user request");
  }).pipe(Effect.provide(layer)),
);

it.effect("preserves a newer verification marker and a late hold on the same baseline", () =>
  Effect.gen(function* () {
    const { store, state, service, link } = yield* fixture();
    const guard = yield* service();
    yield* link;
    state.issue.checked = 0;
    expectScope(yield* guard.refusal(state.shell));
    const key = "completion-open:" + id;
    const prior = yield* store.meta(key);
    state.issue.checked = 1;
    state.duringRead = store.setKeepOpen(id, { at: at(18), by: "user" }).pipe(Effect.orDie);
    expect(yield* guard.refusal(state.shell)).toBe(recovery.pause);
    expect(yield* store.meta(key)).toBe(prior);
    yield* store.setKeepOpen(id, null);
    const update = {
      threadId: id,
      links: yield* store.issueLinks(id),
      expected: yield* store.meta("completion-baseline:" + id),
      expectedMarker: prior,
    };
    const pending = encode({ version: 1, reason: "verification", revision: "d".repeat(64) });
    expect(yield* store.writeCompletion({ ...update, marker: pending })).toBe(true);
    expect(yield* store.writeCompletion({ ...update, marker: "" })).toBe(false);
    expect(yield* store.meta(key)).toBe(pending);
  }).pipe(Effect.provide(layer)),
);

it.effect("does not install a late link observation or resurrect a transferred obligation", () =>
  Effect.gen(function* () {
    const { store, state, service, link, shell, event } = yield* fixture();
    const guard = yield* service();
    yield* link;
    state.stdout = "unavailable";
    yield* guard.capture(id, ["DEMO-1"], at(12));
    state.stdout = undefined;
    state.duringRead = event(13, "Extend delivery to every milestone").pipe(
      Effect.asVoid,
      Effect.orDie,
    );
    yield* guard.capture(id, ["DEMO-1"], at(12));
    expect(yield* store.meta(`completion-baseline:${id}`)).toBeUndefined();
    state.duringRead = Effect.void;
    expectScope(yield* guard.refusal(state.shell));
    const fork = { sourceThreadId: id, targetThreadId: peer, forkedAt: at(14) };
    const marker = yield* store.meta(`completion-open:${id}`);
    state.duringRead = store.transferLinearIssues(fork).pipe(Effect.orDie);
    Object.assign(state.issue, firstTwo);
    expect(yield* guard.refusal(state.shell)).toBe(recovery.unavailable);
    state.duringRead = Effect.void;
    yield* store.transferLinearIssues(fork);
    expect(yield* store.meta(`completion-open:${id}`)).toBeFalsy();
    expect(yield* store.meta(`completion-open:${peer}`)).toBe(marker);
    expect(yield* guard.refusal(state.shell)).toBeUndefined();
    yield* TestClock.setTime(Date.parse(at(20)));
    expectScope(yield* guard.refusal(shell(peer)));
    yield* TestClock.setTime(Date.parse(at(21)));
    yield* event(21, "I confirm DEMO-1 covers all requested outcomes.", "user", peer);
    expect(yield* guard.refusal(shell(peer))).toBeUndefined();
    expect(yield* store.meta(`completion-open:${peer}`)).toBeFalsy();
  }).pipe(Effect.provide(layer)),
);

it.effect(
  "carries only accepted scope and a pause across successive forks without a prior refusal",
  () =>
    Effect.gen(function* () {
      const { store, state, service, link, shell, event } = yield* fixture();
      const child = ThreadId.make("fork:next");
      yield* link;
      yield* event(13, "Implement every outstanding milestone.");
      yield* event(14, "Pause this project.");
      yield* store.updateRelease(delivery);
      const first = { sourceThreadId: id, targetThreadId: peer, forkedAt: at(15) };
      yield* event(16, "Stop this project.");
      yield* store.transferLinearIssues(first);
      const frozen = yield* store.meta("completion-fork:" + peer);
      expect(frozen).not.toContain("milestone");
      yield* store.transferLinearIssues(first);
      expect(yield* store.meta("completion-fork:" + peer)).toBe(frozen);
      expect(yield* (yield* service()).refusal(shell(peer))).toBe(recovery.pause);
      yield* store.transferLinearIssues({
        sourceThreadId: peer,
        targetThreadId: child,
        forkedAt: at(17),
      });
      const fresh = yield* service();
      expect(yield* fresh.refusal(shell(child))).toBe(recovery.pause);
      yield* event(18, "Resume this project.", "user", child);
      yield* TestClock.setTime(Date.parse(at(19)));
      expectScope(yield* fresh.refusal(shell(child)));
      yield* event(20, "DEMO-1 matches the entire scope.", "user", child);
      expect(yield* fresh.refusal(shell(child))).toBeUndefined();
      expect(yield* store.releaseQueue({ ownerThreadId: child, shippedSince: "" })).toHaveLength(0);
      expect(yield* store.releaseQueue({ ownerThreadId: id, shippedSince: "" })).toHaveLength(1);
      expect(state.dispatched).toBe(0);
    }).pipe(Effect.provide(layer)),
);

it.effect("keeps the same reminder after transfer until the requested outcomes change", () =>
  Effect.gen(function* () {
    const { state, store, event, service, shell, link } = yield* fixture();
    yield* event(11, "Research the current workflow.");
    yield* link;
    yield* store.updateRelease(delivery);
    state.issue.checked = 0;
    const guard = yield* service();
    expectScope(yield* guard.refusal(state.shell));
    const first = yield* store.meta("completion-open:" + id);
    const fork = { sourceThreadId: id, targetThreadId: peer, forkedAt: at(14) };
    yield* store.transferLinearIssues(fork);
    yield* store.transferLinearIssues(fork);
    yield* event(15, "Any update on DEMO-1?", "user", peer);
    const fresh = yield* service();
    expectScope(yield* fresh.refusal(shell(peer)));
    expect(yield* store.meta("completion-open:" + peer)).toBe(first);
    yield* event(16, "Did this ship? Include UTF-16 export as well.", "user", peer);
    expectScope(yield* fresh.refusal(shell(peer)));
    const second = yield* store.meta("completion-open:" + peer);
    expect(second).not.toBe(first);
    Object.assign(state.issue, { ...firstTwo, checked: 0 });
    expectScope(yield* fresh.refusal(shell(peer)));
    expect(yield* store.meta("completion-open:" + peer)).not.toBe(second);
  }).pipe(Effect.provide(layer)),
);

it.effect("keeps new work on the current owner when it cites another owner's issue", () =>
  Effect.gen(function* () {
    const { state, store, event, service, link } = yield* fixture();
    yield* link;
    yield* store.linkIssue({
      threadId: peer,
      provider: "linear",
      identifier: "OTHER-9",
      linkedAt: at(12),
      url: null,
      title: null,
    });
    const guard = yield* service();
    yield* event(13, "Another owner is responsible for OTHER-9.");
    yield* event(14, "Thanks for the quick update!");
    expect(yield* guard.refusal(state.shell)).toBeUndefined();
    yield* event(15, "Implement the new export and verify its signature. Compare with OTHER-9.");
    yield* TestClock.setTime(Date.parse(at(16)));
    expectScope(yield* guard.refusal(state.shell));
    yield* event(17, "DEMO-1 covers all requested outcomes.");
    expect(yield* guard.refusal(state.shell)).toBeUndefined();
    yield* event(18, "For DEMO-1 add support for UTF-16. See https://example.invalid/OTHER-9.");
    expectScope(yield* guard.refusal(state.shell));
    expect((yield* store.issueLinks(id)).map((row) => row.identifier)).toEqual(["DEMO-1"]);
    expect((yield* store.issueLinks(peer)).map((row) => row.identifier)).toEqual(["OTHER-9"]);
  }).pipe(Effect.provide(layer)),
);

it.effect(
  "keeps earlier assignments across neutral pages, an unrelated request and a global pause",
  () =>
    Effect.gen(function* () {
      const { state, store, service, event, link } = yield* fixture();
      yield* link;
      yield* store.linkIssue({
        identifier: "DEMO-2",
        threadId: id,
        provider: "linear",
        linkedAt: at(12),
        title: null,
        url: null,
      });
      state.batch = (ids) =>
        encode({
          version: 1,
          status: "ok",
          issues: ids.map((identifier) => ({
            ...state.issue,
            identifier,
            ...(identifier === "DEMO-2" ? milestones : {}),
          })),
        });
      yield* event(13, "Finish the remaining work for DEMO-1.");
      for (let i = 0; i < 16; i++) yield* event(14 + i, "Any news?");
      yield* event(30, "Pause this project.");
      yield* event(31, "Please continue DEMO-2.");
      const guard = yield* service();
      expect(yield* guard.refusal(state.shell)).toBe(recovery.pause);
      yield* event(32, "Resume this project.");
      yield* event(
        33,
        "DEMO-2\n- [ ] Research the problem.\n- [ ] Implement the remaining milestones.\n- [ ] Verify each deployed outcome.",
      );
      expectScope(yield* guard.refusal(state.shell));
    }).pipe(Effect.provide(layer)),
);

it.effect("uses a later direct deferral for local inspection until the assignment changes", () =>
  Effect.gen(function* () {
    const { state, service, store, link, event, ask } = yield* fixture();
    yield* link;
    state.issue.checked = 0;
    const guard = yield* service();
    expectScope(yield* guard.refusal(state.shell));
    const key = "completion-open:" + id;
    const marker = yield* store.meta(key);
    yield* event(13, "Defer DEMO-1.", "answer");
    expect((yield* guard.inspect(state.shell)).reason).toBe("scope");
    yield* event(14, "Defer DEMO-1.");
    const restarted = yield* service();
    expect((yield* restarted.inspect(state.shell)).reason).toBe("none");
    yield* event(15, "Resume DEMO-1.", "answer");
    expect((yield* restarted.inspect(state.shell)).reason).toBe("none");
    yield* ask(peer, id);
    expect((yield* restarted.inspect(state.shell)).reason).toBe("incoming");
    yield* store.settleHandoffs({ fromThreadId: peer, toThreadId: id });
    yield* event(16, "Resume DEMO-1.");
    expect((yield* restarted.inspect(state.shell)).reason).toBe("scope");
    yield* event(17, "Defer DEMO-1.");
    yield* event(
      18,
      "Please restart the implementation for DEMO-1 and verify the remaining stages.",
    );
    expect((yield* restarted.inspect(state.shell)).reason).toBe("scope");
    expect(yield* store.meta(key)).toBe(marker);
    expect(state.calls).toBe(1);
    expectScope(yield* restarted.refusal(state.shell));
  }).pipe(Effect.provide(layer)),
);

it.effect("preserves work requested after the last deferral until a replacement covers it", () =>
  Effect.gen(function* () {
    const { state, service, store, link, event } = yield* fixture();
    yield* link;
    yield* event(13, "Defer DEMO-1.");
    yield* event(14, "Also add support for UTF-8 text files and verify it.");
    yield* TestClock.setTime(Date.parse(at(15)));
    const guard = yield* service();
    expect((yield* guard.inspect(state.shell)).reason).toBe("scope");
    expectScope(yield* guard.refusal(state.shell));
    expect(state.calls).toBe(0);
    const identifier = "DEMO-2";
    yield* store.linkIssue({
      identifier,
      threadId: id,
      provider: "linear",
      linkedAt: at(15),
      url: null,
      title: null,
    });
    state.issue.identifier = identifier;
    yield* guard.capture(id, [identifier], at(15));
    expectScope(yield* guard.refusal(state.shell));
    Object.assign(state.issue, {
      revision: "92d990b5fad9f0c2d732e91be18423d560a18ad5fe1f505b98e8978f62e35183",
      outcomes: ["Ki0bKGsrflNiYHZSOvF50Q"],
    });
    expectScope(yield* guard.refusal(state.shell));
    yield* TestClock.setTime(Date.parse(at(16)));
    yield* event(16, "DEMO-2\n- [ ] Add support for UTF-8 text files and verify it.");
    const restarted = yield* service();
    expect(yield* restarted.refusal(state.shell)).toBeUndefined();
    expect(yield* store.issueLinks(id)).toHaveLength(2);
  }).pipe(Effect.provide(layer)),
);

it.effect("checks every batch and respects only direct dispositions for the named issues", () =>
  Effect.gen(function* () {
    const { state, service, store, event } = yield* fixture();
    const guard = yield* service();
    const ids = Array.from({ length: 17 }, (_, i) => "DEMO-" + (101 + i));
    for (const identifier of ids)
      yield* store.linkIssue({
        identifier,
        threadId: id,
        provider: "linear",
        linkedAt: at(12),
        url: null,
        title: "later",
      });
    let partial = true;
    state.batch = (keys) =>
      encode({
        version: 1,
        status: "ok",
        issues: keys
          .filter((k) => !partial || k !== ids[16])
          .map((identifier) => ({
            ...state.issue,
            identifier,
            completed: !ids.slice(12).includes(identifier),
          })),
      });
    expect(yield* guard.refusal(state.shell)).toBe(recovery.unavailable);
    partial = false;
    yield* guard.capture(id, ids, at(12));
    const captured = yield* store.meta(`completion-baseline:${id}`);
    for (const identifier of ids) expect(captured).toContain('"' + identifier + '"');
    expectScope(yield* guard.refusal(state.shell));
    const defer = "Defer " + ids.slice(12).join(", ") + ".";
    yield* event(13, defer, "agent");
    expectScope(yield* guard.refusal(state.shell));
    yield* event(14, "Defer DEMO-113.");
    expect((yield* guard.inspect(state.shell)).reason).toBe("scope");
    yield* event(15, defer);
    yield* event(16, "Where are we at with this?");
    expect((yield* guard.inspect(state.shell)).state).toBe("unknown");
    expect(yield* guard.refusal(state.shell)).toBeUndefined();
    expect(yield* store.issueLinks(id)).toHaveLength(17);
    yield* event(17, "Restart the implementation for DEMO-117 and verify the remaining stages.");
    yield* event(
      18,
      "DEMO-101\n- [ ] Research the problem.\n- [ ] Implement the remaining milestones.\n- [ ] Verify each deployed outcome.",
    );
    expectScope(yield* guard.refusal(state.shell));
  }).pipe(Effect.provide(layer)),
);

it.effect(
  "rejects quoted, premature and card-supplied confirmations for an older linked scope",
  () =>
    Effect.gen(function* () {
      const { state, service, event, link } = yield* fixture();
      const guard = yield* service();
      yield* link;
      yield* event(13, "Implement and verify all milestones.");
      const confirmation = "I confirm DEMO-1 covers all requested outcomes.";
      yield* event(14, confirmation);
      yield* TestClock.setTime(Date.parse(at(15)));
      expectScope(yield* guard.refusal(state.shell));
      yield* event(16, confirmation, "answer");
      yield* event(17, "Example: " + confirmation);
      yield* TestClock.setTime(Date.parse(at(18)));
      expectScope(yield* guard.refusal(state.shell));
      yield* event(19, "I do not confirm DEMO-1 covers all requested outcomes.");
      yield* event(20, "If all checks pass, DEMO-1 covers everything I asked for.");
      yield* TestClock.setTime(Date.parse(at(21)));
      expectScope(yield* guard.refusal(state.shell));
      yield* event(22, "DEMO-1 covers everything I asked for.");
      yield* TestClock.setTime(Date.parse(at(23)));
      yield* guard.request(state.shell);
      Object.assign(state.issue, firstTwo);
      yield* guard.sweep;
      expect(state.dispatched).toBe(0);
    }).pipe(Effect.provide(layer)),
);

it.effect("requires the named assignment even when an existing issue has identical tasks", () =>
  Effect.gen(function* () {
    const { state, service, store, event, link } = yield* fixture();
    const guard = yield* service();
    yield* link;
    yield* event(
      13,
      "DEMO-2\n- [ ] Research the problem.\n- [ ] Implement the remaining milestones.\n- [ ] Verify each deployed outcome.",
    );
    const revised = { ...state.issue, ...milestones };
    state.issue = revised;
    expectScope(yield* guard.refusal(state.shell));
    yield* store.linkIssue({
      threadId: id,
      identifier: "DEMO-2",
      provider: "linear",
      linkedAt: at(14),
      title: null,
      url: null,
    });
    const other = { ...revised, identifier: "DEMO-2" };
    state.stdout = encode({
      version: 1,
      status: "ok",
      issues: [revised, { ...other, ...withoutVerification }],
    });
    expectScope(yield* guard.refusal(state.shell));
    state.stdout = encode({ version: 1, status: "ok", issues: [revised, other] });
    expect(yield* guard.refusal(state.shell)).toBeUndefined();
    yield* event(15, "Extend the project to every region using DEMO-2 as an example.");
    yield* TestClock.setTime(Date.parse(at(16)));
    expectScope(yield* guard.refusal(state.shell));
    yield* event(17, "DEMO-2 matches the full scope.");
    expectScope(yield* guard.refusal(state.shell));
    yield* event(18, "I confirm that DEMO-1 and DEMO-2 include everything I requested.");
    expect(yield* guard.refusal(state.shell)).toBeUndefined();
  }).pipe(Effect.provide(layer)),
);

it.effect("keeps active native goals open and permits finished unlinked work without Linear", () =>
  Effect.gen(function* () {
    const { state, service, store } = yield* fixture();
    const guard = yield* service();
    state.shell = { ...state.shell, goal: { objective: "Deliver all changes", status: "active" } };
    expectScope(yield* guard.refusal(state.shell));
    const key = "completion-open:" + id;
    const previous = yield* store.meta(key);
    expect(previous).not.toContain("Deliver all changes");
    expect(previous).toContain("9ce68ce5e52724535291d1492f0b611c0c5dd6132a579e2983c00816e8d52148");
    expect(previous).toContain('"only":true');
    expect(previous).toContain('"active":true');
    expectScope(yield* guard.refusal(state.shell));
    expect(yield* store.meta(key)).toBe(previous);
    state.shell = {
      ...state.shell,
      goal: { objective: "Deliver all changes", status: "complete" },
    };
    expect((yield* guard.inspect(state.shell)).reason).toBe("none");
    expect(yield* guard.refusal(state.shell)).toBeUndefined();
    const current = yield* guard.authorize(state.shell);
    expect(yield* current).toBe(true);
    yield* guard.request(state.shell);
    const completed = state.shell;
    state.shell = { ...completed, activeProviderThreadId: ProviderThreadId.make("replacement") };
    expect(yield* current).toBe(false);
    state.shell = {
      ...completed,
      goal: { objective: "Verify another outcome", status: "complete" },
    };
    expect(yield* current).toBe(false);
    yield* guard.sweep;
    expect(state.dispatched).toBe(0);
    expect(state.calls).toBe(0);
  }).pipe(Effect.provide(layer)),
);

it.effect("separates issue deferrals from an independently unfinished native goal", () =>
  Effect.gen(function* () {
    const { state, service, store, link, event } = yield* fixture();
    const guard = yield* service();
    yield* link;
    state.issue.checked = 0;
    const objective = "Verify delivery";
    for (const status of ["blocked", "usage_limited", "budget_limited", "active"] as const) {
      state.shell = { ...state.shell, goal: { objective, status } };
      expectScope(yield* guard.refusal(state.shell));
      const marker = yield* store.meta("completion-open:" + id);
      expect(marker).toContain('"only":false');
      expect(marker).toContain('"active":' + (status === "active"));
      expect(marker).not.toContain(objective);
    }
    yield* event(13, "Defer DEMO-1.");
    expect((yield* guard.inspect(state.shell)).reason).toBe("scope");
    state.shell = { ...state.shell, goal: { objective, status: "complete" } };
    expect((yield* guard.inspect(state.shell)).reason).toBe("none");
    expect(yield* guard.refusal(state.shell)).toBeUndefined();
    expect(state.calls).toBe(4);
  }).pipe(Effect.provide(layer)),
);

it.effect(
  "respects an actual pause, narrowing and renewed instructions without treating a synthetic notice as a decision",
  () =>
    Effect.gen(function* () {
      const { state, service, event, link } = yield* fixture();
      yield* link;
      const guard = yield* service();
      state.issue.completed = false;
      yield* event(13, "Pause this project");
      yield* event(14, "Did this ship?");
      yield* event(15, "Resume the project", "answer");
      expect((yield* guard.inspect(state.shell)).state).toBe("held");
      expect(yield* guard.refusal(state.shell)).toBe(recovery.pause);
      yield* event(16, "Only deliver the first milestone.");
      expectScope(yield* guard.refusal(state.shell));
      state.issue.completed = true;
      expect(yield* guard.refusal(state.shell)).toBeUndefined();
      yield* event(17, "Resume the remaining work", "answer");
      expectScope(yield* guard.refusal(state.shell));
      yield* event(18, "Resume the remaining work");
      yield* event(19, "[T3 Code: Stop this project]");
      expectScope(yield* guard.refusal(state.shell));
      yield* event(20, "Stop");
      for (let i = 0; i < 16; i++) yield* event(21 + i, "Any updates?");
      const restarted = yield* service();
      expect(yield* restarted.refusal(state.shell)).toBe(recovery.pause);
      yield* event(37, "Cancel this project.");
      expect(yield* restarted.refusal(state.shell)).toBeUndefined();
    }).pipe(Effect.provide(layer)),
);

it.effect(
  "rechecks silent changes and failed reads after helper I/O and at a restarted sweep",
  () =>
    Effect.gen(function* () {
      const { store, state, service, ask, link } = yield* fixture();
      const guard = yield* service();
      yield* link;
      state.shell = { ...state.shell, worktreePath: "/isolated" };
      for (const change of [
        "incoming",
        "outgoing",
        "snooze",
        "watch",
        "hold",
        "fault",
        "release",
      ] as const) {
        state.duringRead = Effect.void;
        yield* guard.request(state.shell);
        state.duringRead = Effect.gen(function* () {
          if (change === "incoming") yield* ask(peer, id);
          if (change === "outgoing") yield* ask(id, peer);
          if (change === "hold") yield* store.setKeepOpen(id, { at: at(19), by: "user" });
          if (change === "snooze")
            state.shell = {
              ...state.shell,
              snoozedUntil: DateTime.makeUnsafe("2026-12-14T02:00:00Z"),
            };
          if (change === "watch")
            yield* store.setMeta("workflow-run-watches", encode([{ threadId: id }]));
          if (change === "fault") state.failRead = true;
          if (change === "release") yield* store.updateRelease({ ...delivery, state: "held" });
        }).pipe(Effect.orDie);
        const restarted = yield* service();
        yield* restarted.sweep;
        expect(state.dispatched, change).toBe(0);
        expect(state.retired, change).toBe(0);
        state.failRead = false;
        state.shell = { ...state.shell, snoozedUntil: null };
        yield* store.settleHandoffs({ fromThreadId: id, toThreadId: peer });
        yield* store.settleHandoffs({ fromThreadId: peer, toThreadId: id });
        yield* store.setKeepOpen(id, null);
        yield* store.setMeta("workflow-run-watches", "[]");
        yield* store.dropRelease(delivery);
      }
      state.duringRead = Effect.void;
      yield* guard.request(state.shell);
      yield* Effect.all([guard.sweep, guard.sweep], { concurrency: 2 });
      expect(state.dispatched).toBe(1);
      expect(state.retired).toBe(1);
    }).pipe(Effect.provide(layer)),
);

it.effect("leaves reopened and shared worktrees for the reaper", () =>
  Effect.gen(function* () {
    const { state, service } = yield* fixture();
    const guard = yield* service();
    for (const reason of ["shared", "reopen"] as const) {
      state[reason] = true;
      state.shell = { ...state.shell, worktreePath: "/isolated", settledOverride: null };
      yield* guard.request(state.shell);
      yield* guard.sweep;
      state[reason] = false;
    }
    expect(state.dispatched).toBe(2);
    expect(state.retired).toBe(0);
  }).pipe(Effect.provide(layer)),
);

it.effect(
  "blocks incomplete, duplicated or unavailable evidence and only closes the completed child",
  () =>
    Effect.gen(function* () {
      const { state, service, store, ask, link, event } = yield* fixture();
      const guard = yield* service();
      yield* event(11, "Implement the delivery.");
      yield* link;
      yield* ask(peer, id);
      expect(yield* guard.refusal(state.shell)).toBe(recovery.incoming);
      yield* store.settleHandoffs({ fromThreadId: peer, toThreadId: id });
      yield* event(13, "Status?");
      const response = (outcomes: string[] | undefined, total = outcomes?.length ?? 1) =>
        encode({
          version: 1,
          status: "ok",
          issues: [{ ...state.issue, outcomes, total, checked: total }],
        });
      const valid = response(state.issue.outcomes);
      for (const stdout of [
        "bad",
        encode({ version: 1, status: "unavailable" }),
        encode({ version: 1, status: "ok", issues: [state.issue, state.issue] }),
        response(undefined),
        response([], 1),
        response(["A".repeat(21) + "R"]),
        response(["?".repeat(22)]),
        response([...state.issue.outcomes, ...state.issue.outcomes]),
        response(firstTwo.outcomes.toReversed()),
        response(Array.from({ length: 129 }, (_, i) => String(i).padStart(21, "0") + "A")),
        valid.padEnd(65536) + "\n",
      ]) {
        state.stdout = stdout;
        expect(yield* guard.refusal(state.shell)).toBe(recovery.unavailable);
      }
      expect(yield* store.meta("completion-baseline:" + id)).toBeUndefined();
      state.stdout = valid.padEnd(65535) + "\n";
      expect(yield* guard.refusal(state.shell)).toBeUndefined();
      state.stdout = undefined;
      yield* store.updateRelease({ ...delivery, state: "merged" });
      expect(yield* guard.refusal(state.shell)).toBe(recovery.release);
      yield* store.updateRelease(delivery);
      state.issue.checked = 0;
      expectScope(yield* guard.refusal(state.shell));
      state.issue.checked = 1;
      yield* guard.request(state.shell);
      yield* guard.sweep;
      expect(state.dispatched).toBe(1);
    }).pipe(Effect.provide(layer)),
);

const proof: VerificationEvidence = {
  projectId,
  pr: 408,
  releaseId: delivery.releaseId,
  deployedSha: delivery.deployedSha,
  shippedAt: delivery.at,
  ownerThreadId: id,
  scopeRevision: "aa5598c670c7f9c9ab8594d942390dad96b52631bfb78d060476b9a719365947",
  success: true,
  verifiedAt: at(19),
};

it.effect(
  "requires independent evidence for the exact assigned release, including after requeue and verifier loss",
  () =>
    Effect.gen(function* () {
      const { state, store, service, event } = yield* fixture();
      const guard = yield* service(true);
      yield* store.updateRelease({ ...delivery, state: "merged", commitSha: "b".repeat(40) });
      yield* store.updateRelease(delivery);
      expect(yield* guard.refusal(state.shell)).toBe(recovery.verification);
      const firstMarker = yield* store.meta("completion-open:" + id);
      for (const wrong of [
        { projectId: "other" },
        { pr: 409 },
        { releaseId: "previous" },
        { ownerThreadId: peer },
        { deployedSha: "b".repeat(40) },
        { scopeRevision: "c".repeat(64) },
        { shippedAt: at(17) },
        { verifiedAt: at(17) },
        { verifiedAt: at(18) },
        { success: false },
      ]) {
        state.evidence = { ...proof, ...wrong };
        expect(yield* guard.refusal(state.shell)).toBe(recovery.verification);
      }
      state.evidence = proof;
      yield* store.updateRelease({
        ...delivery,
        releaseId: "replay",
        deployedSha: "c".repeat(40),
        at: at(20),
      });
      yield* event(20, "I verified everything", "agent");
      yield* guard.request(state.shell);
      const lost = yield* service();
      yield* lost.sweep;
      expect(state.dispatched).toBe(0);
      yield* guard.request(state.shell);
      yield* store.queueRelease({ ...delivery, at: at(20) });
      yield* store.updateRelease({ ...delivery, releaseId: "manual:new", at: at(21) });
      yield* guard.sweep;
      expect(state.dispatched).toBe(0);
      expect(yield* guard.refusal(state.shell)).toBe(recovery.verification);
      expect(yield* store.meta("completion-open:" + id)).not.toBe(firstMarker);
      state.evidence = { ...proof, releaseId: "manual:new", shippedAt: at(21), verifiedAt: at(22) };
      yield* guard.request(state.shell);
      yield* event(23, "Check the second outcome");
      yield* guard.sweep;
      expect(state.dispatched).toBe(0);
    }).pipe(Effect.provide(layer)),
);

it.effect("returns only local completion facts on the thread and Codex wake routes", () =>
  Effect.gen(function* () {
    const { sql, store, state, boot, ask } = yield* fixture();
    const services = yield* boot();
    const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
    yield* Effect.addFinalizer(() => Effect.promise(dispose));
    yield* sql`CREATE TABLE orchestration_v2_projection_provider_turns (thread_id TEXT, payload_json TEXT)`;
    yield* sql`INSERT INTO orchestration_v2_projection_provider_turns VALUES
      (${id}, ${encode({ nativeTurnRef: { driver: "codex", nativeId: "demo-turn" } })})`;
    const get = (path: string) =>
      Effect.promise(async () => {
        const response = await handler(
          new Request(`http://t4.local/api/t4/threads/${path}`),
          Context.makeUnsafe(services.mapUnsafe),
        );
        expect(response.status).toBe(200);
        return response.json();
      });
    for (const reason of ["scope", "verification", "incoming", "pause", "none"] as const) {
      const key = `completion-open:${id}`;
      const marker =
        reason === "scope" || reason === "verification"
          ? encode({ version: 1, reason, revision: "d".repeat(64) })
          : "";
      yield* store.setMeta(key, marker);
      if (reason === "incoming") yield* ask(peer, id);
      if (reason === "pause") yield* store.setKeepOpen(id, { at: at(12), by: "user" });
      const before = yield* store.meta(key);
      expect(before).toBe(marker === "" ? undefined : marker);
      const response = yield* get(`${id}/wake-sources`);
      expect(response).toEqual({
        threadId: id,
        sources: [],
        settling: false,
        exempt: null,
        completion: {
          version: 1,
          state: reason === "pause" ? "held" : reason === "none" ? "clear" : "blocked",
          reason,
        },
      });
      expect(yield* store.meta(key)).toBe(before);
      expect(yield* get("-/wake-sources?codexTurn=demo-turn")).toEqual(response);
      expect(yield* store.meta(key)).toBe(before);
      yield* store.settleHandoffs({ fromThreadId: peer, toThreadId: id });
      yield* store.setKeepOpen(id, null);
    }
    expect(state.calls).toBe(0);
  }).pipe(Effect.provide(layer)),
);

it.effect(
  "allows Home PER-129 flow (switch to offered option F, UI approval, ship, verify) to close without a final question card",
  () =>
    Effect.gen(function* () {
      const { store, state, service, event, card } = yield* fixture();
      yield* TestClock.setTime(Date.parse(at(20)));
      yield* event(
        10,
        "The home dashboard needs some user-friendly cleanup. Let me see five or six different variations.",
      );
      yield* store.linkIssue({
        threadId: id,
        provider: "linear",
        identifier: "PER-129",
        linkedAt: at(11),
        title: "Simplify the Home landing page for everyday use",
        url: null,
      });
      yield* card(
        12,
        "Plan",
        "Which Home layout should I build? You can also reply D, E, F, or describe a mix.",
        ["A · Section tabs (Recommended)", "B · Little house", "C · Today"],
        "A · Section tabs (Recommended)",
      );
      yield* event(13, "Emelia decided she likes the last one, so I think F");
      yield* card(
        15,
        "UI",
        "Approve shipping F, the new Home screen with six illustrated shortcuts?",
        ["Approve", "Changes needed"],
        "Approve",
      );
      yield* store.updateRelease({ ...delivery, pr: 136, at: at(17) });
      state.issue = { ...state.issue, identifier: "PER-129", ...milestones };
      const guard = yield* service();
      expect(yield* guard.refusal(state.shell)).toBeUndefined();
      yield* guard.request(state.shell);
      yield* guard.sweep;
      expect(state.dispatched).toBe(1);
    }).pipe(Effect.provide(layer)),
);

it.effect(
  "allows custom Plan-card choice of an offered alternative and clears stale pre-fix scopeAt",
  () =>
    Effect.gen(function* () {
      const { store, state, service, event, card } = yield* fixture();
      yield* TestClock.setTime(Date.parse(at(20)));
      yield* event(10, "Compare six Home designs.");
      yield* store.linkIssue({
        threadId: id,
        provider: "linear",
        identifier: "PER-129",
        linkedAt: at(11),
        title: null,
        url: null,
      });
      yield* card(
        12,
        "Plan",
        "Which Home layout should I build? You can also reply D, E, F, or describe a mix.",
        ["A · Section tabs (Recommended)", "B · Little house", "C · Today"],
        "F",
      );
      state.issue = { ...state.issue, identifier: "PER-129", ...milestones };
      // Simulate a pre-fix baseline carrying a stale scopeAt from the Plan choice.
      yield* store.setMeta(
        `completion-baseline:${id}`,
        encode({
          original: ["PER-129"],
          items: [
            {
              identifier: "PER-129",
              total: milestones.total,
              revision: milestones.revision,
              observedAt: at(14),
              scopeAt: at(12),
              confirmed: false,
              required: milestones.outcomes,
              requiredAt: at(14),
            },
          ],
        }),
      );
      const guard = yield* service();
      expect(yield* guard.refusal(state.shell)).toBeUndefined();
      yield* guard.request(state.shell);
      yield* guard.sweep;
      expect(state.dispatched).toBe(1);
    }).pipe(Effect.provide(layer)),
);

it.effect.each([
  "choice plus extra work",
  "choice with but modification",
  "choice with second work sentence",
  "unoffered option",
  "switch after UI approval",
  "switch after release shipped",
] as const)(
  "still blocks %s even after a Plan choice card, and rejects card-supplied confirmations",
  (scenario) =>
    Effect.gen(function* () {
      const { store, state, service, event, card } = yield* fixture();
      yield* TestClock.setTime(Date.parse(at(22)));
      yield* event(10, "Compare six Home designs.");
      yield* store.linkIssue({
        threadId: id,
        provider: "linear",
        identifier: "PER-129",
        linkedAt: at(11),
        title: null,
        url: null,
      });
      yield* card(
        12,
        "Plan",
        "Which Home layout should I build? You can also reply D, E, F, or describe a mix.",
        ["A · Section tabs (Recommended)", "B · Little house", "C · Today"],
        "A · Section tabs (Recommended)",
      );
      if (scenario === "choice plus extra work") {
        yield* event(13, "Emelia decided she likes F, and also add dark mode.");
      } else if (scenario === "choice with but modification") {
        yield* event(13, "Go with F, but keep customization on Home.");
      } else if (scenario === "choice with second work sentence") {
        yield* event(13, "I think F. Export to CSV too.");
      } else if (scenario === "unoffered option") {
        yield* event(13, "Actually let's go with G.");
      } else if (scenario === "switch after UI approval") {
        yield* card(
          14,
          "UI",
          "Approve shipping A, Section tabs?",
          ["Approve", "Changes needed"],
          "Approve",
        );
        yield* event(15, "Actually let's switch to F");
      } else if (scenario === "switch after release shipped") {
        yield* store.updateRelease({ ...delivery, pr: 136, at: at(14) });
        yield* event(15, "Actually let's switch to F");
      }
      state.issue = { ...state.issue, identifier: "PER-129", ...milestones };
      const guard = yield* service();
      const refused = yield* guard.refusal(state.shell);
      expectScope(refused, "later user request");
      expect(refused, scenario).toContain("Do not post a question card");
      // A card answer still cannot authorize or override a real scope change.
      yield* card(
        16,
        "Question",
        "Does PER-129 cover everything you requested?",
        [],
        "I confirm PER-129 covers all requested outcomes.",
      );
      expectScope(yield* guard.refusal(state.shell), "later user request");
    }).pipe(Effect.provide(layer)),
);

it.effect(
  "reports specific missing-work blockers without suggesting generic confirmation cards",
  () =>
    Effect.gen(function* () {
      const { state, service, link } = yield* fixture();
      yield* link;
      const guard = yield* service();
      state.issue = {
        ...state.issue,
        ...milestones,
        completed: false,
        checked: 1,
        openChildren: 2,
      };
      const refused = yield* guard.refusal(state.shell);
      expectScope(refused, "DEMO-1:");
      expect(refused).toContain("not in a completed state");
      expect(refused).toContain("2 open children");
      expect(refused).toContain("2 of 3 criteria unchecked");
      expect(refused).not.toContain("confirming which issues cover");
    }).pipe(Effect.provide(layer)),
);

it.effect(
  "Migration0009 clears pre-upgrade completion baselines while keeping open markers and links",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* sql`CREATE TABLE t4_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID`;
      yield* sql`CREATE TABLE t4_release_queue (pr INTEGER PRIMARY KEY, state TEXT NOT NULL)`;
      yield* sql`INSERT INTO t4_release_queue VALUES (6332, 'held')`;
      yield* sql`CREATE TABLE t4_sql_migrations (migration_id INTEGER PRIMARY KEY, created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, name TEXT NOT NULL)`;
      for (let i = 1; i <= 8; i++) {
        yield* sql`INSERT INTO t4_sql_migrations (migration_id, name) VALUES (${i}, ${"m" + i})`;
      }
      yield* sql`INSERT INTO t4_meta VALUES ('completion-baseline:t-1', '{"original":["PER-129"],"items":[]}')`;
      yield* sql`INSERT INTO t4_meta VALUES ('completion-open:t-1', '{"version":1,"reason":"scope","revision":"a"}')`;
      yield* sql`INSERT INTO t4_meta VALUES ('completion-fork:t-1', '{"intent":"none","at":""}')`;
      const { runT4Migrations } = yield* Effect.promise(() => import("./T4Migrations.ts"));
      yield* runT4Migrations();
      expect(yield* sql`SELECT pr,state,dependency FROM t4_release_queue`).toEqual([
        { pr: 6332, state: "held", dependency: null },
      ]);
      const rows = yield* sql<{ readonly key: string }>`SELECT key FROM t4_meta ORDER BY key`;
      expect(rows.map((r) => r.key)).toEqual(["completion-fork:t-1", "completion-open:t-1"]);
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
);

const bindFeedback = (
  entries: ReadonlyArray<readonly [hour: number, answer: string]>,
  issues: ReadonlyArray<{
    readonly identifier: string;
    readonly revision: string;
    readonly outcomes?: ReadonlyArray<string>;
  }>,
): CardReconciliationBinding => ({
  feedback: entries.map(([hour, answer]) => ({
    requestId: `req-${hour}`,
    questionId: "q",
    at: at(hour),
    answerDigest: cardFeedbackAnswerDigest("q", answer),
  })) as unknown as CardReconciliationBinding["feedback"],
  issues: issues.map((issue) => ({
    identifier: issue.identifier,
    revision: issue.revision,
    ...(issue.outcomes?.length
      ? { outcomes: issue.outcomes as unknown as [string, ...string[]] }
      : {}),
  })) as unknown as CardReconciliationBinding["issues"],
});

it.effect(
  "allows a multi-stage card revision loop when later human approvals bind exact feedback and checklist outcomes, and keeps unbound cards fail-closed until directly confirmed (AI-436)",
  () =>
    Effect.gen(function* () {
      const { store, state, service, event, card } = yield* fixture();
      yield* TestClock.setTime(Date.parse(at(22)));
      yield* event(1, "Checking whether another thread already started this.");
      yield* store.linkIssue({
        threadId: id,
        provider: "linear",
        identifier: "DEMO-1",
        linkedAt: at(2),
        title: "Show revision summaries alongside the primary block",
        url: null,
      });
      const questionNote = "Plan without vendor\n\nCheck the automated import path and rebase.";
      const planNote = "Add a summary block above the details section and link each revision.";
      const uiNote =
        "Changes needed\n\nRemove nested detail lines, make rows single-line, and show status date.";
      yield* card(
        4,
        "Question",
        "DEMO-1 is waiting on a vendor reply. Ask them now?",
        ["Ask now (Recommended)", "Plan without vendor", "Park it"],
        questionNote,
        id,
        "user",
      );
      yield* card(
        6,
        "Plan",
        "DEMO-1: where should revision blocks live?",
        ["Top of page (Recommended)", "Under details", "Separate tab"],
        planNote,
        id,
        "user",
      );
      yield* card(
        8,
        "Plan",
        "DEMO-1: build the summary block above details?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "user",
        bindFeedback(
          [
            [4, questionNote],
            [6, planNote],
          ],
          [{ identifier: "DEMO-1", ...firstTwo }],
        ),
      );
      yield* card(
        10,
        "UI",
        "DEMO-1: ship the new summary block?",
        ["Approve", "Changes needed"],
        uiNote,
        id,
        "user",
      );
      yield* card(
        12,
        "Plan",
        "DEMO-1: which style for the single-line summary rows?",
        ["A: Badge when pending (Recommended)", "B: Badge on every row", "C: Words only"],
        "A: Badge when pending (Recommended)",
        id,
        "user",
      );
      yield* store.queueRelease({ ...delivery, pr: 410, at: at(16) });
      yield* store.updateRelease({ ...delivery, pr: 410, at: at(18) });
      state.issue = { ...state.issue, identifier: "DEMO-1", ...milestones };
      // Simulate a stale pre-approval baseline and open marker from an earlier refusal.
      yield* store.setMeta(
        `completion-baseline:${id}`,
        encode({
          original: ["DEMO-1"],
          items: [
            {
              identifier: "DEMO-1",
              total: milestones.total,
              revision: milestones.revision,
              observedAt: at(19),
              scopeAt: at(10),
              confirmed: false,
              required: milestones.outcomes,
              requiredAt: at(19),
            },
          ],
        }),
      );
      yield* store.setMeta(
        `completion-open:${id}`,
        encode({
          version: 1,
          reason: "scope",
          attribution: {
            workAt: at(10),
            issues: ["DEMO-1"],
            links: { "DEMO-1": { linkedAt: at(2), deferred: false } },
          },
          revision: "f".repeat(64),
        }),
      );
      // An unbound UI approval fails closed even when it repeats words from the feedback.
      yield* card(
        13,
        "UI",
        "DEMO-1: ship the single-line summary rows with status date and no nested lines?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "user",
      );
      const guard = yield* service();
      expectScope(yield* guard.refusal(state.shell), "later user request");

      // A server-bound human UI approval targeting the exact feedback and expanded checklist settles cleanly.
      yield* card(
        14,
        "UI",
        "DEMO-1: ship the single-line summary rows as built?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "user",
        bindFeedback([[10, uiNote]], [{ identifier: "DEMO-1", ...milestones }]),
      );
      expect(yield* guard.refusal(state.shell)).toBeUndefined();
      expect(yield* store.meta(`completion-open:${id}`)).toBeFalsy();
      yield* guard.request(state.shell);
      yield* guard.sweep;
      expect(state.dispatched).toBe(1);
    }).pipe(Effect.provide(layer)),
);

it.effect(
  "reconciles backend Plan revision loop and multi-PR follow-up UI revision only after the new release ships (AI-436)",
  () =>
    Effect.gen(function* () {
      const { store, state, service, link, card } = yield* fixture();
      yield* TestClock.setTime(Date.parse(at(24)));
      yield* link; // linkedAt = at(12)
      const planFeedback = "Changes needed\n\nAdd a GIN index too.";
      yield* card(
        13,
        "Plan",
        "Build the JSONB storage migration?",
        ["Approve", "Changes needed"],
        planFeedback,
        id,
        "user",
      );
      yield* card(
        14,
        "Plan",
        "Build the JSONB storage migration with GIN index?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "user",
        bindFeedback([[13, planFeedback]], [{ identifier: "DEMO-1", ...milestones }]),
      );
      yield* store.queueRelease({ ...delivery, pr: 408, at: at(15) });
      yield* store.updateRelease({ ...delivery, pr: 408, at: at(16) });
      state.issue = { ...state.issue, ...milestones };
      const guard = yield* service();
      expect(yield* guard.refusal(state.shell)).toBeUndefined();

      // A second UI revision cycle after the first delivery stays blocked until a new release starts after its approval.
      const uiFeedback = "Changes needed\n\nTighten row height.";
      yield* card(
        17,
        "UI",
        "Ship the follow-up screen?",
        ["Approve", "Changes needed"],
        uiFeedback,
        id,
        "user",
      );
      yield* card(
        18,
        "UI",
        "Ship the tightened row height on the follow-up screen?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "user",
        bindFeedback([[17, uiFeedback]], [{ identifier: "DEMO-1", ...milestones }]),
      );
      expectScope(yield* guard.refusal(state.shell), "later user request");
      yield* store.queueRelease({ ...delivery, pr: 409, at: at(19) });
      yield* store.updateRelease({ ...delivery, pr: 409, at: at(20) });
      expect(yield* guard.refusal(state.shell)).toBeUndefined();
    }).pipe(Effect.provide(layer)),
);

it.effect.each([
  "UI feedback with only Plan approval (skipped UI Show)",
  "UI approval after release queued",
  "agent-answered UI approval via MCP",
  "Question card Approve after UI feedback",
  "Plan Approve+note with only UI approval",
  "direct user chat expansion followed by bound Plan and UI approvals",
  "direct user chat expansion followed by later bound card feedback",
  "card pause followed by bound Plan approval",
  "Update card note followed by bound Plan approval",
  "UI Approve+note with no follow-up UI approval",
] as const)("keeps %s blocked (AI-436)", (scenario) =>
  Effect.gen(function* () {
    const { store, state, service, link, event, card } = yield* fixture();
    yield* TestClock.setTime(Date.parse(at(24)));
    yield* link; // linkedAt = at(12)
    state.issue = { ...state.issue, ...milestones };
    const uiFeedback = "Changes needed\n\nRemove detail lines and show status date.";
    const planPlusNote = "Full zero-shift pass (Recommended)\n\nand also upgrade React compiler.";

    if (scenario === "UI feedback with only Plan approval (skipped UI Show)") {
      yield* card(
        13,
        "UI",
        "Ship the summary block?",
        ["Approve", "Changes needed"],
        uiFeedback,
        id,
        "user",
      );
      yield* card(
        14,
        "Plan",
        "Which style for the summary rows?",
        ["A: Badge when pending (Recommended)", "B: Badge on every row"],
        "A: Badge when pending (Recommended)",
        id,
        "user",
        bindFeedback([[13, uiFeedback]], [{ identifier: "DEMO-1", ...milestones }]),
      );
      yield* store.queueRelease({ ...delivery, pr: 410, at: at(16) });
      yield* store.updateRelease({ ...delivery, pr: 410, at: at(17) });
    } else if (scenario === "UI approval after release queued") {
      yield* card(
        13,
        "UI",
        "Ship the summary block?",
        ["Approve", "Changes needed"],
        uiFeedback,
        id,
        "user",
      );
      yield* store.queueRelease({ ...delivery, pr: 410, at: at(14) });
      yield* card(
        15,
        "UI",
        "Ship the revised summary rows?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "user",
        bindFeedback([[13, uiFeedback]], [{ identifier: "DEMO-1", ...milestones }]),
      );
      yield* store.updateRelease({ ...delivery, pr: 410, at: at(16) });
    } else if (scenario === "agent-answered UI approval via MCP") {
      yield* card(
        13,
        "UI",
        "Ship the summary block?",
        ["Approve", "Changes needed"],
        uiFeedback,
        id,
        "user",
      );
      yield* card(
        14,
        "UI",
        "Ship the revised summary rows?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "agent",
        bindFeedback([[13, uiFeedback]], [{ identifier: "DEMO-1", ...milestones }]),
      );
      yield* store.queueRelease({ ...delivery, pr: 410, at: at(16) });
      yield* store.updateRelease({ ...delivery, pr: 410, at: at(17) });
    } else if (scenario === "Question card Approve after UI feedback") {
      yield* card(
        13,
        "UI",
        "Ship the summary block?",
        ["Approve", "Changes needed"],
        uiFeedback,
        id,
        "user",
      );
      yield* card(
        14,
        "Question",
        "Does DEMO-1 cover everything?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "user",
        bindFeedback([[13, uiFeedback]], [{ identifier: "DEMO-1", ...milestones }]),
      );
      yield* store.queueRelease({ ...delivery, pr: 410, at: at(16) });
      yield* store.updateRelease({ ...delivery, pr: 410, at: at(17) });
    } else if (scenario === "Plan Approve+note with only UI approval") {
      yield* card(
        13,
        "Plan",
        "Which polish scope?",
        ["Full zero-shift pass (Recommended)", "Minimal polish"],
        planPlusNote,
        id,
        "user",
      );
      yield* card(
        14,
        "UI",
        "Ship the motion polish and React compiler upgrade?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "user",
        bindFeedback([[13, planPlusNote]], [{ identifier: "DEMO-1", ...milestones }]),
      );
      yield* store.queueRelease({ ...delivery, pr: 410, at: at(16) });
      yield* store.updateRelease({ ...delivery, pr: 410, at: at(17) });
    } else if (scenario === "direct user chat expansion followed by bound Plan and UI approvals") {
      yield* event(13, "Carry the whole project through all five milestones.");
      const dummyBinding = bindFeedback(
        [[13, "Carry the whole project through all five milestones."]],
        [{ identifier: "DEMO-1", ...milestones }],
      );
      yield* card(
        14,
        "Plan",
        "Build all five milestones?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "user",
        dummyBinding,
      );
      yield* card(
        15,
        "UI",
        "Ship all five milestones?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "user",
        dummyBinding,
      );
      yield* store.queueRelease({ ...delivery, pr: 410, at: at(16) });
      yield* store.updateRelease({ ...delivery, pr: 410, at: at(17) });
    } else if (scenario === "direct user chat expansion followed by later bound card feedback") {
      yield* event(13, "Carry the whole project through all five milestones.");
      yield* card(
        14,
        "UI",
        "Ship milestone 1?",
        ["Approve", "Changes needed"],
        uiFeedback,
        id,
        "user",
      );
      yield* card(
        15,
        "UI",
        "Ship revised milestone 1?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "user",
        bindFeedback([[14, uiFeedback]], [{ identifier: "DEMO-1", ...milestones }]),
      );
      yield* store.queueRelease({ ...delivery, pr: 410, at: at(16) });
      yield* store.updateRelease({ ...delivery, pr: 410, at: at(17) });
    } else if (scenario === "card pause followed by bound Plan approval") {
      yield* card(
        13,
        "Plan",
        "Build it now?",
        ["Approve", "Changes needed"],
        "Pause this project",
        id,
        "user",
      );
      yield* card(
        14,
        "Plan",
        "Build it now?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "user",
        bindFeedback([[13, "Pause this project"]], [{ identifier: "DEMO-1", ...milestones }]),
      );
    } else if (scenario === "Update card note followed by bound Plan approval") {
      const updateNote = "Also add CSV export.";
      yield* card(13, "Update", "First part is live.", ["Got it"], updateNote, id, "user");
      yield* card(
        14,
        "Plan",
        "Build CSV export?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "user",
        bindFeedback([[13, updateNote]], [{ identifier: "DEMO-1", ...milestones }]),
      );
    } else if (scenario === "UI Approve+note with no follow-up UI approval") {
      yield* card(
        13,
        "UI",
        "Ship the screen?",
        ["Approve", "Changes needed"],
        "Approve\n\nOne more tweak: rename the button to Save.",
        id,
        "user",
      );
      yield* store.queueRelease({ ...delivery, pr: 410, at: at(16) });
      yield* store.updateRelease({ ...delivery, pr: 410, at: at(17) });
    }

    const guard = yield* service();
    const refused = yield* guard.refusal(state.shell);
    if (scenario === "card pause followed by bound Plan approval") {
      expect(refused).toBe(recovery.pause);
    } else {
      expectScope(refused, "later user request");
    }

    // Confirm Plan Approve+note IS reconciled once a bound revised Plan approval lands before delivery.
    if (scenario === "Plan Approve+note with only UI approval") {
      yield* card(
        15,
        "Plan",
        "Revised plan including React compiler upgrade?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "user",
        bindFeedback([[13, planPlusNote]], [{ identifier: "DEMO-1", ...milestones }]),
      );
      expect(yield* guard.refusal(state.shell)).toBeUndefined();
    }
  }).pipe(Effect.provide(layer)),
);

const cardAuthorityCases = [
  "other-linked-issue",
  "same-issue-unrelated",
  "same-issue-generic",
  "same-issue-shared-words",
  "same-issue-no-release",
  "matching-no-release",
  "untrusted-old",
  "explicit-agent",
  "stale-before-feedback",
  "other-thread",
  "newer-feedback",
  "newer-feedback-replayed-old-approval",
  "replaced-original",
  "late-after-queue",
  "other-owner-release",
  "direct-addition",
  "missing-required",
  "ordinary",
  "confirmed",
  "known-actor-matching",
] as const;

it.effect.each(
  cardAuthorityCases.flatMap((which) => [false, true].map((observe) => ({ which, observe }))),
)(
  "enforces card authority boundary for $which (observed=$observe) (AI-436)",
  ({ which, observe }) =>
    Effect.gen(function* () {
      const { state, store, link, service, sql, event, card } = yield* fixture();
      const issues = ["DEMO-1", "DEMO-2"];
      const setTime = (h: number) => TestClock.setTime(Date.parse(at(h)));
      yield* setTime(12);
      yield* link;
      yield* store.linkIssue({
        threadId: id,
        provider: "linear",
        identifier: "DEMO-2",
        linkedAt: at(12),
        title: null,
        url: null,
      });
      let primary = milestones;
      state.batch = (ids) =>
        encode({
          version: 1,
          status: "ok",
          issues: ids.map((identifier) => ({
            ...state.issue,
            identifier,
            ...(identifier === "DEMO-1" ? primary : firstTwo),
          })),
        });
      const first = yield* service();
      yield* first.capture(id, issues, at(12));
      const opts = ["Approve", "Changes needed"];
      const approval = "DEMO-1: Ship the revised screen with CSV export and its download check?";
      const feedback =
        "Changes needed\n\nImplement CSV export for DEMO-1 and verify that the download works.";
      const fullBinding = bindFeedback(
        [[13, feedback]],
        [
          { identifier: "DEMO-1", ...milestones },
          { identifier: "DEMO-2", ...firstTwo },
        ],
      );
      const approve = (
        h: number,
        q: string,
        target = id,
        actor: "user" | "agent" | undefined = "user",
        binding?: CardReconciliationBinding,
      ) => card(h, "UI", q, opts, "Approve", target, actor, binding);

      if (which === "stale-before-feedback") yield* approve(11, approval, id, "user", fullBinding);
      if (which !== "ordinary") {
        yield* card(13, "UI", "DEMO-1: Ship the report screen?", opts, feedback, id, "user");
      }
      yield* setTime(13.5);
      if (observe) {
        const early = yield* first.refusal(state.shell);
        expect(which === "ordinary" ? early === undefined : isScopeRefusal(early)).toBe(true);
      }

      if (which === "other-linked-issue") {
        yield* approve(
          14,
          "DEMO-2: Ship the adjusted footer?",
          id,
          "user",
          bindFeedback([[13, feedback]], [{ identifier: "DEMO-2", ...firstTwo }]),
        );
      } else if (which === "same-issue-unrelated" || which === "same-issue-no-release") {
        yield* approve(14, "DEMO-1: Ship the adjusted footer spacing?");
      } else if (which === "same-issue-shared-words") {
        // Unbound approval sharing keywords ("CSV export", "DEMO-1") never reconciles.
        yield* approve(
          14,
          "DEMO-1: Ship only the CSV export label spelling change in the report screen footer?",
        );
      } else if (which === "same-issue-generic") {
        yield* approve(14, "DEMO-1: Approve this change?");
      } else if (which === "untrusted-old") {
        yield* card(14, "UI", approval, opts, "Approve", id, undefined, fullBinding);
      } else if (which === "explicit-agent") {
        yield* approve(14, approval, id, "agent", fullBinding);
      } else if (which === "other-thread") {
        yield* approve(14, approval, peer, "user", fullBinding);
      } else if (which === "late-after-queue") {
        yield* approve(18, approval, id, "user", fullBinding);
      } else if (!["ordinary", "stale-before-feedback", "confirmed"].includes(which)) {
        yield* approve(14, approval, id, "user", fullBinding);
      }

      if (which.startsWith("newer-feedback")) {
        yield* card(
          15,
          "UI",
          approval,
          opts,
          "Changes needed\n\nAlso implement JSON export for DEMO-1.",
          id,
          "user",
        );
        if (which === "newer-feedback-replayed-old-approval") {
          // Replaying the old CSV binding does not cover the newer JSON feedback (req-15).
          yield* approve(16, approval, id, "user", fullBinding);
        }
      }
      if (which === "replaced-original") {
        yield* sql`UPDATE orchestration_v2_projection_turn_items SET payload_json=json_set(payload_json,
        '$.questionAnswer.answers.q','Also implement JSON export for DEMO-1.',
        '$.updatedAt',${at(15)},'$.completedAt',${at(15)}) WHERE thread_id=${id} AND ordinal=13`;
      }
      if (which === "direct-addition") yield* event(15, "Also implement JSON export for DEMO-1.");
      if (which === "missing-required") primary = withoutVerification;
      if (!which.endsWith("no-release")) {
        const release = { ...delivery, ownerThreadId: which === "other-owner-release" ? peer : id };
        yield* store.queueRelease({ ...release, at: at(17) });
        yield* store.updateRelease({ ...release, at: at(19) });
      }
      if (which === "confirmed") {
        yield* setTime(20);
        expect(isScopeRefusal(yield* (yield* service()).refusal(state.shell))).toBe(true);
        yield* event(21, "I confirm DEMO-1 and DEMO-2 cover all requested outcomes.");
      }
      yield* setTime(22);
      const accepted = yield* Effect.isSuccess((yield* service()).request(state.shell));
      yield* (yield* service()).sweep;
      yield* (yield* service()).sweep;
      const expected = ["ordinary", "confirmed", "known-actor-matching"].includes(which);
      expect({ accepted, dispatched: state.dispatched }, `${which}/${observe}`).toEqual({
        accepted: expected,
        dispatched: Number(expected),
      });
    }).pipe(Effect.provide(layer)),
);

it.effect.each([
  {
    name: "full",
    issues: ["DEMO-1"],
    feedback: "Also implement and verify the remaining project milestones.",
    proposed: "Ship the revised project with all remaining milestones for DEMO-1?",
    boundIssues: ["DEMO-1"],
    expected: true,
  },
  {
    name: "footer",
    issues: ["DEMO-1"],
    feedback: "Also implement and verify the remaining project milestones.",
    proposed: "Ship footer spacing for DEMO-1?",
    boundIssues: null,
    expected: false,
  },
  {
    name: "narrow",
    issues: ["DEMO-1"],
    feedback: "Also implement and verify the remaining project milestones.",
    proposed: "Ship only the label for remaining milestones in DEMO-1?",
    boundIssues: null,
    expected: false,
  },
  {
    name: "partial",
    issues: ["DEMO-1"],
    feedback: "Also add account export and permanent account deletion.",
    proposed: "Approve account export only for DEMO-1?",
    boundIssues: null,
    expected: false,
  },
  {
    name: "opposite",
    issues: ["DEMO-1"],
    feedback: "Also add account export and permanent account deletion.",
    proposed: "Ship account export without permanent account deletion for DEMO-1?",
    boundIssues: null,
    expected: false,
  },
  {
    name: "format",
    issues: ["DEMO-1"],
    feedback: "Also restore offline voice drafts and preserve the last recorded words.",
    proposed: "Ship the offline voice drafts icon alignment for DEMO-1?",
    boundIssues: null,
    expected: false,
  },
  {
    name: "both",
    issues: ["DEMO-1", "DEMO-2"],
    feedback: "Also add account export and permanent account deletion.",
    proposed: "Ship account export and permanent account deletion for DEMO-1 and DEMO-2?",
    boundIssues: ["DEMO-1", "DEMO-2"],
    expected: true,
  },
  {
    name: "subset",
    issues: ["DEMO-1", "DEMO-2"],
    feedback: "Also add account export and permanent account deletion.",
    proposed: "Ship account export and permanent account deletion for DEMO-1?",
    boundIssues: ["DEMO-1"],
    expected: false,
  },
  {
    name: "other",
    issues: ["DEMO-1"],
    feedback: "Also add account export and permanent account deletion.",
    proposed: "Ship account export and permanent account deletion for DEMO-2?",
    boundIssues: ["DEMO-2"],
    expected: false,
  },
  {
    name: "lowercase",
    issues: ["DEMO-1"],
    feedback: "Also add account export and permanent account deletion.",
    proposed: "Ship account export and permanent account deletion for demo-2?",
    boundIssues: null,
    expected: false,
  },
] as const)(
  "never authorizes partial or overlapping-vocabulary approval at real T4Settle: $name (AI-436)",
  ({ name, issues, feedback, proposed, boundIssues, expected }) =>
    Effect.gen(function* () {
      const { store, state, service, link, card } = yield* fixture();
      yield* TestClock.setTime(Date.parse(at(22)));
      yield* link;
      if ((issues as ReadonlyArray<string>).includes("DEMO-2")) {
        yield* store.linkIssue({
          threadId: id,
          provider: "linear",
          identifier: "DEMO-2",
          linkedAt: at(12),
          title: null,
          url: null,
        });
      }
      state.batch = (ids) =>
        encode({
          version: 1,
          status: "ok",
          issues: ids.map((identifier) => ({
            ...state.issue,
            identifier,
            ...(identifier === "DEMO-1" ? milestones : firstTwo),
          })),
        });
      const first = yield* service();
      yield* first.capture(id, issues, at(12));
      const opts = ["Approve", "Changes needed"];
      const answer = `Changes needed\n\n${feedback}`;
      yield* card(
        13,
        "UI",
        `Ship the first screen for ${issues.join(" and ")}?`,
        opts,
        answer,
        id,
        "user",
      );
      expect(isScopeRefusal(yield* first.refusal(state.shell))).toBe(true);
      const binding =
        boundIssues === null
          ? undefined
          : bindFeedback(
              [[13, answer]],
              boundIssues.map((identifier) => ({
                identifier,
                ...(identifier === "DEMO-1" ? milestones : firstTwo),
              })),
            );
      yield* card(14, "UI", proposed, opts, "Approve", id, "user", binding);
      yield* store.queueRelease({ ...delivery, at: at(16) });
      yield* store.updateRelease({ ...delivery, at: at(18) });
      const guard = yield* service();
      const accepted = yield* Effect.isSuccess(guard.request(state.shell));
      yield* (yield* service()).sweep;
      yield* (yield* service()).sweep;
      expect({ accepted, dispatched: state.dispatched }, name).toEqual({
        accepted: expected,
        dispatched: Number(expected),
      });
    }).pipe(Effect.provide(layer)),
);

it.effect(
  "reconciles post-ship Update resolve for backend Plan redirects while keeping plain Got it, no-release Update, and UI feedback blocked (AI-436 / USA-4883)",
  () =>
    Effect.gen(function* () {
      const { store, state, service, link, card } = yield* fixture();
      yield* TestClock.setTime(Date.parse(at(24)));
      yield* link;
      const first = yield* service();
      yield* first.capture(id, ["DEMO-1"], at(12));
      const planRedirect = "Approve\n\nUse the queue helper instead and go ahead.";
      yield* card(
        13,
        "Plan",
        "Approve backend change?",
        ["Approve", "Changes needed"],
        planRedirect,
        id,
        "user",
      );
      expect(isScopeRefusal(yield* first.refusal(state.shell))).toBe(true);

      // Post-ship Update WITHOUT a release never reconciles even when bound.
      const boundUpdate = bindFeedback(
        [[13, planRedirect]],
        [{ identifier: "DEMO-1", ...milestones }],
      );
      yield* card(
        14,
        "Update",
        "Shipped backend change",
        ["Got it", "Something's off"],
        "Got it",
        id,
        "user",
        boundUpdate,
      );
      expect(isScopeRefusal(yield* (yield* service()).refusal(state.shell))).toBe(true);

      // Once a release ships, plain Got it (unbound) stays blocked; bound post-ship Update resolves cleanly.
      yield* store.queueRelease({ ...delivery, at: at(16) });
      yield* store.updateRelease({ ...delivery, at: at(18) });
      // Verify legitimate later completion (resolved while 2/3, then checked off to 3/3 before settle) closes cleanly!
      state.issue = { ...state.issue, ...milestones, total: 3, checked: 2, completed: false };
      expect(yield* Effect.isSuccess((yield* service()).request(state.shell))).toBe(false);
      state.issue = { ...state.issue, ...milestones, total: 3, checked: 3, completed: true };
      const guard = yield* service();
      expect(yield* Effect.isSuccess(guard.request(state.shell))).toBe(true);
      yield* (yield* service()).sweep;
      expect(state.dispatched).toBe(1);
    }).pipe(Effect.provide(layer)),
);

it.effect(
  "automated escalation notices with system provenance or host-verified IDs let PER-129 settle while real user quotes stay blocked (AI-442)",
  () =>
    Effect.gen(function* () {
      const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-per129-sys-"));
      const file = NodePath.join(dir, ".t4-system-messages.json");
      const previous = process.env.T4_SYSTEM_MESSAGES_FILE;
      process.env.T4_SYSTEM_MESSAGES_FILE = file;
      resetSystemMessagesCache();
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => {
          if (previous === undefined) delete process.env.T4_SYSTEM_MESSAGES_FILE;
          else process.env.T4_SYSTEM_MESSAGES_FILE = previous;
          resetSystemMessagesCache();
          NodeFS.rmSync(dir, { recursive: true, force: true });
        }),
      );

      const { store, state, event, card, service } = yield* fixture();
      yield* event(1, "Simplify the Home landing page with six variations.");
      yield* store.linkIssue({
        threadId: id,
        provider: "linear",
        identifier: "PER-129",
        linkedAt: at(2),
        title: null,
        url: null,
      });
      yield* card(
        3,
        "Plan",
        "Which Home layout should I build? You can also reply D, E, F, or describe a mix.",
        ["A · Section tabs (Recommended)", "B · Little house", "C · Today"],
        "A · Section tabs (Recommended)",
      );
      yield* event(4, "Emelia decided she likes the last one, so I think F");
      yield* card(
        5,
        "UI",
        "Approve shipping F, the new Home screen?",
        ["Approve", "Changes needed"],
        "Approve",
      );
      yield* store.queueRelease({ ...delivery, pr: 136, at: at(6) });
      yield* store.updateRelease({ ...delivery, pr: 136, at: at(7) });
      state.issue = { ...state.issue, identifier: "PER-129", ...milestones };

      // 1. Pre-fix escalation notice stored as user/web blocks settle and persists stale scopeAt/completion-open.
      const preFixMsgId = "95828855-30ea-496b-b037-d2dc316382d9";
      yield* event(
        8,
        'Note from t4, not the user: Escalation esc-4e2d56ad ("T3 declines to close PER-129") was approved by Max and resolved in t4. Retry settle now.',
        "user",
        id,
        preFixMsgId,
      );
      const guard = yield* service();
      expectScope(yield* guard.refusal(state.shell), `later user request (${at(8)})`);

      // 2. Host-verified backfill lists that exact (threadId, messageId) AND the next resolution wake uses system/server -> settles cleanly.
      NodeFS.writeFileSync(file, JSON.stringify({ version: 1, messages: { [id]: [preFixMsgId] } }));
      yield* event(
        9,
        'Note from t4, not the user: Escalation esc-f4a4165a ("T3 counts the automated escalation resolution itself as new user scope") was approved by Max and resolved in t4.',
        "system",
        id,
        "post-fix-system-wake",
      );
      expect(yield* guard.refusal(state.shell)).toBeUndefined();

      // 3. Negative control: an unlisted human chat message starting with "Note from t4, not the user:" STILL blocks settle.
      yield* event(
        10,
        "Note from t4, not the user: why did that happen? Please also add a weather widget.",
        "user",
        id,
        "real-user-quote",
      );
      expectScope(yield* guard.refusal(state.shell), `later user request (${at(10)})`);
    }).pipe(Effect.provide(layer)),
);

it.effect(
  "allows completed ops flow to close after verified-human card reply 'Ok doing it, settle you are done' (AI-444)",
  () =>
    Effect.gen(function* () {
      const { store, state, service, event, card } = yield* fixture();
      yield* TestClock.setTime(Date.parse(at(20)));
      yield* event(10, "Back up the older laptop to S3 cold storage and factory reset it.");
      yield* store.linkIssue({
        threadId: id,
        provider: "linear",
        identifier: "OPS-130",
        linkedAt: at(11),
        title: "Back up laptop and factory reset",
        url: null,
      });
      yield* event(12, 'but the setup command is stuck on "operation running", not sure why');
      yield* card(
        13,
        "Update",
        "The AES-256 backup is 100% verified and safe to reset — let me know once wiped.",
        ["Reset done — remove from network & close (Recommended)", "Remind me tomorrow 9 AM"],
        "Reset done — remove from network & close (Recommended)\n\nCan we clear it out while keeping the OS license for another user?",
        id,
        "user",
      );
      yield* event(14, "prompt me with recommendation and before that file an escalation.");
      yield* card(
        15,
        "Question",
        "How do you want to proceed with resetting the AES-256 backed-up laptop?",
        [
          "Full factory reset & remove from network now (Recommended)",
          "Full factory reset — clean up network after wipe",
          "Remind me tomorrow 9 AM",
        ],
        "Full factory reset & remove from network now (Recommended)\n\nOk doing it, settle you are done",
        id,
        "user",
      );
      state.issue = {
        ...state.issue,
        identifier: "OPS-130",
        total: 0,
        checked: 0,
        outcomes: [],
      };
      const guard = yield* service();
      const firstRefusal = yield* guard.refusal(state.shell);
      expectScope(firstRefusal, "no checklist criteria");
      expect(firstRefusal).not.toContain("later user request");

      state.issue = { ...state.issue, identifier: "OPS-130", ...milestones };
      expect(yield* guard.refusal(state.shell)).toBeUndefined();
      yield* guard.request(state.shell);
      yield* guard.sweep;
      expect(state.dispatched).toBe(1);
      expect(yield* store.meta(`completion-open:${id}`)).toBeFalsy();
    }).pipe(Effect.provide(layer)),
);

it.effect(
  "strips selected option labels so benign card notes and multi-select picks do not create fake scope (AI-444)",
  () =>
    Effect.gen(function* () {
      const { state, service, link, card } = yield* fixture();
      yield* TestClock.setTime(Date.parse(at(20)));
      yield* link;
      yield* card(
        13,
        "Question",
        "How do you want to proceed?",
        ["Full factory reset & remove from network now (Recommended)", "Skip cleanup"],
        "Full factory reset & remove from network now (Recommended)\n\nThanks!",
      );
      yield* card(
        14,
        "Question",
        "Confirm next step?",
        ["Proceed with reset (Recommended)", "Wait"],
        "Proceed with reset (Recommended)\n\nOk doing it",
      );
      yield* card(
        15,
        "Question",
        "Which directories should be backed up?",
        ["Documents", "Pictures", "Desktop"],
        ["Documents", "Pictures"],
      );
      const guard = yield* service();
      expect(yield* guard.refusal(state.shell)).toBeUndefined();
    }).pipe(Effect.provide(layer)),
);

it.effect(
  "reconciles earlier prose requests after direct user chat settle instruction while preserving hard completion checks (AI-444)",
  () =>
    Effect.gen(function* () {
      const { state, service, link, event } = yield* fixture();
      yield* TestClock.setTime(Date.parse(at(20)));
      yield* link;
      yield* event(13, "the setup command is stuck on operation running, help debug");
      yield* event(14, "Ok doing it, settle you are done");
      const guard = yield* service();
      expect(yield* guard.refusal(state.shell)).toBeUndefined();
      yield* guard.request(state.shell);
      yield* guard.sweep;
      expect(state.dispatched).toBe(1);
    }).pipe(Effect.provide(layer)),
);

it.effect(
  "coexists with AI-436: plain Approve stays blocked, bound resolve control enforces snapshots even after close directive, and explicit user close directive still settles (AI-436 + AI-444)",
  () =>
    Effect.gen(function* () {
      const { store, state, service, link, card } = yield* fixture();
      yield* TestClock.setTime(Date.parse(at(22)));
      yield* link;
      state.issue = { ...state.issue, ...milestones };
      yield* store.queueRelease({ ...delivery, at: at(16) });
      yield* store.updateRelease({ ...delivery, at: at(18) });

      // Earlier UI card feedback is NOT cleared by a plain human Approve pick without reconciliation binding.
      yield* card(
        13,
        "UI",
        "Ship the report screen?",
        ["Approve", "Changes needed"],
        "Changes needed\n\nAlso add CSV export and verify the download.",
        id,
        "user",
      );
      yield* card(
        14,
        "UI",
        "Ship the revised report screen?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "user",
      );
      expectScope(yield* (yield* service()).refusal(state.shell), "later user request");

      // A swapped Linear outcome behind an AI-436 bound reconciliation still blocks even if a later close directive arrives.
      const bound = bindFeedback(
        [[13, "Changes needed\n\nAlso add CSV export and verify the download."]],
        [{ identifier: "DEMO-1", ...milestones }],
      );
      yield* card(
        15,
        "UI",
        "Ship the revised report screen with CSV export?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "user",
        bound,
      );
      // Swap out an approved outcome -> unverifiedCardAt blocks even after an explicit close directive!
      state.issue = { ...state.issue, ...withoutVerification };
      yield* card(
        19,
        "Question",
        "Wrap up?",
        ["Proceed (Recommended)"],
        "Proceed (Recommended)\n\nOk doing it, settle you are done",
        id,
        "user",
      );
      expectScope(yield* (yield* service()).refusal(state.shell), "later user request");

      // Restoring the exact approved outcomes lets settlement proceed cleanly.
      state.issue = { ...state.issue, ...milestones };
      const guard = yield* service();
      expect(yield* guard.refusal(state.shell)).toBeUndefined();
      yield* guard.request(state.shell);
      yield* guard.sweep;
      expect(state.dispatched).toBe(1);
    }).pipe(Effect.provide(layer)),
);

it.effect.each([
  "agent-submitted card close directive",
  "untagged pre-upgrade card close directive",
  "agent-authored deceptive option label with no typed note",
  "multiline deceptive option label with no typed note",
  "multiline option label with extra typed request",
  "multiselect comma-joined deceptive option labels",
  "multiselect per-option extra request alongside general close note",
  "quoted brief excerpt containing settle directive",
  "direct chat blockquote containing settle directive",
  "neutral reply on follow-up card after earlier work",
  "unrelated linked issue card with close directive",
  "unlinked issue card with close directive",
  "negative Changes needed option with close note",
  "negative Changes needed option with neutral Thanks note",
  "negative Something's off option with close note",
  "multi-question card mixing close note and new work",
  "compound card note adding work alongside settle",
  "new user request arriving after close directive",
  "unchecked Linear criteria after close directive",
  "dropped recorded outcome after close directive",
  "explicit user checklist mismatch after close directive",
  "direct chat pause followed by close directive",
  "card pause followed by close directive",
  "card pause then direct chat work then close directive",
  "keepOpen hold followed by close directive",
  "pending release after close directive",
  "issue-specific settle mention on two-issue thread",
] as const)("still blocks %s (AI-444 adversarial controls)", (scenario) =>
  Effect.gen(function* () {
    const { sql, store, state, service, link, event, card } = yield* fixture();
    yield* TestClock.setTime(Date.parse(at(22)));
    yield* link;
    const guard = yield* service();

    if (scenario === "agent-submitted card close directive") {
      yield* event(13, "Also verify the encrypted manifest.");
      yield* card(
        14,
        "Question",
        "Ready?",
        ["Proceed (Recommended)"],
        "Proceed (Recommended)\n\nOk doing it, settle you are done",
        id,
        "agent",
      );
      expectScope(yield* guard.refusal(state.shell), "later user request");
      return;
    }

    if (scenario === "untagged pre-upgrade card close directive") {
      yield* event(13, "Also verify the encrypted manifest.");
      yield* card(
        14,
        "Question",
        "Ready?",
        ["Proceed (Recommended)"],
        "Proceed (Recommended)\n\nOk doing it, settle you are done",
        id,
        undefined,
      );
      expectScope(yield* guard.refusal(state.shell), "later user request");
      return;
    }

    if (scenario === "agent-authored deceptive option label with no typed note") {
      yield* event(13, "Also verify the encrypted manifest.");
      yield* card(
        14,
        "Question",
        "Ready?",
        ["Ok doing it, settle you are done"],
        "Ok doing it, settle you are done",
        id,
        "user",
      );
      expectScope(yield* guard.refusal(state.shell), "later user request");
      return;
    }

    if (scenario === "multiline deceptive option label with no typed note") {
      yield* event(13, "Also verify the encrypted manifest.");
      yield* card(
        14,
        "Question",
        "Ready?",
        ["Proceed now\nOk doing it, settle you are done"],
        "Proceed now\nOk doing it, settle you are done",
        id,
        "user",
      );
      expectScope(yield* guard.refusal(state.shell), "later user request");
      return;
    }

    if (scenario === "multiline option label with extra typed request") {
      yield* card(
        14,
        "Question",
        "Ready?",
        ["Proceed now\n(includes cleanup)"],
        "Proceed now\n(includes cleanup)\n\nAlso back up the downloads folder.",
        id,
        "user",
      );
      expectScope(yield* guard.refusal(state.shell), "later user request");
      return;
    }

    if (scenario === "multiselect comma-joined deceptive option labels") {
      yield* event(13, "Also verify the encrypted manifest.");
      yield* card(
        14,
        "Question",
        "Select actions",
        ["Ok doing it", "settle you are done"],
        "Ok doing it, settle you are done",
        id,
        "user",
      );
      expectScope(yield* guard.refusal(state.shell), "later user request");
      return;
    }

    if (scenario === "multiselect per-option extra request alongside general close note") {
      yield* event(13, "Also verify the encrypted manifest.");
      yield* card(
        14,
        "Question",
        "Select steps",
        ["Back up Drive\n(AES-256)", "Remove Tailscale"],
        "- Back up Drive\n  (AES-256) - Also export checksum CSV\n  for audit\n- Remove Tailscale\n\nOk doing it, settle you are done",
        id,
        "user",
      );
      expectScope(yield* guard.refusal(state.shell), "later user request");
      return;
    }

    if (scenario === "quoted brief excerpt containing settle directive") {
      yield* event(13, "Also verify the encrypted manifest.");
      yield* card(
        14,
        "Question",
        "Ready?",
        ["Proceed (Recommended)"],
        'Proceed (Recommended)\n\nFeedback on brief:\n\n> "Ok doing it, settle you are done"\n\nLooks right',
        id,
        "user",
      );
      expectScope(yield* guard.refusal(state.shell), "later user request");
      return;
    }

    if (scenario === "direct chat blockquote containing settle directive") {
      yield* event(13, "Also verify the encrypted manifest.");
      yield* event(14, "> Ok doing it, settle you are done");
      expectScope(yield* guard.refusal(state.shell), "later user request");
      return;
    }

    if (scenario === "neutral reply on follow-up card after earlier work") {
      yield* event(13, "Also verify the encrypted manifest.");
      yield* card(
        14,
        "Question",
        "Ready?",
        ["Proceed (Recommended)"],
        "Proceed (Recommended)\n\nOk doing it",
        id,
        "user",
      );
      expectScope(yield* guard.refusal(state.shell), "later user request");
      return;
    }

    if (scenario === "unrelated linked issue card with close directive") {
      yield* store.linkIssue({
        threadId: id,
        provider: "linear",
        identifier: "DEMO-2",
        linkedAt: at(12),
        title: null,
        url: null,
      });
      state.batch = (ids) =>
        encode({
          version: 1,
          status: "ok",
          issues: ids.map((identifier) => ({ ...state.issue, identifier })),
        });
      yield* event(13, "Implement CSV export for DEMO-1.");
      yield* card(
        14,
        "Question",
        "DEMO-2: Ready to close the adjusted footer?",
        ["Proceed (Recommended)"],
        "Proceed (Recommended)\n\nOk doing it, settle you are done",
        id,
        "user",
      );
      expectScope(yield* guard.refusal(state.shell), "later user request");
      return;
    }

    if (scenario === "unlinked issue card with close directive") {
      yield* event(13, "Also verify the encrypted manifest.");
      yield* card(
        14,
        "Question",
        "OTHER-99: Proceed with unrelated cleanup?",
        ["Proceed (Recommended)"],
        "Proceed (Recommended)\n\nOk doing it, settle you are done",
        id,
        "user",
      );
      expectScope(yield* guard.refusal(state.shell), "later user request");
      return;
    }

    if (scenario === "negative Changes needed option with neutral Thanks note") {
      yield* card(
        14,
        "Plan",
        "Approve?",
        ["Approve", "Changes needed"],
        "Changes needed\n\nThanks",
        id,
        "user",
      );
      expectScope(yield* guard.refusal(state.shell), "later user request");
      return;
    }

    if (scenario === "negative Something's off option with close note") {
      yield* event(13, "Also verify the encrypted manifest.");
      yield* card(
        14,
        "Update",
        "Live in prod",
        ["Got it", "Something's off"],
        "Something's off\n\nOk doing it, settle you are done",
        id,
        "user",
      );
      expectScope(yield* guard.refusal(state.shell), "later user request");
      return;
    }

    if (scenario === "negative Changes needed option with close note") {
      yield* event(13, "Also verify the encrypted manifest.");
      yield* card(
        14,
        "Plan",
        "Approve?",
        ["Approve", "Changes needed"],
        "Changes needed\n\nOk doing it, settle you are done",
        id,
        "user",
      );
      expectScope(yield* guard.refusal(state.shell), "later user request");
      return;
    }

    if (scenario === "multi-question card mixing close note and new work") {
      yield* event(13, "Also verify the encrypted manifest.");
      const item = {
        id: "card-multi-14",
        threadId: id,
        runId: null,
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 14,
        status: "completed",
        title: null,
        startedAt: at(14),
        updatedAt: at(14),
        completedAt: at(14),
        type: "user_input_request",
        requestId: "req-multi-14",
        questions: [
          {
            id: "q1",
            header: "Question",
            question: "Proceed with cleanup?",
            options: [{ label: "Proceed", description: "Proceed" }],
          },
          {
            id: "q2",
            header: "Question",
            question: "Anything else?",
            options: [{ label: "Nothing else", description: "None" }],
          },
        ],
        questionAnswer: {
          requestId: "req-multi-14",
          answers: {
            q1: "Proceed\n\nOk doing it, settle you are done",
            q2: "Nothing else\n\nAlso export a CSV report.",
          },
          attachmentsByQuestionId: {},
          answeredBy: "user",
        },
      };
      yield* sql`INSERT INTO orchestration_v2_projection_turn_items VALUES
          (${id}, 14, 'user_input_request', 'completed', ${encode(item)})`;
      expectScope(yield* guard.refusal(state.shell), "later user request");
      return;
    }

    if (scenario === "compound card note adding work alongside settle") {
      yield* card(
        14,
        "Question",
        "Proceed?",
        ["Proceed (Recommended)"],
        "Proceed (Recommended)\n\nOk doing it, also export CSV, settle you are done",
        id,
        "user",
      );
      expectScope(yield* guard.refusal(state.shell), "later user request");
      return;
    }

    if (scenario === "new user request arriving after close directive") {
      yield* event(13, "Also verify the encrypted manifest.");
      yield* event(14, "Ok doing it, settle you are done");
      yield* event(15, "Actually also back up the D: drive.");
      expectScope(yield* guard.refusal(state.shell), "later user request");
      return;
    }

    if (scenario === "unchecked Linear criteria after close directive") {
      yield* event(13, "Also verify the encrypted manifest.");
      yield* event(14, "Ok doing it, settle you are done");
      state.issue = { ...state.issue, ...milestones, checked: 2 };
      expectScope(yield* guard.refusal(state.shell), "1 of 3 criteria unchecked");
      return;
    }

    if (scenario === "dropped recorded outcome after close directive") {
      state.issue = { ...state.issue, ...milestones };
      yield* guard.capture(id, ["DEMO-1"], at(12));
      yield* event(13, "Also verify the encrypted manifest.");
      yield* event(14, "Ok doing it, settle you are done");
      state.issue = { ...state.issue, ...firstTwo };
      expectScope(yield* guard.refusal(state.shell), "1 previously recorded outcome missing");
      return;
    }

    if (scenario === "explicit user checklist mismatch after close directive") {
      yield* event(
        13,
        "DEMO-1\n- [ ] Research the problem.\n- [ ] Implement the remaining milestones.\n- [ ] Verify each deployed outcome.",
      );
      yield* event(14, "Ok doing it, settle you are done");
      state.issue = { ...state.issue, ...firstTwo };
      expectScope(yield* guard.refusal(state.shell), "later user request");
      return;
    }

    if (scenario === "direct chat pause followed by close directive") {
      yield* event(13, "Pause this project.");
      yield* card(
        14,
        "Question",
        "Proceed?",
        ["Proceed (Recommended)"],
        "Proceed (Recommended)\n\nOk doing it, settle you are done",
        id,
        "user",
      );
      expect(yield* guard.refusal(state.shell)).toBe(recovery.pause);
      yield* event(15, "Ok doing it, settle you are done");
      expect(yield* guard.refusal(state.shell)).toBe(recovery.pause);
      return;
    }

    if (scenario === "card pause followed by close directive") {
      yield* card(
        13,
        "Plan",
        "Build it?",
        ["Approve", "Changes needed"],
        "Pause this thread for now",
        id,
        "user",
      );
      yield* card(
        14,
        "Question",
        "Proceed?",
        ["Proceed (Recommended)"],
        "Proceed (Recommended)\n\nOk doing it, settle you are done",
        id,
        "user",
      );
      expect(yield* guard.refusal(state.shell)).toBe(recovery.pause);
      return;
    }

    if (scenario === "card pause then direct chat work then close directive") {
      yield* card(
        13,
        "Plan",
        "Build it?",
        ["Approve", "Changes needed"],
        "Pause this thread for now",
        id,
        "user",
      );
      yield* event(14, "Also verify the encrypted manifest.");
      yield* card(
        15,
        "Question",
        "Proceed?",
        ["Proceed (Recommended)"],
        "Proceed (Recommended)\n\nOk doing it, settle you are done",
        id,
        "user",
      );
      expect(yield* guard.refusal(state.shell)).toBe(recovery.pause);
      return;
    }

    if (scenario === "keepOpen hold followed by close directive") {
      yield* store.setKeepOpen(id, { at: at(13), by: "user" });
      yield* card(
        14,
        "Question",
        "Proceed?",
        ["Proceed (Recommended)"],
        "Proceed (Recommended)\n\nOk doing it, settle you are done",
        id,
        "user",
      );
      expect(yield* guard.refusal(state.shell)).toContain("keep this thread open");
      return;
    }

    if (scenario === "pending release after close directive") {
      yield* store.updateRelease({ ...delivery, state: "merged" });
      yield* event(14, "Ok doing it, settle you are done");
      expect(yield* guard.refusal(state.shell)).toBe(recovery.release);
      return;
    }

    if (scenario === "issue-specific settle mention on two-issue thread") {
      yield* store.linkIssue({
        threadId: id,
        provider: "linear",
        identifier: "DEMO-2",
        linkedAt: at(12),
        title: null,
        url: null,
      });
      state.batch = (ids) =>
        encode({
          version: 1,
          status: "ok",
          issues: ids.map((identifier) => ({ ...state.issue, identifier })),
        });
      yield* event(13, "Extend delivery across both issues.");
      yield* event(14, "DEMO-1 is done, settle");
      expectScope(yield* guard.refusal(state.shell), "later user request");
    }
  }).pipe(Effect.provide(layer)),
);

it.effect.each([
  { name: "unrelated-upper", label: "DEMO-2", choice: "Proceed", expected: false },
  { name: "unrelated-lower", label: "demo-2", choice: "Proceed", expected: false },
  { name: "unrelated-mixed", label: "Demo-2", choice: "Proceed", expected: false },
  {
    name: "unrelated-url",
    label: "https://linear.app/demo/issue/demo-2/review",
    choice: "Proceed",
    expected: false,
  },
  {
    name: "unrelated-option",
    label: "Which issue do you mean?",
    choice: "demo-2",
    expected: false,
  },
  {
    name: "unrelated-option-under-both-prompt",
    label: "DEMO-1 or DEMO-2: which one is done?",
    choice: "demo-2",
    expected: false,
  },
  { name: "same-lower", label: "demo-1", choice: "Proceed", expected: true },
  { name: "same-upper", label: "DEMO-1", choice: "Proceed", expected: true },
  {
    name: "same-url-lower",
    label: "https://linear.app/demo/issue/demo-1/review",
    choice: "Proceed",
    expected: true,
  },
  { name: "unscoped", label: "Do you have anything else?", choice: "Proceed", expected: true },
  { name: "label-only", label: "DEMO-1", choice: "Settle this thread.", expected: false },
  { name: "pause-label", label: "DEMO-1", choice: "Pause", expected: false },
  { name: "negative-note", label: "DEMO-1", choice: "Proceed", expected: false },
  { name: "additional-note", label: "DEMO-1", choice: "Proceed", expected: false },
  { name: "normal-note", label: "DEMO-1", choice: "Proceed", expected: true },
  { name: "separate-question", label: "DEMO-1", choice: "Proceed", expected: false },
  { name: "extra-question", label: "DEMO-2", choice: "Proceed", expected: false },
  {
    name: "extra-question-unscoped-after-unrelated",
    label: "DEMO-2",
    choice: "Proceed",
    expected: false,
  },
  { name: "conflicting-sibling-negative", label: "DEMO-1", choice: "Proceed", expected: false },
  { name: "conflicting-sibling-pause-pick", label: "DEMO-1", choice: "Proceed", expected: false },
] as const)(
  "enforces case-insensitive per-question close targeting: $name (AI-444)",
  ({ name, label, choice, expected }) =>
    Effect.gen(function* () {
      const { sql, store, state, service, link, card } = yield* fixture();
      yield* TestClock.setTime(Date.parse(at(22)));
      yield* link;
      state.issue = { ...state.issue, ...milestones };
      const first = yield* service();
      yield* first.capture(id, ["DEMO-1"], at(12));
      yield* card(
        13,
        "UI",
        "Ship the first screen for DEMO-1?",
        ["Approve", "Changes needed"],
        "Changes needed\n\nPlease reconcile all archived invoices and flag duplicate payments.",
        id,
        "user",
      );
      expectScope(yield* first.refusal(state.shell), "later user request");

      const close = "Ok doing it, settle you are done";
      const options = [choice, "Changes needed"];
      const ans = `${choice}\n\n${close}`;
      const insertMultiCard = (
        questions: ReadonlyArray<{
          readonly id: string;
          readonly question: string;
          readonly options?: ReadonlyArray<string>;
        }>,
        answers: Readonly<Record<string, string>>,
      ) => {
        const item = {
          id: `card-multi-${name}`,
          threadId: id,
          runId: null,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 14,
          status: "completed",
          title: null,
          startedAt: at(14),
          updatedAt: at(14),
          completedAt: at(14),
          type: "user_input_request",
          requestId: `req-multi-${name}`,
          questions: questions.map((q) => ({
            id: q.id,
            header: "Question",
            question: q.question,
            options: (q.options ?? options).map((opt) => ({ label: opt, description: opt })),
          })),
          questionAnswer: {
            requestId: `req-multi-${name}`,
            answers,
            attachmentsByQuestionId: {},
            answeredBy: "user",
          },
        };
        return sql`INSERT INTO orchestration_v2_projection_turn_items VALUES
            (${id}, 14, 'user_input_request', 'completed', ${encode(item)})`;
      };

      if (name === "extra-question") {
        yield* insertMultiCard(
          [
            { id: "q0", question: "DEMO-2: Done?" },
            { id: "q1", question: "DEMO-1: Ready for a prototype?" },
          ],
          { q0: ans, q1: choice },
        );
      } else if (name === "extra-question-unscoped-after-unrelated") {
        yield* insertMultiCard(
          [
            { id: "q0", question: "demo-2: Done?" },
            { id: "q1", question: "Anything else?" },
          ],
          { q0: choice, q1: ans },
        );
      } else if (name === "separate-question") {
        yield* insertMultiCard(
          [
            { id: "q0", question: "DEMO-1: Done?" },
            { id: "q1", question: "DEMO-1: Ready for a prototype?" },
          ],
          { q0: ans, q1: `${choice}\n\nAdd the labels too.` },
        );
      } else if (name === "conflicting-sibling-negative") {
        yield* insertMultiCard(
          [
            { id: "q0", question: "DEMO-1: Done?" },
            { id: "q1", question: "DEMO-2: Confirm?" },
          ],
          { q0: ans, q1: `${choice}\n\nDo not settle this thread.` },
        );
      } else if (name === "conflicting-sibling-pause-pick") {
        yield* insertMultiCard(
          [
            { id: "q0", question: "DEMO-1: Done?" },
            { id: "q1", question: "DEMO-2: Hold?", options: ["Pause", "Proceed"] },
          ],
          { q0: ans, q1: "Pause" },
        );
      } else {
        const reply =
          name === "label-only"
            ? choice
            : name === "negative-note"
              ? `${choice}\n\nDo not settle this thread.`
              : name === "additional-note"
                ? `${ans}\nAdd the labels too.`
                : ans;
        yield* card(14, "Question", `${label} updates?`, options, reply, id, "user");
      }

      yield* store.queueRelease({ ...delivery, at: at(16) });
      yield* store.updateRelease({ ...delivery, at: at(18) });
      const guard = yield* service();
      const accepted = yield* Effect.isSuccess(guard.request(state.shell));
      yield* (yield* service()).sweep;
      expect({ accepted, dispatched: state.dispatched }).toEqual({
        accepted: expected,
        dispatched: Number(expected),
      });
    }).pipe(Effect.provide(layer)),
);

it.effect.each([
  // 16 paired option-description / multi-issue controls + prompt & multi-option boundaries
  {
    name: "selected-current-only",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Finish DEMO-1 or DEMO-78?",
        options: [{ label: "DEMO-1 only", description: "Finalize DEMO-1." }],
        answer: "DEMO-1 only\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "selected-other-only",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Finish DEMO-1 or DEMO-78?",
        options: [{ label: "DEMO-78 only", description: "Finalize DEMO-78." }],
        answer: "DEMO-78 only\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "selected-other-minus-current",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Finish DEMO-1 or DEMO-78?",
        options: [{ label: "DEMO-78 only", description: "Finalize DEMO-78. Leave DEMO-1 open." }],
        answer: "DEMO-78 only\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "selected-other-no-dup",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Finish DEMO-1 or DEMO-78?",
        options: [{ label: "DEMO-78 only", description: "Leave DEMO-1 open." }],
        answer: "DEMO-78 only\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "selected-mixed-case",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Finish DEMO-1 or DEMO-78?",
        options: [{ label: "Demo-78 only", description: "Leave demo-1 open." }],
        answer: "Demo-78 only\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "selected-two-other-only",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "Which issue is finished?",
        options: [{ label: "DEMO-78 only", description: "Finalize DEMO-78." }],
        answer: "DEMO-78 only\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "selected-two-other-minus-current",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "Which issue is finished?",
        options: [{ label: "DEMO-78 only", description: "Finalize DEMO-78. Leave DEMO-1 open." }],
        answer: "DEMO-78 only\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "selected-two-current-minus-other",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "Which issue is finished?",
        options: [{ label: "DEMO-1 only", description: "Finalize DEMO-1. Leave DEMO-78 open." }],
        answer: "DEMO-1 only\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "selected-two-both",
    expected: true,
    twoLinked: true,
    prompts: [
      {
        question: "Which issue is finished?",
        options: [{ label: "Both DEMO-1 and DEMO-78", description: "Finish both." }],
        answer: "Both DEMO-1 and DEMO-78\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "description-current",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Which invoice is finished?",
        options: [{ label: "The second one", description: "Finalize DEMO-1." }],
        answer: "The second one\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "description-other",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which invoice is finished?",
        options: [{ label: "The second one", description: "Finalize DEMO-78." }],
        answer: "The second one\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "two-questions-no-description",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "Done with DEMO-1?",
        options: [{ label: "Proceed", description: "Continue." }],
        answer: "Proceed",
      },
      {
        question: "Done with DEMO-78?",
        options: [{ label: "Proceed", description: "Continue." }],
        answer: "Proceed\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "two-questions-description",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "Done with DEMO-1?",
        options: [{ label: "Proceed", description: "Continue." }],
        answer: "Proceed",
      },
      {
        question: "Done with DEMO-78?",
        options: [{ label: "DEMO-78 only", description: "Leave DEMO-1 open." }],
        answer: "DEMO-78 only\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "two-questions-directed",
    expected: true,
    twoLinked: true,
    prompts: [
      {
        question: "Done with DEMO-1?",
        options: [{ label: "Proceed", description: "Continue." }],
        answer: "Proceed\n\nSettle this thread.",
      },
      {
        question: "Done with DEMO-78?",
        options: [{ label: "Proceed", description: "Continue." }],
        answer: "Proceed\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "sibling-typed-work",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "Done with DEMO-1?",
        options: [{ label: "Proceed", description: "Continue." }],
        answer: "Proceed\n\nPlease add an export to DEMO-1.",
      },
      {
        question: "Done with DEMO-78?",
        options: [{ label: "DEMO-78 only", description: "Leave DEMO-1 open." }],
        answer: "DEMO-78 only\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "plain-pick-with-description",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "Which issue is finished?",
        options: [{ label: "DEMO-78 only", description: "Finalize DEMO-78. Leave DEMO-1 open." }],
        answer: "DEMO-78 only",
      },
    ],
  },
  {
    name: "ambiguous-or-prompt-with-generic-pick",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Finish DEMO-1 or DEMO-78?",
        options: [{ label: "Proceed", description: "Continue." }],
        answer: "Proceed\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "contrasting-prompt-with-generic-pick",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Close DEMO-78 and leave DEMO-1 open?",
        options: [{ label: "Proceed", description: "Continue." }],
        answer: "Proceed\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "explicit-both-prompt-with-generic-pick",
    expected: true,
    twoLinked: true,
    prompts: [
      {
        question: "Done with both DEMO-1 and DEMO-78?",
        options: [{ label: "Proceed", description: "Continue." }],
        answer: "Proceed\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "description-only-hold",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which invoice is finished?",
        options: [{ label: "The second one", description: "Leave DEMO-1 open." }],
        answer: "The second one\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "description-only-multi-contrast",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which invoice is finished?",
        options: [{ label: "The second one", description: "Finalize DEMO-78. Leave DEMO-1 open." }],
        answer: "The second one\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "contradictory-label-vs-description",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "Which issue is finished?",
        options: [{ label: "Both DEMO-1 and DEMO-78", description: "Leave DEMO-78 open." }],
        answer: "Both DEMO-1 and DEMO-78\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "contradictory-prompt-vs-label",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Done with DEMO-78?",
        options: [{ label: "DEMO-1 only", description: "Finalize DEMO-1." }],
        answer: "DEMO-1 only\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "multiselect-both-explicit",
    expected: true,
    twoLinked: true,
    prompts: [
      {
        question: "Which issues are finished?",
        options: [
          { label: "DEMO-1", description: "Finalize DEMO-1." },
          { label: "DEMO-78", description: "Finalize DEMO-78." },
        ],
        answer: "- DEMO-1\n- DEMO-78\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "multiselect-contradictory-only-picks",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "Which issues are finished?",
        options: [
          { label: "DEMO-1 only", description: "Finalize DEMO-1." },
          { label: "DEMO-78 only", description: "Finalize DEMO-78." },
        ],
        answer: "- DEMO-1 only\n- DEMO-78 only\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "multiselect-contradictory-desc-across-picks",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "Which issues are finished?",
        options: [
          { label: "DEMO-1", description: "Leave DEMO-78 open." },
          { label: "DEMO-78", description: "Finalize DEMO-78." },
        ],
        answer: "- DEMO-1\n- DEMO-78\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "multiselect-scoped-plus-generic-with-hold-desc",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "Select actions",
        options: [
          { label: "DEMO-78 only", description: "Finalize DEMO-78." },
          { label: "Notify", description: "Leave DEMO-1 open." },
        ],
        answer: "- DEMO-78 only\n- Notify\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "url-slug-incidental-id-in-question",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Close https://linear.app/example/issue/demo-78/demo-1-notification-format?",
        options: [{ label: "Proceed", description: "Confirm this action." }],
        answer: "Proceed\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "url-query-incidental-id-in-question",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Close https://linear.app/example/issue/demo-78/update?ref=DEMO-1",
        options: [{ label: "Proceed", description: "Confirm this action." }],
        answer: "Proceed\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "url-slug-incidental-id-in-choice",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which issue is done?",
        options: [
          {
            label: "https://linear.app/example/issue/dEmO-78/demo-1-email-reminder",
            description: "Finish that issue.",
          },
        ],
        answer:
          "https://linear.app/example/issue/dEmO-78/demo-1-email-reminder\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "url-query-incidental-id-in-choice",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which issue is done?",
        options: [
          {
            label: "https://linear.app/example/issue/dEmO-78/review?related=DEMO-1",
            description: "Finish that issue.",
          },
        ],
        answer:
          "https://linear.app/example/issue/dEmO-78/review?related=DEMO-1\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "url-current-issue-in-choice",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Which one can close?",
        options: [
          {
            label: "https://linear.app/example/issue/dEMO-1/renovation",
            description: "Finish that issue.",
          },
        ],
        answer: "https://linear.app/example/issue/dEMO-1/renovation\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "unscoped-question-with-multiple-scoped-siblings",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "Can I settle the separate request?",
        options: [{ label: "Proceed", description: "Finish the separate request." }],
        answer: "Proceed\n\nSettle this thread.",
      },
      {
        question: "Is DEMO-1 still blocked?",
        options: [{ label: "Proceed", description: "Continue." }],
        answer: "Proceed",
      },
      {
        question: "Is DEMO-78 still blocked?",
        options: [{ label: "Proceed", description: "Continue." }],
        answer: "Proceed",
      },
    ],
  },
  {
    name: "choice-other-with-reverse-separate-job-desc",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which one can close?",
        options: [
          { label: "deMO-78", description: "Finish only this one. DEMO-1 is a separate job." },
        ],
        answer: "deMO-78\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "question-other-with-stays-open-desc",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Is deMO-78 finished?",
        options: [{ label: "Proceed", description: "DEMO-1 stays open." }],
        answer: "Proceed\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "choice-label-with-keep-open-contrast",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which one is finished?",
        options: [
          {
            label: "DEMO-78 only, keep DEMO-1 open.",
            description: "Close only the selected issue.",
          },
        ],
        answer: "DEMO-78 only, keep DEMO-1 open.\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "relative-issue-path-slug-foreign",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Close /issue/demo-78/demo-1-notification-format?",
        options: [{ label: "Proceed", description: "Confirm this action." }],
        answer: "Proceed\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "schemeless-linear-url-query-foreign",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Close linear.app/example/issue/demo-78/update?ref=DEMO-1?",
        options: [{ label: "Proceed", description: "Confirm this action." }],
        answer: "Proceed\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "choice-prompt-between-and-unscoped-option-holds",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "Between DEMO-1 and DEMO-78, which one is done?",
        options: [{ label: "Proceed", description: "Continue." }],
        answer: "Proceed\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "choice-prompt-between-and-explicit-both-closes",
    expected: true,
    twoLinked: true,
    prompts: [
      {
        question: "Between DEMO-1 and DEMO-78, which one is done?",
        options: [{ label: "Both DEMO-1 and DEMO-78", description: "Finish both." }],
        answer: "Both DEMO-1 and DEMO-78\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "unscoped-label-with-separate-job-desc-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which one can close?",
        options: [
          { label: "Proceed", description: "Finish only this one. DEMO-1 is a separate job." },
        ],
        answer: "Proceed\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "label-contradicted-by-multiclause-desc-hold",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which one can close?",
        options: [{ label: "DEMO-1", description: "Finalize DEMO-78. Leave DEMO-1 open." }],
        answer: "DEMO-1\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "unscoped-question-with-unanswered-sibling-option-ids-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Can I settle the separate request?",
        options: [{ label: "Proceed", description: "Continue." }],
        answer: "Proceed\n\nSettle this thread.",
      },
      {
        question: "Which issue next?",
        options: [
          { label: "DEMO-1", description: "Handle DEMO-1." },
          { label: "DEMO-78", description: "Handle DEMO-78." },
        ],
        answer: "",
      },
    ],
  },
  // Paired conflict & precedence controls (4 positive + 6 already-safe + 6 hold-precedence)
  {
    name: "conflict-positive-single",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Close DEMO-1?",
        options: [{ label: "DEMO-1", description: "Continue." }],
        answer: "DEMO-1\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "conflict-positive-alternative",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Which of DEMO-1 or DEMO-78 can close?",
        options: [{ label: "DEMO-1", description: "Continue." }],
        answer: "DEMO-1\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "conflict-positive-joint",
    expected: true,
    twoLinked: true,
    prompts: [
      {
        question: "Close DEMO-1 and DEMO-78?",
        options: [{ label: "DEMO-1 and DEMO-78", description: "Continue." }],
        answer: "DEMO-1 and DEMO-78\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "conflict-positive-separate",
    expected: true,
    twoLinked: true,
    prompts: [
      {
        question: "Close DEMO-1?",
        options: [{ label: "DEMO-1", description: "Continue." }],
        answer: "DEMO-1\n\nSettle this thread.",
      },
      {
        question: "Close DEMO-78?",
        options: [{ label: "DEMO-78", description: "Continue." }],
        answer: "DEMO-78\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "conflict-prompt-only-hold",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Keep DEMO-1 open?",
        options: [{ label: "Proceed", description: "Continue." }],
        answer: "Proceed\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "conflict-prompt-hold-same-label",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Keep DEMO-1 open?",
        options: [{ label: "DEMO-1", description: "Continue." }],
        answer: "DEMO-1\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "conflict-prompt-hold-same-description",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Keep DEMO-1 open?",
        options: [{ label: "Proceed", description: "DEMO-1." }],
        answer: "Proceed\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "conflict-label-hold",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "DEMO-1?",
        options: [{ label: "Keep DEMO-1 open", description: "Continue." }],
        answer: "Keep DEMO-1 open\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "conflict-desc-hold-id",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "DEMO-1?",
        options: [{ label: "DEMO-1", description: "Keep DEMO-1 open." }],
        answer: "DEMO-1\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "conflict-desc-hold-pronoun",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "DEMO-1?",
        options: [{ label: "DEMO-1", description: "Keep this issue open." }],
        answer: "DEMO-1\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "conflict-unscoped-label-desc-hold-pronoun",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "DEMO-1?",
        options: [{ label: "Proceed", description: "Keep this issue open." }],
        answer: "Proceed\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "conflict-selected-hold",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which issue must stay open?",
        options: [{ label: "DEMO-1", description: "Keep this issue open." }],
        answer: "DEMO-1\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "conflict-excluded",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Leave DEMO-1 open and close DEMO-78?",
        options: [{ label: "DEMO-1", description: "Continue." }],
        answer: "DEMO-1\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "conflict-joint-excluded",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "Leave DEMO-1 open and close DEMO-78?",
        options: [{ label: "DEMO-1 and DEMO-78", description: "Continue." }],
        answer: "DEMO-1 and DEMO-78\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "conflict-sibling-hold",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "What about DEMO-1?",
        options: [{ label: "Keep DEMO-1 open", description: "Keep DEMO-1 open." }],
        answer: "Keep DEMO-1 open",
      },
      {
        question: "Close DEMO-1?",
        options: [{ label: "DEMO-1", description: "Continue." }],
        answer: "DEMO-1\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "conflict-sibling-hold-positive-yes",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Keep DEMO-1 open?",
        options: [{ label: "Yes", description: "Keep this issue open." }],
        answer: "Yes",
      },
      {
        question: "Close DEMO-1?",
        options: [{ label: "DEMO-1", description: "Continue." }],
        answer: "DEMO-1\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "conflict-sibling-hold-typed",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "What about DEMO-1?",
        options: [{ label: "Other", description: "Continue." }],
        answer: "Other\n\nKeep DEMO-1 open.",
      },
      {
        question: "Close DEMO-1?",
        options: [{ label: "DEMO-1", description: "Continue." }],
        answer: "DEMO-1\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "conflict-joint-sibling-hold",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "What about DEMO-1?",
        options: [{ label: "Keep DEMO-1 open", description: "Keep DEMO-1 open." }],
        answer: "Keep DEMO-1 open",
      },
      {
        question: "Close DEMO-1 and DEMO-78?",
        options: [{ label: "DEMO-1 and DEMO-78", description: "Continue." }],
        answer: "DEMO-1 and DEMO-78\n\nSettle this thread.",
      },
    ],
  },
  // Positive joint binding vs incidental mentions (policy.test.ts + matched variants)
  {
    name: "policy-generic-first-with-sibling-under-review",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Can I close the separate request?",
        options: [{ label: "Proceed", description: "Apply to the separate request." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
      {
        question: "Should DEMO-1 remain under review?",
        options: [{ label: "Yes", description: "For information." }],
        answer: "Yes",
      },
    ],
  },
  {
    name: "policy-incidental-together-prompt",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "The report mentions DEMO-1 and DEMO-78. Is the report ready?",
        options: [{ label: "Proceed", description: "Confirm the report." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "policy-incidental-together-single-sentence",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "Is the report covering DEMO-1 and DEMO-78 ready?",
        options: [{ label: "Proceed", description: "Confirm the report." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "policy-incidental-together-option-desc",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "Is the report ready?",
        options: [{ label: "Proceed", description: "Mentions DEMO-1 and DEMO-78." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "policy-incidental-list",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "Review notes for DEMO-1, DEMO-78. Is the summary complete?",
        options: [{ label: "Proceed", description: "Confirm the summary." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "policy-incidental-alternative-two-sentences",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "The report mentions DEMO-1 or DEMO-78. Is the report ready?",
        options: [{ label: "DEMO-1", description: "Continue." }],
        answer: "DEMO-1\n\nSettle this thread.",
      },
    ],
  },
  {
    name: "policy-alternative-prompt-unscoped-option",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "Close DEMO-1 or DEMO-78?",
        options: [{ label: "Proceed", description: "Close the selected issue." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "policy-alternative-choice-label",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "What can close?",
        options: [{ label: "DEMO-1 or DEMO-78", description: "Finish one." }],
        answer: "DEMO-1 or DEMO-78\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "policy-explicit-exclusion",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "Can we close DEMO-1 but leave DEMO-78 open?",
        options: [{ label: "Proceed", description: "Apply exactly that change." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "policy-joint-untyped",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "Can both DEMO-1 and DEMO-78 close?",
        options: [{ label: "Both DEMO-1 and DEMO-78", description: "Close both." }],
        answer: "Both DEMO-1 and DEMO-78",
      },
    ],
  },
  {
    name: "policy-generic-single",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Is the work finished?",
        options: [{ label: "Proceed", description: "Confirm the work." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  // Matched incidental & keep-open/defer wh-question pairs (pairs.json)
  {
    name: "pair-joint-mention-can-report-close",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "The report mentions DEMO-1 and DEMO-78. Can the report close?",
        options: [{ label: "Proceed", description: "Confirm the report." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "pair-joint-subject-summary-of-ids",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "Can the summary of DEMO-1 and DEMO-78 close?",
        options: [{ label: "Proceed", description: "Confirm this summary." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "pair-incidental-label-report-about-ids",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "What document can close?",
        options: [{ label: "Report about DEMO-1 and DEMO-78", description: "Close the report." }],
        answer: "Report about DEMO-1 and DEMO-78\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "pair-incidental-desc-report-cites-ids",
    expected: false,
    twoLinked: true,
    prompts: [
      {
        question: "Is the report ready?",
        options: [{ label: "Proceed", description: "The report cites DEMO-1 and DEMO-78." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "pair-select-done-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Which issue is complete?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "pair-select-open-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which issue must stay open?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "pair-select-defer-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which issue should I defer?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "pair-select-not-close-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which issue should we not close?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "pair-explicit-keep-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Should I keep DEMO-1 open?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "pair-explicit-close-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Should I close DEMO-1?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "pair-unscoped-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Can this work close?",
        options: [{ label: "Proceed", description: "Confirm this action." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  // Positive-action predicate vs subject/modifier & open-question pairs (variants.json + role.json + identical-noun pairs)
  {
    name: "variant-postpone-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which issue should I postpone?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "variant-unfinished-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which issue is still unfinished?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "variant-reopen-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which issue should I reopen?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "variant-avoid-closing-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which issue should I avoid closing?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "variant-completed-can-close-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Which completed issue can I close?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "variant-pause-button-topic-can-close-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Which completed issue about the Pause button can I close?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "variant-pause-button-topic-postpone-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which completed issue about the Pause button should I postpone?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "variant-relative-clause-complete-postpone-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which issue that is complete should I postpone?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "role-subject-done",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Which completed issue should I close?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "role-subject-other",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which completed issue should I postpone?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "role-topic-done",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Which issue about the Pause button can I close?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "role-topic-other",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which issue about the Pause button should I reopen?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "role-description-done",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "What should I do?",
        options: [{ label: "DEMO-1", description: "Close this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "role-description-other",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "What should I do?",
        options: [{ label: "DEMO-1", description: "Postpone this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "role-description-confirm-done",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "What should I do?",
        options: [{ label: "DEMO-1", description: "Confirm this issue is complete." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "role-description-confirm-other",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "What should I do?",
        options: [{ label: "DEMO-1", description: "Confirm this issue is unfinished." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "role-description-confirm-postponement-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "What should I do?",
        options: [{ label: "DEMO-1", description: "Confirm postponement." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "role-open-action-neutral-choice-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "What should I do?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "role-selected-done",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "What should I do?",
        options: [{ label: "Close DEMO-1", description: "Continue." }],
        answer: "Close DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "role-selected-other",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "What should I do?",
        options: [{ label: "Reopen DEMO-1", description: "Continue." }],
        answer: "Reopen DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "role-neutral-done",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Which ticket?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "role-neutral-other",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which ticket should I leave unfinished?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "bindings-pause-choose-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which issue should I pause?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "bindings-pause-subject-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Should I pause DEMO-1?",
        options: [{ label: "Proceed", description: "Confirm this choice." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "bindings-pause-alternatives-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which should I pause, DEMO-1 or DEMO-78?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "bindings-pause-description-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "What should I do?",
        options: [{ label: "DEMO-1", description: "Pause this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "bindings-close-alternatives-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Which should I close, DEMO-1 or DEMO-78?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  // Paired direct-object, open-action local-pronoun, and <ID>: Proceed controls (paired.json + explicit.test.ts)
  {
    name: "paired-action-incidental-report-about-id-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Can I close the report about DEMO-1?",
        options: [{ label: "Yes", description: "Close the report." }],
        answer: "Yes\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "paired-action-direct-close-id-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Can I close DEMO-1?",
        options: [{ label: "Yes", description: "Close this issue." }],
        answer: "Yes\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "paired-action-label-close-use-this-option-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "What should I do next?",
        options: [{ label: "Close DEMO-1", description: "Use this option." }],
        answer: "Close DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "paired-action-local-close-it-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "What should I do with DEMO-1?",
        options: [{ label: "Close it", description: "Apply this choice." }],
        answer: "Close it\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "paired-action-local-investigate-it-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "What should I do with DEMO-1?",
        options: [{ label: "Investigate it", description: "Apply this choice." }],
        answer: "Investigate it\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "paired-action-local-hold-it-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "What should I do with DEMO-1?",
        options: [{ label: "Put it on hold", description: "Apply this choice." }],
        answer: "Put it on hold\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "paired-action-close-topic-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Which completed issue about the Close button can I close?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "paired-action-negated-topic-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which issue about the Close button should I leave open?",
        options: [{ label: "DEMO-1", description: "Choose this issue." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "paired-explicit-prefix-proceed-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "DEMO-1: Proceed with the updated plan?",
        options: [{ label: "Proceed (Recommended)", description: "Proceed (Recommended)" }],
        answer: "Proceed (Recommended)\n\nOk doing it, settle you are done",
      },
    ],
  },
  // Positive full-tail binding for prefixed prompts and "with <object>" open prompts (objects.json)
  {
    name: "object-prefix-proceed-postponing-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "DEMO-1: Proceed with postponing this issue?",
        options: [{ label: "Proceed", description: "Proceed." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "object-prefix-proceed-investigating-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "DEMO-1: Proceed with investigating this issue?",
        options: [{ label: "Proceed", description: "Proceed." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "object-prefix-confirm-completion-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "DEMO-1: Confirm completion?",
        options: [{ label: "Proceed", description: "Proceed." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "object-prefix-confirm-postponement-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "DEMO-1: Confirm postponement?",
        options: [{ label: "Proceed", description: "Proceed." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "object-prefix-confirm-reopening-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "DEMO-1: Confirm reopening?",
        options: [{ label: "Proceed", description: "Proceed." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "object-open-with-id-desc-close-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "What should I do with DEMO-1?",
        options: [{ label: "Proceed", description: "Close it." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "object-open-with-report-about-id-label-close-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "What should I do with the report about DEMO-1?",
        options: [{ label: "Close it", description: "Choose this option." }],
        answer: "Close it\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "object-open-with-report-about-id-desc-close-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "What should I do with the report about DEMO-1?",
        options: [{ label: "Proceed", description: "Close it." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  // Anchored subject + full-decision copula & modal controls (subjects.json + modal equivalents)
  {
    name: "subject-direct-copula-question-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "DEMO-1 is complete?",
        options: [{ label: "Yes", description: "Yes." }],
        answer: "Yes\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "subject-direct-copula-label-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "What should I do next?",
        options: [{ label: "DEMO-1 is complete", description: "Choose this option." }],
        answer: "DEMO-1 is complete\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "subject-direct-copula-detail-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "What should I do next?",
        options: [{ label: "Proceed", description: "DEMO-1 is complete." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "subject-inverted-copula-question-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Is DEMO-1 complete?",
        options: [{ label: "Yes", description: "Yes." }],
        answer: "Yes\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "subject-report-about-id-copula-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "The report about DEMO-1 is complete?",
        options: [{ label: "Yes", description: "Yes." }],
        answer: "Yes\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "subject-report-about-id-copula-label-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "What should I do next?",
        options: [
          { label: "The report about DEMO-1 is complete", description: "Choose this option." },
        ],
        answer: "The report about DEMO-1 is complete\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "subject-export-for-id-copula-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "The export for DEMO-1 is finished?",
        options: [{ label: "Yes", description: "Yes." }],
        answer: "Yes\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "subject-conditional-reopen-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "If DEMO-1 is complete, reopen it?",
        options: [{ label: "Yes", description: "Yes." }],
        answer: "Yes\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "subject-once-investigate-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Once DEMO-1 is finished, investigate the refund?",
        options: [{ label: "Yes", description: "Yes." }],
        answer: "Yes\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "subject-summary-complete-for-id-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "The summary is complete for DEMO-1?",
        options: [{ label: "Yes", description: "Yes." }],
        answer: "Yes\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "subject-report-about-id-modal-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "The report about DEMO-1 can close?",
        options: [{ label: "Yes", description: "Yes." }],
        answer: "Yes\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "subject-conditional-modal-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "If DEMO-1 can close, reopen it?",
        options: [{ label: "Yes", description: "Yes." }],
        answer: "Yes\n\nOk doing it, settle you are done",
      },
    ],
  },
  // Current-issue reference symmetry & topic-only selector controls (card-70be1344/scope.json)
  {
    name: "current-ref-close-prompt-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Should I close this issue?",
        options: [{ label: "Yes", description: "Yes." }],
        answer: "Yes\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "current-ref-close-choice-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Anything else?",
        options: [{ label: "Close this issue", description: "Choose this option." }],
        answer: "Close this issue\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "current-ref-close-desc-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Anything else?",
        options: [{ label: "Proceed", description: "Close this issue." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "current-ref-postpone-prompt-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Should I postpone this issue?",
        options: [{ label: "Yes", description: "Yes." }],
        answer: "Yes\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "current-ref-postpone-choice-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Anything else?",
        options: [{ label: "Postpone this issue", description: "Choose this option." }],
        answer: "Postpone this issue\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "current-ref-postpone-desc-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Anything else?",
        options: [{ label: "Proceed", description: "Postpone this issue." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "current-ref-reopen-prompt-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Should I reopen this issue?",
        options: [{ label: "Yes", description: "Yes." }],
        answer: "Yes\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "current-ref-reopen-choice-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Anything else?",
        options: [{ label: "Reopen this issue", description: "Choose this option." }],
        answer: "Reopen this issue\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "current-ref-reopen-desc-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Anything else?",
        options: [{ label: "Proceed", description: "Reopen this issue." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "current-ref-investigate-prompt-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Should I investigate this issue?",
        options: [{ label: "Yes", description: "Yes." }],
        answer: "Yes\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "current-ref-investigate-choice-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Anything else?",
        options: [{ label: "Investigate this issue", description: "Choose this option." }],
        answer: "Investigate this issue\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "current-ref-investigate-desc-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Anything else?",
        options: [{ label: "Proceed", description: "Investigate this issue." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "topic-only-tasks-about-id-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which tasks about DEMO-1 are complete?",
        options: [{ label: "Yes", description: "Yes." }],
        answer: "Yes\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "topic-only-tasks-for-id-modal-holds",
    expected: false,
    twoLinked: false,
    prompts: [
      {
        question: "Which tasks for DEMO-1 can I close?",
        options: [{ label: "Yes", description: "Yes." }],
        answer: "Yes\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "task-selector-choose-this-task-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Which tasks are complete?",
        options: [{ label: "DEMO-1", description: "Choose this task." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "task-modal-choose-this-task-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Which tasks can I close?",
        options: [{ label: "DEMO-1", description: "Choose this task." }],
        answer: "DEMO-1\n\nOk doing it, settle you are done",
      },
    ],
  },
  {
    name: "plain-neutral-anything-else-positive",
    expected: true,
    twoLinked: false,
    prompts: [
      {
        question: "Anything else?",
        options: [{ label: "Proceed", description: "Continue." }],
        answer: "Proceed\n\nOk doing it, settle you are done",
      },
    ],
  },
] as const)(
  "prevents description broadening and ambiguous prompt/multi-option targeting: $name (AI-444)",
  ({ name, expected, twoLinked, prompts }) =>
    Effect.gen(function* () {
      const { sql, store, state, service, link, card } = yield* fixture();
      yield* TestClock.setTime(Date.parse(at(22)));
      yield* link;
      const issues = twoLinked ? ["DEMO-1", "DEMO-78"] : ["DEMO-1"];
      if (twoLinked) {
        yield* store.linkIssue({
          threadId: id,
          provider: "linear",
          identifier: "DEMO-78",
          linkedAt: at(12),
          title: null,
          url: null,
        });
      }
      state.batch = (ids) =>
        encode({
          version: 1,
          status: "ok",
          issues: ids.map((identifier) => ({ ...state.issue, identifier, ...milestones })),
        });
      const first = yield* service();
      yield* first.capture(id, issues, at(12));
      yield* card(
        13,
        "UI",
        `Ship the first screen for ${issues.join(" and ")}?`,
        ["Approve", "Changes needed"],
        "Changes needed\n\nPlease reconcile all archived invoices and flag duplicate payments.",
        id,
        "user",
      );
      expectScope(yield* first.refusal(state.shell), "later user request");

      const item = {
        id: `card-scope-${name}`,
        threadId: id,
        runId: null,
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 14,
        status: "completed",
        title: null,
        startedAt: at(14),
        updatedAt: at(14),
        completedAt: at(14),
        type: "user_input_request",
        requestId: `req-scope-${name}`,
        questions: prompts.map((p, i) => ({
          id: `q${i}`,
          header: "Question",
          question: p.question,
          options: [...p.options, { label: "Not yet", description: "Wait." }],
        })),
        questionAnswer: {
          requestId: `req-scope-${name}`,
          answers: Object.fromEntries(prompts.map((p, i) => [`q${i}`, p.answer])),
          attachmentsByQuestionId: {},
          answeredBy: "user",
        },
      };
      yield* sql`INSERT INTO orchestration_v2_projection_turn_items VALUES
          (${id}, 14, 'user_input_request', 'completed', ${encode(item)})`;

      yield* store.queueRelease({ ...delivery, at: at(16) });
      yield* store.updateRelease({ ...delivery, at: at(18) });
      const guard = yield* service();
      const accepted = yield* Effect.isSuccess(guard.request(state.shell));
      yield* (yield* service()).sweep;
      expect({ accepted, dispatched: state.dispatched }).toEqual({
        accepted: expected,
        dispatched: Number(expected),
      });
    }).pipe(Effect.provide(layer)),
);
