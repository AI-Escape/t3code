import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  AuthOrchestrationReadScope,
  AuthSessionId,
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
    mode: "user" | "agent" | "answer" = "user",
    target = id,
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
            messageId: `msg-${hour}`,
            inputIntent: "steer",
            text,
            createdBy: mode,
            creationSource: mode === "user" ? "web" : "mcp",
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
    answer: string,
    target = id,
    answeredBy?: "user" | "agent",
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

it.effect(
  "allows historical USA-4641 revision loop only when dashboard command receipts prove human provenance, and clears stale scopeAt (AI-436)",
  () =>
    Effect.gen(function* () {
      const { sql, store, state, service, event, card } = yield* fixture();
      yield* TestClock.setTime(Date.parse(at(22)));
      yield* sql`CREATE TABLE orchestration_command_receipts (
        command_id TEXT PRIMARY KEY,
        aggregate_kind TEXT NOT NULL,
        aggregate_id TEXT NOT NULL,
        accepted_at TEXT NOT NULL,
        result_sequence INTEGER NOT NULL,
        status TEXT NOT NULL,
        error TEXT,
        command_type TEXT NOT NULL DEFAULT 'legacy'
      )`;
      yield* event(1, "I think other session working on this");
      yield* store.linkIssue({
        threadId: id,
        provider: "linear",
        identifier: "USA-4641",
        linkedAt: at(2),
        title: "Show each change order as its own block beside the project's original order",
        url: null,
      });
      // Exact pre-fix USA-4641 card sequence (untagged historical questionAnswer payloads).
      yield* card(
        4,
        "Question",
        "USA-4641 is waiting on PR #6140 and on the change-order process with Kinslee. Should I ask Kinslee now?",
        ["Ask Kinslee now (Recommended)", "Plan without her", "Park it"],
        "Plan without her\n\nBut like why were you lazy and not look at current automated store process for changeorders? Also rebase, been a while",
      );
      yield* card(
        6,
        "Plan",
        "USA-4641: where should a project's as-sold order and its change blocks go?",
        ["Top of the page (Recommended)", "Order card under teams", "Its own Order page"],
        "I think we add a sales block above ops in same style with sales orders below it, each of those can be linked to quote / invoice / wherever we got them and sales orders and we can show change orders or original etc and can show sales role there too and remove sales person from right side",
      );
      yield* card(
        8,
        "Plan",
        "USA-4641: build the Sales section above Ops (original sale + each change order, salesperson moved off the customer card)?",
        ["Approve", "Changes needed"],
        "Approve",
      );
      yield* card(
        10,
        "UI",
        "USA-4641: ship the project page's new Sales section (original order + each change order, salesperson moved off the customer card)?",
        ["Approve", "Changes needed"],
        "Changes needed\n\nI think it's a little too much text. Remove the line items, make rows one line like Ops, and show Paid date when paid or Ordered date when not paid.",
      );
      yield* card(
        12,
        "Plan",
        "USA-4641: which style for the Sales rows (one line each, Original / Rev 1, a date instead of the items)?",
        ["A: Badge when unpaid (Recommended)", "B: Badge on every row", "C: Words only"],
        "A: Badge when unpaid (Recommended)",
      );
      yield* card(
        14,
        "UI",
        "USA-4641: ship the Sales rows as built (option A: one line, Original / Rev N, Paid or Ordered date, a badge only when unpaid)?",
        ["Approve", "Changes needed"],
        "Approve",
      );
      yield* store.queueRelease({ ...delivery, pr: 6502, at: at(16) });
      yield* store.updateRelease({ ...delivery, pr: 6502, at: at(18) });
      state.issue = { ...state.issue, identifier: "USA-4641", ...milestones };
      // Simulate the pre-fix baseline and open marker left by the earlier settle refusal.
      yield* store.setMeta(
        `completion-baseline:${id}`,
        encode({
          original: ["USA-4641"],
          items: [
            {
              identifier: "USA-4641",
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
            issues: ["USA-4641"],
            links: { "USA-4641": { linkedAt: at(2), deferred: false } },
          },
          revision: "f".repeat(64),
        }),
      );
      const guard = yield* service();
      // Without accepted dashboard command receipts, untagged historical cards fail closed.
      expectScope(yield* guard.refusal(state.shell), "later user request");

      // Record accepted t4 dashboard receipts matching the historical approvals (exact production format).
      for (const [seq, reqId, ts] of [
        [8, "req-8", at(8)],
        [12, "req-12", at(12)],
        [14, "req-14", at(14)],
      ] as const) {
        yield* sql`INSERT INTO orchestration_command_receipts VALUES (
          ${`t4:dashboard-answer:${reqId}:sub-12345678`},
          'thread', ${id}, ${ts}, ${seq}, 'accepted', NULL, 'runtime-request.respond'
        )`;
      }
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
      yield* card(
        13,
        "Plan",
        "Build the JSONB storage migration?",
        ["Approve", "Changes needed"],
        "Changes needed\n\nAdd a GIN index too.",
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
      );
      yield* store.queueRelease({ ...delivery, pr: 408, at: at(15) });
      yield* store.updateRelease({ ...delivery, pr: 408, at: at(16) });
      state.issue = { ...state.issue, ...milestones };
      const guard = yield* service();
      expect(yield* guard.refusal(state.shell)).toBeUndefined();

      // A second UI revision cycle after the first delivery stays blocked until a new release starts after its approval.
      yield* card(
        17,
        "UI",
        "Ship the follow-up screen?",
        ["Approve", "Changes needed"],
        "Changes needed\n\nTighten row height.",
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
  "direct user chat expansion followed by Plan and UI approvals",
  "card pause followed by Plan approval",
  "Update card note followed by Plan approval",
  "UI Approve+note with no follow-up UI approval",
] as const)("keeps %s blocked (AI-436)", (scenario) =>
  Effect.gen(function* () {
    const { store, state, service, link, event, card } = yield* fixture();
    yield* TestClock.setTime(Date.parse(at(24)));
    yield* link; // linkedAt = at(12)
    state.issue = { ...state.issue, ...milestones };

    if (scenario === "UI feedback with only Plan approval (skipped UI Show)") {
      yield* card(
        13,
        "UI",
        "Ship the Sales section?",
        ["Approve", "Changes needed"],
        "Changes needed\n\nRemove line items and show Paid date.",
        id,
        "user",
      );
      yield* card(
        14,
        "Plan",
        "Which style for the Sales rows with Paid date and no line items?",
        ["A: Badge when unpaid (Recommended)", "B: Badge on every row"],
        "A: Badge when unpaid (Recommended)",
        id,
        "user",
      );
      yield* store.queueRelease({ ...delivery, pr: 6502, at: at(16) });
      yield* store.updateRelease({ ...delivery, pr: 6502, at: at(17) });
    } else if (scenario === "UI approval after release queued") {
      yield* card(
        13,
        "UI",
        "Ship the Sales section?",
        ["Approve", "Changes needed"],
        "Changes needed\n\nRemove line items and show Paid date.",
        id,
        "user",
      );
      yield* store.queueRelease({ ...delivery, pr: 6502, at: at(14) });
      yield* card(
        15,
        "UI",
        "Ship the revised Sales rows with Paid date and no line items?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "user",
      );
      yield* store.updateRelease({ ...delivery, pr: 6502, at: at(16) });
    } else if (scenario === "agent-answered UI approval via MCP") {
      yield* card(
        13,
        "UI",
        "Ship the Sales section?",
        ["Approve", "Changes needed"],
        "Changes needed\n\nRemove line items and show Paid date.",
        id,
        "user",
      );
      yield* card(
        14,
        "UI",
        "Ship the revised Sales rows with Paid date and no line items?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "agent",
      );
      yield* store.queueRelease({ ...delivery, pr: 6502, at: at(16) });
      yield* store.updateRelease({ ...delivery, pr: 6502, at: at(17) });
    } else if (scenario === "Question card Approve after UI feedback") {
      yield* card(
        13,
        "UI",
        "Ship the Sales section?",
        ["Approve", "Changes needed"],
        "Changes needed\n\nRemove line items and show Paid date.",
        id,
        "user",
      );
      yield* card(
        14,
        "Question",
        "Does DEMO-1 cover Paid date and no line items?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "user",
      );
      yield* store.queueRelease({ ...delivery, pr: 6502, at: at(16) });
      yield* store.updateRelease({ ...delivery, pr: 6502, at: at(17) });
    } else if (scenario === "Plan Approve+note with only UI approval") {
      yield* card(
        13,
        "Plan",
        "Which polish scope?",
        ["Full zero-shift pass (Recommended)", "Minimal polish"],
        "Full zero-shift pass (Recommended)\n\nand also upgrade React compiler.",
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
      );
      yield* store.queueRelease({ ...delivery, pr: 6502, at: at(16) });
      yield* store.updateRelease({ ...delivery, pr: 6502, at: at(17) });
    } else if (scenario === "direct user chat expansion followed by Plan and UI approvals") {
      yield* event(13, "Carry the whole project through all five milestones.");
      yield* card(
        14,
        "Plan",
        "Build all five milestones?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "user",
      );
      yield* card(
        15,
        "UI",
        "Ship all five milestones?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "user",
      );
      yield* store.queueRelease({ ...delivery, pr: 6502, at: at(16) });
      yield* store.updateRelease({ ...delivery, pr: 6502, at: at(17) });
    } else if (scenario === "card pause followed by Plan approval") {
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
      );
    } else if (scenario === "Update card note followed by Plan approval") {
      yield* card(
        13,
        "Update",
        "First part is live.",
        ["Got it"],
        "Also add CSV export.",
        id,
        "user",
      );
      yield* card(
        14,
        "Plan",
        "Build CSV export?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "user",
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
      yield* store.queueRelease({ ...delivery, pr: 6502, at: at(16) });
      yield* store.updateRelease({ ...delivery, pr: 6502, at: at(17) });
    }

    const guard = yield* service();
    const refused = yield* guard.refusal(state.shell);
    if (scenario === "card pause followed by Plan approval") {
      expect(refused).toBe(recovery.pause);
    } else {
      expectScope(refused, "later user request");
    }

    // Confirm that Plan Approve+note IS reconciled once a revised Plan approval lands before delivery.
    if (scenario === "Plan Approve+note with only UI approval") {
      yield* card(
        15,
        "Plan",
        "Revised plan including React compiler upgrade?",
        ["Approve", "Changes needed"],
        "Approve",
        id,
        "user",
      );
      expect(yield* guard.refusal(state.shell)).toBeUndefined();
    }
  }).pipe(Effect.provide(layer)),
);

it.effect.each([
  "retained",
  "direct",
  "agent",
  "known-user",
  "legacy-mcp-shape",
  "unrelated",
  "unrelated-no-release",
  "untagged-other",
  "after-cutoff",
  "missing-task",
  "same-issue-unrelated",
  "same-thread-different-issue",
  "genuine-ui-no-release",
  "stale-replaced-feedback",
] as const)("enforces card reconciliation boundary for %s (AI-436)", (which) =>
  Effect.gen(function* () {
    const { store, state, service, link, event, card } = yield* fixture();
    yield* TestClock.setTime(Date.parse(at(24)));
    yield* link; // DEMO-1 at(12)
    if (which === "same-thread-different-issue") {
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
          issues: ids.map((identifier) => ({ ...state.issue, identifier, ...milestones })),
        });
    }
    state.issue = { ...state.issue, ...milestones };
    const posted = yield* service();
    yield* posted.capture(
      id,
      which === "same-thread-different-issue" ? ["DEMO-1", "DEMO-2"] : ["DEMO-1"],
      at(12),
    );
    const choices = ["Approve", "Changes needed"];
    const text = "Also implement and verify the remaining project milestones.";
    if (which === "direct") {
      yield* event(13, text);
    } else {
      const prompt =
        which === "same-issue-unrelated" || which === "same-thread-different-issue"
          ? "DEMO-1: Ship the research screen?"
          : "Ship the research screen?";
      yield* card(13, "UI", prompt, choices, `Changes needed\n\n${text}`, id, "user");
    }
    const before = yield* posted.refusal(state.shell);
    expect(isScopeRefusal(before)).toBe(true);
    if (which !== "retained") {
      const question =
        which === "unrelated" || which === "unrelated-no-release" || which === "untagged-other"
          ? "Ship the footer spacing change for a different issue?"
          : which === "same-issue-unrelated"
            ? "DEMO-1: Ship the footer spacing change?"
            : which === "same-thread-different-issue"
              ? "DEMO-2: Ship the revised project with all remaining milestones?"
              : "Ship the revised project with all remaining milestones?";
      const author =
        which === "agent"
          ? "agent"
          : which === "legacy-mcp-shape" || which === "untagged-other"
            ? undefined
            : "user";
      yield* card(
        which === "after-cutoff" ? 18 : 14,
        "UI",
        question,
        choices,
        "Approve",
        id,
        author,
      );
    }
    if (which === "stale-replaced-feedback") {
      yield* card(
        15,
        "UI",
        "Ship the revised project with all remaining milestones?",
        choices,
        "Changes needed\n\nAlso add keyboard navigation for every milestone.",
        id,
        "user",
      );
    }
    if (which !== "unrelated-no-release" && which !== "genuine-ui-no-release") {
      yield* store.queueRelease({ ...delivery, at: at(16) });
      yield* store.updateRelease({ ...delivery, at: at(17) });
    }
    if (which === "missing-task") state.issue = { ...state.issue, ...withoutVerification };
    const guard = yield* service();
    const accepted = yield* Effect.isSuccess(guard.request(state.shell));
    yield* (yield* service()).sweep;
    yield* (yield* service()).sweep;
    const expected = which === "known-user";
    expect(accepted, which).toBe(expected);
    expect(state.dispatched, which).toBe(Number(expected));
  }).pipe(Effect.provide(layer)),
);
