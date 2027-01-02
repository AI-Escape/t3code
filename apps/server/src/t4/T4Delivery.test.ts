import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, describe, it } from "@effect/vitest";
import { CommandId, MessageId, ProviderInstanceId, ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as McpToolAccessTestkit from "../mcp/McpToolAccess.testkit.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as T4Config from "./T4Config.ts";
import { restartsReleaseManager } from "./answerReceipts.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4Store from "./T4Store.ts";
import {
  CANCELLED_TOOL_NOTE,
  deliveryNotes,
  REOPENED_SETTLED_NOTE,
  UNANSWERED_QUESTION_NOTE,
} from "./T4Delivery.ts";

describe("deliveryNotes", () => {
  it("tells a settled thread the message reopened it", () => {
    assert.deepEqual(deliveryNotes({ settled: true, questions: [], cutsApproval: false }), [
      REOPENED_SETTLED_NOTE,
    ]);
  });

  it("adds nothing for an open, idle thread with no question", () => {
    assert.deepEqual(deliveryNotes({ settled: false, questions: [], cutsApproval: false }), []);
  });

  it("orders the reopened note before the question and cancelled-tool notes", () => {
    assert.deepEqual(
      deliveryNotes({ settled: true, questions: ["Ship it?"], cutsApproval: true }),
      [REOPENED_SETTLED_NOTE, UNANSWERED_QUESTION_NOTE(["Ship it?"]), CANCELLED_TOOL_NOTE],
    );
  });
});

const CLAUDE = ProviderInstanceId.make("claudeAgent");
const CODEX = ProviderInstanceId.make("codex");
const running = {
  ...McpToolAccessTestkit.liveThreadShell(ThreadId.make("t4-target")),
  providerInstanceId: CLAUDE,
  modelSelection: { instanceId: CLAUDE, model: "claude-opus-5-5" },
};
// Held on a command approval, which a steer cancels.
const approving = {
  ...running,
  id: ThreadId.make("t4-approving"),
  pendingRuntimeRequest: { id: "req-approval", kind: "command", createdAt: running.createdAt },
} as never;
// Non-blocking cards (secret_request / message-mode user_input) stay open while background wakes land (AI-470).
const withSecretCard = {
  ...running,
  id: ThreadId.make("t4-secret"),
  pendingRuntimeRequest: {
    id: "turn-item:secret-request:1",
    kind: "user_input",
    createdAt: running.createdAt,
    blocking: true,
    userOnly: true,
  },
} as never;
const withAsyncCard = {
  ...running,
  id: ThreadId.make("t4-async-card"),
  pendingRuntimeRequest: {
    id: "req-async",
    kind: "user_input",
    createdAt: running.createdAt,
    blocking: false,
  },
} as never;
const sent: Array<{ commandId: string; mode: string; text: string }> = [];
const deliveryLayer = T4Delivery.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      Layer.mock(ThreadManagement.ThreadManagementService)({
        getThreadShell: (threadId) =>
          Effect.succeed(
            threadId === ThreadId.make("t4-approving")
              ? approving
              : threadId === ThreadId.make("t4-secret")
                ? withSecretCard
                : threadId === ThreadId.make("t4-async-card")
                  ? withAsyncCard
                  : running,
          ),
        sendToThread: (input) =>
          Effect.sync(() => {
            sent.push({ commandId: input.commandId, mode: input.mode, text: input.text });
            return { delivery: input.mode === "queue" ? "queued" : "steered" } as never;
          }),
      }),
      Layer.mock(T4Store.T4Store)({ addNotice: () => Effect.void }),
      NodeCrypto.layer,
    ),
  ),
);

describe("deliver", () => {
  it.effect("retries reuse both IDs and never interrupt a new user pause", () =>
    Effect.gen(function* () {
      sent.length = 0;
      const delivery = yield* T4Delivery.T4Delivery;
      const job = {
        target: running,
        text: "Assign the slot",
        patient: true,
        deliveryKey: "hold:6332",
      };
      const first = yield* delivery.deliver(job);
      const retry = yield* delivery.deliver(job);
      assert.equal(first.messageId, retry.messageId);
      assert.equal(sent[0]!.commandId, sent[1]!.commandId);
      assert.isFalse(yield* Effect.isSuccess(delivery.deliver({ ...job, target: approving })));
      assert.isFalse(
        yield* Effect.isSuccess(delivery.deliver({ ...job, stillCurrent: Effect.succeed(false) })),
      );
      // Secret cards and message-mode cards stay open and do not block keyed wakes (AI-470).
      assert.isTrue(
        yield* Effect.isSuccess(
          delivery.deliver({ ...job, target: withSecretCard, deliveryKey: "workflow:secret" }),
        ),
      );
      assert.isTrue(
        yield* Effect.isSuccess(
          delivery.deliver({ ...job, target: withAsyncCard, deliveryKey: "workflow:async" }),
        ),
      );
      assert.lengthOf(sent, 4);
    }).pipe(Effect.provide(deliveryLayer)),
  );

  it.effect("queues a patient message behind a running turn, so no tool call is cut", () =>
    Effect.gen(function* () {
      sent.length = 0;
      const delivery = yield* T4Delivery.T4Delivery;
      const patient = yield* delivery.deliver({ target: running, text: "fyi", patient: true });
      const urgent = yield* delivery.deliver({ target: running, text: "done" });
      const restart = yield* delivery.deliver({
        target: running,
        text: "stop",
        patient: true,
        interrupt: true,
      });
      yield* delivery.deliver({ target: approving, text: "done" });
      assert.deepEqual(
        sent.map((entry) => entry.mode),
        ["queue", "auto", "restart", "auto"],
      );
      // Claude holds a steer until its command returns: only a pending approval is cut (AI-125).
      assert.notInclude(sent[0]!.text, CANCELLED_TOOL_NOTE);
      assert.notInclude(sent[1]!.text, CANCELLED_TOOL_NOTE);
      assert.include(sent[3]!.text, CANCELLED_TOOL_NOTE);
      assert.include(patient.how, "waits until that turn ends");
      assert.equal(urgent.delivery, "steered");
      assert.equal(restart.delivery, "steered");
    }).pipe(Effect.provide(deliveryLayer)),
  );

  it.effect.each([
    {
      target: "idle",
      shell: { status: "completed" },
      run: { waitsInLineSince: "2027-01-01T22:00:00.000Z" },
      how: /^it was idle, .* waits for its turn among them, then starts it by itself$/,
    },
    {
      target: "stopped by the limit",
      shell: { status: "failed", lastErrorClass: "usage_limit" },
      run: {},
      how: /^a usage limit stopped it; T3 resumes it by itself, and it reads the message right after/,
    },
  ] as const)("says how a message waits after a usage limit: $target (AI-885)", (waits) =>
    Effect.gen(function* () {
      const target = { ...running, activeRunId: null, ...waits.shell };
      const delivery = yield* T4Delivery.T4Delivery.pipe(
        Effect.provide(
          T4Delivery.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                Layer.mock(ThreadManagement.ThreadManagementService)({
                  getThreadShell: () => Effect.succeed(target),
                  sendToThread: () =>
                    Effect.succeed({ delivery: "queued", run: waits.run } as never),
                }),
                Layer.mock(T4Store.T4Store)({ metaValues: () => Effect.succeed(new Map()) }),
                NodeCrypto.layer,
              ),
            ),
          ),
        ),
      );
      assert.match(
        (yield* delivery.deliver({ target, text: "fyi", patient: true })).how,
        waits.how,
      );
    }),
  );

  it.effect(
    "omits modelSelection when delivering to a release manager on its configured provider",
    () =>
      Effect.gen(function* () {
        const rmModel = { instanceId: CODEX, model: "gpt-6.2-sol" };
        const rmTarget = {
          ...McpToolAccessTestkit.liveThreadShell(ThreadId.make("t4-rm-target")),
          title: "Release manager — usa-rs",
          providerInstanceId: CODEX,
          modelSelection: { instanceId: CODEX, model: "gpt-6.3-astra" },
        };
        const captured: Array<{
          readonly modelSelection: unknown;
          readonly hasModelSelection: boolean;
        }> = [];
        const rmLayer = T4Delivery.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.mock(ThreadManagement.ThreadManagementService)({
                getThreadShell: () => Effect.succeed(rmTarget),
                sendToThread: (input) =>
                  Effect.sync(() => {
                    captured.push({
                      modelSelection: input.modelSelection,
                      hasModelSelection: "modelSelection" in input,
                    });
                    return { delivery: "queued" } as never;
                  }),
              }),
              Layer.mock(T4Store.T4Store)({ addNotice: () => Effect.void }),
              Layer.mock(T4Ledger.T4Ledger)({
                world: () => Effect.succeed({} as never),
                isReleaseManager: () => true,
                facts: () => Effect.die("unused"),
              } as never),
              Layer.succeed(T4Config.T4ServerConfig, {
                ...T4Config.defaultT4ServerConfig,
                releaseManagerModel: rmModel,
              }),
              NodeCrypto.layer,
            ),
          ),
        );
        const delivery = yield* T4Delivery.T4Delivery.pipe(Effect.provide(rmLayer));
        yield* delivery.deliver({ target: rmTarget, text: "PR #123 is green", patient: true });
        assert.lengthOf(captured, 1);
        assert.isUndefined(captured[0]!.modelSelection);
        assert.isFalse(captured[0]!.hasModelSelection);
      }),
  );
});

describe("question notes", () => {
  // A thread waiting on two questions: a message-mode card (Claude and Codex here) and a live one.
  const waiting = {
    ...McpToolAccessTestkit.liveThreadShell(ThreadId.make("t4-waiting")),
    pendingRuntimeRequest: { id: "req-card", kind: "user_input" },
  } as never;
  const request = (id: string, type: string) => ({
    id,
    kind: "user_input",
    status: "pending",
    responseCapability: { type },
  });
  const item = (requestId: string, question: string) => ({
    type: "user_input_request",
    requestId,
    questions: [{ question, header: "" }],
  });
  const stopped = { ...running, id: ThreadId.make("t4-stopped"), status: "failed" } as const;
  const texts: Array<string> = [];
  const layer = T4Delivery.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        Layer.mock(ThreadManagement.ThreadManagementService)({
          getThreadShell: (id) => Effect.succeed(id === stopped.id ? stopped : waiting),
          getProjectThreadRecords: () =>
            Effect.succeed({
              runtimeRequests: [request("req-card", "message"), request("req-live", "live")],
              turnItems: [
                item("req-card", "Anything to tune on the cover sheet?"),
                item("req-live", "Ship it?"),
              ],
            } as never),
          sendToThread: (input) =>
            Effect.sync(() => {
              texts.push(input.text);
              return { delivery: "started" } as never;
            }),
        }),
        Layer.mock(T4Store.T4Store)({
          addNotice: () => Effect.void,
          metaValues: () =>
            Effect.succeed(
              new Map([["rm-alert:t4-stopped", '{"notes":["Hold #42 until Monday."]}']]),
            ),
        }),
        NodeCrypto.layer,
      ),
    ),
  );

  it.effect("names only a question the message can close, never an open card (AI-114)", () =>
    Effect.gen(function* () {
      texts.length = 0;
      const delivery = yield* T4Delivery.T4Delivery;
      yield* delivery.deliver({ target: waiting, text: "staging: PR #1 is on staging." });
      assert.lengthOf(texts, 1);
      assert.include(texts[0]!, UNANSWERED_QUESTION_NOTE(["Ship it?"]));
      assert.notInclude(texts[0]!, "Anything to tune");
      assert.notInclude(texts[0]!, "still open");
    }).pipe(Effect.provide(layer)),
  );

  it.effect("a message that starts a stopped release manager brings the saved note (AI-871)", () =>
    Effect.gen(function* () {
      texts.length = 0;
      const delivery = yield* T4Delivery.T4Delivery;
      yield* delivery.deliver({ target: stopped, text: "PR #43 is ready", force: true });
      yield* delivery.deliver({
        target: stopped,
        text: "Ship #42.",
        restartsReleaseManager: true,
        force: true,
      });
      assert.deepEqual(texts, [
        "PR #43 is ready\n\nThe user wrote this while you were stopped:\n\nHold #42 until Monday.",
        "Ship #42.",
      ]);
    }).pipe(Effect.provide(layer)),
  );
});

describe("idempotencyKey", () => {
  const makeShell = (id: string, overrides: Partial<typeof running> = {}): typeof running => ({
    ...running,
    id: ThreadId.make(id),
    ...overrides,
  });

  it.effect(
    "reuses deterministic IDs per thread without triggering the job-only deliveryKey guard",
    () =>
      Effect.gen(function* () {
        const settled = makeShell("t4-settled", {
          activeRunId: null,
          status: "completed",
          settledOverride: "settled",
          settledAt: running.createdAt,
        });
        const snoozed = makeShell("t4-snoozed", {
          activeRunId: null,
          status: "completed",
          snoozedUntil: DateTime.makeUnsafe(Date.UTC(2099, 0, 1)),
        });
        const withLiveQuestion = {
          ...makeShell("t4-live-question", { activeRunId: null, status: "waiting" }),
          pendingRuntimeRequest: {
            id: "req-live",
            kind: "user_input",
            createdAt: running.createdAt,
            blocking: true,
          },
        } as never as typeof running;
        const shells = new Map<ThreadId, typeof running>([
          [settled.id, settled],
          [snoozed.id, snoozed],
          [withLiveQuestion.id, withLiveQuestion],
        ]);
        const captured: Array<{ threadId: ThreadId; commandId: CommandId; messageId: MessageId }> =
          [];
        const layer = T4Delivery.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.mock(ThreadManagement.ThreadManagementService)({
                getThreadShell: (id) => Effect.succeed(shells.get(id) ?? null),
                getProjectThreadRecords: () =>
                  Effect.succeed({ runtimeRequests: [], turnItems: [] } as never),
                sendToThread: (input) =>
                  Effect.sync(() => {
                    captured.push({
                      threadId: input.threadId,
                      commandId: input.commandId,
                      messageId: input.messageId,
                    });
                    return { delivery: "started" } as never;
                  }),
              }),
              Layer.mock(T4Store.T4Store)({ addNotice: () => Effect.void }),
              NodeCrypto.layer,
            ),
          ),
        );

        const delivery = yield* T4Delivery.T4Delivery.pipe(Effect.provide(layer));
        const key = "sub-12345678";
        const firstSettled = yield* delivery.deliver({
          target: settled,
          text: "Follow-up on settled",
          idempotencyKey: key,
          createdBy: "user",
          creationSource: "web",
        });
        const retrySettled = yield* delivery.deliver({
          target: settled,
          text: "Follow-up on settled",
          idempotencyKey: key,
          createdBy: "user",
          creationSource: "web",
        });
        const onSnoozed = yield* delivery.deliver({
          target: snoozed,
          text: "Follow-up on snoozed",
          idempotencyKey: key,
          createdBy: "user",
          creationSource: "web",
        });
        const onLiveQuestion = yield* delivery.deliver({
          target: withLiveQuestion,
          text: "Follow-up while question open",
          idempotencyKey: key,
          createdBy: "user",
          creationSource: "web",
        });

        assert.equal(firstSettled.messageId, retrySettled.messageId);
        assert.equal(captured[0]!.commandId, captured[1]!.commandId);
        assert.isTrue(captured[0]!.commandId.startsWith("t4:dashboard-message:"));
        assert.equal(captured[0]!.messageId, MessageId.make(`message:${captured[0]!.commandId}`));
        assert.notEqual(captured[0]!.commandId, captured[2]!.commandId);
        assert.notEqual(captured[0]!.messageId, onSnoozed.messageId);
        assert.notEqual(captured[0]!.messageId, onLiveQuestion.messageId);
        assert.notEqual(onSnoozed.messageId, onLiveQuestion.messageId);

        // The orchestrator starts this one before all that waits, and knows it only by its message id.
        const restart = yield* delivery.deliver({
          target: settled,
          text: "Switch to Astra",
          idempotencyKey: key,
          restartsReleaseManager: true,
        });
        assert.isTrue(restartsReleaseManager(restart.messageId));
        assert.isFalse(restartsReleaseManager(firstSettled.messageId));
      }),
  );

  it.effect(
    "advances deterministically past previously rejected slots, stops on archive/exhaustion, and never advances on ambiguous errors",
    () =>
      Effect.gen(function* () {
        let currentShell = makeShell("t4-slot-retry", { activeRunId: null, status: "completed" });
        const rejectedSlots = new Set<string>();
        const acceptedSlots = new Map<string, MessageId>();
        const attempts: Array<{ commandId: CommandId; messageId: MessageId }> = [];
        let failOnceWithDispatchError = false;

        const layer = T4Delivery.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.mock(ThreadManagement.ThreadManagementService)({
                getThreadShell: () => Effect.sync(() => currentShell),
                sendToThread: (input) =>
                  Effect.gen(function* () {
                    attempts.push({ commandId: input.commandId, messageId: input.messageId });
                    if (failOnceWithDispatchError) {
                      failOnceWithDispatchError = false;
                      return yield* new Orchestrator.OrchestratorDispatchError({
                        commandId: input.commandId,
                        commandType: "message.dispatch",
                        cause: "transient write timeout",
                      });
                    }
                    if (rejectedSlots.has(input.commandId)) {
                      return yield* new Orchestrator.OrchestratorCommandPreviouslyRejectedError({
                        commandId: input.commandId,
                        commandType: "message.dispatch",
                        detail: `rejected ${input.commandId}`,
                      });
                    }
                    if (!acceptedSlots.has(input.commandId)) {
                      acceptedSlots.set(input.commandId, input.messageId);
                    }
                    return { delivery: "started" } as never;
                  }),
              }),
              Layer.mock(T4Store.T4Store)({ addNotice: () => Effect.void }),
              NodeCrypto.layer,
            ),
          ),
        );

        const delivery = yield* T4Delivery.T4Delivery.pipe(Effect.provide(layer));

        // Ambiguous non-rejection failure must NOT advance slots (avoid double-post).
        failOnceWithDispatchError = true;
        const dispatchErr = yield* Effect.flip(
          delivery.deliver({
            target: currentShell,
            text: "Hello",
            idempotencyKey: "sub-ambiguous-1",
          }),
        );
        assert.lengthOf(attempts, 1);
        const ambiguousBase = attempts[0]!.commandId;
        assert.equal(
          (dispatchErr.cause as { _tag?: string } | undefined)?._tag,
          "OrchestratorDispatchError",
        );

        // Slot 0 previously rejected -> advances to :retry:1; subsequent retry replays :retry:1.
        attempts.length = 0;
        rejectedSlots.add(ambiguousBase);
        const recovered = yield* delivery.deliver({
          target: currentShell,
          text: "Hello",
          idempotencyKey: "sub-ambiguous-1",
        });
        assert.lengthOf(attempts, 2);
        assert.equal(attempts[1]!.commandId, CommandId.make(`${ambiguousBase}:retry:1`));
        assert.equal(recovered.messageId, MessageId.make(`message:${ambiguousBase}:retry:1`));

        attempts.length = 0;
        const replayed = yield* delivery.deliver({
          target: currentShell,
          text: "Hello",
          idempotencyKey: "sub-ambiguous-1",
        });
        assert.lengthOf(attempts, 2);
        assert.equal(replayed.messageId, recovered.messageId);
        assert.equal(acceptedSlots.size, 1);

        // Thread archived after slot 0 rejection stops before trying slot 1.
        attempts.length = 0;
        let getShellCalls = 0;
        const archivedMidRetryLayer = T4Delivery.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.mock(ThreadManagement.ThreadManagementService)({
                getThreadShell: () =>
                  Effect.sync(() => {
                    getShellCalls += 1;
                    return getShellCalls === 1
                      ? currentShell
                      : { ...currentShell, archivedAt: running.createdAt };
                  }),
                sendToThread: (input) => {
                  attempts.push({ commandId: input.commandId, messageId: input.messageId });
                  return Effect.fail(
                    new Orchestrator.OrchestratorCommandPreviouslyRejectedError({
                      commandId: input.commandId,
                      commandType: "message.dispatch",
                      detail: "slot 0 rejected",
                    }),
                  );
                },
              }),
              Layer.mock(T4Store.T4Store)({ addNotice: () => Effect.void }),
              NodeCrypto.layer,
            ),
          ),
        );
        const archivedErr = yield* Effect.flip(
          T4Delivery.T4Delivery.pipe(
            Effect.flatMap((svc) =>
              svc.deliver({
                target: currentShell,
                text: "Hello",
                idempotencyKey: "sub-archived-mid",
              }),
            ),
            Effect.provide(archivedMidRetryLayer),
          ),
        );
        assert.lengthOf(attempts, 1);
        assert.instanceOf(archivedErr.cause, ThreadManagement.ThreadManagementThreadArchivedError);

        // All 5 slots rejected -> stops at 5 attempts and surfaces OrchestratorCommandPreviouslyRejectedError.
        attempts.length = 0;
        for (let slot = 1; slot < 5; slot += 1) {
          rejectedSlots.add(`${ambiguousBase}:retry:${slot}`);
        }
        const exhausted = yield* Effect.flip(
          delivery.deliver({
            target: currentShell,
            text: "Hello",
            idempotencyKey: "sub-ambiguous-1",
          }),
        );
        assert.lengthOf(attempts, 5);
        assert.instanceOf(exhausted.cause, Orchestrator.OrchestratorCommandPreviouslyRejectedError);

        // A job's key gets the same slots: one refusal must not silence a run watch or a release
        // notice for good. With every slot refused it sends without the key (AI-837).
        attempts.length = 0;
        const job = { target: currentShell, text: "Run finished", deliveryKey: "workflow:1" };
        failOnceWithDispatchError = true;
        yield* Effect.flip(delivery.deliver(job));
        const jobBase = attempts[0]!.commandId;
        rejectedSlots.add(jobBase);
        const posted = yield* delivery.deliver(job);
        assert.equal(posted.messageId, MessageId.make(`message:${jobBase}:retry:1`));
        assert.equal((yield* delivery.deliver(job)).messageId, posted.messageId);
        for (let slot = 1; slot < 5; slot += 1) rejectedSlots.add(`${jobBase}:retry:${slot}`);
        attempts.length = 0;
        yield* delivery.deliver(job);
        assert.lengthOf(attempts, 6);
        assert.isFalse(attempts[5]!.commandId.startsWith(jobBase));
        attempts.length = 0;
        yield* Effect.flip(delivery.deliver({ ...job, stillCurrent: Effect.succeed(false) }));
        assert.lengthOf(attempts, 0);
      }),
  );

  it.effect(
    "allows follow-up delivery to an archived subagent while its parent is open, but still refuses when the parent is archived",
    () =>
      Effect.gen(function* () {
        const openParent = {
          ...running,
          id: ThreadId.make("t4-open-parent"),
          archivedAt: null,
        };
        const archivedParent = {
          ...running,
          id: ThreadId.make("t4-archived-parent"),
          archivedAt: running.createdAt,
        };
        const subOfOpen = {
          ...running,
          id: ThreadId.make("t4-sub-of-open"),
          archivedAt: running.createdAt,
          lineage: {
            parentThreadId: openParent.id,
            relationshipToParent: "subagent" as const,
            rootThreadId: openParent.id,
          },
        };
        const subOfArchived = {
          ...running,
          id: ThreadId.make("t4-sub-of-archived"),
          archivedAt: running.createdAt,
          lineage: {
            parentThreadId: archivedParent.id,
            relationshipToParent: "subagent" as const,
            rootThreadId: archivedParent.id,
          },
        };
        const delivered: string[] = [];
        const testLayer = T4Delivery.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.mock(ThreadManagement.ThreadManagementService)({
                getThreadShell: (id) =>
                  Effect.succeed(
                    id === openParent.id
                      ? openParent
                      : id === archivedParent.id
                        ? archivedParent
                        : id === subOfOpen.id
                          ? subOfOpen
                          : id === subOfArchived.id
                            ? subOfArchived
                            : null,
                  ),
                sendToThread: (input) =>
                  Effect.sync(() => {
                    delivered.push(input.threadId);
                    return { delivery: "started" } as never;
                  }),
              }),
              Layer.mock(T4Store.T4Store)({ addNotice: () => Effect.void }),
              NodeCrypto.layer,
            ),
          ),
        );
        const svc = yield* T4Delivery.T4Delivery.pipe(Effect.provide(testLayer));
        const ok = yield* svc.deliver({ target: subOfOpen, text: "Follow-up" });
        assert.equal(ok.delivery, "started");
        assert.deepEqual(delivered, [subOfOpen.id]);

        const refused = yield* Effect.flip(
          svc.deliver({ target: subOfArchived, text: "Follow-up to closed family" }),
        );
        assert.instanceOf(refused.cause, ThreadManagement.ThreadManagementThreadArchivedError);
      }),
  );
});
