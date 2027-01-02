import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, describe, it } from "@effect/vitest";
import {
  type OrchestrationV2ThreadProjection,
  ProjectId,
  ProviderInstanceId,
  RunId,
  ScheduledTaskId,
  type ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import { constant } from "effect/Function";
import * as Layer from "effect/Layer";
import * as SqlError from "effect/sql/SqlError";

import { isShownUserMessageItem } from "../src/orchestration-v2/modelSwitch.ts";
import { stallNoteId } from "../src/t4/t4Notes.ts";
import * as T4Sql from "../src/t4/T4Sql.ts";
import * as T4Store from "../src/t4/T4Store.ts";
import { Provider, Story, Thread } from "../testkit/story/Story.ts";

const layerStore = T4Store.layer.pipe(
  Layer.provide(T4Sql.layerMemory),
  Layer.provide(NodeCrypto.layer),
);

/** The queue line a message was sent with. */
const SENT_LINE =
  "(t4: Your queue is empty. You owe no thread an answer. This is current - read `release_queue` or `t3_owed` only for detail. Gate: green PR checks + user holds/named deps only; never review diffs, audit Shows, or demand skipped CI jobs.)\n\n";

const worker = (index: number) => Thread.ref(`worker-${index}`);
const fromWorker = (index: number) =>
  ({
    createdBy: "agent",
    creationSource: "mcp",
    senderThreadId: worker(index),
  }) as const;
/** Handoff `index`, as `t3_handoff` queues it behind a running turn. */
const handoff = (rm: ThreadId, index: number, text = `PR #${index} is green`) =>
  Thread.queue(rm, `${SENT_LINE}${text}`, fromWorker(index));

const messageOf = (p: OrchestrationV2ThreadProjection, runIndex: number) => {
  const run = p.runs[runIndex]!;
  return p.messages.find((message) => message.id === run.userMessageId)!;
};
const count = (text: string, part: string) => text.split(part).length - 1;

/** A story whose server knows `rm` as the release manager of the story's project. */
const withReleaseManager = Effect.fn("withReleaseManager")(function* <A, E, R>(
  name: string,
  rm: ThreadId,
  body: (store: T4Store.T4StoreShape) => Effect.Effect<A, E, R>,
) {
  const store = yield* T4Store.T4Store;
  yield* store.setReleaseManager(ProjectId.make(`project:${name}`), rm);
  return yield* body(store);
}, Effect.provide(layerStore));

describe("Spec: a release manager reads what waits for it together (AI-901)", () => {
  it.effect("reads 50 handoffs in one turn and can answer each one", () => {
    const name = "rm-fifty";
    const rm = Thread.ref("rm-fifty");
    const story = Story.make({ name });
    const indexes = Array.from({ length: 50 }, (_, index) => index + 1);
    const [first, ...rest] = indexes.map((index) => handoff(rm, index));
    return withReleaseManager(name, rm, (store) =>
      story(
        ...indexes.slice(0, 3).map((index) => Story.when(Thread.create(worker(index)))),
        Story.runningTurn(rm, "release what is green"),
        Story.server(
          "three of them ask for an answer",
          Effect.forEach(indexes.slice(0, 3), (index) =>
            store.recordHandoff({
              kind: "handoff",
              fromThreadId: worker(index),
              fromTitle: `Worker ${index}`,
              toThreadId: rm,
              projectId: `project:${name}`,
              summary: `PR #${index} is green`,
            }),
          ),
        ),
        Story.when(first!, ...rest),
        Story.runs(rm, ["running", ...indexes.map(() => "queued" as const)]),

        Story.emit(Provider.turnCompleted(rm)),
        Story.turnStarts(
          rm,
          /^\[T3 Code: this message came [^\]]*\]\n\n\(t4: Your queue is empty\. You owe 3 threads an answer: "Worker 1", "Worker 2", "Worker 3"\.[^]*\n\n\(t4: 50 messages waited for you\. [^]*=== 1 of 50, sent [^]*PR #1 is green\n\n=== 2 of 50, [^]*=== 50 of 50, [^]*PR #50 is green$/,
        ),
        Story.runs(rm, [
          "completed",
          "running",
          ...indexes.slice(1).map(() => "cancelled" as const),
        ]),
        Story.projection(rm, (p) => {
          const read = messageOf(p, 1);
          assert.equal(count(read.text, "(t4: Your queue"), 1);
          const places = indexes.map((index) => {
            const sent = `PR #${index} is green`;
            assert.equal(
              read.text.split("\n").filter((line) => line === sent).length,
              1,
              `${sent} once`,
            );
            assert.include(read.text, String(worker(index)));
            return read.text.indexOf(`\n${sent}`);
          });
          assert.deepEqual(
            places,
            places.toSorted((a, b) => a - b),
          );
          // A wait on any of them follows its message into the turn that reads it.
          const joined = new Set(read.joinedMessageIds);
          assert.equal(joined.size, 50);
          assert.isTrue(
            p.messages
              .filter((message) => joined.has(message.id))
              .every((message) => message.runId === p.runs[1]!.id),
          );
          // The thread shows one message, not 50.
          assert.equal(
            p.turnItems.filter(
              (item) => item.type === "user_message" && item.runId !== p.runs[0]!.id,
            ).length,
            1,
          );
        }),

        // Each request is a debt of its own, so an answer to one leaves the others open.
        Story.server(
          "it answers the second",
          Effect.gen(function* () {
            yield* store.settleHandoffs({ fromThreadId: worker(2), toThreadId: rm });
            const open = yield* store.openHandoffs([rm]);
            assert.sameMembers(
              open.map((entry) => entry.fromThreadId),
              [worker(1), worker(3)],
            );
          }),
        ),
        Story.emit(Provider.turnCompleted(rm)),
        Story.runs(rm, [
          "completed",
          "completed",
          ...indexes.slice(1).map(() => "cancelled" as const),
        ]),
      ),
    );
  });

  it.effect("leaves what does not fit for the next turn", () => {
    const name = "rm-overflow";
    const rm = Thread.ref("rm-overflow");
    const story = Story.make({ name });
    const long = (index: number) => `PR #${index} ${"x".repeat(20_000)}`;
    return withReleaseManager(name, rm, () =>
      story(
        Story.runningTurn(rm, "release what is green"),
        Story.when(
          handoff(rm, 1, long(1)),
          handoff(rm, 2, long(2)),
          handoff(rm, 3, long(3)),
          handoff(rm, 4, "PR #4 is short"),
        ),
        Story.emit(Provider.turnCompleted(rm)),
        Story.turnStarts(rm, /2 messages waited[^]*PR #1 x[^]*PR #2 x+$/),
        Story.runs(rm, ["completed", "running", "cancelled", "queued", "queued"]),
        Story.emit(Provider.turnCompleted(rm)),
        Story.turnStarts(rm, /2 messages waited[^]*PR #3 x[^]*PR #4 is short$/),
        Story.emit(Provider.turnCompleted(rm)),
        Story.runs(rm, ["completed", "completed", "cancelled", "completed", "cancelled"]),
      ),
    );
  });

  it.effect("reads the user's words first and each alone", () => {
    const name = "rm-user-first";
    const rm = Thread.ref("rm-user-first");
    const story = Story.make({ name });
    return withReleaseManager(name, rm, () =>
      story(
        Story.runningTurn(rm, "release what is green"),
        Story.emit(
          Provider.userInputRequest(rm, {
            id: "card",
            responseMode: "message",
            question: "Merge on red?",
          }),
        ),
        Story.when(handoff(rm, 1), handoff(rm, 2)),
        Story.when(Thread.queue(rm, "hold #7 until Monday")),
        Story.when(handoff(rm, 3)),
        Story.when(Thread.queue(rm, "and skip #8")),
        // The session's own card answer goes ahead of what was typed.
        Story.when(
          Thread.queue(rm, "The user answered: no", {
            createdBy: "user",
            messageId: "async-answer:card",
          }),
        ),
        Story.emit(Provider.turnCompleted(rm)),
        Story.turnStarts(rm, /The user answered: no$/),
        Story.emit(Provider.turnCompleted(rm)),
        Story.turnStarts(rm, "hold #7 until Monday"),
        Story.emit(Provider.turnCompleted(rm)),
        Story.turnStarts(rm, "and skip #8"),
        Story.emit(Provider.turnCompleted(rm)),
        Story.turnStarts(rm, /3 messages waited[^]*PR #1 is[^]*PR #2 is[^]*PR #3 is green$/),
      ),
    );
  });

  it.effect("keeps the user's words in order and first when they could not be steered", () => {
    const name = "rm-user-steer";
    const rm = Thread.ref("rm-user-steer");
    const story = Story.make({ name });
    return withReleaseManager(name, rm, () =>
      story(
        Story.runningTurn(rm, "release what is green"),
        Story.when(handoff(rm, 1)),
        Story.when(Thread.steer(rm, "hold #7")),
        Story.call(Provider.steerTurn, { threadId: rm, text: "hold #7" }),
        Story.when(Thread.queue(rm, "and skip #8")),
        Story.when(handoff(rm, 2)),
        // The turn no longer takes it, so it joins the line behind what was typed later.
        Story.fail(Provider.steerTurn, Provider.steerDeclined()),
        Story.when(Thread.stop(rm)),
        Story.call(Provider.interruptTurn, { threadId: rm }),
        // T4UnreadSteerReactor sends what Stop dropped unread again like this.
        Story.when(
          Thread.queue(
            rm,
            "You were stopped before you read this message from the user, which arrived while your last turn ran:\n\nand look at #9",
            {
              createdBy: "agent",
              creationSource: "server",
              messageId: "message:t4-unread-steer:message:typed",
            },
          ),
        ),
        Story.succeed(Provider.interruptTurn),
        Story.emit(Provider.turnInterrupted(rm)),
        Story.when(Thread.resumeQueue(rm)),
        Story.turnStarts(rm, /hold #7$/),
        Story.emit(Provider.turnCompleted(rm)),
        Story.turnStarts(rm, /and skip #8$/),
        Story.emit(Provider.turnCompleted(rm)),
        Story.turnStarts(rm, /and look at #9$/),
        Story.emit(Provider.turnCompleted(rm)),
        Story.turnStarts(rm, /2 messages waited[^]*PR #1 is green[^]*PR #2 is green$/),
      ),
    );
  });

  it.effect("leaves the restart of a stalled turn out once somebody stopped it (AI-902)", () => {
    const name = "rm-stopped-restart";
    const rm = Thread.ref("rm-stopped-restart");
    const story = Story.make({ name });
    return withReleaseManager(name, rm, () =>
      story(
        Story.runningTurn(rm, "release what is green"),
        Story.when(
          handoff(rm, 1),
          Thread.queue(rm, "(Thread tools: your turn stalled.)", {
            createdBy: "agent",
            creationSource: "server",
            messageId: stallNoteId(
              RunId.make(`run:thread:${encodeURIComponent(rm)}:ordinal:1`),
              "restart",
            ),
          }),
          handoff(rm, 2),
        ),
        Story.when(Thread.stop(rm)),
        Story.turnInterrupts(rm),
        Story.when(Thread.resumeQueue(rm)),
        Story.turnStarts(
          rm,
          /2 messages waited[^]*=== 1 of 2, [^]*PR #1 is green[^]*PR #2 is green$/,
        ),
        Story.emit(Provider.turnCompleted(rm)),
        Story.runs(rm, ["interrupted", "completed", "cancelled", "cancelled"]),
      ),
    );
  });

  it.effect("keeps a wake, a notice and a message for another model in turns of their own", () => {
    const name = "rm-own-turn";
    const rm = Thread.ref("rm-own-turn");
    const codex = ProviderInstanceId.make("codex");
    const story = Story.make({ name });
    return withReleaseManager(name, rm, () =>
      story(
        Story.runningTurn(rm, "release what is green"),
        Story.when(
          handoff(rm, 1),
          Thread.queue(rm, "WAKE (scheduled): look at #5", {
            createdBy: "agent",
            creationSource: "server",
            scheduledTaskId: ScheduledTaskId.make("task:wake"),
          }),
          Thread.queue(rm, "PR #6 is green", {
            ...fromWorker(6),
            modelSelection: { instanceId: codex, model: "alt-model" },
          }),
          handoff(rm, 2),
        ),
        Story.emit(Provider.turnCompleted(rm)),
        Story.turnStarts(rm, /2 messages waited[^]*PR #1 is green[^]*PR #2 is green$/),
        Story.emit(Provider.turnCompleted(rm)),
        Story.turnStarts(rm, /^\[[^\]]*task:wake[^\]]*\]\n\nWAKE \(scheduled\): look at #5$/),
        Story.emit(Provider.turnCompleted(rm)),
        Story.turnStarts(rm, /PR #6 is green$/, { model: "alt-model" }),
      ),
    );
  });

  it.effect("brings every message along when the turn never reached the provider", () => {
    const name = "rm-failed-start";
    const rm = Thread.ref("rm-failed-start");
    const story = Story.make({ name });
    return withReleaseManager(name, rm, () =>
      story(
        Story.runningTurn(rm, "release what is green"),
        Story.when(handoff(rm, 1), handoff(rm, 2), handoff(rm, 3)),
        Story.emit(Provider.turnCompleted(rm)),
        Story.call(Provider.startTurn, { threadId: rm, text: /3 messages waited/ }),
        Story.fail(
          Provider.startTurn,
          Provider.startError("usage limit", { refusedBeforePrompt: true }),
        ),
        Story.runs(rm, ["completed", "failed", "cancelled", "cancelled"]),

        Story.when(handoff(rm, 4)),
        Story.turnStarts(
          rm,
          /PR #1 is green[^]*PR #2 is green[^]*PR #3 is green[^]*PR #4 is green$/,
        ),
        Story.projection(rm, (p) => {
          assert.equal(p.runs.at(-1)!.status, "running");
        }),
      ),
    );
  });

  it.effect.each(["a restart", "a usage limit"] as const)(
    "keeps every message when %s cuts the turn",
    (cut) => {
      const name = `rm-cut-by-${cut.replaceAll(" ", "-")}`;
      const rm = Thread.ref(name);
      const story = Story.make({ name, continueThreadsAfterServerUpdate: true });
      return withReleaseManager(name, rm, () =>
        story(
          Story.runningTurn(rm, "release what is green"),
          Story.when(handoff(rm, 1), handoff(rm, 2)),
          Story.emit(Provider.turnCompleted(rm)),
          Story.turnStarts(rm, /2 messages waited/),
          Story.when(handoff(rm, 3), handoff(rm, 4)),
          ...(cut === "a restart"
            ? [Story.advance("1 second"), Story.reconcile("startup"), Story.turnStarts(rm)]
            : [
                Story.emit(
                  Provider.turnFailed(rm, {
                    message: "Limit reached",
                    class: "usage_limit",
                    code: "provider_failed",
                    resetInMs: 60 * 60_000,
                  }),
                ),
                Story.projection(rm, (p) => {
                  assert.deepEqual(
                    p.runs.slice(-2).map((run) => run.status),
                    ["queued", "queued"],
                  );
                }),
                Story.advance("61 minutes"),
                Story.when(Thread.send(rm, "Continue where you left off.")),
                Story.turnStarts(rm, /Continue where you left off\.$/),
              ]),
          // The cut turn had them: they stay in the thread for the turn that goes on.
          Story.projection(rm, (p) => {
            const read = messageOf(p, 1);
            assert.match(read.text, /PR #1 is green[^]*PR #2 is green$/);
            assert.isTrue(
              p.turnItems.some((item) => item.type === "user_message" && item.text === read.text),
            );
          }),
          Story.emit(Provider.turnCompleted(rm)),
          Story.turnStarts(rm, /2 messages waited[^]*PR #3 is green[^]*PR #4 is green$/),
        ),
      );
    },
  );

  it.effect("takes an ask that could not be steered along, and steers the next one", () => {
    const name = "rm-steers-again";
    const rm = Thread.ref("rm-steers-again");
    const story = Story.make({ name });
    const ask = (index: number) =>
      Thread.send(rm, `${SENT_LINE}ask ${index}`, { ...fromWorker(index), deliveryIntent: "auto" });
    return withReleaseManager(name, rm, () =>
      story(
        Story.runningTurn(rm, "release what is green"),
        Story.when(ask(1)),
        Story.call(Provider.steerTurn, { threadId: rm }),
        Story.fail(Provider.steerTurn, Provider.steerDeclined()),
        Story.when(handoff(rm, 2)),
        Story.when(ask(5)),
        Story.call(Provider.steerTurn, { threadId: rm }),
        Story.fail(Provider.steerTurn, Provider.steerDeclined()),

        // A message that waits for 5 minutes keeps new asks out of the running turn.
        Story.advance("5 minutes"),
        Story.when(ask(3)),
        Story.runs(rm, ["running", "queued", "queued", "queued", "queued"]),

        Story.emit(Provider.turnCompleted(rm)),
        Story.turnStarts(rm, /4 messages waited[^]*ask 1\n[^]*PR #2 is green\n[^]*ask 3$/),
        Story.projection(rm, (p) => {
          // The thread shows the joined message, and none of them again.
          assert.deepEqual(
            p.turnItems
              .filter(isShownUserMessageItem)
              .map((item) => item.type === "user_message" && item.text),
            ["release what is green", messageOf(p, 1).text],
          );
        }),

        // Nothing waits any more, so the next one reaches the running turn at once.
        Story.when(ask(4)),
        Story.call(Provider.steerTurn, { threadId: rm, text: /ask 4$/ }),
        Story.succeed(Provider.steerTurn),
      ),
    );
  });

  it.effect("tells Codex where to read a long one, and how long it is", () => {
    const name = "rm-reference";
    const rm = Thread.ref("rm-reference");
    const story = Story.make({ name, providers: { codex: { prefersMessageReferences: true } } });
    return withReleaseManager(name, rm, () =>
      story(
        Story.runningTurn(rm, "release what is green"),
        Story.when(
          handoff(rm, 1, `PR #1 ${"x".repeat(15_000)}`),
          handoff(rm, 2, `PR #2 ${"x".repeat(15_000)}`),
        ),
        Story.emit(Provider.turnCompleted(rm)),
        Story.turnStarts(
          rm,
          /t3_thread_read \{[^}]*"itemId":"turn-item:message:[^}]*\}\. It is 3\d{4} characters long, so read on/,
        ),
      ),
    );
  });

  it.effect("starts a message the user picks by itself", () => {
    const name = "rm-picked";
    const rm = Thread.ref("rm-picked");
    const story = Story.make({ name });
    return withReleaseManager(name, rm, () =>
      story(
        Story.runningTurn(rm, "release what is green"),
        Story.when(handoff(rm, 1), handoff(rm, 2), handoff(rm, 3)),
        Story.when(Thread.stop(rm)),
        Story.turnInterrupts(rm),
        Story.runs(rm, ["interrupted", "queued:held", "queued:held", "queued:held"]),
        Story.when(Thread.startQueued(rm, 1)),
        Story.turnStarts(rm, /PR #2 is green$/),
        Story.projection(rm, (p) => {
          assert.isUndefined(messageOf(p, 2).joinedMessageIds);
        }),
      ),
    );
  });

  it.effect("starts without the queue line when that can't be read", () => {
    const name = "rm-no-line";
    const locked = Effect.fail(
      new SqlError.SqlError({ reason: new SqlError.LockTimeoutError({ cause: null }) }),
    );
    const rm = Thread.ref("rm-no-line");
    const story = Story.make({ name });
    return withReleaseManager(name, rm, (store) =>
      story(
        Story.runningTurn(rm, "release what is green"),
        Story.when(handoff(rm, 1), handoff(rm, 2)),
        Story.emit(Provider.turnCompleted(rm)),
        Story.turnStarts(
          rm,
          /^\[[^\]]*\]\n\n\(t4: 2 messages waited[^]*PR #1 is green[^]*PR #2 is green$/,
        ),
      ).pipe(
        Effect.provideService(
          T4Store.T4Store,
          T4Store.T4Store.of({
            ...store,
            openHandoffs: constant(locked),
          }),
        ),
      ),
    );
  });

  it.effect("gives one waiting message the queue line of now", () => {
    const name = "rm-one";
    const rm = Thread.ref("rm-one");
    const story = Story.make({ name });
    return withReleaseManager(name, rm, (store) =>
      story(
        Story.runningTurn(rm, "release what is green"),
        Story.when(handoff(rm, 1)),
        Story.server(
          "another PR is queued meanwhile",
          store.updateRelease({ projectId: `project:${name}`, pr: 12, state: "queued" }),
        ),
        Story.emit(Provider.turnCompleted(rm)),
        Story.turnStarts(rm, /\(t4: Your queue: 1 open - #12 queued[^]*PR #1 is green$/),
        Story.projection(rm, (p) => {
          const read = messageOf(p, 1);
          assert.equal(count(read.text, "(t4: Your queue"), 1);
          assert.equal(read.senderThreadId, worker(1));
        }),
      ),
    );
  });

  it.effect("leaves every other thread reading one message a turn", () => {
    const name = "rm-not-me";
    const t1 = Thread.ref("not-the-rm");
    const story = Story.make({ name });
    return withReleaseManager(name, Thread.ref("the-rm"), () =>
      story(
        Story.runningTurn(t1, "build it"),
        Story.when(handoff(t1, 1), handoff(t1, 2)),
        Story.when(Thread.queue(t1, "typed last")),
        Story.emit(Provider.turnCompleted(t1)),
        Story.turnStarts(t1, /PR #1 is green$/),
        Story.emit(Provider.turnCompleted(t1)),
        Story.turnStarts(t1, /PR #2 is green$/),
        Story.emit(Provider.turnCompleted(t1)),
        Story.turnStarts(t1, "typed last"),
      ),
    );
  });
});
