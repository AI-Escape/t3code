import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it, vi } from "@effect/vitest";
import {
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";

import { resetCodexAccountState } from "../src/t4/codexAccounts.ts";
import * as T4SessionBoxManager from "../src/t4/remote/T4SessionBoxManager.ts";
import type { T4SessionBoxRow } from "../src/t4/remote/T4SessionBoxStore.ts";
import { Provider, Story, type Steps, Thread } from "../testkit/story/Story.ts";
import { type CommandBuilder, projectionOf } from "../testkit/story/ThreadCommands.ts";

/** Every worktree here: a folder that is still there when its box is gone. */
const WORKTREE = "/tmp";
const PLAIN_CODEX = "provider-session:provider-instance:codex:shared";
const codexOnBox = (boxId: string, login = "main") =>
  `provider-session:codex:t4-acct:${login}:box:${boxId}`;
const codexProvider = { codex: { driver: "codex", scriptOpenSession: true } } as const;
const openCodeModel = { instanceId: ProviderInstanceId.make("opencode"), model: "test-model" };
const claudeModel = { instanceId: ProviderInstanceId.make("claude"), model: "test-model" };

/** The Session Boxes of one story. They change outside any command, so steps change them too. */
const makeBoxes = () => {
  const byThread = new Map<string, T4SessionBoxRow>();
  const byFolder = new Map<string, T4SessionBoxRow>();
  let afterLookup: (() => void) | undefined;
  const lookUp = (rows: Map<string, T4SessionBoxRow>, key: string) =>
    Effect.sync(() => {
      const row = rows.get(key) ?? null;
      const change = afterLookup;
      afterLookup = undefined;
      change?.();
      return row;
    });
  const box = (boxId: string) =>
    ({ boxId, worktreePath: WORKTREE, state: "running" }) as T4SessionBoxRow;
  const service = {
    getBoxForThread: (threadId: string) => lookUp(byThread, threadId),
    getBoxForPath: (path: string) => lookUp(byFolder, path),
    // A box that is deleted here left no saved copy, so nothing can open it again.
    listBoxes: () => Effect.succeed([]),
    // Checkpoints of a folder on a box run there; null says that the box is stopped.
    runCommand: () => Effect.succeed(null),
    ensureBoxReady: () => Effect.succeed({} as T4SessionBoxManager.ReadySessionBox),
  } as unknown as T4SessionBoxManager.T4SessionBoxManager["Service"];
  return {
    provide: Effect.provideService(T4SessionBoxManager.T4SessionBoxManager, service),
    give: (threadId: ThreadId, boxId: string) => byThread.set(threadId, box(boxId)),
    giveFolder: (folder: string, boxId: string) => byFolder.set(folder, box(boxId)),
    remove: (threadId: ThreadId) => {
      const row = byThread.get(threadId)!;
      byThread.set(threadId, { ...row, state: "terminated" });
    },
    /** Makes `change` right after the next lookup of a box, which still sees the old state. */
    afterNextLookup: (change: () => void) => {
      afterLookup = change;
    },
  };
};

const meanwhile = (threadId: ThreadId, change: () => void) =>
  Story.projection(threadId, () => change());

/** Sends without starting, as a launch does while it still prepares the worktree and its box. */
const sendPrepared = (threadId: ThreadId, text: string): CommandBuilder => ({
  _tag: "CommandBuilder",
  label: `send prepared ${text}`,
  threadId,
  build: (ctx, tid) =>
    Effect.succeed({
      type: "message.dispatch",
      commandId: ctx.nextCommandId("prepared"),
      threadId: tid,
      messageId: ctx.nextMessageId("prepared"),
      text,
      attachments: [],
      dispatchMode: { type: "defer_start" },
      createdBy: "user",
      creationSource: "web",
    }),
});
const startPrepared = (threadId: ThreadId): CommandBuilder => ({
  _tag: "CommandBuilder",
  label: "prepared-run.release",
  threadId,
  build: Effect.fn("Story.startPrepared")(function* (ctx, tid) {
    const { runs } = yield* projectionOf(ctx.orchestrator, tid);
    return {
      type: "prepared-run.release" as const,
      commandId: ctx.nextCommandId("release"),
      threadId: tid,
      runId: runs.find((run) => run.status === "preparing")?.id as RunId,
    };
  }),
});

const launchOnNewBox = (
  boxes: ReturnType<typeof makeBoxes>,
  threadId: ThreadId,
  boxId: string,
  options: Parameters<typeof Thread.create>[1] = {},
): ReadonlyArray<Steps> => [
  Story.when(Thread.create(threadId, options), sendPrepared(threadId, "launch")),
  meanwhile(threadId, () => boxes.give(threadId, boxId)),
  Story.when(Thread.updateMetadata(threadId, { worktreePath: WORKTREE }), startPrepared(threadId)),
];

const opens = (threadId: ThreadId, name: string): ReadonlyArray<Steps> => [
  Story.call(Provider.openSession, { threadId, providerSessionId: ProviderSessionId.make(name) }),
  Story.succeed(Provider.openSession),
];
const runsTurn = (threadId: ThreadId): ReadonlyArray<Steps> => [
  ...Story.turnStarts(threadId),
  Story.emit(Provider.turnCompleted(threadId)),
];
/** A finished subagent whose conversation is still loaded on the thread's connection. */
const loadsSubagent = (threadId: ThreadId, subagent: ThreadId): ReadonlyArray<Steps> => [
  Story.emit(Provider.nativeChild(threadId, { child: subagent, status: "completed" })),
  Story.emit({
    _tag: "ProviderEventBuilder",
    label: `${subagent} loaded`,
    threadId,
    build: (turn) =>
      Effect.succeed({
        events: [
          {
            type: "provider_thread.updated",
            driver: turn.driver,
            providerThread: {
              id: ProviderThreadId.make(`provider-thread:native:${subagent}`),
              driver: turn.driver,
              providerInstanceId: turn.instanceId,
              providerSessionId: turn.providerSessionId,
              appThreadId: subagent,
              ownerNodeId: turn.rootNodeId,
              nativeThreadRef: {
                driver: turn.driver,
                nativeId: `native:${subagent}`,
                strength: "strong",
              },
              nativeConversationHeadRef: null,
              status: "idle",
              firstRunOrdinal: null,
              lastRunOrdinal: null,
              handoffIds: [],
              forkedFrom: null,
              createdAt: turn.startedAt,
              updatedAt: turn.startedAt,
            },
          },
        ],
      }),
  }),
];
/** The connection the thread's conversation is saved under. */
const isOn = (threadId: ThreadId, name: string) =>
  Story.projection(threadId, ({ providerThreads }) =>
    assert.equal(
      providerThreads.find((thread) => thread.appThreadId === threadId)?.providerSessionId,
      ProviderSessionId.make(name),
    ),
  );

/** Two Codex logins; the first one is used up for the story's first minute. */
const withCodexAccounts = Effect.fn("withCodexAccounts")(
  function* <A, E, R>(story: Effect.Effect<A, E, R>) {
    const fs = yield* FileSystem.FileSystem;
    const root = yield* fs.makeTempDirectoryScoped({ prefix: "t4-box-accounts-" });
    const write = (file: string, json: string) => fs.writeFileString(`${root}/${file}`, json);
    yield* fs.makeDirectory(`${root}/1`);
    yield* fs.makeDirectory(`${root}/2`);
    yield* write("1/auth.json", '{"OPENAI_API_KEY":"test"}');
    yield* write("2/auth.json", '{"OPENAI_API_KEY":"test"}');
    yield* write(
      "accounts.json",
      `{"accounts":[{"key":"acct-1","home":"${root}/1"},{"key":"acct-2","home":"${root}/2"}]}`,
    );
    yield* write("state.json", '{"exhaustedUntil":{"acct-1":60000}}');
    yield* Effect.acquireRelease(
      Effect.sync(() => {
        vi.stubEnv("T4_CODEX_ACCOUNTS_FILE", `${root}/accounts.json`);
        resetCodexAccountState();
      }),
      () =>
        Effect.sync(() => {
          vi.unstubAllEnvs();
          resetCodexAccountState();
        }),
    );
    return yield* story;
  },
  Effect.scoped,
  Effect.provide(NodeServices.layer),
);

describe("Session Boxes", () => {
  it.effect(
    "keeps launches on new boxes off the connection of threads without one [AI-831]",
    () => {
      const boxes = makeBoxes();
      const story = Story.make({ name: "box-launch", providers: codexProvider });
      const first = Thread.ref("first-on-box");
      const second = Thread.ref("second-on-box");
      const local = Thread.ref("without-box");
      return story(
        ...launchOnNewBox(boxes, first, "box-1"),
        ...opens(first, codexOnBox("box-1")),
        ...runsTurn(first),
        ...launchOnNewBox(boxes, second, "box-2"),
        ...opens(second, codexOnBox("box-2")),
        ...runsTurn(second),
        Story.when(Thread.create(local), Thread.send(local, "local")),
        ...opens(local, PLAIN_CODEX),
        ...runsTurn(local),
        Story.runs(first, ["completed"]),
        Story.runs(second, ["completed"]),
        Story.runs(local, ["completed"]),
      ).pipe(boxes.provide);
    },
  );

  it.effect("retries a start whose box appeared just before it connected [AI-831]", () => {
    const boxes = makeBoxes();
    const story = Story.make({ name: "box-appears-late", providers: codexProvider });
    const late = Thread.ref("box-comes-late");
    const local = Thread.ref("without-box");
    return story(
      Story.when(Thread.create(late), sendPrepared(late, "launch")),
      meanwhile(late, () => boxes.afterNextLookup(() => boxes.give(late, "box-1"))),
      // The turn checks its connection, the box appears, and opening that connection on the box
      // is refused: every thread without a box would find it there.
      Story.when(startPrepared(late)),
      Story.runs(late, ["starting"]),
      Story.advance("1 minute"),
      ...opens(late, codexOnBox("box-1")),
      ...runsTurn(late),
      Story.when(Thread.create(local), Thread.send(local, "local")),
      ...opens(local, PLAIN_CODEX),
      ...runsTurn(local),
      Story.runs(late, ["completed"]),
      Story.runs(local, ["completed"]),
    ).pipe(boxes.provide);
  });

  it.effect("continues a thread whose box was deleted on the shared connection [AI-831]", () => {
    const boxes = makeBoxes();
    const story = Story.make({ name: "box-deleted", providers: codexProvider });
    const local = Thread.ref("without-box");
    const moved = Thread.ref("was-on-box");
    const subagents = ["first", "second", "third"].map((name) => Thread.ref(`${name}-subagent`));
    return story(
      Story.when(Thread.create(local), Thread.send(local, "local")),
      ...opens(local, PLAIN_CODEX),
      ...Story.turnStarts(local),
      ...launchOnNewBox(boxes, moved, "box-1"),
      ...opens(moved, codexOnBox("box-1")),
      ...Story.turnStarts(moved),
      ...subagents.flatMap((subagent) => loadsSubagent(moved, subagent)),
      Story.emit(Provider.turnCompleted(moved)),
      meanwhile(moved, () => boxes.remove(moved)),
      Story.when(Thread.send(moved, "again")),
      // The box never answers. It gets 10 seconds for each subagent, 25 in all.
      Story.call(Provider.unloadThread),
      Story.advance("10 seconds"),
      Story.call(Provider.unloadThread),
      Story.advance("10 seconds"),
      Story.call(Provider.unloadThread),
      Story.advance("5 seconds"),
      ...runsTurn(moved),
      isOn(moved, PLAIN_CODEX),
      Story.runs(moved, ["completed", "completed"]),
      Story.emit(Provider.turnCompleted(local)),
      Story.runs(local, ["completed"]),
      // The rest of it ends behind the turn.
      Story.advance("5 seconds"),
    ).pipe(boxes.provide);
  });

  it.effect("keeps the Codex login of a queued message whose box was deleted [AI-831]", () => {
    const boxes = makeBoxes();
    const story = Story.make({ name: "box-deleted-login", providers: codexProvider });
    const moved = Thread.ref("was-on-box");
    return story(
      ...launchOnNewBox(boxes, moved, "box-1"),
      ...opens(moved, codexOnBox("box-1", "acct-2")),
      ...Story.turnStarts(moved),
      Story.when(Thread.queue(moved, "again")),
      // The first login has room again, but this conversation stays on its own.
      Story.advance("2 minutes"),
      meanwhile(moved, () => boxes.remove(moved)),
      Story.emit(Provider.turnCompleted(moved)),
      ...opens(moved, "provider-session:codex:t4-acct:acct-2"),
      ...runsTurn(moved),
      Story.runs(moved, ["completed", "completed"]),
    ).pipe(boxes.provide, withCodexAccounts);
  });

  it.effect("waits at most 25 seconds for a deleted box before it starts a turn [AI-831]", () => {
    const boxes = makeBoxes();
    const story = Story.make({ name: "box-deleted-at-start", providers: codexProvider });
    const moved = Thread.ref("was-on-box");
    const subagents = [Thread.ref("first-subagent"), Thread.ref("second-subagent")];
    return story(
      ...launchOnNewBox(boxes, moved, "box-1"),
      ...opens(moved, codexOnBox("box-1")),
      ...Story.turnStarts(moved),
      ...subagents.flatMap((subagent) => loadsSubagent(moved, subagent)),
      Story.emit(Provider.turnCompleted(moved)),
      Story.when(sendPrepared(moved, "again")),
      meanwhile(moved, () => boxes.remove(moved)),
      Story.when(startPrepared(moved)),
      // It gets 10 seconds for each of the three conversations, one after the other.
      Story.call(Provider.unloadThread),
      Story.advance("10 seconds"),
      Story.call(Provider.unloadThread),
      Story.advance("10 seconds"),
      Story.call(Provider.unloadThread),
      Story.advance("5 seconds"),
      ...opens(moved, PLAIN_CODEX),
      ...runsTurn(moved),
      isOn(moved, PLAIN_CODEX),
      Story.runs(moved, ["completed", "completed"]),
      // The rest of it ends behind the turn.
      Story.advance("5 seconds"),
    ).pipe(boxes.provide);
  });

  it.effect("uses the box of the folder once the thread's own box is deleted [AI-831]", () => {
    const boxes = makeBoxes();
    const story = Story.make({ name: "box-of-folder", providers: codexProvider });
    const moved = Thread.ref("in-other-box-folder");
    boxes.give(moved, "box-1");
    boxes.remove(moved);
    boxes.giveFolder(WORKTREE, "box-2");
    return story(
      Story.when(Thread.create(moved, { worktreePath: WORKTREE }), Thread.send(moved, "hi")),
      ...opens(moved, codexOnBox("box-2")),
      ...runsTurn(moved),
      Story.runs(moved, ["completed"]),
    ).pipe(boxes.provide);
  });

  it.effect("gives every provider that shares a connection one per box [AI-831]", () => {
    const boxes = makeBoxes();
    const story = Story.make({
      name: "box-other-providers",
      providers: {
        opencode: { driver: "opencode", scriptOpenSession: true },
        claude: {
          driver: "claudeAgent",
          scriptOpenSession: true,
          capabilities: { sessions: { supportsMultipleProviderThreadsPerSession: false } },
        },
      },
    });
    const PLAIN_OPENCODE = "provider-session:provider-instance:opencode:shared";
    const launched = Thread.ref("opencode-launched-on-box");
    const existing = Thread.ref("opencode-on-box");
    const local = Thread.ref("opencode-without-box");
    const claude = Thread.ref("claude-launched-on-box");
    boxes.give(existing, "box-2");
    return story(
      ...launchOnNewBox(boxes, launched, "box-1", { modelSelection: openCodeModel }),
      ...opens(launched, `${PLAIN_OPENCODE}:box:box-1`),
      ...runsTurn(launched),
      Story.when(
        Thread.create(existing, { modelSelection: openCodeModel }),
        sendPrepared(existing, "hi"),
      ),
      isOn(existing, `${PLAIN_OPENCODE}:box:box-2`),
      Story.when(startPrepared(existing)),
      ...opens(existing, `${PLAIN_OPENCODE}:box:box-2`),
      ...runsTurn(existing),
      Story.when(
        Thread.create(local, { modelSelection: openCodeModel }),
        Thread.send(local, "local"),
      ),
      ...opens(local, PLAIN_OPENCODE),
      ...runsTurn(local),
      // Claude has a connection per thread, which no other thread looks for.
      ...launchOnNewBox(boxes, claude, "box-3", { modelSelection: claudeModel }),
      Story.call(Provider.openSession, {
        threadId: claude,
        providerSessionId: /:thread:(?!.*:box:)/ as never,
      }),
      Story.succeed(Provider.openSession),
      ...runsTurn(claude),
    ).pipe(boxes.provide);
  });
});
