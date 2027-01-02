import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";

import { usersWordQueuePosition } from "../orchestration-v2/QueuedRunOrder.ts";
import { withUnreadNote } from "./answerReceipts.ts";
import { withoutBrief } from "./rmBrief.ts";
import { withNotes } from "./rmHeldNotes.ts";
import { readTogether, usersWordsFirst, type Waiting } from "./rmWaitingMessages.ts";

const LINE =
  "(t4: Your queue is empty. You owe no thread an answer. This is current - read `release_queue` or `t3_owed` only for detail. Gate: green PR checks + user holds/named deps only; never review diffs, audit Shows, or demand skipped CI jobs.)\n\n";
const at = DateTime.makeUnsafe("2027-01-01T20:00:00Z");

const waiting = (
  id: number,
  message: Record<string, unknown> = {},
  run: Record<string, unknown> = {},
): Waiting =>
  ({
    run: {
      id: `run:${id}`,
      ordinal: id,
      queuePosition: id,
      status: "queued",
      requestedAt: at,
      userMessageId: `message:${id}`,
      ...run,
    },
    message: {
      id: `message:${id}`,
      role: "user",
      text: `text ${id}`,
      attachments: [],
      createdBy: "agent",
      creationSource: "mcp",
      senderThreadId: `thread:${id}`,
      ...message,
    },
    modelSelection: { instanceId: "codex", model: "m" },
  }) as never;
const read = (first: Waiting, ...behind: ReadonlyArray<Waiting>) => {
  const { message, others } = readTogether({
    first,
    behind,
    brief: LINE,
    now: DateTime.toEpochMillis(at),
  });
  return { message, others: others.map(({ run }) => String(run.id)) };
};

describe("what a release manager reads together", () => {
  const { message: sent } = waiting(1);
  it.each([
    ["sent with it", `${LINE}ship #7`, "ship #7"],
    [
      "behind the delivery notes",
      `(Thread tools: answer with t3_handoff)\n\n${LINE}ship #7`,
      "(Thread tools: answer with t3_handoff)\n\nship #7",
    ],
    [
      "behind the note that Stop dropped it",
      withUnreadNote({ ...sent, text: `${LINE}ship #7` }),
      withUnreadNote({ ...sent, text: "ship #7" }),
    ],
    ["that it quotes", `It read:\n${LINE}Why?`, `It read:\n${LINE}Why?`],
    ["that it never had", "ship #7", "ship #7"],
  ])("removes a queue line %s", (_, text, expected) => {
    expect(withoutBrief(text)).toBe(expected);
  });

  it.each([
    ["an attachment", { attachments: [{}] }, {}],
    ["composer context", { context: { records: [] } }, {}],
    ["a slash command", { text: "/compact" }, {}],
    ["a skill mention", { text: "$release-manager" }, {}],
    ["a notification", { notification: {} }, {}],
    ["a helper's result", { delegatedCompletion: {} }, {}],
    ["a wake", { scheduledTaskId: "task:1" }, {}],
    ["messages that were joined before", { joinedMessageIds: ["message:0"] }, {}],
    ["the user's saved notes", { text: withNotes("Go on.", ["Skip #7"]) }, {}],
    ["a held run", {}, { queueHeld: true }],
    ["a fresh session", {}, { freshContext: true }],
    ["a required output", {}, { outputSchema: {} }],
    ["a delegated task", {}, { delegatedTaskId: "task:1" }],
  ])("keeps %s in a turn of its own", (_, message, run) => {
    const own = waiting(2, message, run);
    expect(read(waiting(1), own, waiting(3)).others).toEqual(["run:3"]);
    expect(read(own, waiting(3))).toEqual({ message: own.message, others: [] });
  });

  it("names each sender and t4's own watch, and has no sender itself", () => {
    const watch = waiting(2, {
      creationSource: "server",
      createdBy: "system",
      senderThreadId: undefined,
    });
    // A path at the start is no command behind a queue line, so its sender stays named.
    const { message, others } = read(waiting(1, { text: `${LINE}/srv/Code/app text 1` }), watch);
    expect(others).toEqual(["run:2"]);
    expect(message.senderThreadId).toBeUndefined();
    expect(message.text.split("(t4: Your queue")).toHaveLength(2);
    expect(message.text).toMatch(
      /2 messages waited[^]*=== 1 of 2, sent 12:00 PM PT ===\n[^]*thread:1[^]*\/srv\/Code\/app text 1\n\n=== 2 of 2, sent 12:00 PM PT ===\ntext 2$/,
    );
  });

  it("puts what the user wrote first, behind what the user wrote before", () => {
    const line = [
      waiting(1),
      waiting(2, { text: withNotes(null, ["Skip #7"]) }),
      waiting(3),
      waiting(4, { createdBy: "user" }),
      waiting(5, { createdBy: "user", scheduledTaskId: "task:1" }),
      waiting(6, { createdBy: "user", id: "t4:script:6" }, { userMessageId: "t4:script:6" }),
    ];
    const runs = line.map(({ run }) => run);
    const messages = line.map(({ message }) => message);
    expect(usersWordsFirst(runs, messages).map((run) => run.ordinal)).toEqual([2, 4, 1, 3, 5, 6]);
    expect(usersWordQueuePosition({ runs, messages })).toBe(5);
    expect(usersWordQueuePosition({ runs: [runs[0]!], messages })).toBe(1);
  });
});
