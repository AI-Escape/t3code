import { describe, expect, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

import {
  buildThreadContext,
  compactionContextText,
  type ContextItem,
  readThreadContext,
  relatedThreads,
  userWords,
} from "./T4ThreadContext.ts";

const typed = (ordinal: number, text: string, extra: Partial<ContextItem> = {}): ContextItem => ({
  type: "user_message",
  ordinal,
  createdBy: "user",
  messageId: `m-${ordinal}`,
  text,
  startedAt: "2026-11-28T17:14:00.000Z",
  ...extra,
});

const card = (
  ordinal: number,
  status: string,
  question: string,
  answer?: unknown,
  header = "UI",
): ContextItem => ({
  type: "user_input_request",
  ordinal,
  status,
  completedAt: "2026-11-28T18:00:00.000Z",
  questions: [
    { id: "q1", header, question, options: [{ label: "Approve" }, { label: "Changes needed" }] },
  ],
  ...(answer === undefined ? {} : { questionAnswer: { answers: { q1: answer } } }),
});

describe("t4 thread context (AI-172)", () => {
  it.effect("reads the persisted user steer and card answer for the requested thread", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* sql`CREATE TABLE orchestration_v2_projection_turn_items (
        turn_item_id TEXT PRIMARY KEY, thread_id TEXT NOT NULL, type TEXT NOT NULL,
        status TEXT NOT NULL, ordinal INTEGER NOT NULL, payload_json TEXT NOT NULL
      )`;
      const base = {
        runId: null,
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        title: null,
        driver: null,
        startedAt: "2026-11-28T17:14:00.000Z",
        completedAt: null,
        updatedAt: "2026-11-28T17:14:00.000Z",
      };
      const insert = (
        threadId: string,
        item: ContextItem & { id: string; ordinal: number; status: string },
      ) =>
        sql`INSERT INTO orchestration_v2_projection_turn_items VALUES (
          ${item.id}, ${threadId}, ${item.type}, ${item.status}, ${item.ordinal},
          ${JSON.stringify({ ...base, threadId, ...item })})`;
      const steer = {
        ...typed(2, "Please answer the outstanding question."),
        id: "steer-item",
        ordinal: 2,
        status: "pending",
        inputIntent: "steer",
        creationSource: "web",
        attachments: [],
      };
      yield* insert("mine", steer);
      yield* insert("theirs", { ...steer, id: "other-item", text: "Outside this thread." });
      const approved = {
        id: "approval-item",
        ordinal: 1,
        type: "user_input_request",
        status: "completed",
        requestId: "card-request",
        questions: [{ id: "q", header: "Plan", question: "Approve?", options: [] }],
        questionAnswer: {
          requestId: "card-request",
          answers: { q: "Keep the greeting editable." },
          attachmentsByQuestionId: {},
        },
      };
      yield* insert("mine", approved);
      const context = yield* readThreadContext(ThreadId.make("mine"));
      expect(context.steers.map(({ text }) => text)).toEqual([
        "Please answer the outstanding question.",
      ]);
      expect(context.answers.map(({ answer }) => answer)).toEqual(["Keep the greeting editable."]);
      expect(compactionContextText(context)).not.toContain("Outside this thread.");
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );
  it("restores unread human steers and typed card notes ahead of conversational history", () => {
    const steer = { inputIntent: "steer", status: "pending" } as const;
    const context = buildThreadContext([
      typed(1, "Have you posted the card?", steer),
      typed(2, "Already read", { ...steer, status: "completed" }),
      typed(3, "Agent message", { ...steer, createdBy: "agent" }),
      card(4, "completed", "Approve the plan?", "Approve, and keep the greeting editable."),
      ...Array.from({ length: 40 }, (_, index) => typed(index + 5, "x".repeat(1_500))),
    ]);
    expect(context.steers.map(({ text }) => text)).toEqual(["Have you posted the card?"]);
    expect(context.notes.some(({ text }) => text === "Have you posted the card?")).toBe(false);
    const restored = compactionContextText(context);
    expect(restored).toContain("Approve, and keep the greeting editable.");
    expect(restored.indexOf("Have you posted the card?")).toBeLessThan(
      restored.indexOf("Approve, and keep the greeting editable."),
    );
    expect(restored.length).toBeLessThan(8_200);
    expect(compactionContextText(context, true)).toContain("Have you posted the card?");
    expect(compactionContextText(context, true)).not.toContain("greeting editable");
  });
  it("keeps what the user typed and drops what agents, t4 and schedules sent", () => {
    expect(userWords(typed(1, "Make sure the greeting is editable"))).toBe(
      "Make sure the greeting is editable",
    );
    expect(userWords(typed(2, "x", { createdBy: "agent" }))).toBeUndefined();
    expect(
      userWords(
        typed(3, '[T3 Code: the agent in T3 thread "a" sent this message, not the user.]\nhi'),
      ),
    ).toBeUndefined();
    expect(userWords(typed(4, "(From t4, not the user) WORKFLOW RUN finished"))).toBeUndefined();
    expect(
      userWords(typed(5, "Q?\nApprove", { messageId: "async-answer:runtime-request:1" })),
    ).toBeUndefined();
    expect(userWords(typed(6, "Continue where you left off."))).toBeUndefined();
  });

  it("keeps only the user's context from a launch note", () => {
    const launch =
      "Own USA-1 end to end: Fix it\n\nLoad the `linear-own` skill and follow it.\n\nContext from the user, on top of the issue: use the shared composer";
    expect(userWords(typed(1, launch))).toBe("use the shared composer");
    expect(userWords(typed(2, "Own USA-1 end to end: Fix it\n\nLoad the skill."))).toBeUndefined();
  });

  it("lists answered cards in order, typed notes kept, and what is still open", () => {
    const ctx = buildThreadContext([
      card(3, "pending", "Build the drawing tools as planned?", undefined, "Plan"),
      card(
        2,
        "completed",
        "Where should the Action items go?",
        "Top of the Emails tab\n\nBut link them to the email",
      ),
      card(1, "completed", "Ship the old one?", ["Approve"]),
      card(4, "cancelled", "Replaced card?"),
      typed(0, "Make sure the greeting is editable"),
    ]);
    expect(ctx.notes.map((n) => n.text)).toEqual(["Make sure the greeting is editable"]);
    expect(ctx.notes[0]?.at).toBe("2026-11-28T17:14:00.000Z");
    expect(ctx.answers.map((a) => a.answer)).toEqual([
      "Approve",
      "Top of the Emails tab\n\nBut link them to the email",
    ]);
    expect(ctx.answers[1]).toMatchObject({ header: "UI", options: ["Approve", "Changes needed"] });
    expect(ctx.open).toEqual([{ header: "Plan", question: "Build the drawing tools as planned?" }]);
  });

  it("keeps the newest when a thread is long", () => {
    const items = Array.from({ length: 50 }, (_, i) => typed(i, `note ${i}`));
    const ctx = buildThreadContext(items, { notes: 3 });
    expect(ctx.notes.map((n) => n.text)).toEqual(["note 47", "note 48", "note 49"]);
  });

  it("reads dates the projection decodes", () => {
    const ctx = buildThreadContext([
      typed(1, "hi", { startedAt: { epochMilliseconds: Date.parse("2026-11-28T17:14:00Z") } }),
    ]);
    expect(ctx.notes[0]?.at).toBe("2026-11-28T17:14:00.000Z");
  });

  it("names open threads on the same work, outside its own launch family", () => {
    const t = (id: string, title: string) => ({ id, title });
    const me = t("a", "USA-2819 Sales tax: track tax by jurisdiction and forecast the returns");
    const related = relatedThreads({
      me,
      threads: [
        me,
        t("b", "USA-2793 Sales tax nexus tracking + forecast"),
        t("c", "USA-3290 Enter sends chat replies instead of adding a new line"),
        t("d", "USA-2800 Sales tax forecast export"),
      ],
      parents: new Map([
        ["d", "pm"],
        ["a", "pm"],
      ]),
    });
    expect(related.map((r) => r.thread.id)).toEqual(["b"]);
    expect(related[0]?.shared).toEqual(["sales", "forecast"]);
    expect(
      relatedThreads({
        me: t("x", "Daily Data Triage"),
        threads: [t("y", "Daily PO Triage (Nov 29)")],
        parents: new Map(),
      }),
    ).toEqual([]);
  });
});
