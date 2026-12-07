import { describe, expect, it } from "@effect/vitest";

import {
  closedCardAnswerText,
  dashboardAnswerCommandId,
  formatQuestionAnswerReply,
  hasOwnWords,
} from "./answerReceipts.ts";

const questions = [
  {
    id: "ship",
    question: "Ship it?",
    options: [{ label: "Approve" }, { label: "Changes needed" }],
  },
];

describe("answerReceipts", () => {
  it("keeps one command id per submission and a fresh one without", () => {
    expect(dashboardAnswerCommandId("req-1", "3f2a9c1e-7b", "r1")).toBe(
      dashboardAnswerCommandId("req-1", "3f2a9c1e-7b", "r2"),
    );
    expect(dashboardAnswerCommandId("req-1", undefined, "r1")).not.toBe(
      dashboardAnswerCommandId("req-1", undefined, "r2"),
    );
    expect(dashboardAnswerCommandId("req-1", "bad id!", "r1")).toBe("t4:dashboard-answer:r1");
  });

  it.each([
    [{ ship: "Approve" }, false],
    [{ ship: ["Approve", "Changes needed"] }, false],
    [{ ship: "Approve\n\nbut keep the old copy" }, true],
    [{ ship: ["Approve - keep the old copy", "Changes needed"] }, true],
    [{ ship: "Hold it until Monday" }, true],
  ])("tells option picks from the user's own words (%j)", (answers, ownWords) => {
    expect(hasOwnWords(questions, answers)).toBe(ownWords);
  });

  it("quotes single-line and multi-line questions with > and a blank line before the reply", () => {
    expect(
      formatQuestionAnswerReply(
        "The Outlook draft now has the original JavaScript attached.",
        "  Why attach a js file?  ",
      ),
    ).toBe(
      "> The Outlook draft now has the original JavaScript attached.\n\nWhy attach a js file?",
    );

    expect(formatQuestionAnswerReply("Line 1\r\nLine 2\r\n\r\nLine 3\n", "Reply")).toBe(
      "> Line 1\n> Line 2\n>\n> Line 3\n\nReply",
    );
  });

  it("preserves single-select picks with comments across multi-question replies", () => {
    const replies = [
      formatQuestionAnswerReply(
        "Which backend?",
        "Standalone Dawarich\n\nAlso tell me which iPhone app to use.",
      ),
      formatQuestionAnswerReply("Enable role now?", "Yes (Recommended)\n\nPause until data lands."),
    ].join("\n\n");

    expect(replies).toBe(
      [
        "> Which backend?",
        "",
        "Standalone Dawarich",
        "",
        "Also tell me which iPhone app to use.",
        "",
        "> Enable role now?",
        "",
        "Yes (Recommended)",
        "",
        "Pause until data lands.",
      ].join("\n"),
    );
  });

  it("formats multi-select picks as Markdown bullets with indented multi-line notes", () => {
    expect(
      formatQuestionAnswerReply("Which batches should I run?", [
        "Batch 1 - skip fleet-2\r\nkeep the old copy\n\ncheck logs first",
        "Batch 2",
      ]),
    ).toBe(
      [
        "> Which batches should I run?",
        "",
        "- Batch 1 - skip fleet-2",
        "  keep the old copy",
        "",
        "  check logs first",
        "- Batch 2",
      ].join("\n"),
    );
  });

  it("handles empty, None selected, and attachment-only answers", () => {
    expect(formatQuestionAnswerReply("Which sizes?", "None selected")).toBe(
      "> Which sizes?\n\nNone selected",
    );
    expect(formatQuestionAnswerReply("Which color?", undefined)).toBe("> Which color?");
    expect(formatQuestionAnswerReply("Which color?", [])).toBe("> Which color?");
    expect(formatQuestionAnswerReply("   ", "Just text")).toBe("Just text");
  });

  it("quotes questions in closedCardAnswerText for replaced and already-answered cards", () => {
    const cardQuestions = [
      { id: "q1", question: "Deploy now?", options: [{ label: "Approve" }] },
      { id: "q2", question: "Which clients?", options: [{ label: "score" }, { label: "zappy" }] },
    ];
    const given = {
      q1: "Approve\n\nWait for the smoke check.",
      q2: ["score - verify login\ncheck logs", "zappy"],
    };

    expect(closedCardAnswerText(cardQuestions, given, true)).toBe(
      [
        "My answer to your earlier question - you replaced it with a newer one before my answer arrived:",
        "",
        "> Deploy now?",
        "",
        "Approve",
        "",
        "Wait for the smoke check.",
        "",
        "> Which clients?",
        "",
        "- score - verify login",
        "  check logs",
        "- zappy",
      ].join("\n"),
    );

    expect(closedCardAnswerText(questions, { ship: "Hold until Monday" }, false)).toBe(
      [
        "More on your question, which was already answered:",
        "",
        "> Ship it?",
        "",
        "Hold until Monday",
      ].join("\n"),
    );
  });
});
