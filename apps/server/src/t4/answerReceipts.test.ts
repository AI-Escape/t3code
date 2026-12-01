import { describe, expect, it } from "@effect/vitest";

import { dashboardAnswerCommandId, hasOwnWords } from "./answerReceipts.ts";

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
    [{ ship: "Hold it until Monday" }, true],
  ])("tells option picks from the user's own words (%j)", (answers, ownWords) => {
    expect(hasOwnWords(questions, answers)).toBe(ownWords);
  });
});
