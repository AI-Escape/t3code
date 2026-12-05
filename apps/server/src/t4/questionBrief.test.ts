import { describe, expect, it } from "@effect/vitest";

import {
  PRE_ASK_SEND_GAP_MS,
  previousAskAt,
  questionBrief,
  type QuestionMessage,
} from "./questionBrief.ts";
import { QUESTION_POSTED_NOTE } from "./questionsAsMessages.ts";

const SEC = 1_000;
const MIN = 60_000;

const msg = (
  createdAt: number,
  text: string,
  extra: Partial<QuestionMessage> = {},
): QuestionMessage => ({ role: "assistant", text, createdAt, runId: "run-1", ...extra });

describe("t4 question brief", () => {
  it("is Claude's reply after asking", () => {
    const said = [msg(10, "Reading the code."), msg(30, "The plan: ...")];
    expect(questionBrief({ said, askedAt: 20, askedRunId: "run-1" })?.text).toBe("The plan: ...");
  });

  it("is Codex's last message before asking", () => {
    const said = [msg(10, "Reading the code."), msg(15, "The plan: ...")];
    expect(questionBrief({ said, askedAt: 20, askedRunId: "run-1" })?.text).toBe("The plan: ...");
  });

  it("leads with what the agent sent with send_to_user before asking (USA-3219)", () => {
    const said = [
      msg(5, "Mapping where action items are listed."),
      msg(12, "**USA-3219 plan** ...", { sent: true }),
      msg(30, "The plan for USA-3219 is in the message above, and the approval card is open."),
      msg(40, "From the user", { role: "user", runId: "run-2" }),
    ];
    const brief = questionBrief({ said, askedAt: 13, askedRunId: "run-1" });
    expect(brief?.text).toBe(
      "**USA-3219 plan** ...\n\nThe plan for USA-3219 is in the message above, and the approval card is open.",
    );
    expect(brief?.createdAt).toBe(30);
    expect(brief?.parts?.map((p) => p.createdAt)).toEqual([12, 30]);
  });

  it("drops a stale pre-refusal brief after rebasing in the same run (USA-3479)", () => {
    const t0 = 1_700_000_000_000;
    const said = [
      msg(t0, "Stale UI brief with old videos", { sent: true }),
      msg(t0 + 4 * SEC, "Rebasing onto origin/main and re-recording."),
      msg(t0 + 17 * MIN, "Fresh UI brief with new videos", { sent: true }),
      msg(t0 + 17 * MIN + 8 * SEC, "Approval card is open."),
    ];
    const brief = questionBrief({
      said,
      askedAt: t0 + 17 * MIN + SEC,
      askedRunId: "run-1",
      prevAskAt: t0 + 2 * SEC,
    });
    expect(brief?.parts?.map((p) => p.text)).toEqual([
      "Fresh UI brief with new videos",
      "Approval card is open.",
    ]);
  });

  it("drops a pre-ask send_to_user before a refused ask even within two minutes", () => {
    const t = 1_000_000;
    const said = [
      msg(t - 30 * SEC, "First draft", { sent: true }),
      msg(t - 5 * SEC, "Revised draft", { sent: true }),
      msg(t + 2 * SEC, "Ready for review."),
    ];
    const brief = questionBrief({
      said,
      askedAt: t,
      askedRunId: "run-1",
      prevAskAt: t - 20 * SEC,
    });
    expect(brief?.parts?.map((p) => p.text)).toEqual(["Revised draft", "Ready for review."]);
  });

  it("drops a send_to_user superseded by an intervening assistant message (USA-3834)", () => {
    const t = 1_000_000;
    const said = [
      msg(t - 10 * SEC, "Old brief with wrong link", { sent: true }),
      msg(t - 2 * SEC, "That had the wrong link, fixing now."),
      msg(t + 3 * SEC, "Corrected brief."),
    ];
    const brief = questionBrief({ said, askedAt: t, askedRunId: "run-1" });
    expect(brief?.text).toBe("Corrected brief.");
    expect(brief?.parts).toBeUndefined();
  });

  it("drops mid-turn send_to_user progress notes older than the gap (USA-3673)", () => {
    const t = 1_000_000;
    const said = [
      msg(t - 5 * MIN, "Progress note 1", { sent: true }),
      msg(t - PRE_ASK_SEND_GAP_MS - 1, "Progress note 2", { sent: true }),
      msg(t + 2 * SEC, "Final brief."),
    ];
    const brief = questionBrief({ said, askedAt: t, askedRunId: "run-1" });
    expect(brief?.text).toBe("Final brief.");
    expect(brief?.parts).toBeUndefined();
  });

  it("keeps a contiguous back-to-back split brief before asking", () => {
    const t = 1_000_000;
    const said = [
      msg(t - 16 * SEC, "Part 1 of 2", { sent: true }),
      msg(t - 3 * SEC, "Part 2 of 2", { sent: true }),
      msg(t + 2 * SEC, "Card is open."),
    ];
    const brief = questionBrief({ said, askedAt: t, askedRunId: "run-1" });
    expect(brief?.parts?.map((p) => p.text)).toEqual([
      "Part 1 of 2",
      "Part 2 of 2",
      "Card is open.",
    ]);
  });

  it("keeps post-ask send_to_user messages up to main and drops later ones", () => {
    const t = 1_000_000;
    const said = [
      msg(t, "At ask", { sent: true }),
      msg(t + 5 * SEC, "Before reply", { sent: true }),
      msg(t + 10 * SEC, "Final reply."),
      msg(t + 15 * SEC, "After reply", { sent: true }),
    ];
    const brief = questionBrief({ said, askedAt: t, askedRunId: "run-1" });
    expect(brief?.parts?.map((p) => p.text)).toEqual(["At ask", "Before reply", "Final reply."]);
  });

  it("is the sent message alone when the turn wrote nothing else", () => {
    const said = [msg(12, "The plan", { sent: true })];
    const brief = questionBrief({ said, askedAt: 13, askedRunId: "run-1" });
    expect(brief?.text).toBe("The plan");
    expect(brief?.parts).toBeUndefined();
  });

  it("keeps split pre-ask sent messages when the turn wrote no ordinary assistant message", () => {
    const t = 1_000_000;
    const said = [
      msg(t - 5 * MIN, "Old note", { sent: true }),
      msg(t - 16 * SEC, "Part 1 of 2", { sent: true }),
      msg(t - 3 * SEC, "Part 2 of 2", { sent: true }),
    ];
    const brief = questionBrief({ said, askedAt: t, askedRunId: "run-1" });
    expect(brief?.parts?.map((p) => p.text)).toEqual(["Part 1 of 2", "Part 2 of 2"]);
    expect(brief?.createdAt).toBe(t - 3 * SEC);
  });

  it("respects custom preAskGapMs", () => {
    const t = 1_000_000;
    const said = [
      msg(t - 15 * SEC, "Too old", { sent: true }),
      msg(t - 5 * SEC, "Recent", { sent: true }),
      msg(t + SEC, "Main."),
    ];
    const brief = questionBrief({ said, askedAt: t, askedRunId: "run-1", preAskGapMs: 8 * SEC });
    expect(brief?.parts?.map((p) => p.text)).toEqual(["Recent", "Main."]);
  });

  it("leaves out other runs' messages", () => {
    const said = [
      msg(5, "Earlier turn's draft", { sent: true, runId: "run-0" }),
      msg(30, "The plan"),
    ];
    const brief = questionBrief({ said, askedAt: 20, askedRunId: "run-1" });
    expect(brief?.text).toBe("The plan");
  });

  it("is undefined when the asking turn wrote nothing", () => {
    expect(questionBrief({ said: [], askedAt: 20, askedRunId: "run-1" })).toBeUndefined();
  });
});

describe("previousAskAt", () => {
  it("ignores an accepted message-mode AskUserQuestion containing QUESTION_POSTED_NOTE", () => {
    const askedAt = 10_000;
    expect(
      previousAskAt({
        askedAt,
        askedRunId: "run-1",
        openRequestId: "req-open",
        requestItems: [{ requestId: "req-open", runId: "run-1", at: askedAt - 5 }],
        runtimeRequests: [{ id: "req-open", createdAt: askedAt }],
        toolItems: [
          {
            runId: "run-1",
            status: "failed",
            toolName: "AskUserQuestion",
            output: QUESTION_POSTED_NOTE,
            at: askedAt - 1,
          },
          {
            runId: "run-1",
            status: "failed",
            toolName: "AskUserQuestion",
            output: [{ type: "text", text: QUESTION_POSTED_NOTE }],
            at: askedAt - 2,
          },
        ],
      }),
    ).toBeUndefined();
  });

  it("finds refused question tool calls across provider tool names and ignores other failures", () => {
    const askedAt = 50_000;
    for (const toolName of [
      "AskUserQuestion",
      "ask_question",
      "request_user_input_async",
      "mcp__t3-code__request_user_input_async",
      "mcp_t3-code_request_user_input_async",
      "t3-code:request_user_input_async",
      "t3-code.request_user_input_async",
      "t3-request_user_input_async",
    ]) {
      expect(
        previousAskAt({
          askedAt,
          askedRunId: "run-1",
          openRequestId: "req-open",
          requestItems: [],
          runtimeRequests: [],
          toolItems: [
            { runId: "run-1", status: "failed", toolName, output: "UI gate refused", at: 40_000 },
            { runId: "run-1", status: "failed", toolName: "Bash", output: "exit 1", at: 45_000 },
            {
              runId: "run-1",
              status: "failed",
              toolName: "notrequest_user_input_async",
              output: "err",
              at: 46_000,
            },
            { runId: "run-0", status: "failed", toolName, output: "other run", at: 47_000 },
          ],
        }),
        toolName,
      ).toBe(40_000);
    }
  });

  it("uses earlier user_input_request turn items and matching runtimeRequests timestamps", () => {
    expect(
      previousAskAt({
        askedAt: 50_000,
        askedRunId: "run-1",
        openRequestId: "req-2",
        requestItems: [
          { requestId: "req-1", runId: "run-1", at: 60_000 },
          { requestId: "req-2", runId: "run-1", at: 49_000 },
        ],
        runtimeRequests: [
          { id: "req-1", createdAt: 30_000 },
          { id: "req-2", createdAt: 50_000 },
        ],
        toolItems: [],
      }),
    ).toBe(30_000);
  });

  it("returns undefined when askedRunId is null", () => {
    expect(
      previousAskAt({
        askedAt: 50_000,
        askedRunId: null,
        openRequestId: "req-2",
        requestItems: [{ requestId: "req-1", runId: null, at: 10_000 }],
        runtimeRequests: [{ id: "req-1", createdAt: 10_000 }],
        toolItems: [],
      }),
    ).toBeUndefined();
  });
});
