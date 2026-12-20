import { describe, expect, it } from "@effect/vitest";
import {
  MessageId,
  NodeId,
  ProviderInstanceId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2Run,
  type OrchestrationV2RuntimeRequest,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

import {
  answerRequiresReadyBrief,
  assembleQuestionBrief,
  briefResumeMessagePrefix,
  hasUiMedia,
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

describe("briefStatus and interrupted-brief handling (AI-561)", () => {
  const threadId = ThreadId.make("thread-ai-561");
  const baseMs = Date.parse("2026-12-19T08:00:00.000Z");
  const ts = (offsetSec: number) => DateTime.makeUnsafe(baseMs + offsetSec * SEC);
  const makeRun = (
    id: string,
    ordinal: number,
    status: OrchestrationV2Run["status"],
    extra: Partial<OrchestrationV2Run> = {},
  ): OrchestrationV2Run =>
    ({
      id: RunId.make(id),
      threadId,
      ordinal,
      status,
      providerInstanceId: ProviderInstanceId.make("claude"),
      modelSelection: { instanceId: ProviderInstanceId.make("claude"), model: "claude-opus" },
      runtimeMode: "full-access",
      interactionMode: "default",
      userMessageId: MessageId.make(`msg-user-${id}`),
      rootNodeId: NodeId.make(`node-root-${id}`),
      activeAttemptId: null,
      providerThreadId: null,
      requestedAt: ts(ordinal * 60),
      startedAt: ts(ordinal * 60 + 1),
      completedAt: status === "running" || status === "starting" ? null : ts(ordinal * 60 + 30),
      ...extra,
    }) as OrchestrationV2Run;
  const makeMessage = (
    id: string,
    runId: string,
    offsetSec: number,
    text: string,
    extra: Partial<OrchestrationV2ConversationMessage> = {},
  ): OrchestrationV2ConversationMessage => ({
    id: MessageId.make(id),
    threadId,
    runId: RunId.make(runId),
    nodeId: null,
    role: "assistant",
    text,
    attachments: [],
    streaming: false,
    createdBy: "agent",
    creationSource: "provider",
    createdAt: ts(offsetSec),
    updatedAt: ts(offsetSec),
    ...extra,
  });
  const reqId = RuntimeRequestId.make("req-card-1");
  const makeRequest = (
    askedOffsetSec: number,
    mode: "message" | "live" = "message",
  ): OrchestrationV2RuntimeRequest =>
    ({
      id: reqId,
      nodeId: NodeId.make("node-ask"),
      kind: "user_input",
      status: "pending",
      createdAt: ts(askedOffsetSec),
      resolvedAt: null,
      providerTurnId: null,
      nativeRequestRef: null,
      responseCapability:
        mode === "message" ? { type: "message" } : { type: "live", providerSessionId: "sess-1" },
    }) as OrchestrationV2RuntimeRequest;

  it("suppresses quota, network, and run-error assistant text while keeping real plans", () => {
    for (const errorText of [
      "You've hit your limit · resets 5pm (America/Los_Angeles)",
      "API Error: Connection error.",
      "Claude usage limit reached. This turn is paused.",
      "Connection error",
    ]) {
      expect(
        questionBrief({
          said: [msg(30, errorText)],
          askedAt: 20,
          askedRunId: "run-1",
        }),
        errorText,
      ).toBeUndefined();
    }
    expect(
      questionBrief({
        said: [msg(30, "Custom upstream failure")],
        askedAt: 20,
        askedRunId: "run-1",
        errorTexts: new Set(["Custom upstream failure"]),
      }),
    ).toBeUndefined();
    expect(
      questionBrief({
        said: [msg(30, "## Plan\n\nFix `API Error: 500` retries in the checkout handler.")],
        askedAt: 20,
        askedRunId: "run-1",
      })?.text,
    ).toContain("API Error: 500");
  });

  it("rehearses USA-5386 / USA-5387 quota interruption and UI media readiness on the same requestId", () => {
    const uiQuestions = [
      {
        id: "q1",
        header: "UI",
        options: [{ label: "Approve" }, { label: "Changes needed" }],
      },
    ];
    const askedRun = makeRun("run-ask", 1, "failed");
    const messages = [
      makeMessage("m-pre", "run-ask", 70, "Checking the rendered page now."),
      makeMessage(
        "m-limit",
        "run-ask",
        85,
        "You've hit your limit · resets 5pm (America/Los_Angeles)",
      ),
    ];

    // Quota stop: never attach pre-ask progress note or limit error text as brief.
    const interrupted = assembleQuestionBrief({
      messages,
      dynamicTools: [],
      requestItems: [],
      runtimeRequests: [makeRequest(80)],
      askedAt: DateTime.toEpochMillis(ts(80)),
      askedRunId: askedRun.id,
      openRequestId: reqId,
      runs: [askedRun],
      responseMode: "message",
      questions: uiQuestions,
    });
    expect(interrupted.brief).toBeUndefined();
    expect(interrupted.briefStatus).toBe("interrupted");

    // Resumed run still active -> pending.
    const resuming = makeRun("run-resume", 2, "running", {
      usageLimitContinuationOfRunId: askedRun.id,
    });
    const pending = assembleQuestionBrief({
      messages,
      dynamicTools: [],
      requestItems: [],
      runtimeRequests: [makeRequest(80)],
      askedAt: DateTime.toEpochMillis(ts(80)),
      askedRunId: askedRun.id,
      openRequestId: reqId,
      runs: [askedRun, resuming],
      responseMode: "message",
      questions: uiQuestions,
    });
    expect(pending.briefStatus).toBe("pending");

    // Resumed run completes with only a contact sheet (no real UI screenshot/video) -> still interrupted.
    const completedNoMedia = makeRun("run-resume", 2, "completed", {
      usageLimitContinuationOfRunId: askedRun.id,
    });
    const noMedia = assembleQuestionBrief({
      messages: [
        ...messages,
        makeMessage(
          "m-nomedia",
          "run-resume",
          140,
          "Screenshots attached: ![Contact](/home/max/artifacts/proof/contact.png)",
        ),
      ],
      dynamicTools: [],
      requestItems: [],
      runtimeRequests: [makeRequest(80)],
      askedAt: DateTime.toEpochMillis(ts(80)),
      askedRunId: askedRun.id,
      openRequestId: reqId,
      runs: [askedRun, completedNoMedia],
      responseMode: "message",
      questions: uiQuestions,
    });
    expect(noMedia.brief?.runId).toBe(completedNoMedia.id);
    expect(noMedia.briefStatus).toBe("interrupted");

    // Resumed run attaches real UI screenshot/video -> ready on the same requestId.
    const ready = assembleQuestionBrief({
      messages: [
        ...messages,
        makeMessage("m-progress", "run-resume", 130, "Resuming and attaching UI captures..."),
        makeMessage(
          "m-final",
          "run-resume",
          145,
          "Ready for review.\n\n:::media\n![Desktop](/home/max/artifacts/usa-5386/after-1280.png)\n:::",
        ),
      ],
      dynamicTools: [],
      requestItems: [],
      runtimeRequests: [makeRequest(80)],
      askedAt: DateTime.toEpochMillis(ts(80)),
      askedRunId: askedRun.id,
      openRequestId: reqId,
      runs: [askedRun, completedNoMedia],
      responseMode: "message",
      questions: uiQuestions,
    });
    expect(ready.brief?.runId).toBe(completedNoMedia.id);
    expect(ready.brief?.text).toContain("after-1280.png");
    expect(ready.briefStatus).toBe("ready");
  });

  it("rehearses AI-284 server restart continuation and rejects stray unrelated handoff runs", () => {
    const planQuestions = [
      { id: "q1", header: "Plan", options: [{ label: "Approve" }, { label: "Changes needed" }] },
    ];
    const askedRun = makeRun("run-ask", 1, "interrupted");
    const strayHandoff = makeRun("run-handoff", 2, "completed", {
      userMessageId: MessageId.make("handoff-msg-1"),
    });
    const messages = [
      makeMessage("m-pre", "run-ask", 70, "Waiting on reviewer."),
      makeMessage("m-stray", "run-handoff", 130, "Acknowledged unrelated handoff."),
    ];

    // Stray handoff never becomes the brief for the interrupted Plan card.
    const withStray = assembleQuestionBrief({
      messages,
      dynamicTools: [],
      requestItems: [],
      runtimeRequests: [makeRequest(80)],
      askedAt: DateTime.toEpochMillis(ts(80)),
      askedRunId: askedRun.id,
      openRequestId: reqId,
      runs: [askedRun, strayHandoff],
      responseMode: "message",
      questions: planQuestions,
    });
    expect(withStray.brief).toBeUndefined();
    expect(withStray.briefStatus).toBe("interrupted");

    // Restart continuation run attaches its completed brief to the same requestId.
    const restartCont = makeRun("run-restart", 3, "completed", {
      restartContinuationOfRunId: askedRun.id,
    });
    const recovered = assembleQuestionBrief({
      messages: [
        ...messages,
        makeMessage("m-plan", "run-restart", 200, "## Plan\n\nUpgrade Codex, Claude, and T3."),
      ],
      dynamicTools: [],
      requestItems: [],
      runtimeRequests: [makeRequest(80)],
      askedAt: DateTime.toEpochMillis(ts(80)),
      askedRunId: askedRun.id,
      openRequestId: reqId,
      runs: [askedRun, strayHandoff, restartCont],
      responseMode: "message",
      questions: planQuestions,
    });
    expect(recovered.brief?.runId).toBe(restartCont.id);
    expect(recovered.brief?.text).toContain("Upgrade Codex, Claude, and T3.");
    expect(recovered.briefStatus).toBe("ready");

    // Explicit t4:brief-resume:<requestId>: run also attaches.
    const briefResume = makeRun("run-brief-resume", 4, "completed", {
      userMessageId: MessageId.make(`${briefResumeMessagePrefix(reqId)}abc`),
    });
    const viaBriefResume = assembleQuestionBrief({
      messages: [
        ...messages,
        makeMessage("m-resumed", "run-brief-resume", 260, "Completed brief via manual resume."),
      ],
      dynamicTools: [],
      requestItems: [],
      runtimeRequests: [makeRequest(80)],
      askedAt: DateTime.toEpochMillis(ts(80)),
      askedRunId: askedRun.id,
      openRequestId: reqId,
      runs: [askedRun, strayHandoff, briefResume],
      responseMode: "message",
      questions: planQuestions,
    });
    expect(viaBriefResume.brief?.runId).toBe(briefResume.id);
    expect(viaBriefResume.briefStatus).toBe("ready");
  });

  it("strips error turn items matched against assistant messages and keeps live-mode cards ready", () => {
    const askedRun = makeRun("run-net", 1, "failed");
    const errItem = {
      type: "error",
      id: TurnItemId.make("err-1"),
      threadId,
      runId: askedRun.id,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 1,
      status: "failed",
      title: null,
      startedAt: ts(85),
      completedAt: ts(85),
      updatedAt: ts(85),
      failure: {
        class: "network",
        message: "Upstream gateway dropped the stream",
        code: null,
        retryable: true,
      },
    } as unknown as OrchestrationV2TurnItem;
    const netFail = assembleQuestionBrief({
      messages: [makeMessage("m-err", "run-net", 85, "Upstream gateway dropped the stream")],
      dynamicTools: [],
      errorItems: [errItem],
      requestItems: [],
      runtimeRequests: [makeRequest(80)],
      askedAt: DateTime.toEpochMillis(ts(80)),
      askedRunId: askedRun.id,
      openRequestId: reqId,
      runs: [askedRun],
      responseMode: "message",
    });
    expect(netFail.brief).toBeUndefined();
    expect(netFail.briefStatus).toBe("interrupted");

    // Live-mode cards stay ready with pre-ask brief.
    const liveRun = makeRun("run-live", 1, "waiting");
    const live = assembleQuestionBrief({
      messages: [makeMessage("m-pre", "run-live", 70, "Here is the plan before asking.")],
      dynamicTools: [],
      requestItems: [],
      runtimeRequests: [makeRequest(80, "live")],
      askedAt: DateTime.toEpochMillis(ts(80)),
      askedRunId: liveRun.id,
      openRequestId: reqId,
      runs: [liveRun],
      responseMode: "live",
    });
    expect(live.brief?.text).toBe("Here is the plan before asking.");
    expect(live.briefStatus).toBe("ready");
  });

  it("holds non-rejection option selections while allowing rejections and custom notes", () => {
    const questions = [
      {
        id: "q1",
        options: [{ label: "Approve" }, { label: "In Filters" }, { label: "Changes needed" }],
      },
    ];
    expect(answerRequiresReadyBrief(questions, { q1: "Approve" })).toBe(true);
    expect(answerRequiresReadyBrief(questions, { q1: "Approve\n\nAlso check mobile" })).toBe(true);
    expect(answerRequiresReadyBrief(questions, { q1: "In Filters" })).toBe(true);
    expect(answerRequiresReadyBrief(questions, { q1: ["Approve", "Changes needed"] })).toBe(true);
    expect(answerRequiresReadyBrief(questions, { q1: "Changes needed" })).toBe(false);
    expect(answerRequiresReadyBrief(questions, { q1: "Changes needed\n\nAttach video" })).toBe(
      false,
    );
    expect(answerRequiresReadyBrief(questions, { q1: "Please post the screenshots first" })).toBe(
      false,
    );
    expect(hasUiMedia("![Demo](/home/max/artifacts/demo.mp4)", [])).toBe(true);
    expect(hasUiMedia("![Sheet](/home/max/artifacts/proof/contact.png)", [])).toBe(false);
  });
});
