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
  OPEN_CARD_BRIEF_NOTE,
  PRE_ASK_SEND_GAP_MS,
  postedQuestionCall,
  previousAskAt,
  questionBrief,
  type QuestionMessage,
} from "./questionBrief.ts";
import { QUESTION_HELD_NOTE, QUESTION_POSTED_NOTE } from "./questionsAsMessages.ts";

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
          // A held Plan card was accepted too (AI-829).
          {
            runId: "run-1",
            status: "failed",
            toolName: "AskUserQuestion",
            output: QUESTION_HELD_NOTE,
            at: askedAt - 3,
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
        "You've hit your weekly limit · resets Jan 4, 4pm (America/Los_Angeles)",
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

  it("replays USA-6102 split-run wake adoption and pending window without flashing interrupted", () => {
    const uiQuestions = [
      {
        id: "q1",
        header: "UI",
        options: [{ label: "Approve" }, { label: "Changes needed" }],
      },
    ];
    const makeDynamicTool = (
      id: string,
      runId: string,
      toolName: string | null,
      output: unknown,
      completedOffsetSec: number,
      status: "completed" | "failed" = "completed",
    ): OrchestrationV2TurnItem =>
      ({
        type: "dynamic_tool",
        id: TurnItemId.make(id),
        threadId,
        runId: RunId.make(runId),
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 1,
        status,
        toolName,
        input: null,
        output,
        title: null,
        startedAt: ts(completedOffsetSec - 1),
        completedAt: ts(completedOffsetSec),
        updatedAt: ts(completedOffsetSec),
      }) as unknown as OrchestrationV2TurnItem;
    const makeWakeTriggerMessage = (
      id: string,
      runId: string,
      offsetSec: number,
    ): OrchestrationV2ConversationMessage => ({
      id: MessageId.make(id),
      threadId,
      runId: RunId.make(runId),
      nodeId: null,
      role: "user",
      text: "Background task completed.",
      attachments: [],
      streaming: false,
      createdBy: "agent",
      creationSource: "provider",
      notification: {
        source: { kind: "command" },
        outcome: "completed",
        summary: "Background command finished",
      },
      createdAt: ts(offsetSec),
      updatedAt: ts(offsetSec),
    });

    const askedAtOffset = 80;
    const askedAtMs = DateTime.toEpochMillis(ts(askedAtOffset));
    const run14 = makeRun("run-14", 14, "completed");
    const run15Running = makeRun("run-15", 15, "running", {
      userMessageId: MessageId.make("msg-wake-15"),
    });
    const run15Completed = makeRun("run-15", 15, "completed", {
      userMessageId: MessageId.make("msg-wake-15"),
    });
    const preAskMsg = makeMessage("m-pre-14", "run-14", 70, "Checking UI captures...");
    const wake15Trigger = makeWakeTriggerMessage("msg-wake-15", "run-15", 81);
    const uiBriefText = [
      "Updated the dashboard approval view with 6 captures.",
      "",
      ":::media",
      "![Desktop 1](/home/max/artifacts/usa-6102/shot-1.png)",
      "![Desktop 2](/home/max/artifacts/usa-6102/shot-2.png)",
      "![Mobile 1](/home/max/artifacts/usa-6102/shot-3.png)",
      "![Mobile 2](/home/max/artifacts/usa-6102/shot-4.png)",
      "![Dialog](/home/max/artifacts/usa-6102/shot-5.png)",
      "![Empty](/home/max/artifacts/usa-6102/shot-6.png)",
      ":::",
    ].join("\n");

    // 1. Run 14 completed prematurely with no post-ask brief and no posted-tool result while
    // Run 15 (provider wake continuation) is running before the tool result lands -> stays pending.
    const whileWakeRunning = assembleQuestionBrief({
      messages: [preAskMsg, wake15Trigger],
      dynamicTools: [],
      requestItems: [],
      runtimeRequests: [makeRequest(askedAtOffset)],
      askedAt: askedAtMs,
      askedRunId: run14.id,
      openRequestId: reqId,
      runs: [run14, run15Running],
      responseMode: "message",
      questions: uiQuestions,
    });
    expect(whileWakeRunning.brief).toBeUndefined();
    expect(whileWakeRunning.briefStatus).toBe("pending");

    // 2. Orphaned tool_result (toolName: "tool") lands in Run 15 while Run 15 is still writing -> pending.
    const orphanedPostedTool = makeDynamicTool(
      "tool-orphaned-15",
      "run-15",
      "tool",
      { message: QUESTION_POSTED_NOTE },
      85,
    );
    const afterToolResultStillRunning = assembleQuestionBrief({
      messages: [preAskMsg, wake15Trigger],
      dynamicTools: [orphanedPostedTool],
      requestItems: [],
      runtimeRequests: [makeRequest(askedAtOffset)],
      askedAt: askedAtMs,
      askedRunId: run14.id,
      openRequestId: reqId,
      runs: [run14, run15Running],
      responseMode: "message",
      questions: uiQuestions,
    });
    expect(afterToolResultStillRunning.brief).toBeUndefined();
    expect(afterToolResultStillRunning.briefStatus).toBe("pending");

    // 3. Exact USA-6102 completed state: Run 15 has toolName "tool" + UI brief with 6 screenshots -> ready!
    const healed = assembleQuestionBrief({
      messages: [preAskMsg, wake15Trigger, makeMessage("m-brief-15", "run-15", 95, uiBriefText)],
      dynamicTools: [orphanedPostedTool],
      requestItems: [],
      runtimeRequests: [makeRequest(askedAtOffset)],
      askedAt: askedAtMs,
      askedRunId: run14.id,
      openRequestId: reqId,
      runs: [run14, run15Completed],
      responseMode: "message",
      questions: uiQuestions,
    });
    expect(healed.brief?.runId).toBe(run15Completed.id);
    expect(healed.brief?.text).toContain("shot-6.png");
    expect(healed.briefStatus).toBe("ready");

    // Also accepts toolName: null, mcp__t3-code__request_user_input_async, and failed AskUserQuestion.
    for (const variant of [
      { toolName: null, status: "completed" as const },
      { toolName: "mcp__t3-code__request_user_input_async", status: "completed" as const },
      { toolName: "AskUserQuestion", status: "failed" as const },
    ]) {
      const matched = assembleQuestionBrief({
        messages: [preAskMsg, wake15Trigger, makeMessage("m-brief-v", "run-15", 95, uiBriefText)],
        dynamicTools: [
          makeDynamicTool(
            `tool-v-${variant.toolName ?? "null"}`,
            "run-15",
            variant.toolName,
            QUESTION_POSTED_NOTE,
            85,
            variant.status,
          ),
        ],
        requestItems: [],
        runtimeRequests: [makeRequest(askedAtOffset)],
        askedAt: askedAtMs,
        askedRunId: run14.id,
        openRequestId: reqId,
        runs: [run14, run15Completed],
        responseMode: "message",
        questions: uiQuestions,
      });
      expect(matched.brief?.runId, String(variant.toolName)).toBe(run15Completed.id);
      expect(matched.briefStatus, String(variant.toolName)).toBe("ready");
    }

    // 4. If adopted Run 15 fails on usage limit, never fall back to Run 14's pre-ask text;
    // explicit continuation of Run 15 (Run 16) joins the chain and heals to ready.
    const planQuestions = [
      { id: "q1", header: "Plan", options: [{ label: "Approve" }, { label: "Changes needed" }] },
    ];
    const run15Failed = makeRun("run-15", 15, "failed", {
      userMessageId: MessageId.make("msg-wake-15"),
    });
    const adoptedFailed = assembleQuestionBrief({
      messages: [preAskMsg, wake15Trigger],
      dynamicTools: [orphanedPostedTool],
      requestItems: [],
      runtimeRequests: [makeRequest(askedAtOffset)],
      askedAt: askedAtMs,
      askedRunId: run14.id,
      openRequestId: reqId,
      runs: [run14, run15Failed],
      responseMode: "message",
      questions: planQuestions,
    });
    expect(adoptedFailed.brief).toBeUndefined();
    expect(adoptedFailed.briefStatus).toBe("interrupted");

    const run16LimitCont = makeRun("run-16", 16, "completed", {
      usageLimitContinuationOfRunId: run15Failed.id,
    });
    const adoptedRecovered = assembleQuestionBrief({
      messages: [
        preAskMsg,
        wake15Trigger,
        makeMessage("m-plan-16", "run-16", 140, "## Plan\n\nRecovered after limit."),
      ],
      dynamicTools: [orphanedPostedTool],
      requestItems: [],
      runtimeRequests: [makeRequest(askedAtOffset)],
      askedAt: askedAtMs,
      askedRunId: run14.id,
      openRequestId: reqId,
      runs: [run14, run15Failed, run16LimitCont],
      responseMode: "message",
      questions: planQuestions,
    });
    expect(adoptedRecovered.brief?.runId).toBe(run16LimitCont.id);
    expect(adoptedRecovered.briefStatus).toBe("ready");
  });

  it("rejects arbitrary tools, later asks, unrelated wakes, and failed ask runs during split-run lookup", () => {
    const uiQuestions = [
      {
        id: "q1",
        header: "UI",
        options: [{ label: "Approve" }, { label: "Changes needed" }],
      },
    ];
    const makeDynamicTool = (
      id: string,
      runId: string,
      toolName: string | null,
      output: unknown,
      completedOffsetSec: number,
    ): OrchestrationV2TurnItem =>
      ({
        type: "dynamic_tool",
        id: TurnItemId.make(id),
        threadId,
        runId: RunId.make(runId),
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 1,
        status: "completed",
        toolName,
        input: null,
        output,
        title: null,
        startedAt: ts(completedOffsetSec - 1),
        completedAt: ts(completedOffsetSec),
        updatedAt: ts(completedOffsetSec),
      }) as unknown as OrchestrationV2TurnItem;

    const askedAtOffset = 80;
    const askedAtMs = DateTime.toEpochMillis(ts(askedAtOffset));
    const run14 = makeRun("run-14", 14, "completed");
    const run15 = makeRun("run-15", 15, "completed");
    const fakeBrief = "![Shot](/home/max/artifacts/fake/shot.png)";

    // Read / Bash / Grep output quoting QUESTION_POSTED_NOTE must NEVER adopt Run 15.
    for (const toolName of ["Read", "Bash", "Grep", "mcp__t3-code__send_to_user"]) {
      const rejected = assembleQuestionBrief({
        messages: [makeMessage("m-15", "run-15", 95, fakeBrief)],
        dynamicTools: [
          makeDynamicTool(
            `tool-${toolName}`,
            "run-15",
            toolName,
            `const QUESTION_POSTED_NOTE = "${QUESTION_POSTED_NOTE}";`,
            85,
          ),
        ],
        requestItems: [],
        runtimeRequests: [makeRequest(askedAtOffset)],
        askedAt: askedAtMs,
        askedRunId: run14.id,
        openRequestId: reqId,
        runs: [run14, run15],
        responseMode: "message",
        questions: uiQuestions,
      });
      expect(rejected.brief, toolName).toBeUndefined();
      expect(rejected.briefStatus, toolName).toBe("interrupted");
    }

    // Tool result before askedAt must not adopt Run 15.
    const tooEarly = assembleQuestionBrief({
      messages: [makeMessage("m-15", "run-15", 95, fakeBrief)],
      dynamicTools: [makeDynamicTool("tool-early", "run-15", "tool", QUESTION_POSTED_NOTE, 79)],
      requestItems: [],
      runtimeRequests: [makeRequest(askedAtOffset)],
      askedAt: askedAtMs,
      askedRunId: run14.id,
      openRequestId: reqId,
      runs: [run14, run15],
      responseMode: "message",
      questions: uiQuestions,
    });
    expect(tooEarly.brief).toBeUndefined();
    expect(tooEarly.briefStatus).toBe("interrupted");

    // A later ask run must never leak its posted tool or brief onto the earlier card.
    const laterReqId = RuntimeRequestId.make("req-card-2");
    const laterRequestItem = {
      type: "user_input_request",
      id: TurnItemId.make("item-req-2"),
      threadId,
      runId: run15.id,
      nodeId: NodeId.make("node-ask-2"),
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 1,
      status: "pending",
      requestId: laterReqId,
      questions: uiQuestions,
      responseMode: "message",
      startedAt: ts(90),
      completedAt: null,
      updatedAt: ts(90),
    } as unknown as OrchestrationV2TurnItem;
    const laterAskBlocked = assembleQuestionBrief({
      messages: [makeMessage("m-15", "run-15", 95, fakeBrief)],
      dynamicTools: [
        makeDynamicTool(
          "tool-later",
          "run-15",
          "mcp__t3-code__request_user_input_async",
          QUESTION_POSTED_NOTE,
          91,
        ),
      ],
      requestItems: [laterRequestItem],
      runtimeRequests: [makeRequest(askedAtOffset), { ...makeRequest(90), id: laterReqId }],
      askedAt: askedAtMs,
      askedRunId: run14.id,
      openRequestId: reqId,
      runs: [run14, run15],
      responseMode: "message",
      questions: uiQuestions,
    });
    expect(laterAskBlocked.brief).toBeUndefined();
    expect(laterAskBlocked.briefStatus).toBe("interrupted");

    // Quota/network failed asking run stays interrupted even when an unrelated active wake runs.
    const failedAsk = makeRun("run-14", 14, "failed");
    const activeWake = makeRun("run-15", 15, "running", {
      userMessageId: MessageId.make("msg-wake-unrelated"),
    });
    const wakeMsg: OrchestrationV2ConversationMessage = {
      id: MessageId.make("msg-wake-unrelated"),
      threadId,
      runId: activeWake.id,
      nodeId: null,
      role: "user",
      text: "Background task completed.",
      attachments: [],
      streaming: false,
      createdBy: "agent",
      creationSource: "provider",
      notification: {
        source: { kind: "command" },
        outcome: "completed",
        summary: "Unrelated wake",
      },
      createdAt: ts(85),
      updatedAt: ts(85),
    };
    const quotaStillInterrupted = assembleQuestionBrief({
      messages: [wakeMsg],
      dynamicTools: [],
      requestItems: [],
      runtimeRequests: [makeRequest(askedAtOffset)],
      askedAt: askedAtMs,
      askedRunId: failedAsk.id,
      openRequestId: reqId,
      runs: [failedAsk, activeWake],
      responseMode: "message",
      questions: uiQuestions,
    });
    expect(quotaStillInterrupted.brief).toBeUndefined();
    expect(quotaStillInterrupted.briefStatus).toBe("interrupted");

    // Stray handoff or completed unrelated wake without posted-tool stays interrupted.
    const completedUnrelatedWake = makeRun("run-15", 15, "completed", {
      userMessageId: MessageId.make("msg-wake-unrelated"),
    });
    const unrelatedWakeInterrupted = assembleQuestionBrief({
      messages: [wakeMsg, makeMessage("m-15", "run-15", 95, fakeBrief)],
      dynamicTools: [],
      requestItems: [],
      runtimeRequests: [makeRequest(askedAtOffset)],
      askedAt: askedAtMs,
      askedRunId: run14.id,
      openRequestId: reqId,
      runs: [run14, completedUnrelatedWake],
      responseMode: "message",
      questions: uiQuestions,
    });
    expect(unrelatedWakeInterrupted.brief).toBeUndefined();
    expect(unrelatedWakeInterrupted.briefStatus).toBe("interrupted");
  });

  describe("a turn that was cut (AI-878)", () => {
    // USA-6693's order: the stop sits early in the turn, before the reply it came long after.
    const briefText = "Operations is assigned bills it isn't allowed to finish. Approve to fix it.";
    const askedAtSec = 80;
    const repliedAtSec = 90;
    const turnItem = (
      runId: string,
      ordinal: number,
      type: OrchestrationV2TurnItem["type"],
      atSec: number,
      extra: object = {},
    ) =>
      ({
        type,
        id: TurnItemId.make(`item-${runId}-${ordinal}`),
        threadId,
        runId: RunId.make(runId),
        ordinal,
        status: "completed",
        startedAt: ts(atSec),
        completedAt: ts(atSec),
        updatedAt: ts(atSec),
        ...extra,
      }) as unknown as OrchestrationV2TurnItem;
    const reply = (runId: string, atSec: number, extra: object = {}) =>
      turnItem(runId, 51, "assistant_message", atSec, {
        messageId: MessageId.make(`m-${runId}`),
        text: briefText,
        ...extra,
      });
    const stop = (runId: string, atSec: number) =>
      turnItem(runId, 29, "run_interrupt_request", atSec, { message: "t4 stall recovery" });
    const read = (input: {
      readonly runs: ReadonlyArray<OrchestrationV2Run>;
      readonly items: ReadonlyArray<OrchestrationV2TurnItem> | undefined;
      readonly header?: string;
    }) => {
      const { brief, briefStatus } = assembleQuestionBrief({
        messages: input.runs.map((run) =>
          makeMessage(
            `m-${run.id}`,
            run.id,
            run.id === "run-1" ? repliedAtSec : run.ordinal * 2_000 + 20,
            briefText,
          ),
        ),
        dynamicTools: [],
        requestItems: [],
        runtimeRequests: [makeRequest(askedAtSec)],
        askedAt: DateTime.toEpochMillis(ts(askedAtSec)),
        askedRunId: RunId.make("run-1"),
        openRequestId: reqId,
        runs: input.runs,
        responseMode: "message",
        questions: [{ id: "q1", header: input.header ?? "Production", options: [] }],
        ...(input.items === undefined ? {} : { cutRunItems: input.items }),
      });
      return { text: brief?.text, briefStatus };
    };
    const cut = (status: OrchestrationV2Run["status"], endSec: number) =>
      makeRun("run-1", 1, status, { completedAt: ts(endSec) });
    const stalledAtSec = repliedAtSec + 16 * 60;
    const stalled = [stop("run-1", stalledAtSec), reply("run-1", repliedAtSec)];

    it("shows a reply that was finished long before the cut as the brief", () => {
      const runs = [cut("interrupted", stalledAtSec)];
      expect(read({ runs, items: stalled })).toEqual({ text: briefText, briefStatus: "ready" });
      // A message that came in during the silence is no work of the turn.
      const mail = turnItem("run-1", 52, "user_message", stalledAtSec - 60);
      expect(read({ runs, items: [...stalled, mail] }).briefStatus).toBe("ready");
      expect(read({ runs, items: stalled, header: "UI" }).briefStatus).toBe("interrupted");
    });

    it.each([
      [
        "a reply the cut itself hit",
        cut("interrupted", stalledAtSec),
        [reply("run-1", stalledAtSec, { status: "interrupted" })],
      ],
      [
        "a note before more work",
        cut("interrupted", stalledAtSec),
        [...stalled, turnItem("run-1", 53, "command_execution", repliedAtSec + 5)],
      ],
      ["a stop right after the reply", cut("interrupted", repliedAtSec + 20), stalled],
      ["a turn that failed", cut("failed", stalledAtSec), stalled],
      ["a turn whose items are not known", cut("interrupted", stalledAtSec), undefined],
    ] as const)("keeps the card locked for %s", (_case, run, items) => {
      expect(read({ runs: [run], items }).briefStatus).toBe("interrupted");
    });

    it("counts a turn asked for the brief that was cut after writing it", () => {
      const asked = makeRun("run-2", 2, "interrupted", {
        userMessageId: MessageId.make(`${briefResumeMessagePrefix(reqId)}1`),
        completedAt: ts(4_020 + 16 * 60),
      });
      const runs = [cut("failed", repliedAtSec + 1), asked];
      expect(read({ runs, items: [] }).briefStatus).toBe("interrupted");
      expect(read({ runs, items: [reply("run-2", 4_020)] }).briefStatus).toBe("ready");
    });
  });

  it("never lets a non-ready continuation demote an earlier ready brief (AI-803)", () => {
    const uiQuestions = [
      {
        id: "q1",
        header: "UI",
        options: [{ label: "Approve" }, { label: "Changes needed" }],
      },
    ];
    const askedAtMs = DateTime.toEpochMillis(ts(80));
    const readyAskText =
      "Updated screen.\n\n:::media\n![Desktop](/home/max/artifacts/usa-6117/proof/after-1280.png)\n:::";
    const updatedReadyText =
      "Re-captured screen.\n\n:::media\n![Desktop v2](/home/max/artifacts/usa-6117/proof/after-v2.png)\n:::";
    const textOnlyFollowup = "All background checks finished; no UI changes.";

    // 1. askedRun completed with UI media (ready) + later t4:brief-resume continuation completed text-only
    //    -> keeps askedRun's ready brief instead of demoting to interrupted.
    const run26Ready = makeRun("run-26", 26, "completed");
    const run31TextOnly = makeRun("run-31", 31, "completed", {
      userMessageId: MessageId.make(`${briefResumeMessagePrefix(reqId)}uuid-1`),
    });
    const healedFromAsked = assembleQuestionBrief({
      messages: [
        makeMessage("m-26", "run-26", 90, readyAskText),
        makeMessage("m-31", "run-31", 200, textOnlyFollowup),
      ],
      dynamicTools: [],
      requestItems: [],
      runtimeRequests: [makeRequest(80)],
      askedAt: askedAtMs,
      askedRunId: run26Ready.id,
      openRequestId: reqId,
      runs: [run26Ready, run31TextOnly],
      responseMode: "message",
      questions: uiQuestions,
    });
    expect(healedFromAsked.brief?.runId).toBe(run26Ready.id);
    expect(healedFromAsked.brief?.text).toContain("after-1280.png");
    expect(healedFromAsked.briefStatus).toBe("ready");

    // 2. askedRun completed with UI media (ready) + later continuation completed with updated UI media (ready)
    //    -> picks the newer ready continuation brief.
    const run31UpdatedReady = makeRun("run-31-v2", 31, "completed", {
      userMessageId: MessageId.make(`${briefResumeMessagePrefix(reqId)}uuid-2`),
    });
    const newerReadyWins = assembleQuestionBrief({
      messages: [
        makeMessage("m-26", "run-26", 90, readyAskText),
        makeMessage("m-31-v2", "run-31-v2", 200, updatedReadyText),
      ],
      dynamicTools: [],
      requestItems: [],
      runtimeRequests: [makeRequest(80)],
      askedAt: askedAtMs,
      askedRunId: run26Ready.id,
      openRequestId: reqId,
      runs: [run26Ready, run31UpdatedReady],
      responseMode: "message",
      questions: uiQuestions,
    });
    expect(newerReadyWins.brief?.runId).toBe(run31UpdatedReady.id);
    expect(newerReadyWins.brief?.text).toContain("after-v2.png");
    expect(newerReadyWins.briefStatus).toBe("ready");

    // 3. askedRun interrupted -> cont1 completed with UI media (ready) -> cont2 completed text-only
    //    -> keeps cont1's ready brief.
    const runAskFailed = makeRun("run-ask-failed", 1, "failed");
    const cont1Ready = makeRun("run-cont-1", 2, "completed", {
      usageLimitContinuationOfRunId: runAskFailed.id,
    });
    const cont2TextOnly = makeRun("run-cont-2", 3, "completed", {
      userMessageId: MessageId.make(`${briefResumeMessagePrefix(reqId)}uuid-3`),
    });
    const keepsEarlierReadyCont = assembleQuestionBrief({
      messages: [
        makeMessage("m-cont-1", "run-cont-1", 140, readyAskText),
        makeMessage("m-cont-2", "run-cont-2", 220, textOnlyFollowup),
      ],
      dynamicTools: [],
      requestItems: [],
      runtimeRequests: [makeRequest(80)],
      askedAt: askedAtMs,
      askedRunId: runAskFailed.id,
      openRequestId: reqId,
      runs: [runAskFailed, cont1Ready, cont2TextOnly],
      responseMode: "message",
      questions: uiQuestions,
    });
    expect(keepsEarlierReadyCont.brief?.runId).toBe(cont1Ready.id);
    expect(keepsEarlierReadyCont.brief?.text).toContain("after-1280.png");
    expect(keepsEarlierReadyCont.briefStatus).toBe("ready");

    // 4. askedRun interrupted (or completed without UI media) -> cont1 completed without UI media
    //    -> still returns cont1 with briefStatus "interrupted".
    const cont1NoMedia = makeRun("run-cont-nomedia", 2, "completed", {
      usageLimitContinuationOfRunId: runAskFailed.id,
    });
    const stillInterruptedFromFailed = assembleQuestionBrief({
      messages: [makeMessage("m-cont-nomedia", "run-cont-nomedia", 140, textOnlyFollowup)],
      dynamicTools: [],
      requestItems: [],
      runtimeRequests: [makeRequest(80)],
      askedAt: askedAtMs,
      askedRunId: runAskFailed.id,
      openRequestId: reqId,
      runs: [runAskFailed, cont1NoMedia],
      responseMode: "message",
      questions: uiQuestions,
    });
    expect(stillInterruptedFromFailed.brief?.runId).toBe(cont1NoMedia.id);
    expect(stillInterruptedFromFailed.briefStatus).toBe("interrupted");

    const runAskNoMedia = makeRun("run-ask-nomedia", 1, "completed");
    const cont1NoMedia2 = makeRun("run-cont-nomedia-2", 2, "completed", {
      userMessageId: MessageId.make(`${briefResumeMessagePrefix(reqId)}uuid-4`),
    });
    const stillInterruptedFromCompletedNoMedia = assembleQuestionBrief({
      messages: [
        makeMessage("m-ask-nomedia", "run-ask-nomedia", 90, "No screenshots yet."),
        makeMessage("m-cont-nomedia-2", "run-cont-nomedia-2", 140, textOnlyFollowup),
      ],
      dynamicTools: [],
      requestItems: [],
      runtimeRequests: [makeRequest(80)],
      askedAt: askedAtMs,
      askedRunId: runAskNoMedia.id,
      openRequestId: reqId,
      runs: [runAskNoMedia, cont1NoMedia2],
      responseMode: "message",
      questions: uiQuestions,
    });
    expect(stillInterruptedFromCompletedNoMedia.brief?.runId).toBe(cont1NoMedia2.id);
    expect(stillInterruptedFromCompletedNoMedia.briefStatus).toBe("interrupted");
  });

  describe("the turn that holds the card's own question call (AI-850)", () => {
    const callId = "toolu_ask_labels";
    const briefText =
      "The labels are ready.\n\n:::media\n![Shelf](/home/max/artifacts/demo/shelf.png)\n:::";
    const filed = makeRun("run-43", 43, "completed");
    const wake = makeRun("run-44", 44, "completed");
    const request = {
      ...makeRequest(80),
      nativeRequestRef: { driver: "claudeAgent", nativeId: callId, strength: "strong" },
    } as OrchestrationV2RuntimeRequest;
    const call = (
      runId: string,
      ordinal: number,
      atSec: number,
      extra: object = {},
    ): OrchestrationV2TurnItem =>
      ({
        type: "dynamic_tool",
        id: TurnItemId.make("item-ask"),
        threadId,
        runId: RunId.make(runId),
        nativeItemRef: { driver: "claudeAgent", nativeId: callId, strength: "strong" },
        ordinal,
        status: "failed",
        toolName: "AskUserQuestion",
        input: null,
        output: `Error: ${QUESTION_POSTED_NOTE}`,
        startedAt: ts(atSec),
        completedAt: ts(atSec),
        updatedAt: ts(atSec),
        ...extra,
      }) as unknown as OrchestrationV2TurnItem;
    const sendToUser = (ordinal: number, atSec: number, text: string) =>
      call("run-44", ordinal, atSec, {
        id: TurnItemId.make(`item-send-${ordinal}`),
        nativeItemRef: null,
        status: "completed",
        toolName: "mcp__t3-code__send_to_user",
        output: { sentMessage: text },
      });
    const replyItem = (messageId: string, runId: string, ordinal: number) =>
      ({
        type: "assistant_message",
        id: TurnItemId.make(`item-${messageId}`),
        threadId,
        runId: RunId.make(runId),
        ordinal,
        messageId: MessageId.make(messageId),
      }) as unknown as OrchestrationV2TurnItem;
    const card = (header: string) => [
      { id: "q1", header, options: [{ label: "Approve" }, { label: "Changes needed" }] },
    ];
    const assemble = (
      input: Partial<Parameters<typeof assembleQuestionBrief>[0]>,
      header = "Question",
    ) =>
      assembleQuestionBrief({
        messages: [],
        dynamicTools: [],
        requestItems: [],
        runtimeRequests: [request],
        askedAt: DateTime.toEpochMillis(ts(80)),
        askedRunId: filed.id,
        openRequestId: reqId,
        responseMode: "message",
        questions: card(header),
        ...input,
      });

    // The wake's turn replays at one moment; the other turn wrote a sentence of its own meanwhile.
    const late = makeMessage("m-late", "run-43", 100, "That review is already handled.");
    const replayed = [
      makeMessage("m-before", "run-44", 200, "Now the card."),
      makeMessage("m-brief", "run-44", 200, briefText),
    ];
    const wakeItems = [
      replyItem("m-before", "run-44", 44_000_021),
      call("run-44", 44_000_022, 200),
      replyItem("m-brief", "run-44", 44_000_024),
    ];

    it("shows that turn's brief on every kind of card, whichever order equal times are read in", () => {
      for (const header of ["UI", "Question", "Production", "Plan"]) {
        for (const messages of [
          [late, ...replayed],
          [late, ...replayed.toReversed()],
        ]) {
          for (const runs of [[filed, wake], undefined]) {
            const { brief, briefStatus } = assemble(
              { messages, dynamicTools: wakeItems, ...(runs === undefined ? {} : { runs }) },
              header,
            );
            expect([brief?.runId, brief?.text, briefStatus], header).toEqual([
              wake.id,
              briefText,
              "ready",
            ]);
          }
        }
      }
    });

    it("joins send_to_user parts by their place around the call", () => {
      const { brief } = assemble({
        messages: [replayed[1]!, replayed[0]!],
        dynamicTools: [
          sendToUser(44_000_020, 200, "An earlier, unrelated note."),
          ...wakeItems,
          sendToUser(44_000_023, 200, "Part one."),
          sendToUser(44_000_025, 200, "A later note."),
        ],
        runs: [filed, wake],
      });
      expect(brief?.parts?.map((part) => part.text)).toEqual(["Part one.", briefText]);
    });

    it("follows continuations of that turn, not of the turn the card was filed under", () => {
      const resumed = makeRun("run-46", 46, "completed", {
        usageLimitContinuationOfRunId: wake.id,
      });
      const ofFiled = makeRun("run-45", 45, "completed", {
        usageLimitContinuationOfRunId: filed.id,
      });
      const followUps = [
        makeMessage("m-45", "run-45", 300, "Carried on with the review."),
        makeMessage("m-46", "run-46", 400, "## Plan\n\nRecovered after the limit."),
      ];
      const wakeFailed = makeRun("run-44", 44, "failed");
      const cut = assemble({
        messages: [late, replayed[0]!, ...followUps],
        dynamicTools: wakeItems.slice(0, 2),
        runs: [filed, wakeFailed, ofFiled],
      });
      expect([cut.brief, cut.briefStatus]).toEqual([undefined, "interrupted"]);
      const recovered = assemble({
        messages: [late, replayed[0]!, ...followUps],
        dynamicTools: wakeItems.slice(0, 2),
        runs: [filed, wakeFailed, ofFiled, resumed],
      });
      expect([recovered.brief?.runId, recovered.briefStatus]).toEqual([resumed.id, "ready"]);

      // A brief-resume turn joins as before, and a later card's turn still ends the chain.
      const briefResume = makeRun("run-47", 47, "completed", {
        userMessageId: MessageId.make(`${briefResumeMessagePrefix(reqId)}x`),
      });
      const again = makeMessage("m-47", "run-47", 500, "The labels, once more.");
      const laterCard = {
        type: "user_input_request",
        id: TurnItemId.make("item-later-card"),
        requestId: RuntimeRequestId.make("req-later"),
        runId: ofFiled.id,
        startedAt: ts(300),
      } as unknown as OrchestrationV2TurnItem;
      for (const [requestItems, expected] of [
        [[], briefResume.id],
        [[laterCard], wake.id],
      ] as const) {
        expect(
          assemble({
            messages: [late, ...replayed, again],
            dynamicTools: wakeItems,
            requestItems,
            runs: [filed, wake, ofFiled, briefResume],
          }).brief?.runId,
        ).toBe(expected);
      }
    });

    it("lets the answer to a restart note replace a finished brief only when asked for it (AI-858)", () => {
      const workNote = "Note: the T3 server restarted, and this background work was cancelled.";
      const after = (status: OrchestrationV2Run["status"], note: string, answer: string) => {
        const restarted = makeRun("run-45", 45, status, { restartContinuationOfRunId: wake.id });
        const { brief, briefStatus } = assemble({
          messages: [
            late,
            ...replayed,
            makeMessage(String(restarted.userMessageId), "run-45", 300, note, { role: "user" }),
            ...(status === "completed" ? [makeMessage("m-45", "run-45", 400, answer)] : []),
          ],
          dynamicTools: wakeItems,
          runs: [filed, wake, restarted],
        });
        return [brief?.text, briefStatus];
      };
      const statusLine = "The checks are running again. The card still waits for your answer.";
      expect(after("running", workNote, statusLine)).toEqual([briefText, "ready"]);
      expect(after("completed", workNote, statusLine)).toEqual([briefText, "ready"]);

      const asked = `${workNote}\n\n${OPEN_CARD_BRIEF_NOTE}`;
      const updated = `${briefText}\n\nThe checks passed.`;
      expect(after("running", asked, updated)).toEqual([briefText, "pending"]);
      expect(after("completed", asked, updated)).toEqual([updated, "ready"]);
    });

    it("shows no other turn's text while the call has no result, and waits only for a wake", () => {
      const unrecorded = call("run-43", 43_000_004, 80, { output: undefined });
      const trigger = makeMessage(String(wake.userMessageId), "run-44", 60, "Task completed.", {
        role: "user",
        notification: {
          source: { kind: "background_task" },
          outcome: "completed",
          summary: "Task finished",
        },
      });
      const at = (status: OrchestrationV2Run["status"], triggerMessage = trigger) => {
        const { brief, briefStatus } = assemble({
          messages: [late, triggerMessage],
          dynamicTools: [unrecorded],
          runs: [filed, makeRun("run-44", 44, status)],
        });
        return [brief?.text, briefStatus];
      };
      expect(at("queued")).toEqual([undefined, "pending"]);
      expect(at("running")).toEqual([undefined, "pending"]);
      expect(at("cancelled")).toEqual([undefined, "interrupted"]);
      // Another agent's queued message brings no question call.
      expect(at("queued", { ...trigger, creationSource: "server" })).toEqual([
        undefined,
        "interrupted",
      ]);
      // A call that was never recorded says nothing about the text.
      expect(assemble({ messages: [late], runs: [filed] })).toMatchObject({
        brief: { text: late.text },
        briefStatus: "ready",
      });
    });

    it("keeps the text before the call when its own turn ended right after it", () => {
      const before = makeMessage("m-only", "run-43", 79, "The plan: swap the shelf labels.");
      const input = {
        messages: [before],
        dynamicTools: [replyItem("m-only", "run-43", 43_000_002), call("run-43", 43_000_003, 80)],
      };
      expect(assemble({ ...input, runs: [filed] })).toMatchObject({
        brief: { text: before.text },
        briefStatus: "ready",
      });
      expect(assemble({ ...input, runs: [makeRun("run-43", 43, "cancelled")] })).toMatchObject({
        brief: undefined,
        briefStatus: "interrupted",
      });
    });

    it("recognises the call by the posted and the held note", () => {
      for (const note of [QUESTION_POSTED_NOTE, QUESTION_HELD_NOTE]) {
        expect(
          postedQuestionCall([call("run-44", 5, 200, { output: { message: note } })], callId),
          note,
        ).toMatchObject({ runId: wake.id, ordinal: 5 });
      }
    });
  });
});
