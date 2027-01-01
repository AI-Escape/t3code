/**
 * t4 fork (AI-116, AI-154, AI-215, AI-561): question brief assembly and `briefStatus` readiness.
 * Interrupted message-mode runs suppress error text and stale pre-ask notes; resumed continuation
 * runs attach their completed brief to the same `requestId`.
 */
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2Run,
  OrchestrationV2RuntimeRequest,
  OrchestrationV2TurnItem,
  RunId,
  RuntimeRequestId,
} from "@t3tools/contracts";
import { PROVIDER_LIMIT_MESSAGE } from "@t3tools/provider-core/server/subagentProjection";
import { sentMessageFromToolItem } from "@t3tools/shared/toolOutput";
import * as DateTime from "effect/DateTime";
import { isBufferedProviderNotification } from "../orchestration-v2/NotificationMailbox.ts";

export const PRE_ASK_SEND_GAP_MS = 2 * 60_000;

export type BriefStatus = "pending" | "interrupted" | "ready";

export const BRIEF_RESUME_MESSAGE_PREFIX = "t4:brief-resume:";

export const briefResumeMessagePrefix = (requestId: string): string =>
  `${BRIEF_RESUME_MESSAGE_PREFIX}${requestId}:`;

/** The paragraph of a restart note that asks for the open card's brief; only then is the answer one. */
export const OPEN_CARD_BRIEF_NOTE =
  "Your open question card is still open on the dashboard, but your last turn was cut short before its full brief finished. Write the complete brief (including any required UI screenshots/videos for UI cards) as your final reply without reposting a duplicate card.";

const QUESTION_TOOL_RE = /^(?:AskUserQuestion|ask_question)$|(?:^|[:._-])request_user_input_async$/;
const QUESTION_POSTED_MARKER = "Your question is posted to the user";

// Synthetic provider error replies persisted as assistant messages when a turn hits quota/network errors.
const SYNTHETIC_ERROR_RE =
  /^(?:You['’]ve hit your (?:usage )?limit\b|API Error:|Claude usage limit reached\b|Your (?:ChatGPT|Claude|Codex|Antigravity) usage limit\b|stream disconnected before completion:|Out of extra usage\b|Credit balance is too low\b|Prompt is too long\b)/i;
const SHORT_GENERIC_ERROR_RE =
  /^(?:Connection error\b|Request timed out\b|Network error\b|Service unavailable\b|Internal server error\b|Overloaded\b|Too many requests\b|Rate limit(?:ed| exceeded)\b|Authentication failed\b|Error:)/i;
const STRUCTURED_BRIEF_RE = /^#{1,6}\s|^:::/m;

const LOCAL_MEDIA_EMBED_RE = /!\[[^\]]*\]\(\s*(?:file:\/\/)?(\/[^)\s]+)\s*(?:"[^"]*")?\)/gi;
const MEDIA_EXT_RE = /\.(?:png|jpe?g|webp|gif|avif|svg|mp4|webm|mov|m4v)(?:[?#].*)?$/i;
const CONTACT_SHEET_RE = /\/contact\.png(?:[?#].*)?$/i;

const REJECTION_OPTION_RE =
  /^(?:changes needed|change something|reject\b|cancel\b|no\b|skip\b|dismiss\b|not yet\b|decline\b|stop\b|hold\b|never mind\b|withdraw\b|close\b|don['’]t\b|do not\b)/i;

export const ACTIVE_RUN_STATUSES: ReadonlySet<OrchestrationV2Run["status"]> = new Set([
  "queued",
  "preparing",
  "starting",
  "running",
  "waiting",
]);

const isBriefErrorText = (text: string, runErrorTexts?: ReadonlySet<string>): boolean => {
  const trimmed = text.trim();
  if (trimmed.length === 0) return true;
  if (runErrorTexts !== undefined && runErrorTexts.has(trimmed)) return true;
  if (
    trimmed.length <= 1_000 &&
    (SYNTHETIC_ERROR_RE.test(trimmed) || PROVIDER_LIMIT_MESSAGE.test(trimmed))
  ) {
    return true;
  }
  if (
    trimmed.length <= 500 &&
    !STRUCTURED_BRIEF_RE.test(trimmed) &&
    SHORT_GENERIC_ERROR_RE.test(trimmed)
  ) {
    return true;
  }
  return false;
};

interface BriefQuestionInfo {
  readonly id?: string | undefined;
  readonly header?: string | undefined;
  readonly options?: ReadonlyArray<{
    readonly label: string;
    readonly preview?: string | undefined;
  }>;
}

export const isUiCard = (questions: ReadonlyArray<BriefQuestionInfo>): boolean =>
  questions.some((q) => (q.header ?? "").trim().toLowerCase() === "ui");

const hasLocalMediaEmbed = (text: string): boolean => {
  for (const match of text.matchAll(LOCAL_MEDIA_EMBED_RE)) {
    const path = match[1];
    if (path === undefined) continue;
    if (CONTACT_SHEET_RE.test(path)) continue;
    if (MEDIA_EXT_RE.test(path)) return true;
  }
  return false;
};

export const hasUiMedia = (
  briefText: string | undefined,
  questions: ReadonlyArray<BriefQuestionInfo>,
): boolean =>
  (briefText !== undefined && hasLocalMediaEmbed(briefText)) ||
  questions.some((q) =>
    (q.options ?? []).some((opt) => opt.preview !== undefined && hasLocalMediaEmbed(opt.preview)),
  );

/**
 * True when an answer selects a non-rejection option (e.g. Approve, Run it, a layout choice —
 * with or without a trailing note), so the server must hold it until `briefStatus === "ready"`.
 * Explicit rejections (`Changes needed`, `Reject`, `Cancel`, ...) and custom non-option notes stay allowed.
 */
export const answerRequiresReadyBrief = (
  questions: ReadonlyArray<{
    readonly id: string;
    readonly options: ReadonlyArray<{ readonly label: string }>;
  }>,
  answers: Readonly<Record<string, string | ReadonlyArray<string>>>,
): boolean => {
  for (const q of questions) {
    if (q.options.length === 0) continue;
    const raw = answers[q.id];
    if (raw === undefined) continue;
    const picks = typeof raw === "string" ? [raw] : raw;
    for (const pick of picks) {
      const normalized = pick.trim().toLowerCase();
      if (normalized.length === 0) continue;
      const matched = q.options.find((opt) => {
        const label = opt.label.trim().toLowerCase();
        return (
          label.length > 0 &&
          (normalized === label ||
            normalized.startsWith(`${label}\n`) ||
            normalized.startsWith(`${label}\r\n`))
        );
      });
      if (matched !== undefined && !REJECTION_OPTION_RE.test(matched.label.trim())) {
        return true;
      }
    }
  }
  return false;
};

const hasQuestionPostedNote = (output: unknown): boolean => {
  if (typeof output === "string") return output.includes(QUESTION_POSTED_MARKER);
  if (output === undefined || output === null) return false;
  try {
    return JSON.stringify(output)?.includes(QUESTION_POSTED_MARKER) ?? false;
  } catch {
    return false;
  }
};

export interface PostedQuestionCall {
  readonly runId: RunId;
  readonly ordinal: number;
  readonly at: number;
}

const isQuestionCall = (item: OrchestrationV2TurnItem, callId: string | null) =>
  callId !== null && item.type === "dynamic_tool" && item.nativeItemRef?.nativeId === callId;

/**
 * AI-850: a question asked in a background wake is filed under the turn then active, and the wake's
 * own later turn records the call, its "posted" result and the brief. That turn is the asking one.
 */
export const postedQuestionCall = (
  items: ReadonlyArray<OrchestrationV2TurnItem>,
  callId: string | null,
): PostedQuestionCall | undefined => {
  for (const item of items) {
    if (
      item.type === "dynamic_tool" &&
      item.runId !== null &&
      isQuestionCall(item, callId) &&
      hasQuestionPostedNote(item.output)
    ) {
      return {
        runId: item.runId,
        ordinal: item.ordinal,
        at: DateTime.toEpochMillis(item.startedAt ?? item.completedAt ?? item.updatedAt),
      };
    }
  }
  return undefined;
};

/** The provider's id of the card's question call. Codex and Antigravity ask without one. */
const questionCallId = (
  runtimeRequests: ReadonlyArray<OrchestrationV2RuntimeRequest>,
  requestId: RuntimeRequestId,
): string | null =>
  runtimeRequests.find((request) => request.id === requestId)?.nativeRequestRef?.nativeId ?? null;

/** Whether the turn of a background wake is queued or running: a call asked in it lands there. */
export const hasUnfinishedWake = (
  runs: ReadonlyArray<OrchestrationV2Run>,
  messages: ReadonlyArray<OrchestrationV2ConversationMessage>,
  exceptRunId: RunId,
): boolean => {
  const unfinished = new Set(
    runs
      .filter((run) => run.id !== exceptRunId && ACTIVE_RUN_STATUSES.has(run.status))
      .map((run) => run.userMessageId),
  );
  return messages.some(
    (message) => unfinished.has(message.id) && isBufferedProviderNotification(message),
  );
};

const isQuestionOrUnnamedToolName = (toolName: string | null): boolean =>
  toolName === null || toolName === "tool" || QUESTION_TOOL_RE.test(toolName);

const isPostedQuestionToolItem = (
  item: OrchestrationV2TurnItem,
  runId: RunId,
  minAt: number,
): boolean => {
  if (item.type !== "dynamic_tool" || item.runId !== runId) return false;
  if (!isQuestionOrUnnamedToolName(item.toolName)) return false;
  if (!hasQuestionPostedNote(item.output)) return false;
  const at = DateTime.toEpochMillis(item.completedAt ?? item.updatedAt);
  return at >= minAt;
};

export interface QuestionMessage<RunId = string> {
  readonly role: string;
  readonly text: string;
  readonly createdAt: number;
  readonly runId: RunId | null;
  /** Posted with `send_to_user`. */
  readonly sent?: boolean;
  readonly streaming?: boolean;
  /** Its item's place in the turn. A replayed turn stamps many messages with one millisecond. */
  readonly order?: number;
}

export interface QuestionBrief<RunId = string> extends QuestionMessage<RunId> {
  /** The messages joined into the brief, in order, when there are several. */
  readonly parts?: ReadonlyArray<QuestionMessage<RunId>>;
}

interface BriefContinuationResolution {
  readonly eligibleRuns: ReadonlyArray<OrchestrationV2Run>;
  readonly splitAdopted: boolean;
  readonly pendingProviderWake: boolean;
}

const resolveBriefContinuationRuns = (input: {
  readonly runs: ReadonlyArray<OrchestrationV2Run>;
  readonly askedRunId: RunId | null;
  readonly openRequestId: RuntimeRequestId;
  readonly askedAt: number;
  readonly requestItems?: ReadonlyArray<OrchestrationV2TurnItem>;
  readonly runtimeRequests?: ReadonlyArray<OrchestrationV2RuntimeRequest>;
  readonly dynamicTools?: ReadonlyArray<OrchestrationV2TurnItem>;
  readonly messages?: ReadonlyArray<OrchestrationV2ConversationMessage>;
  readonly askedRunHasPostAskBrief?: boolean;
}): BriefContinuationResolution => {
  const callId = questionCallId(input.runtimeRequests ?? [], input.openRequestId);
  const posted = postedQuestionCall(input.dynamicTools ?? [], callId);
  const askedRunId = posted?.runId ?? input.askedRunId;
  if (askedRunId === null) {
    return { eligibleRuns: [], splitAdopted: false, pendingProviderWake: false };
  }
  const asked = input.runs.find((r) => r.id === askedRunId);
  if (asked === undefined) {
    return { eligibleRuns: [], splitAdopted: false, pendingProviderWake: false };
  }
  const sorted = input.runs
    .filter((r) => r.ordinal >= asked.ordinal)
    .toSorted((a, b) => a.ordinal - b.ordinal);
  const laterAskRunIds = new Set<RunId>();
  const requestCreatedAt = new Map(
    (input.runtimeRequests ?? []).map((r) => [r.id, DateTime.toEpochMillis(r.createdAt)]),
  );
  for (const item of input.requestItems ?? []) {
    if (
      item.type !== "user_input_request" ||
      item.requestId === input.openRequestId ||
      item.runId === null ||
      item.runId === input.askedRunId ||
      item.runId === asked.id
    ) {
      continue;
    }
    const at =
      requestCreatedAt.get(item.requestId) ??
      DateTime.toEpochMillis(item.startedAt ?? item.completedAt ?? item.updatedAt);
    if (at > input.askedAt) laterAskRunIds.add(item.runId);
  }
  const askedHasPostedTool =
    posted !== undefined ||
    (input.dynamicTools ?? []).some((item) =>
      isPostedQuestionToolItem(item, asked.id, input.askedAt),
    );
  const canAdoptSplitRun = !askedHasPostedTool && input.askedRunHasPostAskBrief !== true;
  const triggerMessageById =
    input.messages === undefined
      ? undefined
      : new Map(input.messages.map((message) => [message.id, message]));
  // AI-858: a finished turn's brief stands, and a note about its background work gets a status line.
  const answersWorkNote = (run: OrchestrationV2Run): boolean => {
    const note = triggerMessageById?.get(run.userMessageId);
    return (
      note !== undefined &&
      !note.text.includes(OPEN_CARD_BRIEF_NOTE) &&
      input.runs.find((source) => source.id === run.restartContinuationOfRunId)?.status ===
        "completed"
    );
  };
  const resumePrefix = briefResumeMessagePrefix(input.openRequestId);
  const eligible: Array<OrchestrationV2Run> = [asked];
  const eligibleIds = new Set<RunId>([asked.id]);
  let splitAdopted = false;
  let pendingProviderWake =
    callId !== null &&
    posted === undefined &&
    !ACTIVE_RUN_STATUSES.has(asked.status) &&
    hasUnfinishedWake(input.runs, input.messages ?? [], asked.id);
  for (const run of sorted) {
    if (run.id === asked.id || run.id === input.askedRunId) continue;
    if (laterAskRunIds.has(run.id)) break;
    const continues =
      (run.restartContinuationOfRunId !== undefined &&
        eligibleIds.has(run.restartContinuationOfRunId) &&
        !answersWorkNote(run)) ||
      (run.usageLimitContinuationOfRunId !== undefined &&
        eligibleIds.has(run.usageLimitContinuationOfRunId)) ||
      (run.manualContinuationOfRunId !== undefined &&
        eligibleIds.has(run.manualContinuationOfRunId)) ||
      run.userMessageId.startsWith(resumePrefix);
    if (continues) {
      eligible.push(run);
      eligibleIds.add(run.id);
      continue;
    }
    if (
      !splitAdopted &&
      canAdoptSplitRun &&
      (input.dynamicTools ?? []).some((item) =>
        isPostedQuestionToolItem(item, run.id, input.askedAt),
      )
    ) {
      splitAdopted = true;
      eligible.push(run);
      eligibleIds.add(run.id);
      continue;
    }
    if (
      !splitAdopted &&
      canAdoptSplitRun &&
      asked.status === "completed" &&
      ACTIVE_RUN_STATUSES.has(run.status) &&
      triggerMessageById !== undefined
    ) {
      const trigger = triggerMessageById.get(run.userMessageId);
      if (trigger !== undefined && isBufferedProviderNotification(trigger)) {
        pendingProviderWake = true;
      }
    }
  }
  return {
    eligibleRuns: eligible,
    splitAdopted,
    pendingProviderWake: !splitAdopted && pendingProviderWake,
  };
};

/**
 * The asking run (the one that holds the card's posted question call, when known) with its explicit
 * continuations for `openRequestId`, plus the first split-run wake with the posted question result
 * when the asking run missed it, up to any later `user_input_request`. Stray handoffs, unrelated
 * wakes, or unrelated turns never join the chain.
 */
export const briefContinuationRuns = (input: {
  readonly runs: ReadonlyArray<OrchestrationV2Run>;
  readonly askedRunId: RunId | null;
  readonly openRequestId: RuntimeRequestId;
  readonly askedAt: number;
  readonly requestItems?: ReadonlyArray<OrchestrationV2TurnItem>;
  readonly runtimeRequests?: ReadonlyArray<OrchestrationV2RuntimeRequest>;
  readonly dynamicTools?: ReadonlyArray<OrchestrationV2TurnItem>;
  readonly askedRunHasPostAskBrief?: boolean;
}): ReadonlyArray<OrchestrationV2Run> => resolveBriefContinuationRuns(input).eligibleRuns;

/** Latest earlier ask or refused question tool call in `askedRunId` before `askedAt`. */
export const previousAskAt = <RunId, RequestId>(input: {
  readonly askedAt: number;
  readonly askedRunId: RunId | null;
  readonly openRequestId: RequestId;
  readonly requestItems: ReadonlyArray<{
    readonly requestId: RequestId;
    readonly runId: RunId | null;
    readonly at: number;
  }>;
  readonly runtimeRequests: ReadonlyArray<{
    readonly id: RequestId;
    readonly createdAt: number;
  }>;
  readonly toolItems: ReadonlyArray<{
    readonly runId: RunId | null;
    readonly status: string;
    readonly toolName: string | null;
    readonly output?: unknown;
    readonly at: number;
  }>;
}): number | undefined => {
  if (input.askedRunId === null) return undefined;
  let latest: number | undefined;
  const record = (at: number | undefined) => {
    if (at !== undefined && at < input.askedAt && (latest === undefined || at > latest)) {
      latest = at;
    }
  };
  const requestCreatedAt = new Map(input.runtimeRequests.map((r) => [r.id, r.createdAt]));
  for (const candidate of input.requestItems) {
    if (candidate.runId !== input.askedRunId || candidate.requestId === input.openRequestId) {
      continue;
    }
    record(candidate.at);
    record(requestCreatedAt.get(candidate.requestId));
  }
  for (const candidate of input.toolItems) {
    // Accepted message-mode AskUserQuestion also finishes failed with QUESTION_POSTED_NOTE.
    if (
      candidate.runId !== input.askedRunId ||
      candidate.status !== "failed" ||
      candidate.toolName === null ||
      !QUESTION_TOOL_RE.test(candidate.toolName) ||
      hasQuestionPostedNote(candidate.output)
    ) {
      continue;
    }
    record(candidate.at);
  }
  return latest;
};

export const questionBrief = <RunId>(input: {
  readonly said: ReadonlyArray<QuestionMessage<RunId>>;
  readonly askedAt: number;
  /** The question call's own `order`; decides what came after it when every message has one. */
  readonly askedOrder?: number;
  readonly askedRunId: RunId | null;
  readonly prevAskAt?: number;
  readonly preAskGapMs?: number;
  readonly errorTexts?: ReadonlySet<string>;
  readonly allowPreAskFallback?: boolean;
}): QuestionBrief<RunId> | undefined => {
  const allowPreAsk = input.allowPreAskFallback !== false;
  const ownMessages = input.said.filter(
    (m) =>
      m.role === "assistant" &&
      m.runId === input.askedRunId &&
      m.streaming !== true &&
      !isBriefErrorText(m.text, input.errorTexts),
  );
  const askedOrder = ownMessages.every((m) => m.order !== undefined) ? input.askedOrder : undefined;
  const compare = (a: QuestionMessage<RunId>, b: QuestionMessage<RunId>) =>
    askedOrder === undefined ? a.createdAt - b.createdAt : (a.order ?? 0) - (b.order ?? 0);
  const isPreAsk = (m: QuestionMessage<RunId>) =>
    askedOrder === undefined ? m.createdAt < input.askedAt : (m.order ?? 0) < askedOrder;
  const ownRun = ownMessages.toSorted(compare);
  const pick = (candidates: ReadonlyArray<QuestionMessage<RunId>>) =>
    candidates.filter((m) => !isPreAsk(m)).at(-1) ??
    (allowPreAsk ? candidates.filter(isPreAsk).at(-1) : undefined);
  const main = pick(ownRun.filter((m) => m.sent !== true)) ?? pick(ownRun);
  if (main === undefined) return undefined;

  const gapMs = input.preAskGapMs ?? PRE_ASK_SEND_GAP_MS;
  const cutoff =
    input.prevAskAt !== undefined && input.prevAskAt < input.askedAt
      ? input.prevAskAt
      : Number.NEGATIVE_INFINITY;
  const lastPreAskText = ownRun.filter((m) => m.sent !== true && isPreAsk(m)).at(-1);

  const preAskSent: Array<QuestionMessage<RunId>> = [];
  if (allowPreAsk) {
    let anchor = input.askedAt;
    for (let i = ownRun.length - 1; i >= 0; i--) {
      const m = ownRun[i]!;
      if (m.sent !== true || !isPreAsk(m)) continue;
      if (m.createdAt <= cutoff) break;
      if (lastPreAskText !== undefined && compare(m, lastPreAskText) <= 0) break;
      if (anchor - m.createdAt > gapMs) break;
      anchor = m.createdAt;
      if (m !== main) preAskSent.push(m);
    }
  }

  const postAskSent = ownRun.filter(
    (m) =>
      m.sent === true &&
      m !== main &&
      !isPreAsk(m) &&
      (compare(m, main) <= 0 || (isPreAsk(main) && m.createdAt <= input.askedAt)),
  );
  if (preAskSent.length === 0 && postAskSent.length === 0) return main;
  const parts = [...preAskSent.toReversed(), ...postAskSent, main].toSorted(compare);
  return {
    role: "assistant",
    text: parts.map((m) => m.text.trim()).join("\n\n"),
    createdAt: main.createdAt,
    runId: main.runId,
    parts,
  };
};

const errorTextsByRun = (
  errorItems: ReadonlyArray<OrchestrationV2TurnItem> | undefined,
): Map<RunId | null, Set<string>> => {
  const map = new Map<RunId | null, Set<string>>();
  if (errorItems === undefined) return map;
  for (const item of errorItems) {
    if (item.type !== "error") continue;
    let bucket = map.get(item.runId);
    const add = (value: string | null | undefined) => {
      const trimmed = value?.trim();
      if (!trimmed) return;
      if (bucket === undefined) {
        bucket = new Set();
        map.set(item.runId, bucket);
      }
      bucket.add(trimmed);
    };
    add(item.failure.message);
    add(item.title);
  }
  return map;
};

/** What others put into a turn, or T3 notes about it, as opposed to what the agent did in it. */
const NOT_THE_AGENTS_WORK: ReadonlySet<OrchestrationV2TurnItem["type"]> = new Set([
  "user_message",
  "notification",
  "system_notice",
  "checkpoint",
  "run_interrupt_request",
  "run_interrupt_result",
]);

const REPLY_THEN_SILENCE_MS = 5 * 60_000;

/**
 * AI-878: whether an interrupted turn had already ended with its reply. When T3 misses a turn's end,
 * the stall recovery cuts the turn many minutes after its last word. A reply the cut itself hit is
 * saved `interrupted`. `items` must hold all of the turn: work after the reply makes it a note.
 */
export const endedBeforeCut = (
  run: OrchestrationV2Run,
  items: ReadonlyArray<OrchestrationV2TurnItem>,
): boolean => {
  if (run.status !== "interrupted" || run.completedAt === null) return false;
  const work = items.filter((item) => item.runId === run.id && !NOT_THE_AGENTS_WORK.has(item.type));
  const last = work.toSorted((a, b) => b.ordinal - a.ordinal)[0];
  return (
    last?.type === "assistant_message" &&
    last.status === "completed" &&
    !isBriefErrorText(last.text) &&
    DateTime.toEpochMillis(run.completedAt) -
      DateTime.toEpochMillis(last.completedAt ?? last.updatedAt) >=
      REPLY_THEN_SILENCE_MS
  );
};

/**
 * Shared brief assembly used by `T4Http` (`/api/t4/threads/:id/question`, `/api/t4/pending`,
 * `POST /answer`) and the USA-RS Plan brief gate so every surface resolves the exact same brief
 * and `briefStatus`.
 */
export const assembleQuestionBrief = (input: {
  readonly messages: ReadonlyArray<OrchestrationV2ConversationMessage>;
  /** Assistant message items among them give a replayed turn's messages their order. */
  readonly dynamicTools: ReadonlyArray<OrchestrationV2TurnItem>;
  readonly requestItems: ReadonlyArray<OrchestrationV2TurnItem>;
  /** With the card's own request, whose call id names the turn that asked. */
  readonly runtimeRequests: ReadonlyArray<OrchestrationV2RuntimeRequest>;
  readonly askedAt: number;
  readonly askedRunId: RunId | null;
  readonly openRequestId: RuntimeRequestId;
  readonly minPrevAskAt?: number;
  readonly runs?: ReadonlyArray<OrchestrationV2Run>;
  readonly errorItems?: ReadonlyArray<OrchestrationV2TurnItem>;
  /** All items of the chain's interrupted turns. Without them no such turn counts as finished. */
  readonly cutRunItems?: ReadonlyArray<OrchestrationV2TurnItem>;
  readonly responseMode?: OrchestrationV2RuntimeRequest["responseCapability"]["type"];
  readonly questions?: ReadonlyArray<BriefQuestionInfo>;
}): {
  readonly said: ReadonlyArray<QuestionMessage<RunId | null>>;
  readonly brief: QuestionBrief<RunId | null> | undefined;
  readonly briefStatus: BriefStatus;
} => {
  const callId = questionCallId(input.runtimeRequests, input.openRequestId);
  const posted = postedQuestionCall(input.dynamicTools, callId);
  // Claude writes nothing more until the call returns, so text beside a call without its result
  // is another turn's work.
  const callUnanswered =
    (input.responseMode ?? "message") === "message" &&
    posted === undefined &&
    input.dynamicTools.some((item) => isQuestionCall(item, callId));
  const askedRunId = posted?.runId ?? input.askedRunId;
  // A call recorded in another turn was replayed there, so only its own time compares with that turn's.
  const askedAt =
    posted === undefined || posted.runId === input.askedRunId ? input.askedAt : posted.at;
  const messageOrder = new Map(
    input.dynamicTools.flatMap((item) =>
      item.type === "assistant_message" && item.runId === posted?.runId
        ? [[item.messageId, item.ordinal] as const]
        : [],
    ),
  );
  const sent: Array<QuestionMessage<RunId | null>> = input.dynamicTools.flatMap((candidate) => {
    if (candidate.type !== "dynamic_tool" || candidate.status !== "completed") return [];
    const text = sentMessageFromToolItem(candidate);
    if (text === undefined || text.trim().length === 0) return [];
    const at = candidate.completedAt ?? candidate.startedAt ?? candidate.updatedAt;
    return [
      {
        role: "assistant",
        text,
        createdAt: DateTime.toEpochMillis(at),
        runId: candidate.runId,
        sent: true,
        ...(candidate.runId === posted?.runId ? { order: candidate.ordinal } : {}),
      },
    ];
  });
  const said: Array<QuestionMessage<RunId | null>> = [
    ...input.messages
      .filter((m) => m.role !== "system" && m.text.trim().length > 0)
      .map((m) => {
        const order = messageOrder.get(m.id);
        return {
          role: m.role as string,
          text: m.text,
          createdAt: DateTime.toEpochMillis(m.createdAt),
          runId: m.runId,
          ...(m.streaming ? { streaming: true } : {}),
          ...(order === undefined ? {} : { order }),
        };
      }),
    ...sent,
  ].toSorted((a, b) => a.createdAt - b.createdAt || (a.order ?? 0) - (b.order ?? 0));
  const computedPrevAskAt = previousAskAt({
    askedAt,
    askedRunId,
    openRequestId: input.openRequestId,
    requestItems: input.requestItems.flatMap((candidate) =>
      candidate.type === "user_input_request"
        ? [
            {
              requestId: candidate.requestId,
              runId: candidate.runId,
              at: DateTime.toEpochMillis(
                candidate.startedAt ?? candidate.completedAt ?? candidate.updatedAt,
              ),
            },
          ]
        : [],
    ),
    runtimeRequests: input.runtimeRequests.map((candidate) => ({
      id: candidate.id,
      createdAt: DateTime.toEpochMillis(candidate.createdAt),
    })),
    toolItems: input.dynamicTools.flatMap((candidate) =>
      candidate.type === "dynamic_tool"
        ? [
            {
              runId: candidate.runId,
              status: candidate.status,
              toolName: candidate.toolName,
              output: candidate.output,
              at: DateTime.toEpochMillis(
                candidate.completedAt ?? candidate.startedAt ?? candidate.updatedAt,
              ),
            },
          ]
        : [],
    ),
  });
  const prevAskAt =
    input.minPrevAskAt !== undefined && input.minPrevAskAt < askedAt
      ? computedPrevAskAt === undefined
        ? input.minPrevAskAt
        : Math.max(computedPrevAskAt, input.minPrevAskAt)
      : computedPrevAskAt;
  const errorsByRun = errorTextsByRun(input.errorItems);
  const askedErrors = errorsByRun.get(askedRunId);
  const askedBrief = (allowPreAskFallback: boolean) =>
    callUnanswered
      ? undefined
      : questionBrief({
          said,
          askedAt,
          askedRunId,
          allowPreAskFallback,
          ...(posted === undefined ? {} : { askedOrder: posted.ordinal }),
          ...(prevAskAt === undefined ? {} : { prevAskAt }),
          ...(askedErrors === undefined ? {} : { errorTexts: askedErrors }),
        });
  const readinessFor = (brief: QuestionBrief<RunId | null> | undefined): BriefStatus => {
    if (brief === undefined) return "interrupted";
    if (
      input.questions !== undefined &&
      isUiCard(input.questions) &&
      !hasUiMedia(brief.text, input.questions)
    ) {
      return "interrupted";
    }
    return "ready";
  };

  // Non-message-mode (live blocking) cards carry their brief from before the tool call.
  if (input.responseMode !== undefined && input.responseMode !== "message") {
    return { said, brief: askedBrief(true), briefStatus: "ready" };
  }

  const postAskBrief = askedBrief(false);

  const { eligibleRuns, splitAdopted, pendingProviderWake } =
    input.runs === undefined
      ? { eligibleRuns: [], splitAdopted: false, pendingProviderWake: false }
      : resolveBriefContinuationRuns({
          runs: input.runs,
          askedRunId: input.askedRunId,
          openRequestId: input.openRequestId,
          askedAt: input.askedAt,
          requestItems: input.requestItems,
          runtimeRequests: input.runtimeRequests,
          dynamicTools: input.dynamicTools,
          messages: input.messages,
          askedRunHasPostAskBrief: askedRunId !== null && postAskBrief !== undefined,
        });

  if (eligibleRuns.length === 0) {
    const brief = askedBrief(true);
    return { said, brief, briefStatus: readinessFor(brief) };
  }

  const activeEligible = eligibleRuns.some((r) => ACTIVE_RUN_STATUSES.has(r.status));
  const cutAfterItsReply = (run: OrchestrationV2Run) =>
    endedBeforeCut(run, input.cutRunItems ?? []);

  // Prefer the newest completed continuation that delivered a ready brief; never let a non-ready
  // continuation demote an earlier ready brief (an earlier continuation or askedRun).
  let fallbackContinuationBrief: QuestionBrief<RunId | null> | undefined;
  for (let i = eligibleRuns.length - 1; i >= 1; i--) {
    const continuation = eligibleRuns[i]!;
    if (continuation.status !== "completed" && !cutAfterItsReply(continuation)) continue;
    const continuationErrors = errorsByRun.get(continuation.id);
    const resumedBrief = questionBrief({
      said,
      askedAt: input.askedAt,
      askedRunId: continuation.id,
      allowPreAskFallback: false,
      ...(continuationErrors === undefined ? {} : { errorTexts: continuationErrors }),
    });
    if (resumedBrief === undefined) continue;
    if (readinessFor(resumedBrief) === "ready") {
      return {
        said,
        brief: resumedBrief,
        briefStatus: activeEligible ? "pending" : "ready",
      };
    }
    if (fallbackContinuationBrief === undefined) {
      fallbackContinuationBrief = resumedBrief;
    }
  }

  const askedRun = eligibleRuns[0]!;
  if (activeEligible || pendingProviderWake) {
    // While the asking turn, its continuation, or a buffered wake after an empty ask is still
    // running, never surface stale pre-ask notes.
    return { said, brief: fallbackContinuationBrief ?? postAskBrief, briefStatus: "pending" };
  }

  if (askedRun.status === "completed" && !splitAdopted) {
    const brief = askedBrief(true);
    if (readinessFor(brief) === "ready") {
      return { said, brief, briefStatus: "ready" };
    }
    return {
      said,
      brief: fallbackContinuationBrief ?? brief,
      briefStatus: "interrupted",
    };
  }

  if (!splitAdopted && cutAfterItsReply(askedRun) && readinessFor(postAskBrief) === "ready") {
    return { said, brief: postAskBrief, briefStatus: "ready" };
  }

  // Ended in usage_limit, network error, cancellation, restart, or a split continuation without a
  // completed brief: never attach pre-ask progress notes or error messages as the brief.
  return {
    said,
    brief: fallbackContinuationBrief ?? postAskBrief,
    briefStatus: "interrupted",
  };
};
