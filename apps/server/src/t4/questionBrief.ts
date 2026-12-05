/**
 * t4 fork (AI-116, AI-154, AI-215): an open question's brief. Only the trailing pre-ask
 * `send_to_user` burst (after any earlier ask attempt or ordinary message, within `gapMs`)
 * and post-ask `send_to_user` calls up to `main` are attached to `main`.
 */
export const PRE_ASK_SEND_GAP_MS = 2 * 60_000;

const QUESTION_TOOL_RE = /^(?:AskUserQuestion|ask_question)$|(?:^|[:._-])request_user_input_async$/;
const QUESTION_POSTED_MARKER = "Your question is posted to the user";

const hasQuestionPostedNote = (output: unknown): boolean => {
  if (typeof output === "string") return output.includes(QUESTION_POSTED_MARKER);
  if (output === undefined || output === null) return false;
  try {
    return JSON.stringify(output)?.includes(QUESTION_POSTED_MARKER) ?? false;
  } catch {
    return false;
  }
};

export interface QuestionMessage<RunId = string> {
  readonly role: string;
  readonly text: string;
  readonly createdAt: number;
  readonly runId: RunId | null;
  /** Posted with `send_to_user`. */
  readonly sent?: boolean;
}

export interface QuestionBrief<RunId = string> extends QuestionMessage<RunId> {
  /** The messages joined into the brief, in order, when there are several. */
  readonly parts?: ReadonlyArray<QuestionMessage<RunId>>;
}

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
  readonly askedRunId: RunId | null;
  readonly prevAskAt?: number;
  readonly preAskGapMs?: number;
}): QuestionBrief<RunId> | undefined => {
  const ownRun = input.said
    .filter((m) => m.role === "assistant" && m.runId === input.askedRunId)
    .toSorted((a, b) => a.createdAt - b.createdAt);
  const pick = (candidates: ReadonlyArray<QuestionMessage<RunId>>) =>
    candidates.find((m) => m.createdAt >= input.askedAt) ??
    candidates.filter((m) => m.createdAt < input.askedAt).at(-1);
  const main = pick(ownRun.filter((m) => m.sent !== true)) ?? pick(ownRun);
  if (main === undefined) return undefined;

  const gapMs = input.preAskGapMs ?? PRE_ASK_SEND_GAP_MS;
  let cutoff =
    input.prevAskAt !== undefined && input.prevAskAt < input.askedAt
      ? input.prevAskAt
      : Number.NEGATIVE_INFINITY;
  for (const m of ownRun) {
    if (m.sent !== true && m.createdAt < input.askedAt && m.createdAt > cutoff) {
      cutoff = m.createdAt;
    }
  }

  const preAskSent: Array<QuestionMessage<RunId>> = [];
  let anchor = input.askedAt;
  for (let i = ownRun.length - 1; i >= 0; i--) {
    const m = ownRun[i]!;
    if (m.sent !== true || m.createdAt >= input.askedAt) continue;
    if (m.createdAt <= cutoff) break;
    if (anchor - m.createdAt > gapMs) break;
    anchor = m.createdAt;
    if (m !== main) preAskSent.push(m);
  }

  const maxPostAskAt = Math.max(input.askedAt, main.createdAt);
  const postAskSent = ownRun.filter(
    (m) =>
      m.sent === true && m !== main && m.createdAt >= input.askedAt && m.createdAt <= maxPostAskAt,
  );
  if (preAskSent.length === 0 && postAskSent.length === 0) return main;
  const parts = [...preAskSent.toReversed(), ...postAskSent, main].toSorted(
    (a, b) => a.createdAt - b.createdAt,
  );
  return {
    role: "assistant",
    text: parts.map((m) => m.text.trim()).join("\n\n"),
    createdAt: main.createdAt,
    runId: main.runId,
    parts,
  };
};
