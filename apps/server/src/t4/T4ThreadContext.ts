/**
 * t4 fork (AI-172): what the user typed in a thread, their card answers and what is open, for
 * t4's hooks (`defaults/lib/t4-rules-hook`): re-added after a compaction, and checked before a
 * card goes up so a settled question isn't asked again.
 */

import type { OrchestrationV2TurnItem } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

import { sharedKeywords } from "./T4Spawn.ts";

/** The fields of a turn item this reads; `OrchestrationV2TurnItem` fits it. */
export interface ContextItem {
  readonly type: string;
  readonly status?: string;
  readonly ordinal?: number;
  readonly startedAt?: unknown;
  readonly completedAt?: unknown;
  readonly updatedAt?: unknown;
  readonly createdBy?: string;
  readonly messageId?: string;
  readonly text?: string;
  readonly questions?: ReadonlyArray<{
    readonly id: string;
    readonly header?: string;
    readonly question?: string;
    readonly options?: ReadonlyArray<{ readonly label: string }>;
  }>;
  readonly questionAnswer?: { readonly answers?: Readonly<Record<string, unknown>> };
}

export interface ThreadContext {
  readonly notes: ReadonlyArray<{ readonly at: string; readonly text: string }>;
  readonly answers: ReadonlyArray<{
    readonly at: string;
    readonly header: string;
    readonly question: string;
    readonly options: ReadonlyArray<string>;
    readonly answer: string;
  }>;
  readonly open: ReadonlyArray<{ readonly header: string; readonly question: string }>;
}

/** Messages the user did not type: agents, t4's notices, wakes, schedules. */
const NOT_USER =
  /^\s*(\[T3 Code: |\(From t4|HANDOFF|WAKE\b|Message from (thread|the release)|\(Thread tools|T3 Code restarted|Continue where you left off|You were stopped before|\[t4|t4 role trigger|Scheduled|Automation|Your scheduled wake|Your last turn failed|You are the standing role)/i;
const LAUNCH = /^(Own [A-Z]+-\d+ end to end:|Meeting to act on for )/;
const CONTEXT_MARK = "Context from the user, on top of the issue:";

const clip = (text: string, max: number) =>
  text.length <= max ? text : `${text.slice(0, max - 1)}…`;

const iso = (value: unknown): string => {
  if (value === null || value === undefined) return "";
  if (typeof value === "string") return value;
  const millis = (value as { epochMilliseconds?: number }).epochMilliseconds;
  return typeof millis === "number" ? DateTime.formatIso(DateTime.makeUnsafe(millis)) : "";
};

/** The part of a projected turn item this reads, or undefined for the kinds it skips. */
export const contextItemOf = (item: OrchestrationV2TurnItem): ContextItem | undefined => {
  if (item.type === "user_message") {
    return {
      type: item.type,
      ordinal: item.ordinal,
      startedAt: item.startedAt,
      updatedAt: item.updatedAt,
      createdBy: item.createdBy,
      messageId: item.messageId,
      text: item.text,
    };
  }
  if (item.type === "user_input_request") {
    return {
      type: item.type,
      ordinal: item.ordinal,
      status: item.status,
      completedAt: item.completedAt,
      updatedAt: item.updatedAt,
      questions: item.questions,
      ...(item.questionAnswer === undefined ? {} : { questionAnswer: item.questionAnswer }),
    };
  }
  return undefined;
};

/** The user's own words in a message, or undefined when someone else wrote it. */
export const userWords = (item: ContextItem): string | undefined => {
  if (item.type !== "user_message" || item.createdBy !== "user") return undefined;
  const id = item.messageId ?? "";
  // A card answer is in its question's item; a schedule or resume is t4's.
  if (/^(async-answer:|scheduled-task|limit-resume)/.test(id)) return undefined;
  let text = (item.text ?? "").trim();
  if (text.length === 0 || NOT_USER.test(text)) return undefined;
  if (LAUNCH.test(text)) {
    const at = text.indexOf(CONTEXT_MARK);
    if (at < 0) return undefined;
    text = text.slice(at + CONTEXT_MARK.length).trim();
  }
  return text.length === 0 ? undefined : text;
};

const answerText = (value: unknown): string => {
  if (value === null || value === undefined) return "";
  if (typeof value === "string") return value;
  if (Array.isArray(value)) return value.map(answerText).join("\n");
  if (typeof value === "object") {
    const answers = (value as { answers?: unknown }).answers;
    if (answers !== undefined) return answerText(answers);
  }
  return String(value);
};

export const buildThreadContext = (
  items: ReadonlyArray<ContextItem>,
  limits: { readonly notes?: number; readonly answers?: number } = {},
): ThreadContext => {
  const sorted = items.toSorted((a, b) => (a.ordinal ?? 0) - (b.ordinal ?? 0));
  const notes: Array<ThreadContext["notes"][number]> = [];
  const answers: Array<ThreadContext["answers"][number]> = [];
  const open: Array<ThreadContext["open"][number]> = [];
  for (const item of sorted) {
    if (item.type === "user_message") {
      const text = userWords(item);
      if (text !== undefined) {
        notes.push({ at: iso(item.startedAt ?? item.updatedAt), text: clip(text, 1500) });
      }
      continue;
    }
    if (item.type !== "user_input_request") continue;
    const questions = item.questions ?? [];
    if (item.status === "pending" || item.status === "running" || item.status === "waiting") {
      for (const q of questions) {
        open.push({ header: q.header ?? "", question: clip(q.question ?? "", 400) });
      }
      continue;
    }
    if (item.status !== "completed") continue;
    const given = item.questionAnswer?.answers ?? {};
    for (const q of questions) {
      const answer = answerText(given[q.id] ?? given[q.question ?? ""]).trim();
      if (answer.length === 0) continue;
      answers.push({
        at: iso(item.completedAt ?? item.updatedAt),
        header: q.header ?? "",
        question: clip(q.question ?? "", 400),
        options: (q.options ?? []).map((o) => o.label),
        answer: clip(answer, 1500),
      });
    }
  }
  return {
    notes: notes.slice(-(limits.notes ?? 40)),
    answers: answers.slice(-(limits.answers ?? 60)),
    open,
  };
};

/** Words two scheduled runs share without being the same work. */
const ROUTINE = /\b(daily|weekly|triage|check-?in|digest)\b/gi;

/** The thread a launch family grows from: follow who launched whom to the top. */
const rootOf = (id: string, parents: ReadonlyMap<string, string>): string => {
  let at = id;
  for (let hops = 0; hops < 20; hops++) {
    const up = parents.get(at);
    if (up === undefined) return at;
    at = up;
  }
  return at;
};

/**
 * Open threads that look like the same work as `me`: titles sharing distinctive words, outside
 * `me`'s own launch family (a PM and the threads it launched already coordinate). At most three.
 */
export const relatedThreads = <T extends { readonly id: string; readonly title: string }>(input: {
  readonly me: T;
  readonly threads: ReadonlyArray<T>;
  readonly parents: ReadonlyMap<string, string>;
}): ReadonlyArray<{ readonly thread: T; readonly shared: ReadonlyArray<string> }> => {
  const family = rootOf(input.me.id, input.parents);
  const mine = input.me.title.replace(ROUTINE, " ");
  return input.threads
    .filter((t) => t.id !== input.me.id && rootOf(t.id, input.parents) !== family)
    .flatMap((thread) => {
      const shared = sharedKeywords(mine, thread.title.replace(ROUTINE, " "));
      return shared.length === 0 ? [] : [{ thread, shared }];
    })
    .toSorted((a, b) => b.shared.length - a.shared.length)
    .slice(0, 3);
};
