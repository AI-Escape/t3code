// oxlint-disable effecttsgo/node-builtin-import -- reads and deletes per-check T4_WATCH_EVENTS_FILE temp files.
/**
 * t4 fork (AI-143, AI-166, AI-177, AI-655): run a thread's check on an interval (or immediately on
 * matching stream events) and post the reply; a `follow` watch posts every new find until its
 * deadline. A wait never ends by itself: past its deadline it is overdue on the comms role's daily
 * card and wakes no one. Watches live in t4_meta.
 */
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { type OrchestrationV2ThreadShell, ThreadId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as Project from "../project/ProjectService.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4ReplyStreams from "./T4ReplyStreams.ts";
import * as T4Store from "./T4Store.ts";
import { isTransientNetworkError } from "./transientNetwork.ts";
// t4 fork (AI-770): never execute local reply watch commands inside a remote Session Box worktreePath.
import * as T4SessionBoxManager from "./remote/T4SessionBoxManager.ts";

const META_KEY = "reply-watches";
const MAX_PER_THREAD = 5;
/** A check that fails this many times in a row ends the watch with a note. */
const MAX_FAILURES = 5;
const OUTPUT_CAP = 8_000;
export const MIN_EVERY_MS = 60_000;
export const MAX_EVERY_MS = 60 * 60_000;
export const MAX_DEADLINE_MS = 14 * 86_400_000;
/** Past its deadline (or failing), a wait is checked this often - it stays open until answered. */
const OVERDUE_EVERY_MS = 5 * 60_000;
const FAILING_EVERY_MS = 30 * 60_000;
/** AI-465: transient network/DNS errors back off quietly so WAN outages do not wake idle waits. */
const TRANSIENT_BACKOFF_AFTER = 3;
const TRANSIENT_EVERY_MS = 15 * 60_000;
const TRANSIENT_NOTIFY_AFTER_MS = 3 * 3600_000;
/** A bump makes the wait due again a day later. */
const BUMP_DUE_MS = 86_400_000;
/** AI-655: event-stream check limits and fallback stagger. */
const MAX_WATCH_EVENTS = 50;
const EVENT_CHECK_CONCURRENCY = 3;
const EVENT_COALESCE_MS = 500;
const FALLBACK_STAGGER_MS = 60_000;
/** AI-837: an undelivered message is sent again after 30 s, 1 min, ... up to every 5 minutes. */
const REDELIVER_STEP_MS = 30_000;
const REDELIVER_MAX_MS = 5 * 60_000;
/** Each delivery can wait minutes for its thread's Session Box to wake. */
const DELIVERY_CONCURRENCY = 5;

type CheckTrigger = "poll" | "event" | "deadline" | "reset" | "startup";

/** A short id from what identifies a watch (thread, who, start); stable across restarts. */
const watchId = (w: Pick<Watch, "threadId" | "who" | "since">) => {
  let h = 5381;
  for (const ch of `${w.threadId}\u0000${w.who.trim().toLowerCase()}\u0000${w.since}`)
    h = ((h * 33) ^ ch.charCodeAt(0)) >>> 0;
  return `w${h.toString(36)}`;
};

/** Deterministic offset in [0, 60_000] ms so disconnect fallback does not thundering-herd. */
export const fallbackOffsetMs = (id: string): number => {
  let h = 5381;
  for (let i = 0; i < id.length; i++) h = ((h * 33) ^ id.charCodeAt(i)) >>> 0;
  return h % (FALLBACK_STAGGER_MS + 1);
};

/** An answer that is found but not delivered yet is not waited for any more. */
export const isOverdue = (w: Watch, nowMs: number) =>
  w.follow !== true && w.pending?.reply !== true && nowMs >= w.deadline;

export const isBundled = (w: Watch, nowMs: number) =>
  w.bundledAt !== undefined && nowMs < w.deadline;

/** Normalized single-person grouping key for bundling waits (AI-695); null for multi-person/empty. */
export const personGroupKey = (who: string): string | null => {
  const trimmed = who.trim();
  if (trimmed.length === 0) return null;
  if (/\b(?:and|or)\b|[&/]/i.test(trimmed)) return null;
  const emails = trimmed.match(/[a-z0-9._%+-]+(?:'[a-z0-9._%+-]+)*@[a-z0-9.-]+\.[a-z]{2,}/gi);
  if (emails !== null) {
    const unique = [...new Set(emails.map((email) => email.toLowerCase()))];
    return unique.length === 1 ? unique[0]! : null;
  }
  let stripped = trimmed;
  while (/\([^()]*\)/.test(stripped)) {
    stripped = stripped.replaceAll(/\([^()]*\)/g, " ");
  }
  stripped = stripped.replaceAll(/\s+/g, " ").trim();
  if (stripped.length === 0) return null;
  const head = stripped.split(/\s+(?:at|from)\s+|\s*[—–]\s*|\s+-\s+|\s*:\s*/i)[0] ?? "";
  const normalized = head.replaceAll(/\s+/g, " ").trim().toLowerCase();
  return normalized.length > 0 ? normalized : null;
};

/** How long after its last check a watch is due again. */
const checkEvery = (w: Watch, nowMs: number) =>
  w.failures >= MAX_FAILURES
    ? Math.max(w.everyMs, FAILING_EVERY_MS)
    : (w.transientFailures ?? 0) >= TRANSIENT_BACKOFF_AFTER
      ? Math.max(w.everyMs, TRANSIENT_EVERY_MS)
      : isOverdue(w, nowMs)
        ? Math.max(w.everyMs, OVERDUE_EVERY_MS)
        : w.everyMs;

export type WaitAction = "bump" | "bundled" | "go_ahead" | "info" | "drop";

const WatchEvent = Schema.Struct({
  kind: Schema.String,
  key: Schema.String,
});
type WatchEvent = typeof WatchEvent.Type;

/**
 * AI-837: what the wait still owes its thread, saved before it is delivered and cleared once T3
 * accepted it: a delivery wakes the Session Box first, which can fail or take minutes. No check
 * runs meanwhile.
 */
const Pending = Schema.Struct({
  /** Names this message in its delivery key, so sending it again never posts it twice. */
  key: Schema.String,
  text: Schema.String,
  /** Carries somebody's words, not only a note from t4. */
  reply: Schema.Boolean,
  /** The wait is over once this is delivered. */
  ends: Schema.Boolean,
  /** A followed conversation's next `cursor`. */
  cursor: Schema.optional(Schema.Number),
  tries: Schema.Number,
  triedAt: Schema.Number,
  error: Schema.NullOr(Schema.String),
});
type Pending = typeof Pending.Type;

const Watch = Schema.Struct({
  threadId: Schema.String,
  who: Schema.String,
  about: Schema.NullOr(Schema.String),
  check: Schema.String,
  /** How the check reaches them, for the dashboard ("email", "usa-rs chat", ...). */
  via: Schema.NullOr(Schema.String),
  cwd: Schema.NullOr(Schema.String),
  since: Schema.Number,
  deadline: Schema.Number,
  everyMs: Schema.Number,
  lastCheck: Schema.Number,
  failures: Schema.Number,
  lastError: Schema.NullOr(Schema.String),
  /** AI-166: keep watching after a reply. Absent on watches stored before it. */
  follow: Schema.optional(Schema.Boolean),
  /** What the next check sees as `T4_WATCH_SINCE` (ms); `since` until something is found. */
  cursor: Schema.optional(Schema.Number),
  /** Messages a follow watch has posted. */
  posted: Schema.optional(Schema.Number),
  /** AI-177: a stable id for the daily card and `resolve`; filled in on load for older watches. */
  id: Schema.optional(Schema.String),
  /** How many times the user had them asked again, and when last. */
  bumps: Schema.optional(Schema.Number),
  lastBumpAt: Schema.optional(Schema.Number),
  /** AI-695: when this wait was last included in a bundled list without waking its thread. */
  bundledAt: Schema.optional(Schema.Number),
  /** The thread has been told its check keeps failing (once per failing streak). */
  failNotified: Schema.optional(Schema.Boolean),
  /** AI-465: consecutive transient network/DNS failures and when the streak started. */
  transientFailures: Schema.optional(Schema.Number),
  transientSince: Schema.optional(Schema.NullOr(Schema.Number)),
  /** AI-655: stream event keys declared by the check via T4_WATCH_EVENTS_FILE. */
  events: Schema.optional(Schema.Array(WatchEvent)),
  /** Hybrid mode: true keeps timer polling active alongside instant event wakes. */
  eventsPoll: Schema.optional(Schema.Boolean),
  /** Persisted pending check from an arrived event or reset (survives T3 restarts). */
  pendingEventCheck: Schema.optional(Schema.Boolean),
  /** Timestamp when the one-time deadline check ran on an event-driven non-follow watch. */
  deadlineCheckedAt: Schema.optional(Schema.Number),
  /** Disambiguates same-millisecond watch replacements during concurrent in-flight checks. */
  rev: Schema.optional(Schema.Number),
  pending: Schema.optional(Pending),
});
export type Watch = typeof Watch.Type;
type WatchWithId = Watch & { readonly id: string };
const decodeStored = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Array(Schema.Unknown)),
);
const decodeWatch = Schema.decodeUnknownOption(Watch);
const encodeWatches = Schema.encodeEffect(Schema.fromJsonString(Schema.Array(Watch)));

export class T4ReplyWatchError extends Schema.TaggedError<T4ReplyWatchError>()(
  "T4ReplyWatchError",
  {
    message: Schema.String,
    notFound: Schema.optional(Schema.Boolean),
  },
) {}

const PACIFIC = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/Los_Angeles",
  weekday: "short",
  hour: "numeric",
  minute: "2-digit",
});
/** "Mon 2:40 PM PT" - the user reads these notes, and the user reads Pacific (AI-142). */
export const pacific = (ms: number) => `${PACIFIC.format(ms)} PT`;

/** "90s", "5m", "1h", "2d" (or a bare number of minutes) to milliseconds. */
export const parseDuration = (text: string): number | null => {
  const m = /^\s*(\d+(?:\.\d+)?)\s*(s|m|min|h|d|w)?\s*$/i.exec(text);
  if (m === null) return null;
  const n = Number(m[1]);
  const unit = (m[2] ?? "m").toLowerCase();
  const scale =
    unit === "s"
      ? 1_000
      : unit === "h"
        ? 3_600_000
        : unit === "d"
          ? 86_400_000
          : unit === "w"
            ? 604_800_000
            : 60_000;
  return Math.round(n * scale);
};

/** One check a minute while the wait is short (staff answer within the hour), five after. */
export const defaultEvery = (deadlineMs: number) =>
  deadlineMs <= 3 * 3_600_000 ? MIN_EVERY_MS : 5 * MIN_EVERY_MS;

export interface EmailWatchTarget {
  readonly thread: string | null;
  readonly from: ReadonlyArray<string>;
}

/** Minimal POSIX shell tokenizer for reading `email replies` flags back out of a saved watch. */
const shellTokens = (command: string): Array<string> => {
  const tokens: Array<string> = [];
  let current = "";
  let inToken = false;
  let quote: "'" | '"' | null = null;
  for (let i = 0; i < command.length; i++) {
    const ch = command[i]!;
    if (quote === "'") {
      if (ch === "'") quote = null;
      else current += ch;
      continue;
    }
    if (quote === '"') {
      if (ch === '"') quote = null;
      else if (ch === "\\" && i + 1 < command.length) {
        const next = command[i + 1]!;
        if (next === '"' || next === "\\" || next === "$" || next === "`") {
          current += next;
          i++;
        } else {
          current += ch;
        }
      } else {
        current += ch;
      }
      continue;
    }
    if (ch === "'" || ch === '"') {
      quote = ch;
      inToken = true;
      continue;
    }
    if (ch === "\\" && i + 1 < command.length) {
      current += command[i + 1]!;
      inToken = true;
      i++;
      continue;
    }
    if (/\s/.test(ch)) {
      if (inToken) {
        tokens.push(current);
        current = "";
        inToken = false;
      }
      continue;
    }
    current += ch;
    inToken = true;
  }
  if (inToken) tokens.push(current);
  return tokens;
};

/**
 * AI-429: extract the watched email thread message id and/or sender addresses from a reply watch's
 * `email replies` check command so the dashboard can attribute active watches to inbox rows.
 */
export const parseEmailWatchTarget = (w: Pick<Watch, "via" | "check">): EmailWatchTarget | null => {
  const check = w.check.trim();
  if (w.via !== "email" && !/\bemail\s+replies\b/.test(check)) return null;
  const tokens = shellTokens(check);
  let start = 0;
  for (let i = 0; i + 1 < tokens.length; i++) {
    if (tokens[i] === "email" && tokens[i + 1] === "replies") {
      start = i + 2;
      break;
    }
  }
  if (start === 0 && w.via !== "email") return null;
  let thread: string | null = null;
  const fromSet = new Set<string>();
  const addFrom = (raw: string) => {
    for (const part of raw.split(",")) {
      const addr = part.trim().toLowerCase();
      if (addr.includes("@")) fromSet.add(addr);
    }
  };
  for (let i = start; i < tokens.length; i++) {
    const tok = tokens[i]!;
    if (tok === "--thread" && i + 1 < tokens.length) {
      const val = tokens[++i]!.trim();
      if (val) thread = val;
    } else if (tok.startsWith("--thread=")) {
      const val = tok.slice("--thread=".length).trim();
      if (val) thread = val;
    } else if (tok === "--from" && i + 1 < tokens.length) {
      addFrom(tokens[++i]!);
    } else if (tok.startsWith("--from=")) {
      addFrom(tok.slice("--from=".length));
    }
  }
  const from = [...fromSet];
  return thread !== null || from.length > 0 ? { thread, from } : null;
};

const clip = (text: string, cap: number) =>
  text.length > cap ? `${text.slice(0, cap)}\n[cut at ${cap.toLocaleString()} characters]` : text;

const label = (w: Watch) => `${w.who}${w.about ? ` (${w.about})` : ""}`;

const replyMessage = (w: Watch, output: string) =>
  [
    `REPLY from ${label(w)} - your wait_for_reply check found it:`,
    "",
    clip(output.trim(), OUTPUT_CAP),
    "",
    "The watch has ended. Act on the reply now; to wait for another answer, call wait_for_reply again.",
  ].join("\n");

/** What the thread hears when the user decides on its wait (AI-177, AI-695). */
const resolveMessage = (
  w: Watch,
  action: Exclude<WaitAction, "bundled">,
  note: string | null,
  source: "user" | "reply" = "user",
) => {
  const what = label(w);
  const cleanNote = note?.trim() || null;
  const said = cleanNote ? ` The user's words: ${cleanNote}` : "";
  switch (action) {
    case "bump":
      return `The user wants ${what} asked again.${said} Send them one short follow-up where you asked before (an email goes as a draft the user sends), then end your turn in one line. Your wait stays open: t4 still wakes you when they reply.`;
    case "go_ahead":
      return `The user says go ahead without ${what}'s answer.${said} Your wait on them has ended. Carry on with your best judgement; a plan card only if the plan itself changes.`;
    case "info":
      if (source === "reply") {
        return `REPLY from ${what} (routed from a combined reply): ${cleanNote || "(no details given)"} Your wait has ended - act on it. If you still need another answer, call wait_for_reply again.`;
      }
      return `New information on your wait on ${what}, from the user:${said || " (no details given)"} Your wait has ended - act on it. If you still need their answer, call wait_for_reply again.`;
    case "drop":
      return `The user dropped your wait on ${what}.${said} Stop waiting on them; if the work can't go on without it, say so in your reply and settle or hand back as your work allows.`;
  }
};

const followMessage = (w: Watch, output: string, ended: string | null) =>
  [
    `NEW in ${label(w)} - the conversation you follow (wait_for_reply, follow):`,
    "",
    clip(output.trim(), OUTPUT_CAP),
    "",
    ended ??
      `You keep following it until ${pacific(w.deadline)}; nothing to call. Act on this if it needs you, then end your turn. When the conversation no longer needs you, stop with wait_for_reply \`cancel: true\`.`,
  ].join("\n");

const followEndMessage = (w: Watch) =>
  [
    `Stopped following ${label(w)}: its deadline, ${pacific(w.deadline)}, has passed (${w.posted ?? 0} new message${w.posted === 1 ? "" : "s"} since ${pacific(w.since)}).`,
    `Check: \`${w.check}\``,
    "To keep following, call wait_for_reply with `follow: true` again.",
  ].join("\n");

/** What is wrong with a wait, for the lists that show it: its check, or an undelivered answer. */
export const problemOf = (w: Watch): string | null =>
  w.pending !== undefined && w.pending.tries > 0
    ? `${w.pending.reply ? "their message was found" : "a note about this wait is ready"} but could not be delivered yet (tried ${w.pending.tries} times, t4 keeps trying): ${w.pending.error ?? "no reason given"}`
    : w.failures > 0
      ? w.lastError
      : null;

const redeliverDue = (pending: Pending, nowMs: number) =>
  nowMs - pending.triedAt >= Math.min(pending.tries * REDELIVER_STEP_MS, REDELIVER_MAX_MS);

const failingMessage = (w: Watch) =>
  [
    `The wait_for_reply check for ${label(w)} failed ${MAX_FAILURES} times in a row. t4 keeps the wait open and retries every 30 minutes, but a broken check never sees their reply.`,
    `Check: \`${w.check}\``,
    `Last error: ${clip(w.lastError ?? "(no output)", 600)}`,
    "Fix the command (run it yourself first) and call wait_for_reply again with the same `who` - that replaces this watch.",
  ].join("\n");

type ParsedEventsSpec =
  | { readonly status: "absent" }
  | { readonly status: "clear" }
  | { readonly status: "invalid"; readonly reason: string }
  | {
      readonly status: "events";
      readonly events: ReadonlyArray<WatchEvent>;
      readonly poll: boolean;
    };

const parseWatchEventsFile = (filePath: string): ParsedEventsSpec => {
  let raw: string;
  try {
    raw = NodeFS.readFileSync(filePath, "utf8");
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === "ENOENT") return { status: "absent" };
    return { status: "invalid", reason: String(err) };
  }
  if (raw.trim().length === 0) return { status: "clear" };

  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return { status: "invalid", reason: "malformed JSON" };
  }

  let rawEvents: ReadonlyArray<unknown>;
  let poll = false;
  if (Array.isArray(parsed)) {
    rawEvents = parsed;
  } else if (typeof parsed === "object" && parsed !== null) {
    const obj = parsed as Record<string, unknown>;
    if (!Array.isArray(obj.events)) {
      return { status: "invalid", reason: "object missing events array" };
    }
    rawEvents = obj.events;
    poll = Boolean(obj.poll);
  } else {
    return { status: "invalid", reason: "expected array or object" };
  }

  const seen = new Set<string>();
  const events: Array<WatchEvent> = [];
  for (const item of rawEvents) {
    if (typeof item !== "object" || item === null) continue;
    const rec = item as Record<string, unknown>;
    const kind = typeof rec.kind === "string" ? rec.kind.trim() : "";
    const key = typeof rec.key === "string" ? rec.key.trim() : "";
    if (!kind || !key) continue;
    const dedupeKey = `${kind}\u0000${key}`;
    if (seen.has(dedupeKey)) continue;
    seen.add(dedupeKey);
    events.push({ kind, key });
    if (events.length >= MAX_WATCH_EVENTS) break;
  }
  if (events.length === 0) return { status: "clear" };
  return { status: "events", events, poll };
};

const stripOptionalEventFields = (
  w: WatchWithId,
  patch: {
    readonly events: ReadonlyArray<WatchEvent> | undefined;
    readonly eventsPoll: boolean | undefined;
    readonly pendingEventCheck: boolean | undefined;
    readonly deadlineCheckedAt: number | undefined;
  },
): WatchWithId => {
  const { events: _e, eventsPoll: _ep, pendingEventCheck: _p, deadlineCheckedAt: _d, ...rest } = w;
  return {
    ...rest,
    ...(patch.events === undefined ? {} : { events: patch.events }),
    ...(patch.events === undefined || patch.eventsPoll === undefined
      ? {}
      : { eventsPoll: patch.eventsPoll }),
    ...(patch.pendingEventCheck === true ? { pendingEventCheck: true } : {}),
    ...(patch.deadlineCheckedAt === undefined
      ? {}
      : { deadlineCheckedAt: patch.deadlineCheckedAt }),
  };
};

const sameEvents = (
  a: ReadonlyArray<WatchEvent> | undefined,
  b: ReadonlyArray<WatchEvent> | undefined,
): boolean => {
  const al = a?.length ?? 0;
  const bl = b?.length ?? 0;
  if (al !== bl) return false;
  for (let i = 0; i < al; i++) {
    if (a![i]!.kind !== b![i]!.kind || a![i]!.key !== b![i]!.key) return false;
  }
  return true;
};

const noopReplyStreams: T4ReplyStreams.T4ReplyStreamsShape = {
  sync: () => Effect.void,
  setHandlers: () => Effect.void,
  currentSeq: () => 0,
  hasMatchingEventSince: () => false,
  isHealthyForFallback: () => false,
  fallbackSince: () => null,
  recordCheckTriggered: Effect.void,
  status: Effect.succeed([]),
  restart: Effect.succeed({ restarted: false, streams: [] }),
  drain: Effect.void,
};

export interface T4ReplyWatchShape {
  /** Starts (or replaces: same thread and `who`) a watch. */
  readonly watch: (input: {
    readonly threadId: string;
    readonly who: string;
    readonly about: string | null;
    readonly check: string;
    readonly via: string | null;
    readonly cwd: string | null;
    readonly deadlineMs: number;
    readonly everyMs: number;
    readonly follow?: boolean;
  }) => Effect.Effect<{ readonly watch: Watch; readonly replaced: boolean }, T4ReplyWatchError>;
  /**
   * Ends a thread's watches - one by `who`, or all of them. A reply that was already found still
   * reaches the thread: it cannot know about it.
   */
  readonly cancel: (
    threadId: string,
    who: string | null,
  ) => Effect.Effect<ReadonlyArray<Watch>, T4ReplyWatchError>;
  readonly sweep: Effect.Effect<void>;
  /** Fails when the stored list can't be read: that is not "nobody waits". */
  readonly watches: Effect.Effect<ReadonlyArray<WatchWithId>, T4ReplyWatchError>;
  /**
   * AI-177: the user's decision on a wait, delivered to its thread before the wait changes - a
   * failed delivery leaves the wait as it was, so the decision is never lost.
   */
  readonly resolve: (input: {
    readonly id: string;
    readonly action: WaitAction;
    readonly note: string | null;
    readonly source?: "user" | "reply";
  }) => Effect.Effect<
    {
      readonly watch: WatchWithId;
      readonly delivered: boolean;
      readonly threadClosed: boolean;
    },
    T4ReplyWatchError
  >;
  /** Wait for all active background checks and deliveries to finish committing. */
  readonly drain: Effect.Effect<void>;
}

export class T4ReplyWatch extends Context.Service<T4ReplyWatch, T4ReplyWatchShape>()(
  "t3/t4/T4ReplyWatch",
) {}

const sameWho = (a: string, b: string) => a.trim().toLowerCase() === b.trim().toLowerCase();
const sameWatchIdentity = (a: WatchWithId, b: WatchWithId) =>
  a.id === b.id && a.since === b.since && (a.rev ?? 0) === (b.rev ?? 0);

/** What is left of a wait that ends: a found reply stays until it is delivered. */
const retired = (w: WatchWithId): ReadonlyArray<WatchWithId> =>
  w.pending?.reply === true ? [{ ...w, pending: { ...w.pending, ends: true } }] : [];
/** Only its last message is still to be delivered; nothing is waited for any more. */
export const isOver = (w: Watch) => w.pending?.ends === true;
const openById = (list: ReadonlyArray<WatchWithId>, id: string) =>
  list.find((w) => w.id === id && !isOver(w));

const describeFailure = (error: { readonly message: string; readonly cause?: unknown }) =>
  clip(
    error.cause instanceof Error ? `${error.message}: ${error.cause.message}` : error.message,
    300,
  );

const storeFailed = (what: "read" | "saved") => (cause: unknown) =>
  Effect.logWarning("t4.reply-watch-store-failed", { what, cause }).pipe(
    Effect.andThen(
      Effect.fail(
        new T4ReplyWatchError({
          message: `the list of open waits could not be ${what} just now; nothing changed - try again`,
        }),
      ),
    ),
  );

const make = Effect.gen(function* () {
  const store = yield* T4Store.T4Store;
  const delivery = yield* T4Delivery.T4Delivery;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const processes = yield* ProcessRunner.ProcessRunner;
  const scope = yield* Scope.Scope;
  const streamsOpt = yield* Effect.serviceOption(T4ReplyStreams.T4ReplyStreams);
  const streams = Option.isSome(streamsOpt) ? streamsOpt.value : noopReplyStreams;

  const lock = yield* Semaphore.make(1);
  const eventConcurrency = yield* Semaphore.make(EVENT_CHECK_CONCURRENCY);
  const deliveryConcurrency = yield* Semaphore.make(DELIVERY_CONCURRENCY);

  const inFlight = new Set<string>();
  const delivering = new Set<string>();
  const resolving = new Set<string>();
  // A stream event whose wait could not be marked: the next sweep checks every event-driven wait.
  let missedEvents = false;
  const retriggerWhileInFlight = new Set<string>();
  const pendingScheduled = new Map<string, { trigger: "event" | "reset" }>();
  const bgQueuedCounts = new Map<string, number>();

  const trackBgQueued = (id: string) => {
    bgQueuedCounts.set(id, (bgQueuedCounts.get(id) ?? 0) + 1);
  };
  const releaseBgQueued = (id: string) => {
    const next = (bgQueuedCounts.get(id) ?? 0) - 1;
    if (next <= 0) bgQueuedCounts.delete(id);
    else bgQueuedCounts.set(id, next);
  };
  const hasBgQueued = (id: string) => (bgQueuedCounts.get(id) ?? 0) > 0 || pendingScheduled.has(id);

  let activeBgCount = 0;
  const drainWaiters: Array<Deferred.Deferred<void>> = [];
  const notifyDrainedIfIdle = () => {
    if (activeBgCount === 0 && drainWaiters.length > 0) {
      for (const d of drainWaiters.splice(0, drainWaiters.length)) {
        Deferred.doneUnsafe(d, Exit.void);
      }
    }
  };

  /** One unreadable entry must not cost the others their wait. */
  const decodeList = Effect.fnUntraced(function* (text: string) {
    const rows = Option.getOrElse(decodeStored(text), () => null);
    const list = (rows ?? []).flatMap((row) => Option.toArray(decodeWatch(row)));
    if (rows === null || list.length < rows.length) {
      yield* Effect.logError("t4.reply-watch-unreadable", {
        dropped: rows === null ? "the whole list" : rows.length - list.length,
      });
    }
    return list.map((w): WatchWithId =>
      w.id === undefined ? { ...w, id: watchId(w) } : (w as WatchWithId),
    );
  });
  const load: Effect.Effect<ReadonlyArray<WatchWithId>, T4ReplyWatchError> = Effect.suspend(() =>
    store.meta(META_KEY),
  ).pipe(
    Effect.catch(storeFailed("read")),
    Effect.flatMap((text) => (text === undefined ? Effect.succeed([]) : decodeList(text))),
  );
  const save = (list: ReadonlyArray<Watch>) =>
    encodeWatches(list).pipe(
      Effect.flatMap((text) => store.setMeta(META_KEY, text)),
      Effect.catch(storeFailed("saved")),
    );

  const syncStreams = (list: ReadonlyArray<WatchWithId>) =>
    streams.sync(list.filter((w) => !isOver(w)));

  const watch: T4ReplyWatchShape["watch"] = Effect.fn("t4.T4ReplyWatch.watch")(function* (input) {
    const now = yield* Clock.currentTimeMillis;
    return yield* lock.withPermits(1)(
      Effect.gen(function* () {
        const all = yield* load;
        const mine = all.filter((w) => w.threadId === input.threadId && !isOver(w));
        const existing = mine.find((w) => sameWho(w.who, input.who));
        const revs = all.flatMap((w) =>
          w.threadId === input.threadId && sameWho(w.who, input.who) && w.since === now
            ? [w.rev ?? 0]
            : [],
        );
        const replaced = existing !== undefined;
        if (!replaced && mine.length >= MAX_PER_THREAD) {
          return yield* new T4ReplyWatchError({
            message: `this thread already waits on ${MAX_PER_THREAD} people (${mine.map((w) => w.who).join(", ")}); cancel one first`,
          });
        }
        let next: Watch = {
          threadId: input.threadId,
          who: input.who,
          about: input.about,
          check: input.check,
          via: input.via,
          cwd: input.cwd,
          since: now,
          deadline: now + input.deadlineMs,
          everyMs: input.everyMs,
          // The first check runs at the next sweep.
          lastCheck: 0,
          failures: 0,
          lastError: null,
          ...(input.follow === true ? { follow: true, posted: 0 } : {}),
          ...(revs.length > 0 ? { rev: Math.max(...revs) + 1 } : {}),
        };
        next = { ...next, id: watchId(next) };
        yield* save([
          ...all.flatMap((w) =>
            w.threadId === input.threadId && sameWho(w.who, input.who) ? retired(w) : [w],
          ),
          next,
        ]);
        return { watch: next, replaced };
      }),
    );
  });

  const cancel: T4ReplyWatchShape["cancel"] = Effect.fn("t4.T4ReplyWatch.cancel")(
    function* (threadId, who) {
      const result = yield* lock.withPermits(1)(
        Effect.gen(function* () {
          const all = yield* load;
          const gone = all.filter(
            (w) => w.threadId === threadId && (who === null || sameWho(w.who, who)),
          );
          const remaining = all.flatMap((w) => (gone.includes(w) ? retired(w) : [w]));
          if (gone.length > 0) yield* save(remaining);
          return { gone, remaining };
        }),
      );
      if (result.gone.length > 0) {
        yield* syncStreams(result.remaining);
      }
      return result.gone;
    },
  );

  const runCheck = Effect.fn("T4ReplyWatch.runCheck")(function* (
    w: WatchWithId,
    trigger: CheckTrigger,
  ) {
    const eventsFile = NodePath.join(
      NodeOS.tmpdir(),
      `t4-watch-events-${w.id}-${NodeCrypto.randomBytes(8).toString("hex")}.json`,
    );
    // t4 fork (AI-770): if w.cwd belongs to a remote Session Box, resolve mserv's project
    // workspaceRoot (or omit cwd) so minute-level watch checks never fail or wake the box.
    let effectiveCwd = w.cwd;
    if (effectiveCwd !== null) {
      const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
      if (Option.isSome(boxesOpt)) {
        const remoteBox = yield* boxesOpt.value.getBoxForPath(effectiveCwd);
        if (remoteBox !== null) {
          const projectsOpt = yield* Effect.serviceOption(Project.ProjectService);
          if (Option.isSome(projectsOpt)) {
            const proj = yield* projectsOpt.value
              .getById(remoteBox.projectId as Parameters<typeof projectsOpt.value.getById>[0])
              .pipe(
                Effect.map(Option.getOrUndefined),
                Effect.orElseSucceed(() => undefined),
              );
            effectiveCwd = proj?.workspaceRoot ?? null;
          } else {
            effectiveCwd = null;
          }
        }
      }
    }
    return yield* processes
      .run({
        command: "bash",
        // BASH_ENV (/etc/t4-env.sh) loads the client's keys and t4's helpers.
        args: ["-c", w.check],
        ...(effectiveCwd === null ? {} : { cwd: effectiveCwd }),
        // Added to the server's environment, not in place of it.
        env: {
          T4_WATCH_SINCE: DateTime.formatIso(DateTime.makeUnsafe(w.cursor ?? w.since)),
          T4_WATCH_EVENTS_FILE: eventsFile,
          T4_WATCH_TRIGGER: trigger,
        },
        timeout: "90 seconds",
        timeoutBehavior: "timedOutResult",
      })
      .pipe(
        Effect.flatMap((result) =>
          Effect.gen(function* () {
            if (result.timedOut) {
              return { kind: "failed", error: "the check ran past 90 seconds" } as const;
            }
            if (result.code !== 0) {
              return {
                kind: "failed",
                error: `exit ${result.code}: ${(result.stderr || result.stdout).trim()}`.slice(
                  0,
                  600,
                ),
              } as const;
            }
            const parsedEvents = parseWatchEventsFile(eventsFile);
            if (parsedEvents.status === "invalid") {
              yield* Effect.logWarning("t4.reply-watch-events-invalid", {
                threadId: w.threadId,
                who: w.who,
                reason: parsedEvents.reason,
              });
            }
            const eventsSpec =
              parsedEvents.status === "events"
                ? { events: parsedEvents.events, poll: parsedEvents.poll }
                : null;
            if (result.stdout.trim().length > 0) {
              return { kind: "reply", output: result.stdout, eventsSpec } as const;
            }
            return { kind: "none", eventsSpec } as const;
          }),
        ),
        Effect.catch((cause) => Effect.succeed({ kind: "failed", error: String(cause) } as const)),
        Effect.ensuring(
          // File was never created or already deleted.
          Effect.promise(() => NodeFSP.unlink(eventsFile).catch(() => undefined)),
        ),
      );
  });

  /**
   * Null: gone, archived or settled, so nobody to wake, and a message would reopen a settled
   * thread. A failed read is an error, never "closed".
   */
  const liveTarget = (threadId: string) =>
    threads
      .getThreadShell(ThreadId.make(threadId))
      .pipe(
        Effect.map((target): OrchestrationV2ThreadShell | null =>
          target === null ||
          target.deletedAt !== null ||
          target.archivedAt !== null ||
          target.settledOverride === "settled" ||
          target.settledAt != null
            ? null
            : target,
        ),
      );
  const isClosed = (threadId: string) =>
    liveTarget(threadId).pipe(
      Effect.map((target) => target === null),
      Effect.orElseSucceed(() => false),
    );

  const messageTo = (target: OrchestrationV2ThreadShell, text: string) => ({
    target,
    text,
    force: true,
    // Waits for a running turn to end instead of cutting its command.
    patient: true,
    createdBy: "system" as const,
    creationSource: "server" as const,
  });

  const deliverPending = Effect.fn("t4.T4ReplyWatch.deliverPending")(function* (
    ref: WatchWithId,
  ): Effect.fn.Return<void, T4ReplyWatchError> {
    const w = (yield* load).find((c) => sameWatchIdentity(c, ref));
    const pending = w?.pending;
    if (w === undefined || pending === undefined) return;
    const sent = yield* liveTarget(w.threadId).pipe(
      Effect.flatMap((target) =>
        target === null
          ? Effect.succeed("closed" as const)
          : delivery
              .deliver({
                ...messageTo(target, pending.text),
                idempotencyKey: `reply-watch:${w.id}:${w.rev ?? 0}:${pending.key}`,
              })
              .pipe(Effect.as("delivered" as const)),
      ),
      Effect.result,
    );
    const now = yield* Clock.currentTimeMillis;
    const about = {
      threadId: w.threadId,
      who: w.who,
      reply: pending.reply,
      tries: pending.tries + 1,
    };
    const checkAgain = yield* lock.withPermits(1)(
      Effect.gen(function* () {
        const latest = yield* load;
        const current = latest.find((c) => sameWatchIdentity(c, w));
        // Cancelled or replaced meanwhile; what it still owed was decided there.
        if (current?.pending?.key !== pending.key) return false;
        const replaceWith = (next: ReadonlyArray<WatchWithId>) =>
          save(latest.flatMap((c) => (c === current ? next : [c])));
        if (Result.isFailure(sent)) {
          const error = describeFailure(sent.failure);
          const tries = current.pending.tries + 1;
          const key = T4Delivery.isKeyUsedUp(sent.failure)
            ? `${pending.key}.${tries}`
            : pending.key;
          yield* replaceWith([
            { ...current, pending: { ...current.pending, key, tries, triedAt: now, error } },
          ]);
          yield* Effect.logWarning("t4.reply-watch-not-delivered", {
            ...about,
            error,
            cause: sent.failure,
          });
          return false;
        }
        if (sent.success === "closed" || current.pending.ends) {
          yield* replaceWith([]);
        } else {
          const { pending: _delivered, ...rest } = current;
          yield* replaceWith([
            {
              ...rest,
              ...(pending.cursor === undefined ? {} : { cursor: pending.cursor }),
              ...(pending.reply ? { posted: (current.posted ?? 0) + 1 } : {}),
            },
          ]);
        }
        yield* Effect.logInfo(
          sent.success === "closed" ? "t4.reply-watch-thread-closed" : "t4.reply-watch-delivered",
          { ...about, waitedMinutes: Math.round((now - w.since) / 60_000) },
        );
        return !current.pending.ends && current.pendingEventCheck === true;
      }),
    );
    if (checkAgain) yield* scheduleImmediateFollowUp(w.id);
  });

  /** In the background: waking one thread's Session Box must not hold up the other waits. */
  const startDelivery = (w: WatchWithId): Effect.Effect<void> =>
    Effect.suspend(() => {
      const key = `${w.id}:${w.rev ?? 0}`;
      if (delivering.has(key)) return Effect.void;
      delivering.add(key);
      activeBgCount += 1;
      return deliveryConcurrency
        .withPermits(1)(deliverPending(w))
        .pipe(
          Effect.ignoreCause({ log: true }),
          Effect.ensuring(
            Effect.sync(() => {
              delivering.delete(key);
              activeBgCount -= 1;
              notifyDrainedIfIdle();
            }),
          ),
          Effect.forkIn(scope),
          Effect.asVoid,
        );
    });

  const scheduleImmediateFollowUp = (id: string): Effect.Effect<void> =>
    Effect.sync(() => {
      trackBgQueued(id);
      activeBgCount += 1;
    }).pipe(
      Effect.andThen(
        eventConcurrency
          .withPermits(1)(runSingleWatchById(id, "event", true))
          .pipe(
            Effect.ignoreCause({ log: true }),
            Effect.ensuring(
              Effect.sync(() => {
                releaseBgQueued(id);
                activeBgCount -= 1;
                notifyDrainedIfIdle();
              }),
            ),
            Effect.forkIn(scope),
          ),
      ),
      Effect.asVoid,
    );

  const executeWatchCheck = Effect.fn("t4.T4ReplyWatch.executeWatchCheck")(function* (
    w: WatchWithId,
    trigger: CheckTrigger,
    syncStreamsAfter: boolean,
  ): Effect.fn.Return<boolean> {
    if (inFlight.has(w.id)) return false;
    inFlight.add(w.id);

    let committed = false;
    let needsFollowUp = false;
    let needsStreamSync = false;

    yield* Effect.gen(function* () {
      if (trigger === "event" || trigger === "reset") {
        yield* streams.recordCheckTriggered;
      }
      const startedAt = yield* Clock.currentTimeMillis;
      const startedSeq = streams.currentSeq();
      const result = yield* runCheck(w, trigger);
      const finishedAt = yield* Clock.currentTimeMillis;

      const outcome = yield* lock.withPermits(1)(
        Effect.gen(function* () {
          const latest = yield* load;
          const current = latest.find((c) => sameWatchIdentity(c, w));
          const retriggered = retriggerWhileInFlight.delete(w.id);
          inFlight.delete(w.id);
          committed = true;
          if (current === undefined || current.pending !== undefined) {
            return { kind: "dropped" } as const;
          }

          const owe = (message: Pick<Pending, "text" | "reply" | "ends" | "cursor">): Pending => ({
            key: String(finishedAt),
            tries: 0,
            triedAt: finishedAt,
            error: null,
            ...message,
          });
          const followEnds = current.follow === true && finishedAt >= current.deadline;

          if (result.kind === "reply") {
            const ends = current.follow !== true || followEnds;
            const nextEvents = result.eventsSpec?.events;
            const nextEventsPoll = nextEvents === undefined ? undefined : result.eventsSpec?.poll;
            const missedMidCheck =
              !ends &&
              nextEvents !== undefined &&
              (retriggered || streams.hasMatchingEventSince(startedSeq, nextEvents));
            const next: WatchWithId = {
              ...stripOptionalEventFields(
                {
                  ...current,
                  lastCheck: finishedAt,
                  failures: 0,
                  transientFailures: 0,
                  transientSince: null,
                  lastError: null,
                  failNotified: false,
                },
                {
                  events: nextEvents,
                  eventsPoll: nextEventsPoll,
                  pendingEventCheck: missedMidCheck ? true : undefined,
                  deadlineCheckedAt: current.deadlineCheckedAt,
                },
              ),
              pending: owe({
                text:
                  current.follow === true
                    ? followMessage(
                        current,
                        result.output,
                        followEnds
                          ? followEndMessage({ ...current, posted: (current.posted ?? 0) + 1 })
                          : null,
                      )
                    : replyMessage(current, result.output),
                reply: true,
                ends,
                ...(current.follow === true ? { cursor: startedAt } : {}),
              }),
            };
            const nextList = latest.map((c) => (c === current ? next : c));
            yield* save(nextList);
            needsStreamSync = ends || !sameEvents(current.events, nextEvents);
            return { kind: "updated" as const, watch: next, nextList };
          }

          if (followEnds) {
            const next: WatchWithId = {
              ...current,
              lastCheck: finishedAt,
              pending: owe({ text: followEndMessage(current), reply: false, ends: true }),
            };
            const nextList = latest.map((c) => (c === current ? next : c));
            yield* save(nextList);
            needsStreamSync = (current.events?.length ?? 0) > 0;
            return { kind: "updated" as const, watch: next, nextList };
          }

          if (result.kind === "failed") {
            const transient = isTransientNetworkError(result.error);
            const failures = transient ? current.failures : current.failures + 1;
            const transientFailures = transient ? (current.transientFailures ?? 0) + 1 : 0;
            const transientSince = transient ? (current.transientSince ?? finishedAt) : null;
            let failNotified = current.failNotified ?? false;
            const prolongedTransient =
              transient &&
              transientFailures >= TRANSIENT_BACKOFF_AFTER &&
              transientSince !== null &&
              finishedAt - transientSince >= TRANSIENT_NOTIFY_AFTER_MS;
            const shouldNotify = (failures >= MAX_FAILURES || prolongedTransient) && !failNotified;
            if (shouldNotify) failNotified = true;
            // Preserve prior events/eventsPoll on check failure; clear pendingEventCheck so backoff governs retries.
            const updated = stripOptionalEventFields(
              {
                ...current,
                lastCheck: finishedAt,
                failures,
                transientFailures,
                transientSince,
                lastError: result.error,
                failNotified,
              },
              {
                events: current.events,
                eventsPoll: current.eventsPoll,
                pendingEventCheck: undefined,
                deadlineCheckedAt: current.deadlineCheckedAt,
              },
            );
            const next: WatchWithId = shouldNotify
              ? {
                  ...updated,
                  pending: owe({ text: failingMessage(updated), reply: false, ends: false }),
                }
              : updated;
            const nextList = latest.map((c) => (sameWatchIdentity(c, current) ? next : c));
            yield* save(nextList);
            if (shouldNotify) {
              yield* Effect.logWarning("t4.reply-watch-failing", {
                threadId: current.threadId,
                who: current.who,
                error: result.error,
              });
            }
            return { kind: "updated" as const, watch: next, nextList };
          }

          const nextEvents = result.eventsSpec?.events;
          const nextEventsPoll = nextEvents === undefined ? undefined : result.eventsSpec?.poll;
          const missedMidCheck =
            nextEvents !== undefined &&
            (retriggered || streams.hasMatchingEventSince(startedSeq, nextEvents));
          const nextDeadlineCheckedAt =
            trigger === "deadline" && current.follow !== true && finishedAt >= current.deadline
              ? finishedAt
              : current.deadlineCheckedAt;
          const next = stripOptionalEventFields(
            {
              ...current,
              lastCheck: finishedAt,
              failures: 0,
              transientFailures: 0,
              transientSince: null,
              lastError: null,
              failNotified: false,
            },
            {
              events: nextEvents,
              eventsPoll: nextEventsPoll,
              pendingEventCheck: missedMidCheck ? true : undefined,
              deadlineCheckedAt: nextDeadlineCheckedAt,
            },
          );
          const nextList = latest.map((c) => (sameWatchIdentity(c, current) ? next : c));
          yield* save(nextList);
          needsFollowUp = missedMidCheck;
          needsStreamSync = !sameEvents(current.events, nextEvents);
          return { kind: "updated" as const, watch: next, nextList };
        }),
      );

      if (outcome.kind === "dropped") return;
      if (outcome.watch.pending !== undefined) yield* startDelivery(outcome.watch);
      if (needsFollowUp) yield* scheduleImmediateFollowUp(w.id);
      if (syncStreamsAfter && needsStreamSync) yield* syncStreams(outcome.nextList);
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          if (!committed) {
            inFlight.delete(w.id);
            retriggerWhileInFlight.delete(w.id);
          }
        }),
      ),
      // Nothing was saved, so nothing was delivered: the next sweep checks again.
      Effect.ignore,
    );
    return true;
  });

  // Per-event/reset dispatch helpers stay untraced; executeWatchCheck owns the operation span.
  const runSingleWatchById = Effect.fnUntraced(function* (
    id: string,
    trigger: "event" | "reset",
    requirePending: boolean,
  ): Effect.fn.Return<void, T4ReplyWatchError> {
    const w = openById(yield* load, id);
    // The delivery of what it already found checks again when it is done.
    if (w === undefined || w.pending !== undefined) return;
    if (requirePending && w.pendingEventCheck !== true) return;
    if (yield* isClosed(w.threadId)) return;
    yield* executeWatchCheck(w, trigger, true);
  });

  const scheduleCoalescedCheck = Effect.fnUntraced(function* (
    id: string,
    trigger: "event" | "reset",
  ) {
    const existing = pendingScheduled.get(id);
    if (existing !== undefined) {
      if (trigger === "event") existing.trigger = "event";
      return;
    }
    const token = { trigger };
    pendingScheduled.set(id, token);
    yield* Effect.gen(function* () {
      yield* Effect.sleep(Duration.millis(EVENT_COALESCE_MS));
      const entry = pendingScheduled.get(id);
      if (entry !== token) return;
      // Hand off tracking atomically before deleting from pendingScheduled so sweep() cannot steal during semaphore wait.
      trackBgQueued(id);
      pendingScheduled.delete(id);
      activeBgCount += 1;
      yield* eventConcurrency
        .withPermits(1)(runSingleWatchById(id, entry.trigger, true))
        .pipe(
          Effect.ensuring(
            Effect.sync(() => {
              releaseBgQueued(id);
              activeBgCount -= 1;
              notifyDrainedIfIdle();
            }),
          ),
        );
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          if (pendingScheduled.get(id) === token) pendingScheduled.delete(id);
        }),
      ),
      Effect.ignoreCause({ log: true }),
      Effect.forkIn(scope),
    );
  });

  const noteMissedEvents = Effect.catch((_: T4ReplyWatchError) =>
    Effect.sync(() => {
      missedEvents = true;
      return [] as ReadonlyArray<string>;
    }),
  );

  const handleStreamEvent: T4ReplyStreams.ReplyStreamHandlers["onEvent"] = Effect.fnUntraced(
    function* (event) {
      const toSchedule = yield* lock
        .withPermits(1)(
          Effect.gen(function* () {
            const all = yield* load;
            const scheduleNow: Array<string> = [];
            let changed = false;
            const nextList = all.map((w) => {
              const matches = w.events?.some((e) => e.kind === event.kind && e.key === event.key);
              if (!matches) return w;
              if (inFlight.has(w.id)) {
                retriggerWhileInFlight.add(w.id);
              } else {
                scheduleNow.push(w.id);
              }
              if (w.pendingEventCheck === true) return w;
              changed = true;
              return { ...w, pendingEventCheck: true };
            });
            if (changed) yield* save(nextList);
            return scheduleNow;
          }),
        )
        .pipe(noteMissedEvents);
      for (const id of toSchedule) {
        yield* scheduleCoalescedCheck(id, "event");
      }
    },
  );

  const handleStreamReset: T4ReplyStreams.ReplyStreamHandlers["onReset"] = Effect.fnUntraced(
    function* () {
      const toCatchUp = yield* lock
        .withPermits(1)(
          Effect.gen(function* () {
            const all = yield* load;
            const ids: Array<string> = [];
            let changed = false;
            const nextList = all.map((w) => {
              if ((w.events?.length ?? 0) === 0) return w;
              if (inFlight.has(w.id)) {
                retriggerWhileInFlight.add(w.id);
              } else {
                ids.push(w.id);
              }
              if (w.pendingEventCheck === true) return w;
              changed = true;
              return { ...w, pendingEventCheck: true };
            });
            if (changed) yield* save(nextList);
            return ids;
          }),
        )
        .pipe(noteMissedEvents);
      if (toCatchUp.length === 0) return;
      const queuedIds = new Set(toCatchUp);
      for (const id of queuedIds) trackBgQueued(id);
      activeBgCount += 1;
      yield* Effect.forEach(
        toCatchUp,
        (id) =>
          eventConcurrency
            .withPermits(1)(runSingleWatchById(id, "reset", true))
            .pipe(
              Effect.ensuring(
                Effect.sync(() => {
                  if (queuedIds.delete(id)) releaseBgQueued(id);
                }),
              ),
            ),
        { concurrency: EVENT_CHECK_CONCURRENCY, discard: true },
      ).pipe(
        Effect.ignoreCause({ log: true }),
        Effect.ensuring(
          Effect.sync(() => {
            for (const id of queuedIds) releaseBgQueued(id);
            queuedIds.clear();
            activeBgCount -= 1;
            notifyDrainedIfIdle();
          }),
        ),
        Effect.forkIn(scope),
      );
    },
  );

  yield* streams.setHandlers({ onEvent: handleStreamEvent, onReset: handleStreamReset });
  yield* Effect.addFinalizer(() => streams.setHandlers(null).pipe(Effect.ignore));

  const sweep: T4ReplyWatchShape["sweep"] = Effect.gen(function* () {
    const initial = yield* load;
    const dead: Array<WatchWithId> = [];
    const active: Array<WatchWithId> = [];
    for (const w of initial) {
      if (yield* isClosed(w.threadId)) {
        dead.push(w);
      } else {
        active.push(w);
      }
    }
    if (dead.length > 0) {
      yield* lock.withPermits(1)(
        Effect.gen(function* () {
          const latest = yield* load;
          yield* save(latest.filter((c) => !dead.some((d) => sameWatchIdentity(c, d))));
        }),
      );
    }

    // Always reconcile stream supervisor (starts lazily, stops after 60s idle, checks triggers/heartbeat).
    yield* syncStreams(active);
    if (active.length === 0) return;

    const sweptAt = yield* Clock.currentTimeMillis;
    for (const w of active) {
      if (w.pending !== undefined && redeliverDue(w.pending, sweptAt)) yield* startDelivery(w);
    }

    const catchUp = missedEvents;
    missedEvents = false;
    let ranAny = false;
    for (const ref of active) {
      if (inFlight.has(ref.id) || hasBgQueued(ref.id)) {
        if (catchUp) missedEvents = true;
        continue;
      }
      // Re-read fresh watch state before each check so earlier checks or concurrent event/reset workers cannot leave stale cursors.
      const w = (yield* load).find((c) => sameWatchIdentity(c, ref));
      if (w === undefined || w.pending !== undefined) continue;
      if (inFlight.has(w.id) || hasBgQueued(w.id)) continue;

      const now = yield* Clock.currentTimeMillis;
      const streamHealthy = streams.isHealthyForFallback(now);
      const fallbackSince = streams.fallbackSince(now);

      const hasEvents = (w.events?.length ?? 0) > 0;
      const wantsEventOnly = hasEvents && w.eventsPoll !== true;
      const healthyCheck = w.failures === 0 && (w.transientFailures ?? 0) === 0;
      const eventDriven = wantsEventOnly && healthyCheck && streamHealthy;

      let trigger: CheckTrigger | null = null;
      if (eventDriven) {
        if (w.pendingEventCheck === true || catchUp) {
          trigger = "startup";
        } else if (w.follow === true && now >= w.deadline) {
          trigger = "deadline";
        } else if (w.follow !== true && now >= w.deadline && w.deadlineCheckedAt === undefined) {
          trigger = "deadline";
        }
      } else {
        if (w.pendingEventCheck === true) {
          trigger = "startup";
        } else if (w.follow === true && now >= w.deadline) {
          trigger = "deadline";
        } else if (now - w.lastCheck >= checkEvery(w, now)) {
          const staggered =
            wantsEventOnly &&
            healthyCheck &&
            fallbackSince !== null &&
            w.lastCheck < fallbackSince &&
            now < fallbackSince + fallbackOffsetMs(w.id);
          if (!staggered) {
            trigger = "poll";
          }
        }
      }

      if (trigger !== null) {
        const ran = yield* executeWatchCheck(w, trigger, false);
        if (ran) ranAny = true;
      }
    }

    if (ranAny) {
      yield* syncStreams(yield* load);
    }
  }).pipe(Effect.ignoreCause({ log: true }));

  const resolve: T4ReplyWatchShape["resolve"] = Effect.fn("t4.T4ReplyWatch.resolve")(
    function* (input) {
      let claimed: string | null = null;
      const claim = lock.withPermits(1)(
        Effect.gen(function* () {
          const found = openById(yield* load, input.id);
          if (found === undefined)
            return yield* new T4ReplyWatchError({
              message: `no open wait ${input.id} (it was answered, cancelled or its thread closed)`,
              notFound: true,
            });
          if (resolving.has(found.id))
            return yield* new T4ReplyWatchError({
              message: `a decision on the wait for ${found.who} is on its way to its thread; look again in a minute`,
            });
          resolving.add(found.id);
          claimed = found.id;
          return found;
        }),
      );
      return yield* Effect.gen(function* () {
        const w = yield* claim;
        // Outside the lock: waking the thread's Session Box can take minutes.
        const unchanged = (error: { readonly message: string }) =>
          Effect.logWarning("t4.reply-watch-decision-not-delivered", {
            threadId: w.threadId,
            who: w.who,
            cause: error,
          }).pipe(
            Effect.andThen(
              Effect.fail(
                new T4ReplyWatchError({
                  message: `couldn't reach the thread waiting on ${w.who}; the wait is unchanged - try again`,
                }),
              ),
            ),
          );
        const target = yield* liveTarget(w.threadId).pipe(Effect.catch(unchanged));
        const threadClosed = target === null;
        let delivered = false;
        if (target !== null && input.action !== "bundled") {
          const source = input.source ?? "user";
          yield* T4Delivery.deliverOnce(delivery, {
            ...messageTo(target, resolveMessage(w, input.action, input.note, source)),
            idempotencyKey: `reply-watch:${w.id}:${w.rev ?? 0}:decision:${w.bumps ?? 0}:${input.action}:${source}:${input.note ?? ""}`,
          }).pipe(Effect.catch(unchanged));
          delivered = true;
        }
        const now = yield* Clock.currentTimeMillis;
        const decided = (current: WatchWithId): ReadonlyArray<WatchWithId> => {
          if (isOver(current)) return [current];
          if (threadClosed) return [];
          const { deadlineCheckedAt: _checked, bundledAt: _bundled, ...open } = current;
          const bumped = { ...open, bumps: (current.bumps ?? 0) + 1, lastBumpAt: now };
          switch (input.action) {
            case "bundled":
              return [
                {
                  ...bumped,
                  bundledAt: now,
                  deadline: now + (current.via === "email" ? 2 * BUMP_DUE_MS : BUMP_DUE_MS),
                },
              ];
            case "bump":
              return [{ ...bumped, deadline: now + BUMP_DUE_MS }];
            default:
              return retired(current);
          }
        };
        const { resolved, remaining } = yield* lock.withPermits(1)(
          Effect.gen(function* () {
            const all = yield* load;
            let resolved = w;
            const remaining = all.flatMap((c) => {
              if (!sameWatchIdentity(c, w)) return [c];
              const next = decided(c);
              resolved = next[0] ?? c;
              return next;
            });
            yield* save(remaining);
            return { resolved, remaining };
          }),
        );
        yield* Effect.logInfo("t4.reply-watch-resolved", {
          threadId: w.threadId,
          who: w.who,
          action: input.action,
          delivered,
          threadClosed,
        });
        yield* syncStreams(remaining);
        return { watch: resolved, delivered, threadClosed };
      }).pipe(
        Effect.ensuring(
          Effect.sync(() => {
            if (claimed !== null) resolving.delete(claimed);
          }),
        ),
      );
    },
  );

  const drain: T4ReplyWatchShape["drain"] = Effect.suspend(() => {
    if (activeBgCount === 0) return Effect.void;
    const d = Deferred.makeUnsafe<void>();
    drainWaiters.push(d);
    return Deferred.await(d);
  });

  return T4ReplyWatch.of({ watch, cancel, sweep, watches: load, resolve, drain });
});

export const layer = Layer.effect(T4ReplyWatch, make);
