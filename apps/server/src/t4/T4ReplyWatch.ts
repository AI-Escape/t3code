/**
 * t4 fork (AI-143, AI-166, AI-177): run a thread's check on an interval and post the reply; a
 * `follow` watch posts every new find until its deadline. A wait never ends by itself: past its
 * deadline it is overdue on the comms role's daily card and wakes no one. Watches live in t4_meta.
 */
import { ThreadId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Store from "./T4Store.ts";
import { isTransientNetworkError } from "./transientNetwork.ts";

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

/** A short id from what identifies a watch (thread, who, start); stable across restarts. */
const watchId = (w: Pick<Watch, "threadId" | "who" | "since">) => {
  let h = 5381;
  for (const ch of `${w.threadId}\u0000${w.who.trim().toLowerCase()}\u0000${w.since}`)
    h = ((h * 33) ^ ch.charCodeAt(0)) >>> 0;
  return `w${h.toString(36)}`;
};

export const isOverdue = (w: Watch, nowMs: number) => w.follow !== true && nowMs >= w.deadline;

/** How long after its last check a watch is due again. */
const checkEvery = (w: Watch, nowMs: number) =>
  w.failures >= MAX_FAILURES
    ? Math.max(w.everyMs, FAILING_EVERY_MS)
    : (w.transientFailures ?? 0) >= TRANSIENT_BACKOFF_AFTER
      ? Math.max(w.everyMs, TRANSIENT_EVERY_MS)
      : isOverdue(w, nowMs)
        ? Math.max(w.everyMs, OVERDUE_EVERY_MS)
        : w.everyMs;

export type WaitAction = "bump" | "go_ahead" | "info" | "drop";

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
  /** The thread has been told its check keeps failing (once per failing streak). */
  failNotified: Schema.optional(Schema.Boolean),
  /** AI-465: consecutive transient network/DNS failures and when the streak started. */
  transientFailures: Schema.optional(Schema.Number),
  transientSince: Schema.optional(Schema.NullOr(Schema.Number)),
});
export type Watch = typeof Watch.Type;
const Watches = Schema.fromJsonString(Schema.Array(Watch));
const decodeWatches = Schema.decodeUnknownEffect(Watches);
const encodeWatches = Schema.encodeEffect(Watches);

export class T4ReplyWatchError extends Schema.TaggedError<T4ReplyWatchError>()(
  "T4ReplyWatchError",
  { message: Schema.String },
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

/** What the thread hears when the user decides on its wait (AI-177). */
const resolveMessage = (w: Watch, action: WaitAction, note: string | null) => {
  const what = label(w);
  const said = note ? ` The user's words: ${note}` : "";
  switch (action) {
    case "bump":
      return `The user wants ${what} asked again.${said} Send them one short follow-up where you asked before (an email goes as a draft the user sends), then end your turn in one line. Your wait stays open: t4 still wakes you when they reply.`;
    case "go_ahead":
      return `The user says go ahead without ${what}'s answer.${said} Your wait on them has ended. Carry on with your best judgement; a plan card only if the plan itself changes.`;
    case "info":
      return `New information on your wait on ${what}, from the user:${said || " (no details given)"} Your wait has ended - act on it. If you still need their answer, call wait_for_reply again.`;
    case "drop":
      return `The user dropped your wait on ${what}.${said} Stop waiting on them; if the work can't go on without it, say so in your reply and settle or hand back as your work allows.`;
  }
};

const followMessage = (w: Watch, output: string) =>
  [
    `NEW in ${label(w)} - the conversation you follow (wait_for_reply, follow):`,
    "",
    clip(output.trim(), OUTPUT_CAP),
    "",
    `You keep following it until ${pacific(w.deadline)}; nothing to call. Act on this if it needs you, then end your turn. When the conversation no longer needs you, stop with wait_for_reply \`cancel: true\`.`,
  ].join("\n");

const followEndMessage = (w: Watch) =>
  [
    `Stopped following ${label(w)}: its deadline, ${pacific(w.deadline)}, has passed (${w.posted ?? 0} new message${w.posted === 1 ? "" : "s"} since ${pacific(w.since)}).`,
    `Check: \`${w.check}\``,
    "To keep following, call wait_for_reply with `follow: true` again.",
  ].join("\n");

const failingMessage = (w: Watch) =>
  [
    `The wait_for_reply check for ${label(w)} failed ${MAX_FAILURES} times in a row. t4 keeps the wait open and retries every 30 minutes, but a broken check never sees their reply.`,
    `Check: \`${w.check}\``,
    `Last error: ${clip(w.lastError ?? "(no output)", 600)}`,
    "Fix the command (run it yourself first) and call wait_for_reply again with the same `who` - that replaces this watch.",
  ].join("\n");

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
  /** Ends a thread's watches - one by `who`, or all of them. */
  readonly cancel: (threadId: string, who: string | null) => Effect.Effect<ReadonlyArray<Watch>>;
  readonly sweep: Effect.Effect<void>;
  readonly watches: Effect.Effect<ReadonlyArray<Watch & { readonly id: string }>>;
  /**
   * AI-177: the user's decision on a wait, delivered to its thread before the wait changes - a
   * failed delivery leaves the wait as it was, so the decision is never lost.
   */
  readonly resolve: (input: {
    readonly id: string;
    readonly action: WaitAction;
    readonly note: string | null;
  }) => Effect.Effect<
    { readonly watch: Watch & { readonly id: string }; readonly delivered: boolean },
    T4ReplyWatchError
  >;
}

export class T4ReplyWatch extends Context.Service<T4ReplyWatch, T4ReplyWatchShape>()(
  "t3/t4/T4ReplyWatch",
) {}

const sameWho = (a: string, b: string) => a.trim().toLowerCase() === b.trim().toLowerCase();

const make = Effect.gen(function* () {
  const store = yield* T4Store.T4Store;
  const delivery = yield* T4Delivery.T4Delivery;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const processes = yield* ProcessRunner.ProcessRunner;
  const lock = yield* Semaphore.make(1);

  const load = store.meta(META_KEY).pipe(
    Effect.flatMap((text) => (text === undefined ? Effect.succeed([]) : decodeWatches(text))),
    Effect.map((list) => list.map((w) => (w.id === undefined ? { ...w, id: watchId(w) } : w))),
    Effect.orElseSucceed((): ReadonlyArray<Watch> => []),
  );
  const withIds = load as Effect.Effect<ReadonlyArray<Watch & { readonly id: string }>>;
  const save = (list: ReadonlyArray<Watch>) =>
    encodeWatches(list).pipe(
      Effect.flatMap((text) => store.setMeta(META_KEY, text)),
      Effect.ignore,
    );

  const watch: T4ReplyWatchShape["watch"] = Effect.fn("t4.T4ReplyWatch.watch")(function* (input) {
    const now = yield* Clock.currentTimeMillis;
    return yield* lock.withPermits(1)(
      Effect.gen(function* () {
        const all = yield* load;
        const mine = all.filter((w) => w.threadId === input.threadId);
        const replaced = mine.some((w) => sameWho(w.who, input.who));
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
        };
        next = { ...next, id: watchId(next) };
        yield* save([
          ...all.filter((w) => !(w.threadId === input.threadId && sameWho(w.who, input.who))),
          next,
        ]);
        return { watch: next, replaced };
      }),
    );
  });

  const cancel: T4ReplyWatchShape["cancel"] = (threadId, who) =>
    lock.withPermits(1)(
      Effect.gen(function* () {
        const all = yield* load;
        const gone = all.filter(
          (w) => w.threadId === threadId && (who === null || sameWho(w.who, who)),
        );
        if (gone.length > 0) yield* save(all.filter((w) => !gone.includes(w)));
        return gone;
      }),
    );

  const runCheck = (w: Watch) =>
    processes
      .run({
        command: "bash",
        // BASH_ENV (/etc/t4-env.sh) loads the client's keys and t4's helpers.
        args: ["-c", w.check],
        ...(w.cwd === null ? {} : { cwd: w.cwd }),
        // Added to the server's environment, not in place of it.
        env: { T4_WATCH_SINCE: DateTime.formatIso(DateTime.makeUnsafe(w.cursor ?? w.since)) },
        timeout: "90 seconds",
        timeoutBehavior: "timedOutResult",
      })
      .pipe(
        Effect.map((result) =>
          result.timedOut
            ? ({ kind: "failed", error: "the check ran past 90 seconds" } as const)
            : result.code !== 0
              ? ({
                  kind: "failed",
                  error: `exit ${result.code}: ${(result.stderr || result.stdout).trim()}`.slice(
                    0,
                    600,
                  ),
                } as const)
              : result.stdout.trim().length > 0
                ? ({ kind: "reply", output: result.stdout } as const)
                : ({ kind: "none" } as const),
        ),
        Effect.catch((cause) => Effect.succeed({ kind: "failed", error: String(cause) } as const)),
      );

  /** Gone, archived or settled: nobody to wake, and a message would reopen a settled thread. */
  const liveTarget = (threadId: string) =>
    threads.getThreadShell(ThreadId.make(threadId)).pipe(
      Effect.map((target) =>
        target === null ||
        target.deletedAt !== null ||
        target.archivedAt !== null ||
        target.settledOverride === "settled" ||
        target.settledAt != null
          ? null
          : target,
      ),
      Effect.orElseSucceed(() => null),
    );

  const post = (threadId: string, text: string) =>
    liveTarget(threadId).pipe(
      Effect.flatMap((target) =>
        target === null
          ? Effect.void
          : delivery
              .deliver({
                target,
                text,
                force: true,
                // Waits for a running turn to end instead of cutting its command.
                patient: true,
                createdBy: "system",
                creationSource: "server",
              })
              .pipe(Effect.asVoid),
      ),
      Effect.ignore,
    );

  const sweep: T4ReplyWatchShape["sweep"] = Effect.gen(function* () {
    const list = yield* load;
    if (list.length === 0) return;
    const now = yield* Clock.currentTimeMillis;
    const ended = new Set<Watch>();
    const updated = new Map<Watch, Watch>();
    for (const w of list) {
      if ((yield* liveTarget(w.threadId)) === null) {
        ended.add(w);
        continue;
      }
      // A follow watch ends at its deadline; a wait only gets checked less often past it.
      if (now - w.lastCheck < checkEvery(w, now) && !(w.follow === true && now >= w.deadline))
        continue;
      // The next check looks from here: what this one finds is posted now.
      const startedAt = yield* Clock.currentTimeMillis;
      const result = yield* runCheck(w);
      if (result.kind === "reply" && w.follow === true) {
        const next: Watch = {
          ...w,
          lastCheck: now,
          failures: 0,
          transientFailures: 0,
          transientSince: null,
          lastError: null,
          failNotified: false,
          cursor: startedAt,
          posted: (w.posted ?? 0) + 1,
        };
        yield* post(w.threadId, followMessage(next, result.output));
        yield* Effect.logInfo("t4.reply-watch-followed", {
          threadId: w.threadId,
          who: w.who,
          posted: next.posted,
        });
        if (now >= w.deadline) {
          ended.add(w);
          yield* post(w.threadId, followEndMessage(next));
        } else updated.set(w, next);
        continue;
      }
      if (result.kind === "reply") {
        ended.add(w);
        yield* post(w.threadId, replyMessage(w, result.output));
        yield* Effect.logInfo("t4.reply-watch-replied", {
          threadId: w.threadId,
          who: w.who,
          waitedMinutes: Math.round((now - w.since) / 60_000),
        });
        continue;
      }
      if (w.follow === true && now >= w.deadline) {
        ended.add(w);
        yield* post(w.threadId, followEndMessage(w));
        yield* Effect.logInfo("t4.reply-watch-follow-ended", { threadId: w.threadId, who: w.who });
        continue;
      }
      if (result.kind === "failed") {
        const transient = isTransientNetworkError(result.error);
        const failures = transient ? w.failures : w.failures + 1;
        const transientFailures = transient ? (w.transientFailures ?? 0) + 1 : 0;
        const transientSince = transient ? (w.transientSince ?? now) : null;
        let failNotified = w.failNotified ?? false;
        const prolongedTransient =
          transient &&
          transientFailures >= TRANSIENT_BACKOFF_AFTER &&
          transientSince !== null &&
          now - transientSince >= TRANSIENT_NOTIFY_AFTER_MS;
        if ((failures >= MAX_FAILURES || prolongedTransient) && !failNotified) {
          failNotified = true;
          yield* post(w.threadId, failingMessage({ ...w, lastError: result.error }));
          yield* Effect.logWarning("t4.reply-watch-failing", {
            threadId: w.threadId,
            who: w.who,
            error: result.error,
          });
        }
        updated.set(w, {
          ...w,
          lastCheck: now,
          failures,
          transientFailures,
          transientSince,
          lastError: result.error,
          failNotified,
        });
        continue;
      }
      updated.set(w, {
        ...w,
        lastCheck: now,
        failures: 0,
        transientFailures: 0,
        transientSince: null,
        lastError: null,
        failNotified: false,
      });
    }
    if (ended.size === 0 && updated.size === 0) return;
    yield* lock.withPermits(1)(
      Effect.gen(function* () {
        // Re-read: a watch started or cancelled while the checks ran stays as the tool left it.
        const latest = yield* load;
        const key = (w: Watch) => `${w.threadId}\u0000${w.who.toLowerCase()}\u0000${w.since}`;
        const endedKeys = new Set([...ended].map(key));
        const updates = new Map([...updated].map(([before, after]) => [key(before), after]));
        yield* save(
          latest.filter((w) => !endedKeys.has(key(w))).map((w) => updates.get(key(w)) ?? w),
        );
      }),
    );
  }).pipe(Effect.ignoreCause({ log: true }));

  const resolve: T4ReplyWatchShape["resolve"] = Effect.fn("t4.T4ReplyWatch.resolve")(
    function* (input) {
      return yield* lock.withPermits(1)(
        Effect.gen(function* () {
          const all = (yield* withIds) as ReadonlyArray<Watch & { readonly id: string }>;
          const w = all.find((candidate) => candidate.id === input.id);
          if (w === undefined)
            return yield* new T4ReplyWatchError({
              message: `no open wait ${input.id} (it was answered, cancelled or its thread closed)`,
            });
          const target = yield* liveTarget(w.threadId);
          let delivered = false;
          if (target !== null) {
            const sent = yield* delivery
              .deliver({
                target,
                text: resolveMessage(w, input.action, input.note),
                force: true,
                patient: true,
                createdBy: "system",
                creationSource: "server",
              })
              .pipe(Effect.result);
            if (Result.isFailure(sent))
              return yield* new T4ReplyWatchError({
                message: `couldn't reach the thread waiting on ${w.who}; the wait is unchanged - try again`,
              });
            delivered = true;
          }
          const now = yield* Clock.currentTimeMillis;
          const keep = input.action === "bump" && target !== null;
          const next = {
            ...w,
            bumps: (w.bumps ?? 0) + (input.action === "bump" ? 1 : 0),
            lastBumpAt: input.action === "bump" ? now : w.lastBumpAt,
            deadline: input.action === "bump" ? now + BUMP_DUE_MS : w.deadline,
          };
          yield* save(
            keep ? all.map((c) => (c.id === w.id ? next : c)) : all.filter((c) => c.id !== w.id),
          );
          yield* Effect.logInfo("t4.reply-watch-resolved", {
            threadId: w.threadId,
            who: w.who,
            action: input.action,
            delivered,
          });
          return { watch: next, delivered };
        }),
      );
    },
  );

  return T4ReplyWatch.of({ watch, cancel, sweep, watches: withIds, resolve });
});

export const layer = Layer.effect(T4ReplyWatch, make);
