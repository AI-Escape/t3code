import * as DateTime from "effect/DateTime";

import { CLAUDE_INSTANCE_ID, claudeProcessAccount, isFableModel } from "./claudeAccounts.ts";
import { CODEX_INSTANCE_ID } from "./codexAccounts.ts";
import { accountPoolLogins } from "./limitCapacity.ts";
import { CLICKED_PLACE, comparePlaces, type LinePlace } from "./limitResumeOrder.ts";

/**
 * t4 fork: ~20 limit-stopped threads at once used a fresh 5-hour window in minutes (usa-rs,
 * 2026-11-06). Each login takes a few starts per gap, or one while at most 10% of its week is left.
 * A start is booked on a login and opens there, so the count is true (docs/t4/DESIGN.md, AI-877).
 */
export interface ResumePace {
  readonly batch: number;
  readonly gapMs: number;
}

const HAND_OFF_MS = 2 * 60_000;

const positive = (raw: string | undefined, fallback: number) => {
  const value = Number(raw);
  return Number.isFinite(value) && value > 0 ? value : fallback;
};

export const resumePace = (env: NodeJS.ProcessEnv = process.env): ResumePace => ({
  batch: Math.floor(positive(env.T4_LIMIT_RESUME_BATCH, 3)),
  gapMs: positive(env.T4_LIMIT_RESUME_GAP_MINUTES, 5) * 60_000,
});

/** Not paced: the adapter reports a reset a minute past the stop when another account is free. */
export const isAccountHandOff = (stoppedAtMs: number, resetAtMs: number): boolean =>
  resetAtMs - stoppedAtMs <= HAND_OFF_MS;

/**
 * t4 fork (AI-852): when to resume a limit stop that T3 saves at `savedAt`. A resume is set up only
 * if it is later than the run's saved end, so a stop saved late keeps its wait from now on. The
 * minute past a hand-off covers the run's end, saved after this, so a real reset stays paced. A
 * limit that had already reset when the turn ended keeps its time: it must not be retried.
 */
export const limitResumeAt = (
  resetAt: string,
  endedAt: DateTime.DateTime,
  savedAt: DateTime.DateTime,
): string => {
  const resetMs = Date.parse(resetAt);
  const waitMs = resetMs - DateTime.toEpochMillis(endedAt);
  const earliestMs = DateTime.toEpochMillis(savedAt) + Math.min(waitMs, HAND_OFF_MS + 60_000);
  return waitMs > 0 && earliestMs > resetMs
    ? DateTime.formatIso(DateTime.makeUnsafe(earliestMs))
    : resetAt;
};

/** Who sends the message that a start was booked for. */
type Booker = "t3" | "dashboard";

interface Start {
  readonly threadId: string;
  readonly instanceId: string;
  /** The login's key; `main` for a provider with one login. */
  readonly key: string;
  readonly fable: boolean;
  readonly at: number;
}

export interface StartRequest {
  readonly threadId: string;
  readonly instanceId: string;
  readonly model: string;
  /** When the thread's own limit resets. Only a provider with one login goes by it. */
  readonly resetAt?: string | null | undefined;
  /** The login its last session ran on, tried first: on another one Codex starts from a summary. */
  readonly lastLogin?: string | null;
}

/** The login to start on now, or when to ask again. `blocked`: no login can run it, slot or not. */
type StartOutcome =
  | { readonly login: string }
  | { readonly login?: undefined; readonly retryAt: number; readonly blocked: boolean };

interface StartOptions {
  readonly by?: Booker;
  readonly pace?: ResumePace;
  /** Pass one reader to a run of checks: each fresh one reads every login's files. */
  readonly logins?: LoginReader;
  /** Logins that take nothing before the given time. */
  readonly holds?: ReadonlyMap<string, number>;
  /** Where the thread stands: a place goes to those ahead of it first. */
  readonly place?: LinePlace;
}

/** Waits for a place. Its own is null until the sweep has read the order of all. */
export interface InLine {
  readonly request: StartRequest;
  readonly place: LinePlace | null;
}

/** A session a usage limit stopped, and when it may go on. */
export interface StoppedSession {
  readonly request: StartRequest;
  readonly dueAt: number;
}

const SINGLE_LOGIN = "main";
// Time for the dashboard to send the message it booked a start for. Until then no one else starts it.
const HOLD_MS = 2 * 60_000;
// A Claude process opens only once its machine runs, and machines start one after another (AI-844).
const PROCESS_START_MS = 30 * 60_000;
const HINT_MAX_AGE_MS = 15 * 60_000;
const LOW_WEEK_USED_PERCENT = 90;
// The sweep runs within one scheduler tick of a free place.
const ASK_AGAIN_MS = 5_000;
// The sweep renews the line at least once a minute while somebody waits. One that fails must not
// keep the places from those who ask.
const LINE_MAX_AGE_MS = 3 * 60_000;
// The dashboard asks again at the time it was told, give or take its own work.
const CLICK_GRACE_MS = 15_000;

let starts: ReadonlyArray<Start> = [];
const bookings = new Map<string, { readonly start: Start; readonly by: Booker }>();
const weeklyUse = new Map<string, { readonly usedPercent: number; readonly expiresAt: number }>();
const refusedUntil = new Map<string, number>();
// t4 fork (AI-885): both as the sweep last read them. Who waits is stored with each queued message.
let line: { readonly waiting: ReadonlyArray<InLine>; readonly at: number } = { waiting: [], at: 0 };
let stopped: ReadonlyArray<StoppedSession> | null = null;
/** Sessions a person resumes by hand, and when the dashboard asks for their place again. */
const clicked = new Map<string, { readonly request: StartRequest; readonly askedAt: number }>();

type WeeklyWindow = "seven_day" | "fable";

const loginId = (instanceId: string, key: string) => `${instanceId}/${key}`;
const weekId = (instanceId: string, key: string, window: WeeklyWindow) =>
  `${loginId(instanceId, key)}/${window}`;

const isFable = ({ instanceId, model }: Pick<StartRequest, "instanceId" | "model">) =>
  instanceId === CLAUDE_INSTANCE_ID && isFableModel(model);

interface Login {
  readonly key: string;
  readonly until: number;
}
type LoginReader = (request: StartRequest) => ReadonlyArray<Login>;

const hasPool = (instanceId: string, env: NodeJS.ProcessEnv = process.env) =>
  accountPoolLogins(instanceId, null, env) !== undefined;

/** Reads each provider's logins once, so only for checks made at one moment. */
export const loginReader = (env: NodeJS.ProcessEnv = process.env): LoginReader => {
  const read = new Map<string, ReadonlyArray<Login> | undefined>();
  return (request) => {
    const id = `${request.instanceId}/${isFable(request)}`;
    if (!read.has(id)) read.set(id, accountPoolLogins(request.instanceId, request.model, env));
    const resetMs = Date.parse(request.resetAt ?? "");
    return (
      read.get(id) ?? [
        {
          key: SINGLE_LOGIN,
          until: Math.max(resetMs || 0, refusedUntil.get(request.instanceId) ?? 0),
        },
      ]
    );
  };
};

const roomOf = (
  instanceId: string,
  key: string,
  window: WeeklyWindow,
  atMs: number,
  { batch }: ResumePace,
) => {
  const use = weeklyUse.get(weekId(instanceId, key, window));
  const low = use !== undefined && use.expiresAt > atMs && use.usedPercent >= LOW_WEEK_USED_PERCENT;
  return low ? 1 : batch;
};

/** When `login` next has a slot: a start leaves the window, its limit resets or its low week ends. */
const nextSlotAt = (
  { instanceId, model }: StartRequest,
  { key, until }: Login,
  nowMs: number,
  pace: ResumePace,
): number => {
  const fable = isFable({ instanceId, model });
  const own = starts.filter((start) => start.instanceId === instanceId && start.key === key);
  const hasSlot = (atMs: number) => {
    const counted = own.filter((start) => start.at > atMs - pace.gapMs);
    return (
      until <= atMs &&
      counted.length < roomOf(instanceId, key, "seven_day", atMs, pace) &&
      (!fable ||
        counted.filter((start) => start.fable).length <
          roomOf(instanceId, key, "fable", atMs, pace))
    );
  };
  const windows: ReadonlyArray<WeeklyWindow> = ["seven_day", "fable"];
  return (
    [
      nowMs,
      until,
      ...own.map((start) => start.at + pace.gapMs),
      ...windows.map((window) => weeklyUse.get(weekId(instanceId, key, window))?.expiresAt ?? 0),
    ]
      .filter((atMs) => atMs >= nowMs)
      .toSorted((a, b) => a - b)
      .find(hasSlot) ?? Infinity
  );
};

/** The logins `request` may start on, in order. An open Claude process keeps its login. */
const choicesOf = (request: StartRequest, nowMs: number, logins: LoginReader) => {
  const all = logins(request);
  const open =
    request.instanceId === CLAUDE_INSTANCE_ID ? claudeProcessAccount(request.threadId) : null;
  const kept = all.find(({ key, until }) => key === open && until <= nowMs);
  if (kept !== undefined) return [kept];
  return all.toSorted(
    (a, b) => Number(b.key === request.lastLogin) - Number(a.key === request.lastLogin),
  );
};

const isExpected = ({ askedAt }: { readonly askedAt: number }, nowMs: number) =>
  askedAt - nowMs <= ASK_AGAIN_MS && nowMs - askedAt <= CLICK_GRACE_MS;

/** The place of a thread, which a person's click can move up. */
export const withClick = (threadId: string, place: LinePlace, nowMs: number): LinePlace => {
  const click = clicked.get(threadId);
  return click !== undefined && isExpected(click, nowMs) && comparePlaces(CLICKED_PLACE, place) < 0
    ? CLICKED_PLACE
    : place;
};

/** Who gets a place of `instanceId` before `place`. */
const ahead = (
  instanceId: string,
  place: LinePlace,
  nowMs: number,
): ReadonlyArray<StartRequest> => {
  const isFresh = (atMs: number) => nowMs - atMs <= LINE_MAX_AGE_MS;
  // Those whose reset came after the last sweep join the line with the next one.
  const joining = (stopped ?? [])
    .filter(({ dueAt }) => dueAt > line.at && dueAt <= nowMs && isFresh(dueAt))
    .map(({ request }): InLine => ({ request, place: null }));
  const clicks = [...clicked.values()]
    .filter((click) => isExpected(click, nowMs))
    .map(({ request }): InLine => ({ request, place: CLICKED_PLACE }));
  return [...(isFresh(line.at) ? line.waiting : []), ...joining, ...clicks]
    .filter(
      (other) =>
        other.request.instanceId === instanceId &&
        (other.place === null || comparePlaces(other.place, place) < 0),
    )
    .map(({ request }) => request);
};

/**
 * Whether somebody ahead of `place` could start on this login now. Only then does the place stay
 * free: the sweep gives it to them within a tick.
 */
const goesToAnother = (
  request: StartRequest,
  place: LinePlace,
  key: string,
  nowMs: number,
  pace: ResumePace,
  logins: LoginReader,
): boolean =>
  ahead(request.instanceId, place, nowMs).some(
    (other) =>
      other.threadId !== request.threadId &&
      !isBooked(other.threadId, other.instanceId, nowMs) &&
      choicesOf(other, nowMs, logins).some(
        (login) => login.key === key && nextSlotAt(other, login, nowMs, pace) <= nowMs,
      ),
  );

/** Where `request` would start now. Books nothing. */
export const findStart = (
  request: StartRequest,
  nowMs: number,
  { by = "t3", pace = resumePace(), logins = loginReader(), holds, place }: StartOptions = {},
): StartOutcome => {
  const booking = bookings.get(request.threadId);
  const choices = choicesOf(request, nowMs, logins);
  const usable = choices.filter(({ until }) => until <= nowMs);
  if (booking !== undefined && booking.start.at > nowMs - HOLD_MS) {
    if (booking.by !== by) return { retryAt: booking.start.at + HOLD_MS, blocked: false };
    if (
      booking.start.instanceId === request.instanceId &&
      usable.some(({ key }) => key === booking.start.key)
    )
      return { login: booking.start.key };
  }
  let retryAt = Infinity;
  for (const login of choices) {
    const at = Math.max(
      nextSlotAt(request, login, nowMs, pace),
      holds?.get(loginId(request.instanceId, login.key)) ?? 0,
    );
    if (at > nowMs) retryAt = Math.min(retryAt, at);
    else if (place !== undefined && goesToAnother(request, place, login.key, nowMs, pace, logins))
      retryAt = Math.min(retryAt, nowMs + ASK_AGAIN_MS);
    else return { login: login.key };
  }
  return { retryAt, blocked: usable.length === 0 };
};

/**
 * Books a start on the first login with a free slot. Booked twice by the same side within the hold,
 * a thread keeps its one slot: the sweep and `resume-limited` can both reach it.
 */
export const takeStart = (
  request: StartRequest,
  nowMs: number,
  options: StartOptions = {},
): StartOutcome => {
  const { by = "t3", pace = resumePace() } = options;
  const found = findStart(request, nowMs, options);
  if (found.login === undefined) return found;
  clicked.delete(request.threadId);
  const booked = bookings.get(request.threadId);
  if (
    booked?.by === by &&
    booked.start.instanceId === request.instanceId &&
    booked.start.key === found.login &&
    booked.start.at > nowMs - HOLD_MS
  )
    return found;
  const start: Start = {
    threadId: request.threadId,
    instanceId: request.instanceId,
    key: found.login,
    fable: isFable(request),
    at: nowMs,
  };
  starts = [...starts.filter(({ at }) => at > nowMs - pace.gapMs), start];
  for (const [threadId, { start: old }] of bookings)
    if (old.at <= nowMs - PROCESS_START_MS) bookings.delete(threadId);
  bookings.set(request.threadId, { start, by });
  return found;
};

/** A start of this thread was booked just now and is about to go out. */
export const isBooked = (threadId: string, instanceId: string, nowMs: number): boolean => {
  const start = bookings.get(threadId)?.start;
  return start?.instanceId === instanceId && start.at > nowMs - HOLD_MS;
};

/** Whether the dashboard is about to start this thread, so that T3 leaves it alone until then. */
export const dashboardStartsUntil = (threadId: string, nowMs: number): number | null => {
  const booking = bookings.get(threadId);
  const until = (booking?.start.at ?? 0) + HOLD_MS;
  return booking?.by === "dashboard" && until > nowMs ? until : null;
};

/**
 * The login a start of this thread was booked on, until it has started. A Codex session is named as
 * the message is sent, so an older booking there belongs to a start that was called off.
 */
export const bookedLogin = (threadId: string, instanceId: string, nowMs: number): string | null => {
  const start = bookings.get(threadId)?.start;
  const maxAgeMs = instanceId === CODEX_INSTANCE_ID ? HOLD_MS : PROCESS_START_MS;
  return start?.instanceId === instanceId && start.at > nowMs - maxAgeMs ? start.key : null;
};

/** The thread runs on `key` now: a booked start counts there, and later turns are not bound to it. */
export const loginStarted = (threadId: string, instanceId: string, key: string): void => {
  const booked = bookings.get(threadId)?.start;
  if (booked?.instanceId !== instanceId) return;
  bookings.delete(threadId);
  if (booked.key !== key)
    starts = starts.map((start) => (start === booked ? { ...start, key } : start));
};

/** Gives back the slot of a start that did not go out. */
export const cancelStart = (threadId: string): void => {
  const booked = bookings.get(threadId)?.start;
  bookings.delete(threadId);
  starts = starts.filter((start) => start !== booked);
};

/**
 * A start was refused at `atMs` on a provider's only login: it takes none for a gap. The logins of a
 * pool are marked by their adapter, each until its own reset.
 */
export const loginRefused = (
  instanceId: string,
  atMs: number,
  { gapMs }: ResumePace = resumePace(),
): void => {
  if (!hasPool(instanceId))
    refusedUntil.set(instanceId, Math.max(refusedUntil.get(instanceId) ?? 0, atMs + gapMs));
};

/** The starts still counted on a provider's only login; none for a pool. */
export const singleLoginStarts = (
  instanceId: string,
  nowMs: number,
  { gapMs }: ResumePace = resumePace(),
): ReadonlyArray<{ readonly threadId: string; readonly at: number }> =>
  hasPool(instanceId)
    ? []
    : starts.filter((start) => start.instanceId === instanceId && start.at > nowMs - gapMs);

/** How many of `requests` can start per gap, over the logins that can run them now. */
export const startsPerGap = (
  requests: ReadonlyArray<StartRequest>,
  nowMs: number,
  pace: ResumePace = resumePace(),
  logins: LoginReader = loginReader(),
): number => {
  const rooms = new Map<string, number>();
  for (const request of requests) {
    const { instanceId } = request;
    for (const { key, until } of logins(request)) {
      if (until > nowMs) continue;
      const week = roomOf(instanceId, key, "seven_day", nowMs, pace);
      const room = isFable(request)
        ? Math.min(week, roomOf(instanceId, key, "fable", nowMs, pace))
        : week;
      const id = loginId(instanceId, key);
      rooms.set(id, Math.max(rooms.get(id) ?? 0, room));
    }
  }
  return [...rooms.values()].reduce((sum, room) => sum + room, 0);
};

/**
 * The dashboard's weekly readings for a provider's logins. They only slow a login down, and one that
 * is not renewed ends by itself, so a dashboard that is off does not slow resumes.
 */
export const setWeeklyUse = (
  instanceId: string,
  readings: ReadonlyArray<{
    readonly key: string;
    readonly window: WeeklyWindow;
    readonly usedPercent: number;
    readonly resetsAt: string | null;
  }>,
  nowMs: number,
): void => {
  const known = new Set(accountPoolLogins(instanceId, null)?.map(({ key }) => key));
  for (const { key, window, usedPercent, resetsAt } of readings) {
    if (!known.has(key)) continue;
    const resetMs = Date.parse(resetsAt ?? "");
    weeklyUse.set(weekId(instanceId, key, window), {
      usedPercent,
      expiresAt: Math.min(nowMs + HINT_MAX_AGE_MS, Number.isNaN(resetMs) ? Infinity : resetMs),
    });
  }
};

/**
 * The dashboard got no place for a session a person clicked, and asks again at `askedAt`: then a
 * free place is left to it by all that stand behind it.
 */
export const expectClick = (request: StartRequest, askedAt: number, nowMs: number): void => {
  for (const [threadId, click] of clicked)
    if (nowMs - click.askedAt > CLICK_GRACE_MS) clicked.delete(threadId);
  // One that is about to start, or has no login to wait for, needs no place.
  if (isBooked(request.threadId, request.instanceId, nowMs) || askedAt === Infinity) return;
  clicked.set(request.threadId, { request, askedAt });
};

/** Who waits for a place, as the sweep read it, in any order. */
export const setLine = (waiting: ReadonlyArray<InLine>, nowMs: number): void => {
  line = { waiting, at: nowMs };
};

/** How many others can start now and get their place before the last of `asking`, all of one provider. */
export const waitingAhead = (
  asking: ReadonlyArray<{ readonly request: StartRequest; readonly place: LinePlace }>,
  nowMs: number,
  logins: LoginReader = loginReader(),
): number => {
  const last = asking.toSorted((a, b) => comparePlaces(a.place, b.place)).at(-1);
  if (last === undefined) return 0;
  const own = new Set(asking.map(({ request }) => request.threadId));
  return ahead(last.request.instanceId, last.place, nowMs).filter(
    (other) => !own.has(other.threadId) && logins(other).some(({ until }) => until <= nowMs),
  ).length;
};

/** The sessions that wait for a limit, also those whose reset is still to come. */
export const setStoppedSessions = (sessions: ReadonlyArray<StoppedSession>): void => {
  stopped = sessions;
};

/** Null until the first sweep after a server start. */
export const stoppedSessions = (): ReadonlyArray<StoppedSession> | null => stopped;

/**
 * Whether one of `sessions` waits for a place that `request` would take: on a login both can use
 * now. So sessions stopped on Fable's own week do not hold up Opus.
 */
export const sessionsWaitFor = (
  request: StartRequest,
  sessions: ReadonlyArray<StoppedSession>,
  nowMs: number,
  logins: LoginReader = loginReader(),
): boolean => {
  const usable = (of: StartRequest) =>
    logins(of)
      .filter(({ until }) => until <= nowMs)
      .map(({ key }) => key);
  const own = new Set(usable(request));
  return (
    own.size > 0 &&
    sessions.some(
      (session) =>
        session.dueAt <= nowMs &&
        session.request.instanceId === request.instanceId &&
        session.request.threadId !== request.threadId &&
        !isBooked(session.request.threadId, session.request.instanceId, nowMs) &&
        usable(session.request).some((key) => own.has(key)),
    )
  );
};

let resumeRunActive = false;

/** One Resume all at a time: false while another is still working through its threads. */
export const claimResumeRun = (): boolean => {
  if (resumeRunActive) return false;
  resumeRunActive = true;
  return true;
};

export const releaseResumeRun = () => {
  resumeRunActive = false;
};

/** Test hook. */
export const resetResumePace = () => {
  starts = [];
  bookings.clear();
  weeklyUse.clear();
  refusedUntil.clear();
  line = { waiting: [], at: 0 };
  stopped = null;
  clicked.clear();
  resumeRunActive = false;
};
