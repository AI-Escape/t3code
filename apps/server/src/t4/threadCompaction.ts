/**
 * t4 fork (AI-140, AI-181): a compaction point per thread, filled by T4Roles every minute and read
 * by the provider adapters at session start or resume. Threads without a point of their own get
 * the client's default.
 */

/** Claude Code compacts this many tokens short of its `autoCompactWindow`. */
const CLAUDE_AUTO_COMPACT_RESERVE_TOKENS = 33_000;

/**
 * AI-190: Claude never compacts below this. A Claude session starts at ~90-135k tokens in usa-rs
 * and ~145-165k in the t4 repo (system prompt, tools, skills, instructions) before any
 * conversation, so a 150k point (sized for Codex release managers) made the AI-179 PM compact
 * after every request until Claude stopped the turn ("Autocompact is thrashing").
 */
const CLAUDE_MIN_COMPACT_AT_TOKENS = 250_000;

let table: ReadonlyMap<string, number> = new Map();
let defaultPoint: number | null = null;
let idleMinTokens: number | null = null;

export const setThreadCompaction = (
  next: ReadonlyMap<string, number>,
  options: { readonly defaultAt?: number | null; readonly idleMinTokens?: number | null } = {},
): void => {
  table = next;
  defaultPoint = positive(options.defaultAt);
  idleMinTokens = positive(options.idleMinTokens);
};

const positive = (value: number | null | undefined) =>
  value != null && Number.isFinite(value) && value > 0 ? Math.round(value) : null;

/** Whether t4 set this thread a point of its own (a role, a release manager, a PM). */
export const hasOwnCompactionPoint = (threadId: string | null | undefined): boolean =>
  threadId != null && table.has(threadId);

/** Tokens at which this thread's provider session should compact, if t4 set one. */
export const compactAtTokensFor = (threadId: string | null | undefined): number | undefined =>
  threadId == null ? undefined : (table.get(threadId) ?? defaultPoint ?? undefined);

/** Context below which an idle thread is not compacted before its cache expires, if t4 set one. */
export const idleCompactionMinTokens = (): number | undefined => idleMinTokens ?? undefined;

/**
 * Claude's `autoCompactWindow` setting that makes it compact at `compactAt` tokens, never below
 * CLAUDE_MIN_COMPACT_AT_TOKENS. Codex takes its point as set.
 */
export const claudeAutoCompactWindowFor = (compactAt: number): string =>
  String(
    Math.round(
      Math.max(compactAt, CLAUDE_MIN_COMPACT_AT_TOKENS) + CLAUDE_AUTO_COMPACT_RESERVE_TOKENS,
    ),
  );
