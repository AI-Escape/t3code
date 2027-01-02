/**
 * t4 fork: listed Codex accounts (`T4_CODEX_ACCOUNTS_FILE`) each run in their own shadow
 * `CODEX_HOME` (private `auth.json` + locks + model cache, everything else symlinked from
 * `~/.codex`); used-up marks persist in `state.json`, and an unlisted or auth-less account counts
 * as used up.
 */
// oxlint-disable-next-line effecttsgo/node-builtin-import -- account list, auth claims, shadow symlinks and state file, read synchronously at process start.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- join account home and state paths.
import * as NodePath from "node:path";

import {
  ProviderInstanceId,
  ProviderSessionId,
  type ServerProviderUsageLimits,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";

import { isAccountStateWriting, writeAccountState } from "./accountStateFile.ts";
import { connectionBoxId, connectionOnBox } from "./remote/sessionBoxConnection.ts";

const MAIN_CODEX_ACCOUNT = "main";
/** The Codex provider instance t4 clients run (settings.json `providerInstances.codex`). */
export const CODEX_INSTANCE_ID = "codex";
const CODEX_ACCOUNT_SESSION_PREFIX = "provider-session:codex:t4-acct:";
const UNKNOWN_RESET_MS = 60 * 60 * 1000;

export interface CodexAccount {
  /** Account key (e.g. `fleet-1`, `usa-1`, or `main` for `~/.codex`). */
  readonly key: string;
  /** Shadow `CODEX_HOME` directory; undefined for `main` (`~/.codex`). */
  readonly home?: string;
  readonly label?: string;
}

export interface CodexAuthInfo {
  readonly accountId: string | null;
  readonly userId: string | null;
  readonly email: string | null;
  readonly plan: string | null;
  readonly hasCredentials: boolean;
}

export interface CodexRolloutOwner {
  readonly accountId: string | null;
  readonly userId: string | null;
}

interface AccountEntry {
  readonly key: string;
  readonly home?: string;
  readonly label?: string;
}

const KNOWN_SHARED_DIRECTORIES = [
  "sessions",
  "archived_sessions",
  "sqlite",
  "shell_snapshots",
  "worktrees",
  "skills",
  "plugins",
  "cache",
  "logs",
  "mcp-oauth-locks",
  "thread-writer-locks",
] as const;

// Keep private auth, lock files, model caches, and the fleet accounts directory itself per-home.
const PRIVATE_ENTRY_NAMES = new Set([
  "auth.json",
  "auth.lock",
  "auth.json.lock",
  "models_cache.json",
  "t4-accounts",
]);
const PARTITIONED_MODELS_CACHE_PATTERN = /^models_cache\.[^.]+\.json$/;
const SHADOW_LOCAL_ENTRY_NAMES = new Set(["log", "memories", "tmp", ".DS_Store"]);
const REPLACEABLE_SHARED_RUNTIME_ENTRIES = new Set([
  "mcp-oauth-locks",
  "thread-writer-locks",
  ".sqlite-maintenance.lock",
]);
const BUNDLED_MARKETPLACE = "openai-bundled";

const isPrivateEntryName = (entryName: string): boolean =>
  PRIVATE_ENTRY_NAMES.has(entryName) || PARTITIONED_MODELS_CACHE_PATTERN.test(entryName);

const quoteCliArg = (value: string) => `"${value.replace(/["\\$`]/g, "\\$&")}"`;

/** Override bundled marketplace path inside a shadow home so Codex accepts plugins from `.tmp`. */
export const codexShadowLaunchArgs = (homePath: string, launchArgs: string): string => {
  const source = NodePath.join(homePath, ".tmp", "bundled-marketplaces", BUNDLED_MARKETPLACE);
  const setting = `marketplaces.${BUNDLED_MARKETPLACE}.source=${JSON.stringify(source)}`;
  const override = `-c ${quoteCliArg(setting)}`;
  if (launchArgs.includes(`marketplaces.${BUNDLED_MARKETPLACE}.source=`)) return launchArgs;
  return launchArgs.length > 0 ? `${override} ${launchArgs}` : override;
};

const fileMtimeMs = (file: string): number | null => {
  try {
    return NodeFS.statSync(file).mtimeMs;
  } catch {
    return null;
  }
};

const nonEmptyString = (value: unknown): string | null =>
  typeof value === "string" && value.trim().length > 0 ? value.trim() : null;

const decodeJwtPayload = (token: string | null): Record<string, unknown> | null => {
  if (!token) return null;
  const parts = token.split(".");
  if (parts.length < 2 || !parts[1]) return null;
  try {
    const parsed = JSON.parse(Buffer.from(parts[1], "base64url").toString("utf8"));
    return typeof parsed === "object" && parsed !== null
      ? (parsed as Record<string, unknown>)
      : null;
  } catch {
    return null;
  }
};

const sharedCodexHome = (env: NodeJS.ProcessEnv = process.env): string => {
  const explicit = env.T4_CODEX_SHARED_HOME?.trim();
  if (explicit) return NodePath.resolve(explicit);
  const home = env.HOME?.trim() || NodeOS.homedir();
  return NodePath.resolve(NodePath.join(home, ".codex"));
};

/** Parse `auth.json` inside `homeDir` to check credentials and identify account/user claims. */
export const readCodexAuthInfo = (homeDir: string): CodexAuthInfo | null => {
  const authPath = NodePath.join(homeDir, "auth.json");
  let raw: unknown;
  try {
    raw = JSON.parse(NodeFS.readFileSync(authPath, "utf8"));
  } catch {
    return null;
  }
  if (typeof raw !== "object" || raw === null) return null;
  const data = raw as {
    OPENAI_API_KEY?: unknown;
    tokens?: {
      access_token?: unknown;
      id_token?: unknown;
      account_id?: unknown;
    };
  };
  const apiKey = nonEmptyString(data.OPENAI_API_KEY);
  const accessToken = nonEmptyString(data.tokens?.access_token);
  const idToken = nonEmptyString(data.tokens?.id_token);
  if (apiKey === null && accessToken === null) {
    return { accountId: null, userId: null, email: null, plan: null, hasCredentials: false };
  }
  const idPayload = decodeJwtPayload(idToken);
  const accessPayload = decodeJwtPayload(accessToken);
  const idAuth =
    typeof idPayload?.["https://api.openai.com/auth"] === "object" &&
    idPayload["https://api.openai.com/auth"] !== null
      ? (idPayload["https://api.openai.com/auth"] as Record<string, unknown>)
      : null;
  const accessAuth =
    typeof accessPayload?.["https://api.openai.com/auth"] === "object" &&
    accessPayload["https://api.openai.com/auth"] !== null
      ? (accessPayload["https://api.openai.com/auth"] as Record<string, unknown>)
      : null;
  const accountId =
    nonEmptyString(data.tokens?.account_id) ??
    nonEmptyString(idAuth?.chatgpt_account_id) ??
    nonEmptyString(accessAuth?.chatgpt_account_id);
  const userId =
    nonEmptyString(idAuth?.chatgpt_user_id) ??
    nonEmptyString(idAuth?.user_id) ??
    nonEmptyString(accessAuth?.chatgpt_user_id) ??
    nonEmptyString(accessAuth?.user_id);
  const email = nonEmptyString(idPayload?.email) ?? nonEmptyString(accessPayload?.email);
  const plan =
    nonEmptyString(idAuth?.chatgpt_plan_type) ?? nonEmptyString(accessAuth?.chatgpt_plan_type);
  return { accountId, userId, email, plan, hasCredentials: true };
};

/**
 * Read only line 1 (`session_meta`) of a Codex rollout JSONL file to find which account/user
 * originally wrote its `encrypted_content`. Never reads the whole rollout into memory.
 */
export const readCodexRolloutOwner = (rolloutPath: string): CodexRolloutOwner | null => {
  let fd: number | null = null;
  try {
    fd = NodeFS.openSync(rolloutPath, "r");
    const chunks: Array<Buffer> = [];
    let total = 0;
    const maxBytes = 256 * 1024;
    const chunkSize = 16 * 1024;
    let firstLine: string | null = null;
    while (total < maxBytes) {
      const buf = Buffer.allocUnsafe(chunkSize);
      const read = NodeFS.readSync(fd, buf, 0, chunkSize, total);
      if (read <= 0) break;
      const slice = buf.subarray(0, read);
      const nl = slice.indexOf(0x0a);
      if (nl !== -1) {
        chunks.push(slice.subarray(0, nl));
        firstLine = Buffer.concat(chunks).toString("utf8");
        break;
      }
      chunks.push(slice);
      total += read;
    }
    if (firstLine === null && chunks.length > 0 && total < maxBytes) {
      firstLine = Buffer.concat(chunks).toString("utf8");
    }
    if (!firstLine) return null;
    const parsed = JSON.parse(firstLine) as {
      type?: unknown;
      payload?: { creator_account_id?: unknown; creator_user_id?: unknown };
    };
    if (
      parsed.type !== "session_meta" ||
      typeof parsed.payload !== "object" ||
      parsed.payload === null
    )
      return null;
    return {
      accountId: nonEmptyString(parsed.payload.creator_account_id),
      userId: nonEmptyString(parsed.payload.creator_user_id),
    };
  } catch {
    return null;
  } finally {
    if (fd !== null) {
      try {
        NodeFS.closeSync(fd);
      } catch {
        // Ignore close error.
      }
    }
  }
};

/**
 * Whether a rollout file's recorded creator matches `account`. Returns `true` when either side
 * lacks identifying claims (so synthetic test fixtures and legacy rollouts keep working); returns
 * `false` when an account or user id is known on both sides and differs.
 */
export const codexRolloutMatchesAccount = (
  rolloutPath: string,
  account: CodexAccount,
  env: NodeJS.ProcessEnv = process.env,
): boolean => {
  const owner = readCodexRolloutOwner(rolloutPath);
  if (owner === null || (owner.accountId === null && owner.userId === null)) return true;
  const auth = readCodexAuthInfo(account.home ?? sharedCodexHome(env));
  if (auth === null) return true;
  if (owner.accountId !== null && auth.accountId !== null && owner.accountId !== auth.accountId) {
    return false;
  }
  if (owner.userId !== null && auth.userId !== null && owner.userId !== auth.userId) {
    return false;
  }
  return true;
};

let listCache: {
  file: string;
  mtimeMs: number | null;
  entries: ReadonlyArray<AccountEntry>;
} | null = null;

const listFromFile = (file: string): ReadonlyArray<AccountEntry> | null => {
  const mtimeMs = fileMtimeMs(file);
  if (mtimeMs === null) return null;
  if (listCache?.file === file && listCache.mtimeMs === mtimeMs) return listCache.entries;
  let entries: ReadonlyArray<AccountEntry> | null = null;
  try {
    const saved = JSON.parse(NodeFS.readFileSync(file, "utf8")) as { accounts?: unknown };
    if (Array.isArray(saved.accounts)) {
      entries = saved.accounts.flatMap((a): AccountEntry[] => {
        const entry = a as { key?: unknown; home?: unknown; label?: unknown };
        const key = nonEmptyString(entry.key);
        if (key === null) return [];
        const label = nonEmptyString(entry.label) ?? undefined;
        if (key === MAIN_CODEX_ACCOUNT) {
          return [{ key: MAIN_CODEX_ACCOUNT, ...(label ? { label } : {}) }];
        }
        const home = nonEmptyString(entry.home);
        return home !== null ? [{ key, home, ...(label ? { label } : {}) }] : [];
      });
    }
  } catch {
    // Mid-write or unreadable: keep the last good list.
    return listCache?.file === file ? listCache.entries : null;
  }
  if (entries === null) return null;
  const seen = new Set<string>();
  const deduped = entries.filter((entry) => !seen.has(entry.key) && seen.add(entry.key));
  listCache = { file, mtimeMs, entries: deduped };
  return deduped;
};

const accountList = (env: NodeJS.ProcessEnv): ReadonlyArray<AccountEntry> | null => {
  const listFile = env.T4_CODEX_ACCOUNTS_FILE?.trim();
  if (!listFile) return null;
  return listFromFile(listFile);
};

/** True when `T4_CODEX_ACCOUNTS_FILE` exists and configures at least one Codex account. */
export const hasCodexAccounts = (env: NodeJS.ProcessEnv = process.env): boolean => {
  const entries = accountList(env);
  return entries !== null && entries.length > 0;
};

const statePath = (env: NodeJS.ProcessEnv): string | null => {
  const explicit = env.T4_CODEX_ACCOUNTS_STATE?.trim();
  if (explicit) return explicit;
  const listFile = env.T4_CODEX_ACCOUNTS_FILE?.trim();
  return listFile ? NodePath.join(NodePath.dirname(listFile), "state.json") : null;
};

let stateCache: {
  file: string;
  mtimeMs: number | null;
  exhaustedUntil: Map<string, number>;
} | null = null;

const readMarks = (value: unknown): Map<string, number> => {
  const marks = new Map<string, number>();
  if (typeof value !== "object" || value === null) return marks;
  for (const [key, until] of Object.entries(value)) {
    if (typeof until === "number" && Number.isFinite(until)) marks.set(key, until);
  }
  return marks;
};

const loadState = (env: NodeJS.ProcessEnv): Map<string, number> => {
  const file = statePath(env);
  if (file === null) return new Map();
  if (stateCache !== null && stateCache.file === file && isAccountStateWriting(file)) {
    return stateCache.exhaustedUntil;
  }
  const mtimeMs = fileMtimeMs(file);
  if (stateCache !== null && stateCache.file === file && stateCache.mtimeMs === mtimeMs) {
    return stateCache.exhaustedUntil;
  }
  let marks = new Map<string, number>();
  if (mtimeMs !== null) {
    try {
      const saved = JSON.parse(NodeFS.readFileSync(file, "utf8")) as Record<string, unknown>;
      marks = readMarks(saved.exhaustedUntil);
    } catch {
      // Mid-write or unreadable: keep cached state for the same file if available.
      if (stateCache !== null && stateCache.file === file) return stateCache.exhaustedUntil;
    }
  }
  stateCache = { file, mtimeMs, exhaustedUntil: marks };
  return marks;
};

const saveState = (env: NodeJS.ProcessEnv, marks: Map<string, number>) => {
  const file = statePath(env);
  const cached = stateCache;
  if (file === null || cached === null) return;
  writeAccountState(file, { exhaustedUntil: Object.fromEntries(marks) }, (mtimeMs) => {
    cached.mtimeMs = mtimeMs;
  });
};

const entryHasCredentials = (entry: AccountEntry, env: NodeJS.ProcessEnv): boolean => {
  const dir = entry.home ?? sharedCodexHome(env);
  return readCodexAuthInfo(dir)?.hasCredentials === true;
};

const toCodexAccount = (entry: AccountEntry): CodexAccount => ({
  key: entry.key,
  ...(entry.home === undefined ? {} : { home: entry.home }),
  ...(entry.label === undefined ? {} : { label: entry.label }),
});

export const codexAccountSessionId = (key: string): ProviderSessionId =>
  ProviderSessionId.make(`${CODEX_ACCOUNT_SESSION_PREFIX}${key}`);

// t4 fork (AI-770): per-box Codex providerSessionId (`provider-session:codex:t4-acct:<key>:box:<boxId>`).
export const codexAccountSessionBoxId = (key: string, boxId: string): ProviderSessionId =>
  connectionOnBox(codexAccountSessionId(key), boxId);

export const codexAccountFromSessionId = (sessionId: string | null | undefined): string | null => {
  if (typeof sessionId !== "string" || !sessionId.startsWith(CODEX_ACCOUNT_SESSION_PREFIX)) {
    return null;
  }
  const key = connectionOnBox(sessionId, null).slice(CODEX_ACCOUNT_SESSION_PREFIX.length);
  return key.length > 0 ? key : null;
};

export const codexAccountByKey = (
  key: string,
  env: NodeJS.ProcessEnv = process.env,
): CodexAccount | null => {
  const entries = accountList(env);
  if (entries === null) return null;
  const entry = entries.find((candidate) => candidate.key === key);
  return entry === undefined ? null : toCodexAccount(entry);
};

export const isCodexAccountExhausted = (
  key: string,
  nowMs: number,
  env: NodeJS.ProcessEnv = process.env,
): boolean => {
  const entries = accountList(env);
  if (entries === null || entries.length === 0) return false;
  const entry = entries.find((candidate) => candidate.key === key);
  // Taken off the list or missing auth.json: move threads off it.
  if (entry === undefined || !entryHasCredentials(entry, env)) return true;
  return (loadState(env).get(key) ?? 0) > nowMs;
};

/**
 * First listed Codex account with credentials that is not used up; with none, the account with
 * credentials freeing soonest (so Codex reports its real limit instead of "Not signed in"), or
 * finally the first listed account / `main`. `preferred` is tried first.
 */
export const pickCodexAccount = (
  nowMs: number,
  env: NodeJS.ProcessEnv = process.env,
  preferred: string | null = null,
): CodexAccount => {
  const entries = accountList(env);
  if (entries === null || entries.length === 0) return { key: MAIN_CODEX_ACCOUNT };
  const marks = loadState(env);
  let soonest: { account: CodexAccount; until: number } | null = null;
  const inOrder = entries.toSorted(
    (a, b) => Number(b.key === preferred) - Number(a.key === preferred),
  );
  for (const entry of inOrder) {
    if (!entryHasCredentials(entry, env)) continue;
    const until = marks.get(entry.key) ?? 0;
    const account = toCodexAccount(entry);
    if (until <= nowMs) return account;
    if (soonest === null || until < soonest.until) {
      soonest = { account, until };
    }
  }
  if (soonest !== null) return soonest.account;
  return toCodexAccount(entries[0]!);
};

/**
 * Keep a thread's current Codex account session while that account is still listed, has
 * credentials, and is not used up; otherwise move it to `pickCodexAccount(nowMs)`. `preferred` goes
 * before both while it can run. Either way the session is the one on the thread's Session Box, or on
 * this machine without a box.
 */
export const resolveCodexReusableSessionId = (
  existingSessionId: ProviderSessionId | null,
  nowMs: number,
  env: NodeJS.ProcessEnv = process.env,
  boxId: string | null = null,
  preferred: string | null = null,
): ProviderSessionId | null => {
  const currentKey = codexAccountFromSessionId(existingSessionId);
  if (hasCodexAccounts(env)) {
    const key = [preferred, currentKey].find(
      (candidate) => candidate !== null && !isCodexAccountExhausted(candidate, nowMs, env),
    );
    return connectionOnBox(
      existingSessionId !== null && key != null && key === currentKey
        ? existingSessionId
        : codexAccountSessionId(key ?? pickCodexAccount(nowMs, env).key),
      boxId,
    );
  }
  if (existingSessionId === null && boxId === null) return null;
  if (existingSessionId !== null && connectionBoxId(existingSessionId) === boxId) {
    return existingSessionId;
  }
  if (boxId !== null) return codexAccountSessionBoxId(MAIN_CODEX_ACCOUNT, boxId);
  // t4 fork (AI-831): back from a deleted box, share the connection every thread without one uses.
  return IdAllocator.derive.providerSession({
    providerInstanceId: ProviderInstanceId.make(CODEX_INSTANCE_ID),
  });
};

const shadowMemo = new Map<
  string,
  { readonly sharedHome: string; readonly sharedMtimeMs: number }
>();

/**
 * Materialize a shadow `CODEX_HOME` at `homeDir`: private `auth.json` + locks + model caches,
 * symlinks into `~/.codex` for everything else (sessions, sqlite, skills, config, rules, ...).
 * Idempotent and fast when `~/.codex`'s directory mtime has not changed.
 */
export const ensureCodexShadowHome = (
  homeDir: string,
  env: NodeJS.ProcessEnv = process.env,
): void => {
  const effective = NodePath.resolve(homeDir);
  const shared = sharedCodexHome(env);
  if (effective === shared) return;

  try {
    NodeFS.mkdirSync(shared, { recursive: true });
    NodeFS.mkdirSync(effective, { recursive: true });
    for (const dir of KNOWN_SHARED_DIRECTORIES) {
      NodeFS.mkdirSync(NodePath.join(shared, dir), { recursive: true });
    }
  } catch {
    return;
  }

  const sharedMtimeMs = fileMtimeMs(shared) ?? 0;
  const cached = shadowMemo.get(effective);
  if (
    cached !== undefined &&
    cached.sharedHome === shared &&
    cached.sharedMtimeMs === sharedMtimeMs &&
    fileMtimeMs(NodePath.join(effective, "sessions")) !== null
  ) {
    return;
  }

  let sharedEntries: ReadonlyArray<string> = [];
  let shadowEntries: ReadonlyArray<string> = [];
  try {
    sharedEntries = NodeFS.readdirSync(shared);
    shadowEntries = NodeFS.readdirSync(effective);
  } catch {
    return;
  }

  // Never keep symlinks for private lock/cache entries inside a shadow home.
  for (const name of shadowEntries) {
    if (name === "auth.json" || !isPrivateEntryName(name)) continue;
    const p = NodePath.join(effective, name);
    try {
      if (NodeFS.lstatSync(p).isSymbolicLink()) NodeFS.unlinkSync(p);
    } catch {
      // Ignore transient errors.
    }
  }

  const toLink = new Set<string>(KNOWN_SHARED_DIRECTORIES);
  for (const name of sharedEntries) {
    if (!isPrivateEntryName(name) && !SHADOW_LOCAL_ENTRY_NAMES.has(name)) {
      toLink.add(name);
    }
  }

  for (const name of toLink) {
    if (isPrivateEntryName(name)) continue;
    const target = NodePath.join(shared, name);
    const link = NodePath.join(effective, name);
    let stat: NodeFS.Stats | null = null;
    try {
      stat = NodeFS.lstatSync(link);
    } catch {
      stat = null;
    }
    if (stat === null) {
      try {
        NodeFS.symlinkSync(target, link);
      } catch {
        // Ignore race with another worker creating the same link.
      }
      continue;
    }
    if (stat.isSymbolicLink()) {
      try {
        const current = NodePath.resolve(NodePath.dirname(link), NodeFS.readlinkSync(link));
        if (current !== target) {
          NodeFS.unlinkSync(link);
          NodeFS.symlinkSync(target, link);
        }
      } catch {
        // Ignore transient race.
      }
      continue;
    }
    if (REPLACEABLE_SHARED_RUNTIME_ENTRIES.has(name)) {
      try {
        if (name === "thread-writer-locks") {
          const locks = NodeFS.readdirSync(link);
          if (locks.some((entry) => entry.endsWith(".lock") && entry !== ".coordination.lock")) {
            continue;
          }
        }
        NodeFS.rmSync(link, { recursive: true, force: true });
        NodeFS.symlinkSync(target, link);
      } catch {
        // Leave in place if another process holds it.
      }
    }
  }

  // Seed models_cache.json from shared home if absent so turn 1 has cleaned base instructions.
  const shadowModelsCache = NodePath.join(effective, "models_cache.json");
  const sharedModelsCache = NodePath.join(shared, "models_cache.json");
  if (fileMtimeMs(shadowModelsCache) === null && fileMtimeMs(sharedModelsCache) !== null) {
    try {
      NodeFS.copyFileSync(sharedModelsCache, shadowModelsCache);
    } catch {
      // Best effort; loadCleanedCodexBaseInstructions also falls back to ~/.codex.
    }
  }

  shadowMemo.set(effective, { sharedHome: shared, sharedMtimeMs });
};

export const codexAccountEnvironment = (
  environment: NodeJS.ProcessEnv,
  account: CodexAccount,
): NodeJS.ProcessEnv =>
  account.home === undefined ? environment : { ...environment, CODEX_HOME: account.home };

/**
 * For side processes (provider status check, usage probe, skills probe, text generation): use the
 * account a new session would get, else the first listed account with credentials (a used-up
 * account still signs in).
 */
export const codexSideProcessLaunch = (
  settings: { readonly homePath: string; readonly launchArgs: string },
  environment: NodeJS.ProcessEnv,
  nowMs: number,
  env: NodeJS.ProcessEnv = process.env,
): {
  readonly homePath: string;
  readonly launchArgs: string;
  readonly environment: NodeJS.ProcessEnv;
  /** The listed account it runs on and its used-up mark; absent without t4 Codex accounts. */
  readonly account?: { readonly key: string; readonly markedUntil: number | undefined };
} => {
  if (!hasCodexAccounts(env)) {
    return {
      homePath: settings.homePath,
      launchArgs: settings.launchArgs,
      environment,
    };
  }
  const picked = pickCodexAccount(nowMs, env);
  const account = { key: picked.key, markedUntil: loadState(env).get(picked.key) };
  if (picked.home === undefined) {
    return {
      homePath: settings.homePath,
      launchArgs: settings.launchArgs,
      environment,
      account,
    };
  }
  ensureCodexShadowHome(picked.home, env);
  return {
    account,
    homePath: picked.home,
    launchArgs: codexShadowLaunchArgs(picked.home, settings.launchArgs),
    environment: codexAccountEnvironment(environment, picked),
  };
};

/**
 * Marks `key` used up until `resetAtMs` (an hour if unknown). Returns when the thread can go on:
 * `nowMs` when another configured account with credentials is free, else the earliest reset;
 * `undefined` without t4 Codex accounts.
 */
export const markCodexAccountExhausted = (
  key: string,
  resetAtMs: number | null,
  nowMs: number,
  env: NodeJS.ProcessEnv = process.env,
): number | undefined => {
  const entries = accountList(env);
  if (entries === null || entries.length === 0) return undefined;
  const marks = loadState(env);
  marks.set(key, resetAtMs !== null && resetAtMs > nowMs ? resetAtMs : nowMs + UNKNOWN_RESET_MS);
  saveState(env, marks);
  const available = entries.filter((entry) => entryHasCredentials(entry, env));
  if (available.length === 0) return nowMs + UNKNOWN_RESET_MS;
  const untils = available.map((entry) => marks.get(entry.key) ?? 0);
  if (untils.some((at) => at <= nowMs)) return nowMs;
  return Math.min(...untils);
};

/**
 * Ends an account's used-up mark when a usage reading shows room (AI-932): after an early reset it
 * would otherwise count as used up until the reset first named. `account` is from before the reading,
 * so a mark made meanwhile stays. A limit that names models does not use up the account.
 */
export const endCodexAccountMark = (
  { key, markedUntil }: { readonly key: string; readonly markedUntil: number | undefined },
  usage: Pick<ServerProviderUsageLimits, "windows" | "unavailable">,
  env: NodeJS.ProcessEnv = process.env,
): void => {
  const windows = usage.windows.filter((window) => window.modelIds === undefined);
  if (usage.unavailable !== undefined || windows.length === 0) return;
  if (windows.some((window) => (window.usedPercent ?? 100) >= 100)) return;
  const marks = loadState(env);
  if (marks.get(key) === markedUntil && marks.delete(key)) saveState(env, marks);
};

/** Whether a limit on `current` hands the thread to another Codex account at once. */
export const anotherCodexAccountFree = (
  current: string,
  nowMs: number,
  env: NodeJS.ProcessEnv = process.env,
): boolean => {
  const entries = accountList(env);
  if (entries === null || entries.length === 0) return false;
  const marks = loadState(env);
  return entries.some(
    (entry) =>
      entry.key !== current &&
      entryHasCredentials(entry, env) &&
      (marks.get(entry.key) ?? 0) <= nowMs,
  );
};

/** Earliest reset across configured Codex accounts with credentials. Zero or a past time means a seat is available. */
export const codexAccountsBlockedUntil = (env: NodeJS.ProcessEnv = process.env): number => {
  const entries = accountList(env);
  if (entries === null || entries.length === 0) return 0;
  const marks = loadState(env);
  let earliest = Infinity;
  for (const entry of entries) {
    if (!entryHasCredentials(entry, env)) continue;
    earliest = Math.min(earliest, marks.get(entry.key) ?? 0);
  }
  return earliest;
};

/** The logins a session can open on, in the order new ones try them, and until when each is used up. */
export const codexLogins = (
  env: NodeJS.ProcessEnv,
): ReadonlyArray<{ readonly key: string; readonly until: number }> => {
  const marks = loadState(env);
  return (accountList(env) ?? [])
    .filter((entry) => entryHasCredentials(entry, env))
    .map(({ key }) => ({ key, until: marks.get(key) ?? 0 }));
};

/** Whether every configured Codex account with credentials is used up; false without t4 accounts. */
export const everyCodexAccountUsedUp = (
  nowMs: number,
  env: NodeJS.ProcessEnv = process.env,
): boolean => codexAccountsBlockedUntil(env) > nowMs;

/** Test hook: forget cached account list, state, and shadow home memoization. */
export const resetCodexAccountState = (): void => {
  listCache = null;
  stateCache = null;
  shadowMemo.clear();
};
