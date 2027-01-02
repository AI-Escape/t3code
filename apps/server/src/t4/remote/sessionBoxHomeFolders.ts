// oxlint-disable effecttsgo/node-builtin-import -- streamed file I/O and tar for the two home folders.
// oxlint-disable effecttsgo/global-timers -- short pause between retries of one box request.
/**
 * t4 fork (AI-807, AI-818, AI-819): the two folders in a Session Box's home that mserv keeps,
 * `~/private` and `~/artifacts`, and the copies T3 makes itself: box -> mserv before a box's disk
 * may be deleted, and mserv -> box for files too big for the bootstrap bundle. All of them compare
 * file lists, so none depends on what a box says about itself.
 */
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeUtil from "node:util";
import * as NodeZlib from "node:zlib";

import * as DateTime from "effect/DateTime";

import * as LaunchProcess from "../launchProcess.ts";
import {
  agentFsList,
  agentFsRead,
  agentFsStat,
  agentFsWriteFile,
  agentHealth,
  isBoxNotBootstrappedError,
  runRemoteCommand,
  type SessionBoxTarget,
} from "./RemoteProcessTransport.ts";
import {
  isExcludedArtifactDir,
  isUnsafeArtifactSegment,
  normalizeSafeArtifactRelPath,
} from "./sessionBoxArtifactRules.ts";
import { inFileTurn, replaceFile, withCopySlot } from "./sessionBoxFileWrites.ts";

const REMOTE_HOME = "/home/max";
const gunzip = NodeUtil.promisify(NodeZlib.gunzip);
const PULL_YIELDED = "box_needed";
const PULL_INTERRUPTED = "interrupted";
// Kept from when a pull covered ~/private alone (AI-818); it now means either folder ran out of time.
const PULL_TIMEOUT = "private_pull_timeout";
const PULL_STOP_REASONS: ReadonlySet<string> = new Set([
  PULL_YIELDED,
  PULL_INTERRUPTED,
  PULL_TIMEOUT,
]);
// 16 in parallel copied 240 small files/s from a real box against 11/s one at a time (AI-818).
const PULL_CONCURRENCY = 16;
const PULL_RANGE_BYTES = 4 * 1024 * 1024;
const PULL_REQUEST_TIMEOUT_MS = 20_000;
const PULL_REQUEST_ATTEMPTS = 3;
const PULL_MAX_FAILED_FILES = 20;
const LOCAL_FREE_SPACE_FLOOR_BYTES = 2 * 1024 * 1024 * 1024;
const BOX_FREE_SPACE_FLOOR_BYTES = 5 * 1024 * 1024 * 1024;
const MTIME_TOLERANCE_MS = 1_000;
// A box can hold 100,000 files mserv already has; one at a time each waits for T3's busy thread.
const COMPARE_AT_ONCE = 32;
// AI-835: a folder's list is one request and a file is two, all through that thread. With 200 boxes
// running, 25,000 files did not fit in five minutes, so one command on the box brings many at once.
const COMMAND_LIMIT_MS = 5 * 60_000;
const COMMAND_STOP_GRACE_MS = 2_000;
const LIST_MAX_BYTES = 128 * 1024 * 1024;
const ARCHIVE_MIN_FILES = 50;
const ARCHIVE_MAX_FILES = 2_000;
const ARCHIVE_MAX_BYTES = 16 * 1024 * 1024;
const ARCHIVE_FILE_MAX_BYTES = 1024 * 1024;
const MAX_NOTED_NAMES = 20;
// The box's own 10-second copy of ~/artifacts leaves larger files out (t4 `remote/session-agent`).
const BOX_ARTIFACT_COPY_MAX_BYTES = 16 * 1024 * 1024;
const RESTORE_LIST_LIMIT_MS = 60_000;
const UNPACK_LIST_LIMIT_MS = 15_000;
const RESTORE_UNPACK_TIMEOUT_MS = 10 * 60_000;

const sha256Hex = (data: Buffer | string): string =>
  NodeCrypto.createHash("sha256").update(data).digest("hex");

const reasonOf = (cause: unknown): string =>
  cause instanceof Error ? cause.message : String(cause);

// Parity with remote/session-agent/ ~/private/ path filter (AI-807).
const PRIVATE_EXCLUDED_DIR_SEGMENTS: ReadonlySet<string> = new Set([
  ".ssh",
  ".aws",
  ".gnupg",
  "t4-secrets",
  "secrets",
  "credentials",
  "node_modules",
  ".git",
  ".venv",
  "__pycache__",
  "plaud",
]);

const PRIVATE_FORBIDDEN_BASENAME_RE =
  /(^|\.)env($|\.)|\.(pem|key|p12|pfx|jks|keystore|gpg|asc|ovpn|kdbx)$|^id_(rsa|dsa|ecdsa|ed25519)|private[._-]?key/i;

export function isUnsafePrivateSegment(seg: string): boolean {
  const trimmed = seg.trim();
  return (
    !trimmed ||
    seg === "." ||
    seg === ".." ||
    seg.startsWith(".") ||
    trimmed.startsWith(".") ||
    /[\0\r\n\\]/.test(seg)
  );
}

export function isExcludedPrivateDirSegment(seg: string): boolean {
  return PRIVATE_EXCLUDED_DIR_SEGMENTS.has(seg.trim().toLowerCase());
}

function isForbiddenPrivateBasename(base: string): boolean {
  const trimmed = base.trim();
  return (
    !trimmed ||
    PRIVATE_FORBIDDEN_BASENAME_RE.test(base) ||
    PRIVATE_FORBIDDEN_BASENAME_RE.test(trimmed)
  );
}

export function normalizeSafePrivateRelPath(rawRelPath: string): string | null {
  if (
    !rawRelPath ||
    /[\0\r\n\\]/.test(rawRelPath) ||
    rawRelPath.startsWith("/") ||
    rawRelPath.endsWith("/")
  ) {
    return null;
  }
  const segments = rawRelPath.split("/");
  if (segments.length === 0) return null;
  for (let i = 0; i < segments.length; i += 1) {
    const seg = segments[i]!;
    if (isUnsafePrivateSegment(seg)) return null;
    if (i < segments.length - 1 && isExcludedPrivateDirSegment(seg)) return null;
  }
  const base = segments[segments.length - 1]!;
  if (isForbiddenPrivateBasename(base)) return null;
  return segments.join("/");
}

interface RemoteFile {
  readonly rel: string;
  readonly size: number;
  readonly mtimeMs: number | null;
}

/** `mserv_stays`: both sides changed and mserv's is the one to keep. `copy_beside`: keep both. */
type CopyDecision = "copied" | "mserv_stays" | "copy" | "copy_beside";

/** What differs between the two folders; everything that lists, compares or copies takes one. */
export interface HomeFolder {
  readonly name: "private" | "artifacts";
  readonly isUnsafeSegment: (name: string) => boolean;
  readonly isExcludedDir: (name: string, parent: string | undefined) => boolean;
  readonly safeRelPath: (relPath: string) => string | null;
  readonly fileMode: (mode: number | null | undefined) => number;
  readonly dirMode: number;
  /** Tightens folders and files that others can read, and refuses every link on the way. */
  readonly ownerOnly: boolean;
  readonly decideCopy: (local: NodeFS.Stats, remote: RemoteFile) => CopyDecision;
}

const isNewerOnMserv = (local: { readonly mtimeMs: number }, remoteMtimeMs: number): boolean =>
  local.mtimeMs > remoteMtimeMs + MTIME_TOLERANCE_MS;

const isSameTime = (local: NodeFS.Stats, remoteMtimeMs: number): boolean =>
  Math.abs(local.mtimeMs - remoteMtimeMs) <= MTIME_TOLERANCE_MS;

export const PRIVATE_FOLDER: HomeFolder = {
  name: "private",
  isUnsafeSegment: isUnsafePrivateSegment,
  isExcludedDir: isExcludedPrivateDirSegment,
  safeRelPath: normalizeSafePrivateRelPath,
  fileMode: (mode) => (mode != null && (mode & 0o100) !== 0 ? 0o700 : 0o600),
  dirMode: 0o700,
  ownerOnly: true,
  decideCopy: (local, { size, mtimeMs }) =>
    mtimeMs !== null &&
    (isNewerOnMserv(local, mtimeMs) || (local.size === size && isSameTime(local, mtimeMs)))
      ? "copied"
      : "copy",
};

export const ARTIFACTS_FOLDER: HomeFolder = {
  name: "artifacts",
  isUnsafeSegment: isUnsafeArtifactSegment,
  isExcludedDir: isExcludedArtifactDir,
  safeRelPath: normalizeSafeArtifactRelPath,
  // t4-ui serves these on /dl/ as another user.
  fileMode: () => 0o644,
  dirMode: 0o755,
  ownerOnly: false,
  // The box's 10-second copy gives a file its arrival time on mserv, so "newer on mserv" alone does
  // not mean it is the same file: an empty early copy looks newer than an 83 MB file with an old date.
  decideCopy: (local, { size, mtimeMs }) => {
    if (mtimeMs === null) return "copy";
    const newer = isNewerOnMserv(local, mtimeMs);
    if (local.size === size) return newer || isSameTime(local, mtimeMs) ? "copied" : "copy";
    if (!newer) return "copy";
    // The box sent its own version of a small file, so mserv's was written after it. Only this check
    // and threads on mserv write larger ones, so their time is the file's own.
    if (size <= BOX_ARTIFACT_COPY_MAX_BYTES || local.size > BOX_ARTIFACT_COPY_MAX_BYTES) {
      return "mserv_stays";
    }
    return local.size > 0 ? "copy_beside" : "copy";
  },
};

export interface HomeFileEntry {
  readonly rel: string;
  readonly size: number;
  readonly mtimeMs: number;
}

export type TreeEntry =
  | { readonly kind: "folder"; readonly rel: string }
  | { readonly kind: "file"; readonly rel: string; readonly size: number; readonly mtimeMs: number }
  | { readonly kind: "link"; readonly rel: string; readonly target: string };

/** Keeps an entry's place in the order until the disk has answered. */
interface TreeSlot {
  entry: TreeEntry | null;
  inside: Array<TreeSlot> | null;
}

/**
 * Everything under `root`, a folder before what is in it and each folder in name order; links are
 * never followed, and what cannot be read is left out. Each look at the disk waits about 28 ms for
 * T3's busy thread, so the whole tree shares `COMPARE_AT_ONCE` looks (AI-893). Not more: an issue's
 * folder in `~/artifacts` can hold a million files.
 */
export async function listTree(
  root: string,
  options: {
    /** Starts every `rel`. */
    readonly relPrefix?: string;
    readonly skips: (entry: NodeFS.Dirent, rel: string) => boolean;
    /** A folder that is named but not looked into. */
    readonly staysOutOf?: (name: string, parent: string | undefined) => boolean;
  },
): Promise<Array<TreeEntry>> {
  const top: Array<TreeSlot> = [];
  const queue: Array<() => Promise<void>> = [];

  const list = async (dir: string, relPrefix: string, into: Array<TreeSlot>) => {
    let entries: Array<NodeFS.Dirent>;
    try {
      entries = (await NodeFS.promises.readdir(dir, { withFileTypes: true })).toSorted((a, b) =>
        a.name.localeCompare(b.name),
      );
    } catch {
      return;
    }
    const parent = relPrefix.split("/").at(-1);
    for (const entry of entries) {
      const rel = relPrefix ? `${relPrefix}/${entry.name}` : entry.name;
      if (options.skips(entry, rel)) continue;
      const slot: TreeSlot = { entry: null, inside: null };
      into.push(slot);
      queue.push(() => look(NodePath.join(dir, entry.name), rel, parent, slot));
    }
  };
  const look = async (full: string, rel: string, parent: string | undefined, slot: TreeSlot) => {
    try {
      const st = await NodeFS.promises.lstat(full);
      if (st.isSymbolicLink()) {
        slot.entry = { kind: "link", rel, target: await NodeFS.promises.readlink(full) };
      } else if (st.isDirectory()) {
        slot.entry = { kind: "folder", rel };
        if (!options.staysOutOf?.(NodePath.basename(full), parent)) {
          slot.inside = [];
          await list(full, rel, slot.inside);
        }
      } else if (st.isFile()) {
        slot.entry = { kind: "file", rel, size: st.size, mtimeMs: st.mtimeMs };
      }
    } catch {
      // Gone or unreadable.
    }
  };
  queue.push(() => list(root, options.relPrefix ?? "", top));
  await drainQueue(queue, COMPARE_AT_ONCE, (next) => next());

  const found: Array<TreeEntry> = [];
  const collect = (slots: ReadonlyArray<TreeSlot>) => {
    for (const { entry, inside } of slots) {
      if (entry === null) continue;
      found.push(entry);
      if (inside !== null) collect(inside);
    }
  };
  collect(top);
  return found;
}

/** Every file under `folderName` on mserv that may be copied. */
export async function collectSafeFiles(
  folder: HomeFolder,
  root: string,
  folderName: string,
): Promise<Array<HomeFileEntry>> {
  const folderRoot = NodePath.join(root, folderName);
  try {
    if (!(await NodeFS.promises.lstat(folderRoot)).isDirectory()) return [];
  } catch {
    return [];
  }
  const entries = await listTree(folderRoot, {
    relPrefix: folderName,
    skips: (entry) => entry.isSymbolicLink() || folder.isUnsafeSegment(entry.name),
    staysOutOf: folder.isExcludedDir,
  });
  return entries.flatMap((entry) =>
    entry.kind === "file" && folder.safeRelPath(entry.rel) !== null
      ? [{ rel: entry.rel, size: entry.size, mtimeMs: entry.mtimeMs }]
      : [],
  );
}

interface InvalidPlace {
  readonly kind: "invalid";
  readonly failure: "validation" | "write";
  readonly reason: string;
  readonly cause?: unknown;
}

type LocalDir =
  | { readonly kind: "dir"; readonly path: string }
  | { readonly kind: "missing" }
  | InvalidPlace;

type LocalFile =
  | { readonly kind: "missing"; readonly path: string | null }
  | { readonly kind: "file"; readonly path: string; readonly stat: NodeFS.Stats }
  | InvalidPlace;

interface LocateOptions {
  /** Makes missing parent folders. */
  readonly create: boolean;
  /** Closes parent folders that others can read, as `create` does too. */
  readonly tighten?: boolean;
  /** Answers already given for a folder; only while nothing is written. */
  readonly seen?: Map<string, LocalDir>;
}

const errorCode = (cause: unknown): unknown => (cause as { readonly code?: unknown })?.code;

const placeLabel = (folder: HomeFolder, rel: string): string =>
  rel === "" ? `~/${folder.name}` : `~/${folder.name}/${rel}`;

/** Where a link in `~/artifacts` leads, as long as it stays inside that folder. */
async function followInsideLink(
  folder: HomeFolder,
  homeDir: string,
  path: string,
  label: string,
): Promise<LocalDir> {
  try {
    const real = await NodeFS.promises.realpath(path);
    const root = await NodeFS.promises.realpath(NodePath.resolve(homeDir, folder.name));
    if (real !== root && !real.startsWith(`${root}${NodePath.sep}`)) {
      return {
        kind: "invalid",
        failure: "validation",
        reason: `${label} links outside ~/${folder.name}`,
      };
    }
    return (await NodeFS.promises.stat(real)).isDirectory()
      ? { kind: "dir", path: real }
      : { kind: "invalid", failure: "write", reason: `non-directory blocking ${label}` };
  } catch (cause) {
    return { kind: "invalid", failure: "write", reason: `broken link at ${label}`, cause };
  }
}

async function inspectDir(
  folder: HomeFolder,
  homeDir: string,
  relDir: string,
  options: LocateOptions,
): Promise<LocalDir> {
  const label = placeLabel(folder, relDir);
  let path: string;
  if (relDir === "") {
    path = NodePath.resolve(homeDir, folder.name);
  } else {
    const slash = relDir.lastIndexOf("/");
    const parent = await locateDir(
      folder,
      homeDir,
      slash < 0 ? "" : relDir.slice(0, slash),
      options,
    );
    if (parent.kind !== "dir") return parent;
    path = NodePath.join(parent.path, relDir.slice(slash + 1));
  }
  let st: NodeFS.Stats;
  try {
    st = await NodeFS.promises.lstat(path);
  } catch (cause) {
    if (errorCode(cause) !== "ENOENT") {
      return { kind: "invalid", failure: "write", reason: `failed inspecting ${label}`, cause };
    }
    if (!options.create) return { kind: "missing" };
    try {
      if (relDir === "") await NodeFS.promises.mkdir(homeDir, { recursive: true });
      await NodeFS.promises.mkdir(path, { mode: folder.dirMode });
      await NodeFS.promises.chmod(path, folder.dirMode);
      return { kind: "dir", path };
    } catch (mkdirCause) {
      // Another file for the same new folder made it first; look at what is there now.
      if (errorCode(mkdirCause) === "EEXIST") return inspectDir(folder, homeDir, relDir, options);
      return {
        kind: "invalid",
        failure: "write",
        reason: `failed creating ${label}`,
        cause: mkdirCause,
      };
    }
  }
  if (st.isSymbolicLink()) {
    return folder.ownerOnly
      ? { kind: "invalid", failure: "validation", reason: `symlink rejected at ${label}` }
      : followInsideLink(folder, homeDir, path, label);
  }
  if (!st.isDirectory()) {
    return { kind: "invalid", failure: "write", reason: `non-directory blocking ${label}` };
  }
  if ((options.create || options.tighten) && folder.ownerOnly && (st.mode & 0o077) !== 0) {
    try {
      await NodeFS.promises.chmod(path, 0o700);
    } catch (cause) {
      return {
        kind: "invalid",
        failure: "write",
        reason: `failed tightening ${label} mode`,
        cause,
      };
    }
  }
  return { kind: "dir", path };
}

async function locateDir(
  folder: HomeFolder,
  homeDir: string,
  relDir: string,
  options: LocateOptions,
): Promise<LocalDir> {
  const known = options.seen?.get(relDir);
  if (known !== undefined) return known;
  const found = await inspectDir(folder, homeDir, relDir, options);
  options.seen?.set(relDir, found);
  return found;
}

/** Finds a file's place on mserv. A link or folder where the file belongs is never replaced. */
async function locateFile(
  folder: HomeFolder,
  homeDir: string,
  rel: string,
  options: LocateOptions,
): Promise<LocalFile> {
  if (folder.safeRelPath(rel) === null) {
    return { kind: "invalid", failure: "validation", reason: `unsafe ~/${folder.name} path` };
  }
  const slash = rel.lastIndexOf("/");
  const dir = await locateDir(folder, homeDir, slash < 0 ? "" : rel.slice(0, slash), options);
  if (dir.kind === "missing") return { kind: "missing", path: null };
  if (dir.kind === "invalid") return dir;
  const path = NodePath.join(dir.path, rel.slice(slash + 1));
  const label = placeLabel(folder, rel);
  let stat: NodeFS.Stats;
  try {
    stat = await NodeFS.promises.lstat(path);
  } catch (cause) {
    return errorCode(cause) === "ENOENT"
      ? { kind: "missing", path }
      : { kind: "invalid", failure: "write", reason: `failed inspecting ${label}`, cause };
  }
  if (stat.isSymbolicLink()) {
    return { kind: "invalid", failure: "validation", reason: `symlink rejected at ${label}` };
  }
  if (!stat.isFile()) {
    return { kind: "invalid", failure: "write", reason: `non-regular file at ${label}` };
  }
  return { kind: "file", path, stat };
}

/** The path a file is written to, with its parent folders made. Throws when it cannot go there. */
async function destinationPath(folder: HomeFolder, homeDir: string, rel: string): Promise<string> {
  const place = await locateFile(folder, homeDir, rel, { create: true });
  if (place.kind === "invalid") throw new Error(place.reason, { cause: place.cause });
  if (place.path === null) throw new Error(`no folder for ${placeLabel(folder, rel)}`);
  return place.path;
}

/** What a box says about one of its files. */
export interface BoxFileContent {
  readonly size: number;
  readonly sha256: string;
  /** Null when the box only asks whether mserv needs them. */
  readonly bytes: Buffer | null;
}

type WriteHomeFileOutcome =
  | {
      readonly ok: true;
      /**
       * `same`: mserv already has this content. `kept`: `keepNewer` left mserv's own file in place.
       * `needed`: mserv lacks it and no bytes came.
       */
      readonly state: "written" | "same" | "kept" | "needed";
      readonly path: string;
      readonly size: number;
    }
  | {
      readonly ok: false;
      readonly kind: "validation" | "write";
      readonly reason: string;
      readonly cause?: unknown;
    };

// The box's own 10-second copy takes its turn under the same name (`syncArtifactFromBox`).
const inHomeFileTurn = <T>(
  folder: HomeFolder,
  homeDir: string,
  rel: string,
  work: () => Promise<T>,
  signal?: AbortSignal,
): Promise<T> => inFileTurn(NodePath.resolve(homeDir, folder.name, rel), work, signal);

const COMPARE_PIECE_BYTES = 1024 * 1024;
// Used again and again, or a list of 500 files would make 50 MB of them. Every caller holds a copy
// slot, so there are never more than those.
const sparePieces: Array<Buffer> = [];

/** Whether `filePath`, a file of `size` bytes, already holds this content. Reads it in pieces. */
export async function hasSameContent(
  filePath: string,
  size: number,
  content: BoxFileContent,
): Promise<boolean> {
  if (size !== content.size) return false;
  const piece = sparePieces.pop() ?? Buffer.allocUnsafeSlow(COMPARE_PIECE_BYTES);
  try {
    const handle = await NodeFS.promises.open(filePath, "r");
    try {
      const hash = NodeCrypto.createHash("sha256");
      // One byte of room past the end shows a file that grew, mostly without another read.
      const length = Math.min(size + 1, COMPARE_PIECE_BYTES);
      let read = 0;
      for (;;) {
        const { bytesRead } = await handle.read(piece, 0, length, read);
        read += bytesRead;
        if (read > size) return false;
        hash.update(piece.subarray(0, bytesRead));
        if (bytesRead < length) break;
      }
      return read === size && hash.digest("hex") === content.sha256;
    } finally {
      await handle.close();
    }
  } catch {
    return false;
  } finally {
    sparePieces.push(piece);
  }
}

/** Without bytes it does all but the writing: no folder is made, and the answer is `needed`. */
export const writeHomeFile = (
  folder: HomeFolder,
  homeDir: string,
  rel: string,
  content: BoxFileContent,
  opts?: {
    readonly mode?: number | null | undefined;
    readonly mtimeMs?: number | null | undefined;
    /** Leaves a file on mserv that is newer than `mtimeMs`. */
    readonly keepNewer?: boolean;
    readonly signal?: AbortSignal;
  },
): Promise<WriteHomeFileOutcome> =>
  inHomeFileTurn(
    folder,
    homeDir,
    rel,
    async () => {
      const { bytes, size } = content;
      const place = await locateFile(folder, homeDir, rel, {
        create: bytes !== null,
        tighten: true,
      });
      const label = placeLabel(folder, rel);
      if (place.kind === "invalid") {
        return { ok: false, kind: place.failure, reason: place.reason, cause: place.cause };
      }
      const finalMode = folder.fileMode(opts?.mode);

      if (place.kind === "file" && (await hasSameContent(place.path, place.stat.size, content))) {
        const currentMode = place.stat.mode & 0o777;
        if (
          folder.ownerOnly &&
          ((currentMode & ~finalMode) !== 0 || (finalMode === 0o700 && (currentMode & 0o100) === 0))
        ) {
          try {
            await NodeFS.promises.chmod(place.path, finalMode);
          } catch (cause) {
            return { ok: false, kind: "write", reason: `failed tightening ${label} mode`, cause };
          }
        }
        return { ok: true, state: "same", path: place.path, size };
      }
      if (
        opts?.keepNewer === true &&
        opts.mtimeMs != null &&
        place.kind === "file" &&
        isNewerOnMserv(place.stat, opts.mtimeMs)
      ) {
        return { ok: true, state: "kept", path: place.path, size: place.stat.size };
      }
      if (bytes === null) {
        const path = place.path ?? NodePath.join(homeDir, folder.name, rel);
        return { ok: true, state: "needed", path, size };
      }
      if (place.path === null)
        return { ok: false, kind: "write", reason: `no folder for ${label}` };

      try {
        await replaceFile(place.path, bytes, finalMode, opts?.mtimeMs);
        return { ok: true, state: "written", path: place.path, size };
      } catch (cause) {
        return { ok: false, kind: "write", reason: `failed writing ${label}`, cause };
      }
    },
    opts?.signal,
  );

export interface CopyLimits {
  /** Stop when no request has succeeded for this long. */
  readonly noProgressMs: number;
  /** Stop after this long whatever the progress; files copied so far stay. */
  readonly maxMs: number;
  /** Stop as soon as this turns true (a thread is waiting for the box). */
  readonly shouldYield?: (() => boolean) | undefined;
  readonly signal?: AbortSignal | undefined;
}

interface CopySession {
  readonly stopReason: () => string | null;
  readonly request: <T>(label: string, run: (timeoutMs: number) => Promise<T>) => Promise<T>;
  /** Counts a compared file as progress. Throws when time is up. */
  readonly compared: () => void;
  /**
   * Runs one longer step, once. `signal` fires as soon as the copy must stop, and the step then
   * fails with that reason; `arrived` counts as progress.
   */
  readonly step: <T>(
    run: (step: { readonly signal: AbortSignal; readonly arrived: () => void }) => Promise<T>,
  ) => Promise<T>;
}

function makeCopySession(limits: CopyLimits): CopySession {
  const startedAt = performance.now();
  let lastProgressAt = startedAt;
  const stopReason = (): string | null => {
    if (limits.signal?.aborted) return PULL_INTERRUPTED;
    if (limits.shouldYield?.()) return PULL_YIELDED;
    const now = performance.now();
    return now - startedAt >= limits.maxMs || now - lastProgressAt >= limits.noProgressMs
      ? PULL_TIMEOUT
      : null;
  };
  return {
    stopReason,
    request: async (label, run) => {
      for (let attempt = 1; ; attempt += 1) {
        const stop = stopReason();
        if (stop !== null) throw new Error(stop);
        const leftMs = Math.ceil(limits.maxMs - (performance.now() - startedAt));
        try {
          const result = await run(Math.max(1, Math.min(PULL_REQUEST_TIMEOUT_MS, leftMs)));
          lastProgressAt = performance.now();
          return result;
        } catch (cause) {
          if (attempt >= PULL_REQUEST_ATTEMPTS)
            throw new Error(`${label}: ${reasonOf(cause)}`, { cause });
          await new Promise((resolve) => setTimeout(resolve, 250 * attempt));
        }
      }
    },
    compared: () => {
      const stop = stopReason();
      if (stop !== null) throw new Error(stop);
      lastProgressAt = performance.now();
    },
    step: async (run) => {
      const stopping = new AbortController();
      let stop = stopReason();
      if (stop !== null) throw new Error(stop);
      const watch = setInterval(() => {
        stop ??= stopReason();
        if (stop !== null) stopping.abort();
      }, 200);
      try {
        const result = await run({
          signal: stopping.signal,
          arrived: () => {
            lastProgressAt = performance.now();
          },
        });
        if (stop !== null) throw new Error(stop);
        lastProgressAt = performance.now();
        return result;
      } catch (cause) {
        throw stop === null ? cause : new Error(stop, { cause });
      } finally {
        clearInterval(watch);
      }
    },
  };
}

/** Runs `work` over a queue that may grow while it drains, with at most `limit` items in flight. */
function drainQueue<T>(
  queue: Array<T>,
  limit: number,
  work: (item: T) => Promise<void>,
): Promise<void> {
  return new Promise((resolve, reject) => {
    let active = 0;
    let failed = false;
    const pump = () => {
      if (failed) return;
      if (queue.length === 0 && active === 0) {
        resolve();
        return;
      }
      while (active < limit && queue.length > 0) {
        active += 1;
        work(queue.pop()!).then(
          () => {
            active -= 1;
            pump();
          },
          (cause: unknown) => {
            failed = true;
            reject(cause instanceof Error ? cause : new Error(String(cause)));
          },
        );
      }
    };
    pump();
  });
}

/** A count with the first few names, for the log. */
export interface NotedNames {
  count: number;
  readonly names: Array<string>;
}

const noNames = (): NotedNames => ({ count: 0, names: [] });

function noteName(noted: NotedNames, name: string): void {
  noted.count += 1;
  if (noted.names.length < MAX_NOTED_NAMES) noted.names.push(name);
}

/**
 * Runs one command in a folder of the box and returns what it wrote, or why there is no whole
 * answer. A box that was only started, not bootstrapped, refuses every command.
 */
async function runInBoxFolder(
  folder: HomeFolder,
  target: SessionBoxTarget,
  session: CopySession,
  input: {
    readonly command: string;
    readonly args: ReadonlyArray<string>;
    readonly stdin?: string;
    readonly maxBytes: number;
  },
): Promise<Buffer | string> {
  return session.step(async ({ signal, arrived }) => {
    const tooLong = new AbortController();
    const chunks: Array<Uint8Array> = [];
    let bytes = 0;
    try {
      const { code } = await runRemoteCommand(target, {
        command: input.command,
        args: input.args,
        cwd: `${REMOTE_HOME}/${folder.name}`,
        cgroup: "work",
        ...(input.stdin !== undefined ? { stdin: input.stdin } : {}),
        timeoutMs: COMMAND_LIMIT_MS,
        // Taken as bytes below; the text this returns would spoil an archive.
        maxOutputBytes: 0,
        onStdoutChunk: (chunk) => {
          arrived();
          bytes += chunk.byteLength;
          if (bytes > input.maxBytes) tooLong.abort();
          else chunks.push(chunk);
        },
        // Waits until the process is gone: one still running would keep the box from stopping.
        stop: {
          signal: AbortSignal.any([signal, tooLong.signal]),
          graceMs: COMMAND_STOP_GRACE_MS,
        },
      });
      if (bytes > input.maxBytes) return `${input.command} wrote over ${input.maxBytes} bytes`;
      return code === 0 ? Buffer.concat(chunks) : `${input.command} exited ${code}`;
    } catch (cause) {
      if (isBoxNotBootstrappedError(cause)) return "the box takes no commands yet";
      throw cause;
    }
  });
}

// Prints a folder's own line before what is in it. The two names are left out of both folders by
// T3's rules, and `node_modules` can hold more files than all the rest.
//
// Compressed for its checksum: the box's agent drops output when T3 reads it late (4 MiB waits), and
// still reports success. A list with a hole would leave files behind that nobody knows of.
const LIST_ARGS = [
  "-o",
  "pipefail",
  "-c",
  'find "$@" | gzip -1',
  "bash",
  ".",
  "-mindepth",
  "1",
  "-printf",
  String.raw`%y\0%s\0%T@\0%P\0`,
  "-type",
  "d",
  "(",
  "-name",
  ".?*",
  "-o",
  "-name",
  "node_modules",
  ")",
  "-prune",
];

/** The fields of a whole list, four per entry. Throws when any part of it is missing. */
async function unpackList(packed: Buffer): Promise<Array<string>> {
  const list = await gunzip(packed, { maxOutputLength: LIST_MAX_BYTES });
  const fields = list.toString("utf8").split("\0");
  if (fields.pop() !== "" || fields.length % 4 !== 0) throw new Error("not a whole list");
  return fields;
}

/** What lies at a path on the box. `other` is a link, or anything else that is no file or folder. */
type BoxPlace = RemoteFile | "folder" | "other";

/**
 * Every copyable file of one folder on the box, or only those below the top folders in `inside`.
 * `places` gets everything seen on the way, by path. Throws when any folder in it cannot be listed.
 */
async function listRemoteFiles(
  folder: HomeFolder,
  target: SessionBoxTarget,
  session: CopySession,
  options: {
    readonly leftOut?: NotedNames;
    readonly oneByOne?: NotedNames;
    readonly inside?: ReadonlySet<string>;
    readonly places?: Map<string, BoxPlace>;
  } = {},
): Promise<Array<RemoteFile>> {
  const { leftOut, oneByOne, inside, places } = options;
  const remoteRoot = `${REMOTE_HOME}/${folder.name}`;
  const root = await session.request("stat_root_failed", (timeoutMs) =>
    agentFsStat(target, remoteRoot, timeoutMs),
  );
  if (!root.exists || root.type !== "dir") {
    if (root.exists) places?.set("", "other");
    return [];
  }
  if (root.realPath && NodePath.posix.resolve(root.realPath) !== remoteRoot) {
    throw new Error(`remote ~/${folder.name} root resolved outside ${remoteRoot}`);
  }
  const files: Array<RemoteFile> = [];
  /** Applies the folder's rules to one entry. Returns its path when it is a folder to look into. */
  const take = (
    relDir: string,
    entry: {
      readonly name: string;
      readonly type: string;
      readonly size?: number | undefined;
      readonly mtimeMs?: number | undefined;
    },
  ): string | null => {
    if (relDir === "" && inside?.has(entry.name) === false) return null;
    const rel = relDir ? `${relDir}/${entry.name}` : entry.name;
    const file = { rel, size: entry.size ?? 0, mtimeMs: entry.mtimeMs ?? null };
    places?.set(rel, entry.type === "file" ? file : entry.type === "dir" ? "folder" : "other");
    if (entry.type === "dir") {
      const parent = relDir.split("/").at(-1) || undefined;
      if (!folder.isUnsafeSegment(entry.name) && !folder.isExcludedDir(entry.name, parent)) {
        return rel;
      }
      if (leftOut !== undefined) noteName(leftOut, `${rel}/`);
    } else if (entry.type === "file" && folder.safeRelPath(rel) !== null) {
      files.push(file);
    } else if (leftOut !== undefined) noteName(leftOut, rel);
    return null;
  };

  const listed = await runInBoxFolder(folder, target, session, {
    command: "bash",
    args: LIST_ARGS,
    maxBytes: LIST_MAX_BYTES,
  })
    .then(async (packed) => (typeof packed === "string" ? packed : unpackList(packed)))
    .catch((cause: unknown) => {
      if (session.stopReason() !== null) throw cause;
      return reasonOf(cause);
    });
  if (typeof listed !== "string") {
    const lookedInto = new Set([""]);
    for (let at = 0; at < listed.length; at += 4) {
      const path = listed[at + 3]!;
      const slash = path.lastIndexOf("/");
      const relDir = slash < 0 ? "" : path.slice(0, slash);
      if (!lookedInto.has(relDir)) continue;
      const dir = take(relDir, {
        name: path.slice(slash + 1),
        type: listed[at] === "f" ? "file" : listed[at] === "d" ? "dir" : "other",
        size: Number(listed[at + 1]),
        mtimeMs: Number(listed[at + 2]) * 1000,
      });
      if (dir !== null) lookedInto.add(dir);
    }
    return files;
  }
  if (oneByOne !== undefined) noteName(oneByOne, `list: ${listed}`);

  const dirs: Array<string> = [""];
  await drainQueue(dirs, PULL_CONCURRENCY, async (relDir) => {
    const remoteDir = relDir ? `${remoteRoot}/${relDir}` : remoteRoot;
    const entries = await session.request(`list_failed (${remoteDir})`, (timeoutMs) =>
      agentFsList(target, remoteDir, timeoutMs),
    );
    for (const entry of entries) {
      const dir = take(relDir, entry);
      if (dir !== null) dirs.push(dir);
    }
  });
  return files;
}

interface PullNotes {
  /** mserv's own version stayed although the box's differs. */
  readonly mservKept: NotedNames;
  /** The box's file took the place of a smaller one. */
  readonly replaced: NotedNames;
  /** mserv's version was moved aside for the box's larger file. */
  readonly movedAside: NotedNames;
}

/** Gives mserv's copy a second name beside it, so the box's file can take its place. */
async function keepBeside(path: string, stat: NodeFS.Stats): Promise<string> {
  const { dir, name, ext } = NodePath.parse(path);
  const stem = Buffer.byteLength(name) > 200 ? name.slice(0, 60) : name;
  const stamp = DateTime.formatIso(DateTime.makeUnsafe(Math.trunc(stat.mtimeMs)))
    .slice(0, 19)
    .replaceAll(/[-:]/g, "");
  for (let attempt = 0; ; attempt += 1) {
    const beside = `${stem}.mserv-${stamp}${attempt === 0 ? "" : `-${attempt}`}${ext}`;
    try {
      await NodeFS.promises.link(path, NodePath.join(dir, beside));
      return beside;
    } catch (cause) {
      if (errorCode(cause) !== "EEXIST" || attempt >= 100) throw cause;
    }
  }
}

// A linked file can be on its way for a reply while the check before a stop wants it too.
const partsInUse = new Set<string>();

/**
 * Copies a file of any size in ranges into a hidden part file beside its destination, then renames
 * it in. The part is named after the file's size and time, so a later try carries on from it.
 * Returns whether mserv's copy was replaced.
 */
async function pullLargeFile(input: {
  readonly folder: HomeFolder;
  readonly target: SessionBoxTarget;
  readonly homeDir: string;
  readonly session: CopySession;
  readonly rel: string;
  readonly size: number;
  readonly mtimeMs: number;
  readonly mode: number | undefined;
  readonly notes: PullNotes;
}): Promise<boolean> {
  const { folder, homeDir, rel, size, mtimeMs, session, notes } = input;
  const dir = NodePath.dirname(await destinationPath(folder, homeDir, rel));
  const partPrefix = `.${sha256Hex(NodePath.basename(rel)).slice(0, 16)}.t4-part-`;
  const partName = `${partPrefix}${size}-${Math.trunc(mtimeMs)}`;
  const isShared = partsInUse.has(NodePath.join(dir, partName));
  const partPath = NodePath.join(
    dir,
    isShared ? `${partName}-${NodeCrypto.randomBytes(4).toString("hex")}` : partName,
  );
  partsInUse.add(partPath);
  try {
    for (const name of await NodeFS.promises.readdir(dir)) {
      const other = NodePath.join(dir, name);
      if (name.startsWith(partPrefix) && !partsInUse.has(other)) {
        await NodeFS.promises.rm(other, { force: true });
      }
    }
    const { O_RDWR, O_CREAT, O_NOFOLLOW } = NodeFS.constants;
    const handle = await NodeFS.promises.open(partPath, O_RDWR | O_CREAT | O_NOFOLLOW, 0o600);
    try {
      let offset = (await handle.stat()).size;
      if (offset > size) {
        await handle.truncate(0);
        offset = 0;
      }
      const disk = await NodeFS.promises.statfs(dir);
      if (disk.bavail * disk.bsize < size - offset + LOCAL_FREE_SPACE_FLOOR_BYTES) {
        throw new Error(`mserv has no room for ${rel} (${size} bytes)`);
      }
      while (offset < size) {
        const start = offset;
        const chunk = await session.request(`read_failed (${rel})`, (timeoutMs) =>
          agentFsRead(
            input.target,
            {
              path: `${REMOTE_HOME}/${folder.name}/${rel}`,
              offset: start,
              maxBytes: Math.min(PULL_RANGE_BYTES, size - start),
            },
            timeoutMs,
          ),
        );
        if (
          chunk.size !== size ||
          Math.trunc(chunk.mtimeMs) !== Math.trunc(mtimeMs) ||
          chunk.bytes.byteLength === 0
        ) {
          throw new Error(`changed while copying (${rel})`);
        }
        const { bytesWritten } = await withCopySlot(() =>
          handle.write(chunk.bytes, 0, chunk.bytes.byteLength, start),
        );
        // A nearly full disk can take part of a range: ask for the rest again.
        offset += bytesWritten;
      }
      await handle.chmod(folder.fileMode(input.mode));
      await handle.utimes(mtimeMs / 1000, mtimeMs / 1000);
    } finally {
      await handle.close();
    }
    return await inHomeFileTurn(folder, homeDir, rel, async () => {
      const dest = await destinationPath(folder, homeDir, rel);
      if (!folder.ownerOnly) {
        // Threads on mserv write here too, also while this file was on its way.
        const local = await locateFile(folder, homeDir, rel, { create: false });
        const decision =
          local.kind === "file" ? folder.decideCopy(local.stat, { rel, size, mtimeMs }) : "copy";
        if (decision === "copied" || decision === "mserv_stays") {
          await NodeFS.promises.rm(partPath, { force: true });
          if (decision === "mserv_stays") noteName(notes.mservKept, rel);
          return false;
        }
        if (decision === "copy_beside" && local.kind === "file") {
          noteName(notes.movedAside, `${rel} -> ${await keepBeside(local.path, local.stat)}`);
        } else if (local.kind === "file" && local.stat.size < size) noteName(notes.replaced, rel);
      }
      await NodeFS.promises.rename(partPath, dest);
      return true;
    });
  } finally {
    partsInUse.delete(partPath);
  }
}

/** Copies one listed file to mserv unless it is already there. Returns whether it wrote anything. */
async function pullFile(
  folder: HomeFolder,
  target: SessionBoxTarget,
  homeDir: string,
  session: CopySession,
  file: RemoteFile,
  notes: PullNotes,
): Promise<boolean> {
  const local = await locateFile(folder, homeDir, file.rel, { create: false });
  if (local.kind === "invalid") throw new Error(local.reason, { cause: local.cause });
  if (local.kind === "file") {
    const decision = folder.decideCopy(local.stat, file);
    if (decision === "mserv_stays") noteName(notes.mservKept, file.rel);
    if (decision === "copied" || decision === "mserv_stays") return false;
  }

  const remotePath = `${REMOTE_HOME}/${folder.name}/${file.rel}`;
  const statRequest = session.request(`stat_failed (${file.rel})`, (timeoutMs) =>
    agentFsStat(target, remotePath, timeoutMs),
  );
  const readRequest =
    file.size <= PULL_RANGE_BYTES
      ? session.request(`read_failed (${file.rel})`, (timeoutMs) =>
          agentFsRead(target, { path: remotePath, maxBytes: PULL_RANGE_BYTES }, timeoutMs),
        )
      : null;
  // A file deleted after the listing fails its read too; the stat below decides what that means.
  readRequest?.catch(() => undefined);
  const stat = await statRequest;
  if (!stat.exists || stat.type !== "file") return false;
  if (stat.realPath && NodePath.posix.resolve(stat.realPath) !== remotePath) return false;

  const first = readRequest === null ? null : await readRequest;
  if (first !== null && !first.truncated) {
    const written = await writeHomeFile(
      folder,
      homeDir,
      file.rel,
      { size: first.bytes.byteLength, sha256: sha256Hex(first.bytes), bytes: first.bytes },
      {
        mode: stat.mode,
        mtimeMs: first.mtimeMs > 0 ? first.mtimeMs : (stat.mtimeMs ?? file.mtimeMs),
      },
    );
    if (!written.ok) throw new Error(written.reason, { cause: written.cause });
    const isWritten = written.state === "written";
    if (isWritten && local.kind === "file" && local.stat.size < written.size) {
      noteName(notes.replaced, file.rel);
    }
    return isWritten;
  }
  const size = stat.size ?? file.size;
  const mtimeMs = stat.mtimeMs ?? file.mtimeMs;
  if (mtimeMs === null) throw new Error(`no modification time for ${file.rel}`);
  return pullLargeFile({
    folder,
    target,
    homeDir,
    session,
    rel: file.rel,
    size,
    mtimeMs,
    mode: stat.mode,
    notes,
  });
}

/**
 * Brings files mserv lacks in archives, smallest first, and adds each that is there afterwards to
 * `copied`. It never replaces a file, and leaves out whatever goes wrong: the caller copies every
 * file that is not in `copied` by itself.
 */
async function pullInArchives(
  folder: HomeFolder,
  input: { readonly target: SessionBoxTarget; readonly homeDir: string },
  session: CopySession,
  missing: ReadonlyArray<RemoteFile>,
  copied: Set<RemoteFile>,
  oneByOne: NotedNames,
): Promise<void> {
  if (missing.length < ARCHIVE_MIN_FILES) return;
  const { target, homeDir } = input;
  const waiting = missing.toSorted((a, b) => b.size - a.size);
  while (waiting.length > 0) {
    const batch: Array<RemoteFile> = [];
    let bytes = 0;
    while (waiting.length > 0 && batch.length < ARCHIVE_MAX_FILES) {
      bytes += waiting.at(-1)!.size;
      if (bytes > ARCHIVE_MAX_BYTES) break;
      batch.push(waiting.pop()!);
    }
    const asked: Array<RemoteFile> = [];
    const made = new Map<string, LocalDir>();
    await drainQueue(batch, COMPARE_AT_ONCE, async (file) => {
      const place = await locateFile(folder, homeDir, file.rel, { create: true, seen: made });
      if (place.kind === "missing") asked.push(file);
    });
    if (asked.length === 0) continue;
    const disk = await NodeFS.promises.statfs(NodePath.join(homeDir, folder.name));
    if (disk.bavail * disk.bsize < LOCAL_FREE_SPACE_FLOOR_BYTES + 2 * ARCHIVE_MAX_BYTES) {
      throw new Error("mserv has no room for an archive");
    }
    const names = `${asked.map(({ rel }) => rel).join("\0")}\0`;
    const archive = await runInBoxFolder(folder, target, session, {
      command: "tar",
      args: ["--zstd", "--format=posix", "-cf", "-", "--no-recursion", "--null", "-T", "-"],
      stdin: names,
      maxBytes: 2 * ARCHIVE_MAX_BYTES,
    });
    // A file changed or could not be read, so the archive may hold half a file.
    if (typeof archive === "string") {
      noteName(oneByOne, `archive: ${archive}`);
      continue;
    }

    const workDir = await NodeFS.promises.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t4-home-pull-"));
    try {
      const archivePath = NodePath.join(workDir, "archive");
      const listPath = NodePath.join(workDir, "list");
      const filesDir = NodePath.join(workDir, "files");
      await NodeFS.promises.mkdir(filesDir);
      await NodeFS.promises.writeFile(archivePath, archive);
      await NodeFS.promises.writeFile(listPath, names);
      await session.step(({ signal }) =>
        withCopySlot(async () => {
          const unpack = ["--zstd", "-xf", archivePath, "-C", filesDir, "--no-same-owner"];
          if ((await runTool("tar", unpack, signal)) !== 0) return;
          // A link in the archive could lead rsync to any file T3 can read.
          const others = [filesDir, "!", "-type", "d", "!", "-type", "f", "-delete"];
          if ((await runTool("find", others, signal)) !== 0) return;
          // Renames each finished file in with its time kept. Takes regular files from the list only,
          // and leaves the folders on mserv, and links between them, as they are.
          await runTool(
            "rsync",
            [
              "-pt",
              `--chmod=${folder.ownerOnly ? "u=rwX,go=" : "F644"}`,
              "--ignore-existing",
              "--no-implied-dirs",
              "--keep-dirlinks",
              "--from0",
              `--files-from=${listPath}`,
              `${filesDir}/`,
              `${NodePath.join(homeDir, folder.name)}/`,
            ],
            signal,
          );
        }),
      );
    } finally {
      await NodeFS.promises.rm(workDir, { recursive: true, force: true });
    }
    await drainQueue(asked, COMPARE_AT_ONCE, async (file) => {
      session.compared();
      const local = await locateFile(folder, homeDir, file.rel, { create: false });
      if (local.kind === "file" && folder.decideCopy(local.stat, file) === "copied") {
        copied.add(file);
      }
    });
  }
}

export interface PulledFolder extends PullNotes {
  readonly folder: HomeFolder["name"];
  readonly pulled: number;
  /** How many of `pulled` came in archives. */
  readonly inArchives: number;
  /** Why folders were listed, or an archive's files copied, one by one. */
  readonly oneByOne: NotedNames;
  /** What each finished step took. */
  readonly tookMs: Readonly<Record<"list" | "compare" | "archives" | "singles", number>>;
  /** Null when the whole list was read and every file on it is on mserv. */
  readonly failure: string | null;
  readonly failed: NotedNames;
  /** Names the folder's rules leave on the box. */
  readonly leftOut: NotedNames;
}

async function pullFolder(
  folder: HomeFolder,
  input: { readonly target: SessionBoxTarget; readonly homeDir: string },
  session: CopySession,
): Promise<PulledFolder> {
  const noted = {
    mservKept: noNames(),
    replaced: noNames(),
    movedAside: noNames(),
    failed: noNames(),
    leftOut: noNames(),
    oneByOne: noNames(),
  };
  const noteFailure = (rel: string, cause: unknown) => {
    const reason = reasonOf(cause);
    noteName(noted.failed, reason.includes(rel) ? reason : `${rel}: ${reason}`);
    if (noted.failed.count >= PULL_MAX_FAILED_FILES) throw cause;
  };
  let pulled = 0;
  const inArchives = new Set<RemoteFile>();
  const tookMs = { list: 0, compare: 0, archives: 0, singles: 0 };
  let stepStartedAt = performance.now();
  const finished = (step: keyof typeof tookMs) => {
    const now = performance.now();
    tookMs[step] = Math.round(now - stepStartedAt);
    stepStartedAt = now;
  };
  const result = (failure: string | null): PulledFolder => ({
    ...noted,
    folder: folder.name,
    pulled: pulled + inArchives.size,
    inArchives: inArchives.size,
    tookMs,
    failure,
  });
  try {
    const listed = await listRemoteFiles(folder, input.target, session, {
      leftOut: noted.leftOut,
      oneByOne: noted.oneByOne,
    });
    finished("list");
    const needed: Array<RemoteFile> = [];
    const missing: Array<RemoteFile> = [];
    const seen = new Map<string, LocalDir>();
    await drainQueue(listed, COMPARE_AT_ONCE, async (file) => {
      session.compared();
      const local = await locateFile(folder, input.homeDir, file.rel, { create: false, seen });
      if (local.kind === "file" && folder.decideCopy(local.stat, file) === "copied") return;
      needed.push(file);
      if (local.kind === "missing" && file.size <= ARCHIVE_FILE_MAX_BYTES) missing.push(file);
    });
    finished("compare");
    await pullInArchives(folder, input, session, missing, inArchives, noted.oneByOne).catch(
      (cause: unknown) => {
        if (session.stopReason() !== null) throw cause;
        noteName(noted.oneByOne, `archive: ${reasonOf(cause)}`);
      },
    );
    finished("archives");
    // The queue drains from its end: small files first, so many arrive even if a try is cut short.
    const singles = needed
      .filter((file) => !inArchives.has(file))
      .toSorted((a, b) => b.size - a.size);
    await drainQueue(singles, PULL_CONCURRENCY, async (file) => {
      try {
        if (await pullFile(folder, input.target, input.homeDir, session, file, noted)) pulled += 1;
      } catch (cause) {
        const stop = session.stopReason();
        if (stop !== null) throw new Error(stop, { cause });
        noteFailure(file.rel, cause);
      }
    });
    finished("singles");
  } catch (cause) {
    return result(reasonOf(cause));
  }
  const { count, names } = noted.failed;
  return result(count === 0 ? null : `${count} file(s) failed: ${names[0]}`);
}

export type PullHomeFoldersResult = { readonly folders: ReadonlyArray<PulledFolder> } & (
  | { readonly ok: true }
  | {
      readonly ok: false;
      /** Names the folder each failure came from. */
      readonly reason: string;
      /** A thread needs the box, so the copy stopped early. */
      readonly yielded: boolean;
    }
);

/**
 * Brings every `~/private` and `~/artifacts` file on the box that mserv lacks to mserv, within one
 * time limit. `ok: true` means both of the box's own file lists were read in full and each file on
 * them is on mserv, which is what allows its disk to be deleted. One file that fails does not stop
 * the others. Never throws.
 */
export async function pullHomeFolders(
  input: { readonly target: SessionBoxTarget; readonly homeDir: string } & CopyLimits,
): Promise<PullHomeFoldersResult> {
  const session = makeCopySession(input);
  const folders: Array<PulledFolder> = [];
  for (const folder of [PRIVATE_FOLDER, ARTIFACTS_FOLDER]) {
    const pulled = await pullFolder(folder, input, session);
    folders.push(pulled);
    if (pulled.failure !== null && PULL_STOP_REASONS.has(pulled.failure)) break;
  }
  const failures = folders.filter((folder) => folder.failure !== null);
  return failures.length === 0
    ? { ok: true, folders }
    : {
        ok: false,
        folders,
        reason: failures.map((folder) => `~/${folder.folder}: ${folder.failure}`).join("; "),
        yielded: failures.some((folder) => folder.failure === PULL_YIELDED),
      };
}

/**
 * Copies the `~/artifacts` files a message links to, so the link opens while the box still runs.
 * Each link comes as the paths it may stand for; the first one the box has is the file. Never throws.
 */
export async function pullLinkedArtifacts(
  input: {
    readonly target: SessionBoxTarget;
    readonly homeDir: string;
    readonly links: ReadonlyArray<ReadonlyArray<string>>;
  } & CopyLimits,
): Promise<{ readonly pulled: NotedNames; readonly failed: NotedNames } & PullNotes> {
  const session = makeCopySession(input);
  const noted = {
    pulled: noNames(),
    failed: noNames(),
    mservKept: noNames(),
    replaced: noNames(),
    movedAside: noNames(),
  };
  for (const paths of input.links) {
    if (session.stopReason() !== null) break;
    try {
      for (const rel of paths) {
        const stat = await session.request(`stat_failed (${rel})`, (timeoutMs) =>
          agentFsStat(input.target, `${REMOTE_HOME}/artifacts/${rel}`, timeoutMs),
        );
        if (!stat.exists || stat.type !== "file") continue;
        const file = { rel, size: stat.size ?? 0, mtimeMs: stat.mtimeMs ?? null };
        if (await pullFile(ARTIFACTS_FOLDER, input.target, input.homeDir, session, file, noted)) {
          noteName(noted.pulled, rel);
        }
        break;
      }
    } catch (cause) {
      noteName(noted.failed, reasonOf(cause));
    }
  }
  return noted;
}

/** What of mserv's files may go to a box, and what may not because the box has something else there. */
interface FilesForBox {
  readonly files: ReadonlyArray<HomeFileEntry>;
  readonly taken: NotedNames;
}

/**
 * Compares `files` with one list of the box's folder. A session can have put a link or a file where
 * mserv still has the old folder: unpacking below it fails the box's whole start, and rsync would
 * replace it, so those files stay on mserv (AI-895).
 */
async function filesForBox(
  folder: HomeFolder,
  target: SessionBoxTarget,
  session: CopySession,
  files: ReadonlyArray<HomeFileEntry>,
  isWanted: (file: HomeFileEntry, onBox: RemoteFile | undefined) => boolean,
  options: { readonly inside?: ReadonlySet<string> } = {},
): Promise<FilesForBox> {
  const places = new Map<string, BoxPlace>();
  await listRemoteFiles(folder, target, session, { ...options, places });
  const isBelowFolders = (rel: string): boolean => {
    let dir = rel;
    do {
      dir = dir.slice(0, Math.max(0, dir.lastIndexOf("/")));
      if ((places.get(dir) ?? "folder") !== "folder") return false;
    } while (dir !== "");
    return true;
  };
  const taken = noNames();
  const wanted = files.filter((file) => {
    const place = places.get(file.rel);
    if (typeof place === "string" || !isBelowFolders(file.rel)) {
      noteName(taken, file.rel);
      return false;
    }
    return isWanted(file, place);
  });
  return { files: wanted, taken };
}

const isMissingOrOlderOnBox = (file: HomeFileEntry, onBox: RemoteFile | undefined): boolean =>
  onBox === undefined || (onBox.mtimeMs !== null && isNewerOnMserv(file, onBox.mtimeMs));

/** Room a box can give to restored files and still have its floor of free space. */
async function boxRoomBytes(target: SessionBoxTarget): Promise<number> {
  const health = await agentHealth(target);
  return health.diskAvailGb === undefined
    ? Number.POSITIVE_INFINITY
    : health.diskAvailGb * 1024 ** 3 - BOX_FREE_SPACE_FLOOR_BYTES;
}

/** Runs a program on mserv and returns its exit code, or null when it did not start or was stopped. */
function runTool(
  command: "tar" | "find" | "rsync",
  args: ReadonlyArray<string>,
  signal?: AbortSignal,
): Promise<number | null> {
  return new Promise((resolve) => {
    const child = LaunchProcess.spawn(command, [...args], {
      stdio: ["ignore", "ignore", "ignore"],
      signal,
    });
    child.on("error", () => resolve(null));
    child.on("close", (code) => resolve(code));
  });
}

// Runs in the box's home. rsync renames each finished file in with its time kept, so a thread never
// sees half a file, and a file it changed meanwhile stays.
const RESTORE_SCRIPT = `umask 077
dir="private/$1"
mkdir -p "$dir" && tar -xf "$dir.tar" -C "$dir" && rsync -a --update "$dir/" private/
code=$?
rm -rf "$dir" "$dir.tar"
exit $code`;

/**
 * Sends `~/private` files to the box as one streamed archive: only those the box lacks, or has an
 * older version of.
 */
export async function restorePrivateFiles(input: {
  readonly target: SessionBoxTarget;
  readonly homeDir: string;
  readonly files: ReadonlyArray<HomeFileEntry>;
  /** Told right before and after files appear on the box, also when only some of them did. */
  readonly onPlacing?: (rels: ReadonlyArray<string>, when: "before" | "after") => void;
  readonly signal?: AbortSignal | undefined;
}): Promise<{ readonly sent: number; readonly noRoom: number; readonly taken: NotedNames }> {
  const session = makeCopySession({
    noProgressMs: RESTORE_LIST_LIMIT_MS,
    maxMs: RESTORE_LIST_LIMIT_MS,
    signal: input.signal,
  });
  const { files, taken } = await filesForBox(
    PRIVATE_FOLDER,
    input.target,
    session,
    input.files,
    isMissingOrOlderOnBox,
  );
  const needed: Array<HomeFileEntry> = [];
  const seen = new Map<string, LocalDir>();
  await drainQueue([...files], COMPARE_AT_ONCE, async (file) => {
    const local = await locateFile(PRIVATE_FOLDER, input.homeDir, file.rel, {
      create: false,
      seen,
    });
    if (local.kind === "file") needed.push({ ...file, size: local.stat.size });
  });
  if (needed.length === 0) return { sent: 0, noRoom: 0, taken };

  // The archive and the unpacked files sit on the box's disk together for a moment.
  let roomBytes = (await boxRoomBytes(input.target)) / 2;
  const sending: Array<string> = [];
  for (const file of needed.toSorted((a, b) => a.size - b.size)) {
    roomBytes -= file.size;
    if (roomBytes < 0) break;
    sending.push(file.rel);
  }
  const noRoom = needed.length - sending.length;
  if (sending.length === 0) return { sent: 0, noRoom, taken };

  const name = `.t4-restore-${NodeCrypto.randomBytes(6).toString("hex")}`;
  const workDir = await NodeFS.promises.mkdtemp(
    NodePath.join(NodeOS.tmpdir(), "t4-private-restore-"),
  );
  try {
    const listPath = NodePath.join(workDir, "files");
    const archivePath = NodePath.join(workDir, "archive");
    await NodeFS.promises.writeFile(listPath, `${sending.join("\0")}\0`, { mode: 0o600 });
    const tarArgs = [
      "-cf",
      archivePath,
      "-C",
      NodePath.join(input.homeDir, "private"),
      "--mode=go=",
      "--no-recursion",
      "--null",
      "-T",
      listPath,
    ];
    // Exit 1 only says a file changed while it was read; the archive is still whole.
    let code = await runTool("tar", ["--zstd", ...tarArgs], input.signal);
    if (code !== 0 && code !== 1) code = await runTool("tar", ["-z", ...tarArgs], input.signal);
    if (code !== 0 && code !== 1) throw new Error(`tar exited ${code ?? "without a code"}`);
    await agentFsWriteFile(
      input.target,
      { path: `${REMOTE_HOME}/private/${name}.tar`, localPath: archivePath, mode: 0o600 },
      input.signal !== undefined ? { signal: input.signal } : undefined,
    );
    input.onPlacing?.(sending, "before");
    const unpacked = await runRemoteCommand(input.target, {
      command: "sh",
      args: ["-c", RESTORE_SCRIPT, "sh", name],
      cwd: REMOTE_HOME,
      cgroup: "work",
      timeoutMs: RESTORE_UNPACK_TIMEOUT_MS,
    }).finally(() => input.onPlacing?.(sending, "after"));
    if (unpacked.code !== 0) {
      throw new Error(`unpack exited ${unpacked.code}: ${unpacked.stderr.slice(0, 300)}`);
    }
    return { sent: sending.length, noRoom, taken };
  } finally {
    await NodeFS.promises.rm(workDir, { recursive: true, force: true });
  }
}

/**
 * The `files` that may be unpacked over the box's own disk. `checked`: all its files are on mserv, so
 * only what it lacks or has older. `unchecked`: nobody compared it with mserv since it last ran, so a
 * file the box has too stays out when either copy is over what the box sends by itself: mserv then
 * may have an older or a half-written one. Throws when the box cannot list its files.
 */
export async function artifactsToUnpack(input: {
  readonly target: SessionBoxTarget;
  readonly files: ReadonlyArray<HomeFileEntry>;
  readonly disk: "checked" | "unchecked";
  readonly signal?: AbortSignal | undefined;
}): Promise<FilesForBox> {
  const session = makeCopySession({
    noProgressMs: UNPACK_LIST_LIMIT_MS,
    maxMs: UNPACK_LIST_LIMIT_MS,
    signal: input.signal,
  });
  return filesForBox(
    ARTIFACTS_FOLDER,
    input.target,
    session,
    input.files,
    input.disk === "checked"
      ? isMissingOrOlderOnBox
      : ({ size }, onBox) =>
          onBox === undefined || Math.max(size, onBox.size) <= BOX_ARTIFACT_COPY_MAX_BYTES,
    { inside: new Set(input.files.map(({ rel }) => rel.split("/")[0]!)) },
  );
}

// Each file is two requests and makes the box save its list of sent files again, so a few at a time.
const ARTIFACT_RESTORE_CONCURRENCY = 4;
const ARTIFACT_RESTORE_BATCH_FILES = 200;
const ARTIFACT_RESTORE_ATTEMPTS = 2;
const ARTIFACT_DATES_TIMEOUT_MS = 2 * 60_000;

// Reads three lines per file: what it was when sent, its own time, its path. A file a thread changed
// since then keeps the thread's time, so the next check copies it.
const SET_DATES_SCRIPT = `while IFS= read -r sent && IFS= read -r at && IFS= read -r file; do
  if [ "$(stat -c '%s %.3Y' -- "$file" 2>/dev/null)" = "$sent" ]; then touch -d "@$at" -- "$file"; fi
done`;

const epochSeconds = (ms: number): string => (Math.floor(ms) / 1000).toFixed(3);

export interface ArtifactRestoreResult {
  readonly sent: number;
  readonly sentBytes: number;
  /** Files over the size, number or disk limit. They stay on mserv and `/dl/`. */
  readonly leftBehind: number;
  readonly leftBehindBytes: number;
  readonly failed: NotedNames;
  readonly taken: NotedNames;
}

/**
 * Sends the files in `files` that the box lacks, smallest first. They go through the box's own
 * write route, which records each as already copied, and then get their own times back. So the box
 * does not send them to mserv again, and the check before its disk goes finds them equal.
 */
export async function restoreArtifactFiles(input: {
  readonly target: SessionBoxTarget;
  readonly homeDir: string;
  readonly files: ReadonlyArray<HomeFileEntry>;
  readonly maxBytes: number;
  readonly maxFiles: number;
  /** The box is about to stop. */
  readonly shouldStop: () => boolean;
  readonly signal?: AbortSignal | undefined;
}): Promise<ArtifactRestoreResult> {
  const { target, homeDir } = input;
  const session = makeCopySession({
    noProgressMs: RESTORE_LIST_LIMIT_MS,
    maxMs: RESTORE_LIST_LIMIT_MS,
    signal: input.signal,
  });
  const { files, taken } = await filesForBox(
    ARTIFACTS_FOLDER,
    target,
    session,
    input.files,
    (_, onBox) => onBox === undefined,
  );
  const missing = files.toSorted((a, b) => a.size - b.size || a.rel.localeCompare(b.rel));
  const failed = noNames();
  let sent = 0;
  let sentBytes = 0;
  let planned = 0;
  if (missing.length > 0) {
    let bytesLeft = Math.min(input.maxBytes, await boxRoomBytes(target));
    for (const file of missing.slice(0, input.maxFiles)) {
      bytesLeft -= file.size;
      if (bytesLeft < 0) break;
      planned += 1;
    }
  }

  const send = async (rel: string): Promise<string | null> => {
    const local = await locateFile(ARTIFACTS_FOLDER, homeDir, rel, { create: false });
    if (local.kind !== "file") return null;
    const remotePath = `${REMOTE_HOME}/artifacts/${rel}`;
    if ((await agentFsStat(target, remotePath)).exists) return null;
    await agentFsWriteFile(
      target,
      { path: remotePath, localPath: local.path, mode: local.stat.mode & 0o777 },
      input.signal !== undefined ? { signal: input.signal } : undefined,
    );
    sent += 1;
    sentBytes += local.stat.size;
    const written = await agentFsStat(target, remotePath);
    return written.size === local.stat.size && written.mtimeMs !== undefined
      ? `${written.size} ${epochSeconds(written.mtimeMs)}\n${epochSeconds(local.stat.mtimeMs)}\n${rel}\n`
      : null;
  };

  for (let from = 0; from < planned; from += ARTIFACT_RESTORE_BATCH_FILES) {
    const batch = missing.slice(from, Math.min(planned, from + ARTIFACT_RESTORE_BATCH_FILES));
    const dates: Array<string> = [];
    try {
      await drainQueue(batch.toReversed(), ARTIFACT_RESTORE_CONCURRENCY, async ({ rel }) => {
        for (let attempt = 1; ; attempt += 1) {
          if (input.signal?.aborted || input.shouldStop()) throw new Error(PULL_INTERRUPTED);
          try {
            const line = await send(rel);
            if (line !== null) dates.push(line);
            return;
          } catch (cause) {
            if (attempt < ARTIFACT_RESTORE_ATTEMPTS) continue;
            noteName(failed, `${rel}: ${reasonOf(cause)}`);
            if (failed.count >= PULL_MAX_FAILED_FILES) throw cause;
            return;
          }
        }
      });
    } finally {
      if (dates.length > 0) {
        // A file that keeps its arrival time is only read once more by the check before a disk goes.
        await runRemoteCommand(target, {
          command: "sh",
          args: ["-c", SET_DATES_SCRIPT],
          cwd: `${REMOTE_HOME}/artifacts`,
          cgroup: "work",
          stdin: dates.join(""),
          timeoutMs: ARTIFACT_DATES_TIMEOUT_MS,
        }).catch(() => undefined);
      }
    }
  }
  const left = missing.slice(planned);
  return {
    sent,
    sentBytes,
    leftBehind: left.length,
    leftBehindBytes: left.reduce((total, file) => total + file.size, 0),
    failed,
    taken,
  };
}
