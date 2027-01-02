// oxlint-disable effecttsgo/node-builtin-import -- file I/O for the two home folders.
/**
 * t4 fork (AI-807, AI-818, AI-819): where a file of a Session Box's `~/private` or `~/artifacts`
 * goes on mserv, and how one is written there. The thread that takes files from the boxes loads this
 * (AI-923), so it imports nothing that reaches a box.
 */
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import {
  isExcludedArtifactDir,
  isUnsafeArtifactSegment,
  normalizeSafeArtifactRelPath,
} from "./sessionBoxArtifactRules.ts";
import { inFileTurn, replaceFile } from "./sessionBoxFileWrites.ts";

const MTIME_TOLERANCE_MS = 1_000;
// The box's own 10-second copy of ~/artifacts leaves larger files out (t4 `remote/session-agent`).
export const BOX_ARTIFACT_COPY_MAX_BYTES = 16 * 1024 * 1024;

export const sha256Hex = (data: Buffer | string): string =>
  NodeCrypto.createHash("sha256").update(data).digest("hex");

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

export interface RemoteFile {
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

export const isNewerOnMserv = (
  local: { readonly mtimeMs: number },
  remoteMtimeMs: number,
): boolean => local.mtimeMs > remoteMtimeMs + MTIME_TOLERANCE_MS;

/** Whether mserv's file stays when a box sends other content that may be an old copy. */
export const staysOnMserv = (
  local: { readonly mtimeMs: number },
  sentMtimeMs: number | null | undefined,
  mayBeOld: boolean | undefined,
): boolean => mayBeOld === true && sentMtimeMs != null && isNewerOnMserv(local, sentMtimeMs);

const isSameTime = (local: NodeFS.Stats, remoteMtimeMs: number): boolean =>
  Math.abs(local.mtimeMs - remoteMtimeMs) <= MTIME_TOLERANCE_MS;

export const isSameVersion = (
  local: NodeFS.Stats,
  noted: { readonly size: number; readonly mtimeMs: number },
): boolean => local.size === noted.size && isSameTime(local, noted.mtimeMs);

export const PRIVATE_FOLDER: HomeFolder = {
  name: "private",
  isUnsafeSegment: isUnsafePrivateSegment,
  isExcludedDir: isExcludedPrivateDirSegment,
  safeRelPath: normalizeSafePrivateRelPath,
  fileMode: (mode) => (mode != null && (mode & 0o100) !== 0 ? 0o700 : 0o600),
  dirMode: 0o700,
  ownerOnly: true,
  decideCopy: (local, { size, mtimeMs }) =>
    mtimeMs !== null && (isNewerOnMserv(local, mtimeMs) || isSameVersion(local, { size, mtimeMs }))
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

interface InvalidPlace {
  readonly kind: "invalid";
  readonly failure: "validation" | "write";
  readonly reason: string;
  readonly cause?: unknown;
}

export type LocalDir =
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

export const errorCode = (cause: unknown): unknown => (cause as { readonly code?: unknown })?.code;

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
export async function locateFile(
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
export async function destinationPath(
  folder: HomeFolder,
  homeDir: string,
  rel: string,
): Promise<string> {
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
      /** The time of mserv's copy now. Null when it has none, or a new one could not be looked at. */
      readonly mtimeMs: number | null;
    }
  | {
      readonly ok: false;
      readonly kind: "validation" | "write";
      readonly reason: string;
      readonly cause?: unknown;
    };

// The box's own 10-second copy takes its turn under the same name (`takeArtifact`).
export const inHomeFileTurn = <T>(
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

/** For a file this turn just wrote, so that it is no other box's. */
export const timeOf = (path: string): Promise<number | null> =>
  NodeFS.promises.lstat(path).then(
    (stat) => stat.mtimeMs,
    () => null,
  );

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
        const { mtimeMs } = place.stat;
        return { ok: true, state: "same", path: place.path, size, mtimeMs };
      }
      if (place.kind === "file" && staysOnMserv(place.stat, opts?.mtimeMs, opts?.keepNewer)) {
        const { size: keptSize, mtimeMs } = place.stat;
        return { ok: true, state: "kept", path: place.path, size: keptSize, mtimeMs };
      }
      if (bytes === null) {
        const path = place.path ?? NodePath.join(homeDir, folder.name, rel);
        return { ok: true, state: "needed", path, size, mtimeMs: null };
      }
      if (place.path === null)
        return { ok: false, kind: "write", reason: `no folder for ${label}` };

      try {
        await replaceFile(place.path, bytes, finalMode, opts?.mtimeMs);
        const mtimeMs = await timeOf(place.path);
        return { ok: true, state: "written", path: place.path, size, mtimeMs };
      } catch (cause) {
        return { ok: false, kind: "write", reason: `failed writing ${label}`, cause };
      }
    },
    opts?.signal,
  );
