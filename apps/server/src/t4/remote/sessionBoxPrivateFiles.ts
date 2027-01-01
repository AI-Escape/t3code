// oxlint-disable effecttsgo/node-builtin-import -- streamed private-file I/O and tar for ~/private copies.
// oxlint-disable effecttsgo/global-timers -- short pause between retries of one box request.
/**
 * t4 fork (AI-807, AI-818): which `~/private` files are copied, and the two copies T3 makes itself:
 * box -> mserv before a box's disk may be deleted, and mserv -> box for files too big for the
 * bootstrap bundle. Both compare file lists, so neither depends on what a box says about itself.
 */
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import {
  agentFsList,
  agentFsRead,
  agentFsStat,
  agentFsWriteFile,
  agentHealth,
  runRemoteCommand,
  type SessionBoxTarget,
} from "./RemoteProcessTransport.ts";

const REMOTE_PRIVATE_ROOT = "/home/max/private";
/** Reason returned when a pull stops early because a thread needs the box. */
export const PRIVATE_PULL_YIELDED = "box_needed";

const REMOTE_HOME = "/home/max";
// 16 in parallel copied 240 small files/s from a real box against 11/s one at a time (AI-818).
const PULL_CONCURRENCY = 16;
const PULL_RANGE_BYTES = 4 * 1024 * 1024;
const PULL_REQUEST_TIMEOUT_MS = 20_000;
const PULL_REQUEST_ATTEMPTS = 3;
const PULL_MAX_FAILED_FILES = 20;
const LOCAL_FREE_SPACE_FLOOR_BYTES = 2 * 1024 * 1024 * 1024;
const BOX_FREE_SPACE_FLOOR_BYTES = 5 * 1024 * 1024 * 1024;
const MTIME_TOLERANCE_MS = 1_000;
const RESTORE_LIST_LIMIT_MS = 60_000;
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

export interface SafePrivateFileEntry {
  readonly rel: string;
  readonly size: number;
}

export function collectSafePrivateFiles(
  privateRoot: string,
  folderName: string,
): Array<SafePrivateFileEntry> {
  const folderRoot = NodePath.join(privateRoot, folderName);
  try {
    const st = NodeFS.lstatSync(folderRoot);
    if (st.isSymbolicLink() || !st.isDirectory()) return [];
  } catch {
    return [];
  }

  const files: Array<SafePrivateFileEntry> = [];
  const walk = (dir: string, relPrefix: string) => {
    let entries: Array<NodeFS.Dirent>;
    try {
      entries = NodeFS.readdirSync(dir, { withFileTypes: true }).toSorted((a, b) =>
        a.name.localeCompare(b.name),
      );
    } catch {
      return;
    }
    for (const entry of entries) {
      if (entry.isSymbolicLink()) continue;
      const name = entry.name;
      if (isUnsafePrivateSegment(name)) continue;
      const rel = `${relPrefix}/${name}`;
      const full = NodePath.join(dir, name);
      let st: NodeFS.Stats;
      try {
        st = NodeFS.lstatSync(full);
      } catch {
        continue;
      }
      if (st.isSymbolicLink()) continue;
      if (st.isDirectory()) {
        if (isExcludedPrivateDirSegment(name)) continue;
        walk(full, rel);
      } else if (st.isFile() && normalizeSafePrivateRelPath(rel) !== null) {
        files.push({ rel, size: st.size });
      }
    }
  };

  walk(folderRoot, folderName);
  return files;
}

interface PrivateWriteFailure {
  readonly ok: false;
  readonly kind: "validation" | "write";
  readonly reason: string;
  readonly cause?: unknown;
}

type WritePrivateFileOutcome =
  | { readonly ok: true; readonly path: string; readonly size: number; readonly written: boolean }
  | PrivateWriteFailure;

/** Creates the 0700 parents of `~/private/<normRel>` and refuses symlinks or non-directories on the way. */
function preparePrivateDestination(
  homeDir: string,
  normRel: string,
): { readonly ok: true; readonly destPath: string } | PrivateWriteFailure {
  const privateRoot = NodePath.resolve(homeDir, "private");
  const ensurePrivateDir = (dirPath: string, label: string): PrivateWriteFailure | null => {
    let st: NodeFS.Stats | null = null;
    try {
      st = NodeFS.lstatSync(dirPath);
    } catch (cause) {
      const code = (cause as { readonly code?: unknown })?.code;
      if (code !== "ENOENT") {
        return { ok: false, kind: "write", reason: `failed inspecting ${label}`, cause };
      }
    }
    if (st !== null) {
      if (st.isSymbolicLink()) {
        return { ok: false, kind: "validation", reason: `symlink rejected at ${label}` };
      }
      if (!st.isDirectory()) {
        return { ok: false, kind: "write", reason: `non-directory blocking ${label}` };
      }
      if ((st.mode & 0o077) !== 0) {
        try {
          NodeFS.chmodSync(dirPath, 0o700);
        } catch (cause) {
          return { ok: false, kind: "write", reason: `failed tightening ${label} mode`, cause };
        }
      }
      return null;
    }
    try {
      NodeFS.mkdirSync(dirPath, { mode: 0o700 });
      NodeFS.chmodSync(dirPath, 0o700);
      return null;
    } catch (cause) {
      return { ok: false, kind: "write", reason: `failed creating ${label}`, cause };
    }
  };

  try {
    if (!NodeFS.existsSync(homeDir)) {
      NodeFS.mkdirSync(homeDir, { recursive: true });
    }
  } catch (cause) {
    return { ok: false, kind: "write", reason: "failed ensuring home directory", cause };
  }

  const rootErr = ensurePrivateDir(privateRoot, "~/private");
  if (rootErr !== null) return rootErr;

  const segments = normRel.split("/");
  let curDir = privateRoot;
  for (let i = 0; i < segments.length - 1; i += 1) {
    const seg = segments[i]!;
    curDir = NodePath.join(curDir, seg);
    const parentErr = ensurePrivateDir(curDir, `~/private/${segments.slice(0, i + 1).join("/")}`);
    if (parentErr !== null) return parentErr;
  }

  const destPath = NodePath.resolve(privateRoot, normRel);
  if (!destPath.startsWith(`${privateRoot}${NodePath.sep}`)) {
    return { ok: false, kind: "validation", reason: "private path escapes ~/private" };
  }
  return { ok: true, destPath };
}

const privateFileMode = (mode: number | null | undefined): number =>
  mode != null && (mode & 0o100) !== 0 ? 0o700 : 0o600;

export function writePrivateFileSync(
  homeDir: string,
  normRel: string,
  bytes: Buffer,
  expectedSha256: string,
  opts?: {
    readonly mode?: number | null | undefined;
    readonly mtimeMs?: number | null | undefined;
  },
): WritePrivateFileOutcome {
  const dest = preparePrivateDestination(homeDir, normRel);
  if (!dest.ok) return dest;
  const destPath = dest.destPath;

  const finalMode = privateFileMode(opts?.mode);

  let existingSt: NodeFS.Stats | null = null;
  try {
    existingSt = NodeFS.lstatSync(destPath);
  } catch (cause) {
    const code = (cause as { readonly code?: unknown })?.code;
    if (code !== "ENOENT") {
      return { ok: false, kind: "write", reason: "failed inspecting private destination", cause };
    }
  }
  if (existingSt !== null) {
    if (existingSt.isSymbolicLink()) {
      return {
        ok: false,
        kind: "validation",
        reason: `symlink rejected at ~/private/${normRel}`,
      };
    }
    if (!existingSt.isFile()) {
      return {
        ok: false,
        kind: "write",
        reason: `non-regular file at ~/private/${normRel}`,
      };
    }
    if (existingSt.size === bytes.byteLength) {
      let matches = false;
      try {
        matches = sha256Hex(NodeFS.readFileSync(destPath)) === expectedSha256;
      } catch {
        matches = false;
      }
      if (matches) {
        const currentMode = existingSt.mode & 0o777;
        if (
          (currentMode & ~finalMode) !== 0 ||
          (finalMode === 0o700 && (currentMode & 0o100) === 0)
        ) {
          try {
            NodeFS.chmodSync(destPath, finalMode);
          } catch (cause) {
            return {
              ok: false,
              kind: "write",
              reason: "failed tightening existing private file mode",
              cause,
            };
          }
        }
        return { ok: true, path: destPath, size: bytes.byteLength, written: false };
      }
    }
  }

  const tmp = `${destPath}.${process.pid}.${NodeCrypto.randomBytes(6).toString("hex")}.tmp`;
  try {
    NodeFS.writeFileSync(tmp, bytes, { mode: finalMode });
    try {
      NodeFS.chmodSync(tmp, finalMode);
    } catch {
      // Best effort on filesystems without POSIX chmod.
    }
    NodeFS.renameSync(tmp, destPath);
    if (opts?.mtimeMs != null && Number.isFinite(opts.mtimeMs) && opts.mtimeMs > 0) {
      const sec = opts.mtimeMs / 1000;
      try {
        NodeFS.utimesSync(destPath, sec, sec);
      } catch {
        // Best-effort mtime preservation.
      }
    }
    return { ok: true, path: destPath, size: bytes.byteLength, written: true };
  } catch (cause) {
    try {
      NodeFS.unlinkSync(tmp);
    } catch {
      // Temp file never created or already removed.
    }
    return { ok: false, kind: "write", reason: "failed writing private file", cause };
  }
}

function inspectLocalPrivateFileSync(
  homeDir: string,
  normRel: string,
):
  | { readonly kind: "missing" }
  | { readonly kind: "file"; readonly stat: NodeFS.Stats }
  | { readonly kind: "invalid"; readonly reason: string } {
  const privateRoot = NodePath.resolve(homeDir, "private");
  let rootSt: NodeFS.Stats;
  try {
    rootSt = NodeFS.lstatSync(privateRoot);
  } catch (cause) {
    const code = (cause as { readonly code?: unknown })?.code;
    if (code === "ENOENT") return { kind: "missing" };
    return { kind: "invalid", reason: "failed inspecting local ~/private" };
  }
  if (rootSt.isSymbolicLink() || !rootSt.isDirectory()) {
    return { kind: "invalid", reason: "local ~/private is a symlink or not a directory" };
  }
  const segments = normRel.split("/");
  let cur = privateRoot;
  for (let i = 0; i < segments.length - 1; i += 1) {
    cur = NodePath.join(cur, segments[i]!);
    let dirSt: NodeFS.Stats;
    try {
      dirSt = NodeFS.lstatSync(cur);
    } catch (cause) {
      const code = (cause as { readonly code?: unknown })?.code;
      if (code === "ENOENT") return { kind: "missing" };
      return { kind: "invalid", reason: `failed inspecting local parent '${normRel}'` };
    }
    if (dirSt.isSymbolicLink() || !dirSt.isDirectory()) {
      return {
        kind: "invalid",
        reason: `local parent for '${normRel}' is a symlink or not a directory`,
      };
    }
  }
  const destPath = NodePath.resolve(privateRoot, normRel);
  if (!destPath.startsWith(`${privateRoot}${NodePath.sep}`)) {
    return { kind: "invalid", reason: "private path escapes ~/private" };
  }
  let fileSt: NodeFS.Stats;
  try {
    fileSt = NodeFS.lstatSync(destPath);
  } catch (cause) {
    const code = (cause as { readonly code?: unknown })?.code;
    if (code === "ENOENT") return { kind: "missing" };
    return { kind: "invalid", reason: `failed inspecting local file '${normRel}'` };
  }
  if (fileSt.isSymbolicLink() || !fileSt.isFile()) {
    return {
      kind: "invalid",
      reason: `local destination '${normRel}' is a symlink or non-regular file`,
    };
  }
  return { kind: "file", stat: fileSt };
}

interface RemotePrivateFile {
  readonly rel: string;
  readonly size: number;
  readonly mtimeMs: number | null;
}

interface CopyLimits {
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
}

function makeCopySession(limits: CopyLimits): CopySession {
  const startedAt = performance.now();
  let lastProgressAt = startedAt;
  const stopReason = (): string | null => {
    if (limits.signal?.aborted) return "interrupted";
    if (limits.shouldYield?.()) return PRIVATE_PULL_YIELDED;
    const now = performance.now();
    return now - startedAt >= limits.maxMs || now - lastProgressAt >= limits.noProgressMs
      ? "private_pull_timeout"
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

/** Every copyable `~/private` file on the box. Throws when any folder cannot be listed. */
async function listRemotePrivateFiles(
  target: SessionBoxTarget,
  session: CopySession,
): Promise<Array<RemotePrivateFile>> {
  const root = await session.request("stat_root_failed", (timeoutMs) =>
    agentFsStat(target, REMOTE_PRIVATE_ROOT, timeoutMs),
  );
  if (!root.exists || root.type !== "dir") return [];
  if (root.realPath && NodePath.posix.resolve(root.realPath) !== REMOTE_PRIVATE_ROOT) {
    throw new Error("remote ~/private root resolved outside /home/max/private");
  }
  const files: Array<RemotePrivateFile> = [];
  const dirs: Array<string> = [""];
  await drainQueue(dirs, PULL_CONCURRENCY, async (relDir) => {
    const remoteDir = relDir ? `${REMOTE_PRIVATE_ROOT}/${relDir}` : REMOTE_PRIVATE_ROOT;
    const entries = await session.request(`list_failed (${remoteDir})`, (timeoutMs) =>
      agentFsList(target, remoteDir, timeoutMs),
    );
    for (const entry of entries) {
      if (isUnsafePrivateSegment(entry.name)) continue;
      const rel = relDir ? `${relDir}/${entry.name}` : entry.name;
      if (entry.type === "dir") {
        if (!isExcludedPrivateDirSegment(entry.name)) dirs.push(rel);
      } else if (entry.type === "file" && normalizeSafePrivateRelPath(rel) !== null) {
        files.push({ rel, size: entry.size ?? 0, mtimeMs: entry.mtimeMs ?? null });
      }
    }
  });
  return files;
}

/** True when mserv already holds this version of the file, or a newer one. */
function isCopiedToMserv(local: NodeFS.Stats, remote: RemotePrivateFile): boolean {
  if (remote.mtimeMs === null) return false;
  if (local.mtimeMs > remote.mtimeMs + MTIME_TOLERANCE_MS) return true;
  return (
    local.size === remote.size && Math.abs(local.mtimeMs - remote.mtimeMs) <= MTIME_TOLERANCE_MS
  );
}

/**
 * Copies a file of any size in ranges into a hidden part file beside its destination, then renames
 * it in. The part is named after the file's size and time, so a later try carries on from it.
 */
async function pullLargePrivateFile(input: {
  readonly target: SessionBoxTarget;
  readonly homeDir: string;
  readonly session: CopySession;
  readonly rel: string;
  readonly size: number;
  readonly mtimeMs: number;
  readonly mode: number | undefined;
}): Promise<void> {
  const { rel, size, session } = input;
  const dest = preparePrivateDestination(input.homeDir, rel);
  if (!dest.ok) throw new Error(dest.reason);
  const dir = NodePath.dirname(dest.destPath);
  const partPrefix = `.${sha256Hex(NodePath.basename(rel)).slice(0, 16)}.t4-part-`;
  const partName = `${partPrefix}${size}-${Math.trunc(input.mtimeMs)}`;
  for (const name of await NodeFS.promises.readdir(dir)) {
    if (name.startsWith(partPrefix) && name !== partName) {
      await NodeFS.promises.rm(NodePath.join(dir, name), { force: true });
    }
  }
  const partPath = NodePath.join(dir, partName);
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
            path: `${REMOTE_PRIVATE_ROOT}/${rel}`,
            offset: start,
            maxBytes: Math.min(PULL_RANGE_BYTES, size - start),
          },
          timeoutMs,
        ),
      );
      if (
        chunk.size !== size ||
        Math.trunc(chunk.mtimeMs) !== Math.trunc(input.mtimeMs) ||
        chunk.bytes.byteLength === 0
      ) {
        throw new Error(`changed while copying (${rel})`);
      }
      const { bytesWritten } = await handle.write(chunk.bytes, 0, chunk.bytes.byteLength, offset);
      // A nearly full disk can take part of a range: ask for the rest again.
      offset += bytesWritten;
    }
    await handle.chmod(privateFileMode(input.mode));
    await handle.utimes(input.mtimeMs / 1000, input.mtimeMs / 1000);
  } finally {
    await handle.close();
  }
  await NodeFS.promises.rename(partPath, dest.destPath);
}

/** Copies one listed file to mserv unless it is already there. Returns whether it wrote anything. */
async function pullPrivateFile(
  target: SessionBoxTarget,
  homeDir: string,
  session: CopySession,
  file: RemotePrivateFile,
): Promise<boolean> {
  const local = inspectLocalPrivateFileSync(homeDir, file.rel);
  if (local.kind === "invalid") throw new Error(local.reason);
  if (local.kind === "file" && isCopiedToMserv(local.stat, file)) return false;

  const remotePath = `${REMOTE_PRIVATE_ROOT}/${file.rel}`;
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
    const written = writePrivateFileSync(homeDir, file.rel, first.bytes, sha256Hex(first.bytes), {
      mode: stat.mode,
      mtimeMs: first.mtimeMs > 0 ? first.mtimeMs : (stat.mtimeMs ?? file.mtimeMs),
    });
    if (!written.ok) throw new Error(written.reason);
    return written.written;
  }
  const size = stat.size ?? file.size;
  const mtimeMs = stat.mtimeMs ?? file.mtimeMs;
  if (mtimeMs === null) throw new Error(`no modification time for ${file.rel}`);
  await pullLargePrivateFile({
    target,
    homeDir,
    session,
    rel: file.rel,
    size,
    mtimeMs,
    mode: stat.mode,
  });
  return true;
}

export type PullPrivateTreeResult =
  | { readonly ok: true; readonly pulled: number }
  | { readonly ok: false; readonly reason: string; readonly pulled: number };

/**
 * Brings every `~/private` file on the box that mserv lacks to mserv. `ok: true` means the box's
 * own file list was read in full and each file on it is on mserv, which is what allows its disk to
 * be deleted. One file that fails does not stop the others. Never throws.
 */
export async function pullPrivateTree(
  input: { readonly target: SessionBoxTarget; readonly homeDir: string } & CopyLimits,
): Promise<PullPrivateTreeResult> {
  const session = makeCopySession(input);
  const failures: Array<string> = [];
  let pulled = 0;
  try {
    const files = await listRemotePrivateFiles(input.target, session);
    // The queue drains from its end: small files first, so many arrive even if a try is cut short.
    files.sort((a, b) => b.size - a.size);
    await drainQueue(files, PULL_CONCURRENCY, async (file) => {
      try {
        if (await pullPrivateFile(input.target, input.homeDir, session, file)) pulled += 1;
      } catch (cause) {
        const stop = session.stopReason();
        if (stop !== null) throw new Error(stop, { cause });
        failures.push(reasonOf(cause));
        if (failures.length >= PULL_MAX_FAILED_FILES) throw cause;
      }
    });
  } catch (cause) {
    return { ok: false, reason: reasonOf(cause), pulled };
  }
  return failures.length === 0
    ? { ok: true, pulled }
    : { ok: false, reason: `${failures.length} file(s) failed: ${failures[0]}`, pulled };
}

function runTar(args: ReadonlyArray<string>, signal?: AbortSignal): Promise<number | null> {
  return new Promise((resolve) => {
    const child = NodeChildProcess.spawn("tar", [...args], {
      stdio: "ignore",
      ...(signal !== undefined ? { signal } : {}),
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
 * Sends files that did not fit the bootstrap bundle to the box as one streamed archive. Only files
 * the box lacks, or has an older version of, are sent.
 */
export async function restorePrivateFiles(input: {
  readonly target: SessionBoxTarget;
  readonly homeDir: string;
  readonly relPaths: ReadonlyArray<string>;
  readonly signal?: AbortSignal | undefined;
}): Promise<{ readonly sent: number; readonly noRoom: number }> {
  const session = makeCopySession({
    noProgressMs: RESTORE_LIST_LIMIT_MS,
    maxMs: RESTORE_LIST_LIMIT_MS,
    signal: input.signal,
  });
  const onBox = new Map(
    (await listRemotePrivateFiles(input.target, session)).map((file) => [file.rel, file]),
  );
  const needed: Array<SafePrivateFileEntry> = [];
  for (const rel of input.relPaths) {
    const local = inspectLocalPrivateFileSync(input.homeDir, rel);
    if (local.kind !== "file") continue;
    const remote = onBox.get(rel);
    if (
      remote === undefined ||
      (remote.mtimeMs !== null && local.stat.mtimeMs > remote.mtimeMs + MTIME_TOLERANCE_MS)
    ) {
      needed.push({ rel, size: local.stat.size });
    }
  }
  if (needed.length === 0) return { sent: 0, noRoom: 0 };

  // The archive and the unpacked files sit on the box's disk together for a moment.
  const health = await agentHealth(input.target);
  let roomBytes =
    health.diskAvailGb === undefined
      ? Number.POSITIVE_INFINITY
      : (health.diskAvailGb * 1024 ** 3 - BOX_FREE_SPACE_FLOOR_BYTES) / 2;
  const sending: Array<string> = [];
  for (const file of needed.toSorted((a, b) => a.size - b.size)) {
    roomBytes -= file.size;
    if (roomBytes < 0) break;
    sending.push(file.rel);
  }
  const noRoom = needed.length - sending.length;
  if (sending.length === 0) return { sent: 0, noRoom };

  const name = `.t4-restore-${NodeCrypto.randomBytes(6).toString("hex")}`;
  const workDir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-private-restore-"));
  try {
    const listPath = NodePath.join(workDir, "files");
    const archivePath = NodePath.join(workDir, "archive");
    NodeFS.writeFileSync(listPath, `${sending.join("\0")}\0`, { mode: 0o600 });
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
    let code = await runTar(["--zstd", ...tarArgs], input.signal);
    if (code !== 0 && code !== 1) code = await runTar(["-z", ...tarArgs], input.signal);
    if (code !== 0 && code !== 1) throw new Error(`tar exited ${code ?? "without a code"}`);
    await agentFsWriteFile(
      input.target,
      { path: `${REMOTE_PRIVATE_ROOT}/${name}.tar`, localPath: archivePath, mode: 0o600 },
      input.signal !== undefined ? { signal: input.signal } : undefined,
    );
    const unpacked = await runRemoteCommand(input.target, {
      command: "sh",
      args: ["-c", RESTORE_SCRIPT, "sh", name],
      cwd: REMOTE_HOME,
      cgroup: "work",
      timeoutMs: RESTORE_UNPACK_TIMEOUT_MS,
    });
    if (unpacked.code !== 0) {
      throw new Error(`unpack exited ${unpacked.code}: ${unpacked.stderr.slice(0, 300)}`);
    }
    return { sent: sending.length, noRoom };
  } finally {
    NodeFS.rmSync(workDir, { recursive: true, force: true });
  }
}
