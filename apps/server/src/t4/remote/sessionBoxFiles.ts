// oxlint-disable effecttsgo/node-builtin-import -- file I/O in the thread that takes files from boxes.
// oxlint-disable effecttsgo/global-timers -- this thread runs no Effect, so it has no clock of one.
/**
 * t4 fork (AI-923): takes the files Session Boxes send as they change, `~/artifacts` and
 * `~/private`, and answers each request. It runs in a thread of its own (`session-box-files-worker`)
 * and is the only code that writes what a box sent, whichever port the request came in on.
 */
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import { Count, parseFileSyncBody, TrimmedText, type BoxFile } from "./sessionBoxFileSync.ts";
import { COPY_WRITES_AT_ONCE, inFileTurn, writeFileAtomically } from "./sessionBoxFileWrites.ts";
import { makeHomeFileLists, type SentHomeFile } from "./sessionBoxHomeFileList.ts";
import {
  hasSameContent,
  normalizeSafePrivateRelPath,
  PRIVATE_FOLDER,
  sha256Hex,
  staysOnMserv,
  timeOf,
  writeHomeFile,
} from "./sessionBoxHomeFiles.ts";
import { normalizeSafeRelPath, SECRET_NAME_RE } from "./sessionBoxPaths.ts";

export const BOX_FILE_ROUTES = ["artifact-sync", "private-sync", "file-sync"] as const;
export type BoxFileRoute = (typeof BOX_FILE_ROUTES)[number];

export const boxFileRoutePath = (route: BoxFileRoute) => `/api/t4/internal/${route}` as const;

// A 32 MiB file is ~42.67 MiB as base64 on private-sync, and file-sync takes several files at once.
export const BOX_FILES_MAX_BODY_BYTES = 48 * 1024 * 1024;
// Cap on one file of ~/private, not on what is kept: larger files come with the pull.
const MAX_PRIVATE_SYNC_BYTES = 32 * 1024 * 1024;
// The box waits for the whole answer, so what does not fit comes with its next request.
const START_LIMIT_MS = 5_000;
// A box sends all its files one after the other, so one line can name them together.
const KEPT_LOG_DELAY_MS = 60_000;

/** One HTTP answer, the same on both ports. `body` is JSON. */
export interface BoxFilesAnswer {
  readonly status: number;
  readonly body: string;
}

export const boxFilesAnswer = (body: unknown, status = 200): BoxFilesAnswer => ({
  status,
  body: JSON.stringify(body),
});
export const invalidAnswer = (route: BoxFileRoute) =>
  boxFilesAnswer({ error: `invalid ${route} payload` }, 400);
export const tooLargeAnswer = (route: BoxFileRoute) =>
  boxFilesAnswer({ error: `${route} payload too large` }, 413);
/** The box got no file in and sends it again. */
export const failedAnswer = () => boxFilesAnswer({ error: "t4 api request failed" }, 500);

type BoxFileResult =
  | {
      /**
       * `ok`: bytes came and mserv has them now. `have`: none came and mserv has the same content.
       * `kept`: mserv's newer copy stays. `send`: none came and mserv needs them. `later`: not begun.
       */
      readonly state: "ok" | "have" | "kept" | "send" | "later";
    }
  | { readonly state: "refused"; readonly status: number; readonly error: string };

/** A file that a box sent and T3 did not take. */
class RefusedFileError extends Schema.TaggedError<RefusedFileError>()("RefusedFileError", {
  operation: Schema.Literals([
    "artifact-sync",
    "artifact-sync-write",
    "private-sync",
    "private-sync-too-large",
    "private-sync-write",
  ]),
  boxId: Schema.String,
  reason: Schema.String,
  cause: Schema.optional(Schema.Defect()),
}) {
  override get message(): string {
    return `Session box ${this.operation} failed (${this.boxId}): ${this.reason}`;
  }
  get status(): number {
    if (this.operation === "artifact-sync" || this.operation === "private-sync") return 400;
    return this.operation === "private-sync-too-large" ? 413 : 500;
  }
}

const isRefusedFile = Schema.is(RefusedFileError);

const sentFile = {
  boxId: TrimmedText,
  relPath: TrimmedText,
  sha256: TrimmedText,
  contentB64: Schema.String,
  mtimeMs: Schema.optional(Schema.NullOr(Schema.Number)),
  fromBefore: Schema.optional(Schema.Boolean),
};
const decodeArtifact = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Struct(sentFile)));
const decodePrivate = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Struct({ ...sentFile, mode: Schema.optional(Schema.NullOr(Count)) }),
  ),
);

/** The disk a box started on, and the `~/private` files T3 put there since. */
export interface BoxStart {
  readonly disk: "new" | "its own";
  readonly placed: ReadonlySet<string>;
}

/**
 * For boxes that do not say which files are old copies (`fromBefore`), and for files T3 puts on a
 * running box. After a start on its own disk a box sends all of `~/private` again. Only the first
 * content of a path is such a copy; the next one is a change made there, also when `cp -p` gave it an
 * old time.
 */
interface PrivateResend extends BoxStart {
  readonly placed: Set<string>;
  /** The hash of the first content per path, or null once the box sent another. */
  readonly firstSha: Map<string, string | null>;
}

export interface SessionBoxFilesOptions {
  readonly homeDir: string;
  /** Where the lists of the boxes' files lie (AI-944). */
  readonly listDir: string;
  readonly startLimitMs?: number | undefined;
  readonly tokenGoodForMs?: number | undefined;
}

export type FilesLog = (
  level: "info" | "warning",
  message: string,
  fields: Record<string, unknown>,
) => void;

type FileToTake = Omit<BoxFile, "area"> & {
  readonly boxId: string;
  /** Gets what this request wrote, for the box's list. */
  readonly written: Array<SentHomeFile>;
};

export function makeSessionBoxFiles(options: SessionBoxFilesOptions, log: FilesLog) {
  const { homeDir, startLimitMs = START_LIMIT_MS } = options;
  const lists = makeHomeFileLists({ homeDir, dir: options.listDir }, log);
  // Kept through a stop: a box still sends files while it shuts down.
  const resends = new Map<string, PrivateResend>();
  /** Files mserv had newer, per box, until the log names them. */
  const kept = new Map<
    string,
    { readonly names: Set<string>; readonly timer: ReturnType<typeof setTimeout> }
  >();

  const logKept = (boxId: string) => {
    const { names, timer } = kept.get(boxId)!;
    clearTimeout(timer);
    kept.delete(boxId);
    log("info", "t4 session box sent older files again; mserv's stay", {
      boxId,
      count: names.size,
      names: [...names].slice(0, 20),
    });
  };
  const noteKept = (boxId: string, name: string) => {
    const waiting = kept.get(boxId);
    if (waiting !== undefined) {
      waiting.names.add(name);
      return;
    }
    const timer = setTimeout(() => logKept(boxId), KEPT_LOG_DELAY_MS);
    timer.unref();
    kept.set(boxId, { names: new Set([name]), timer });
  };

  const takeArtifact = async (input: FileToTake, signal: AbortSignal) => {
    const { boxId, bytes } = input;
    const normRel = normalizeSafeRelPath(input.relPath);
    if (normRel === null || SECRET_NAME_RE.test(normRel)) {
      const reason = `rejected unsafe artifact path '${input.relPath}'`;
      throw new RefusedFileError({ operation: "artifact-sync", boxId, reason });
    }
    const actualSha = bytes === null ? input.sha256 : sha256Hex(bytes);
    if (actualSha !== input.sha256) {
      const reason = `sha256 mismatch (expected ${input.sha256}, got ${actualSha})`;
      throw new RefusedFileError({ operation: "artifact-sync", boxId, reason });
    }
    const artifactsRoot = NodePath.resolve(homeDir, "artifacts");
    const path = NodePath.resolve(artifactsRoot, normRel);
    if (!path.startsWith(`${artifactsRoot}${NodePath.sep}`)) {
      throw new RefusedFileError({
        operation: "artifact-sync",
        boxId,
        reason: "artifact path escapes ~/artifacts",
      });
    }
    try {
      const taken = await inFileTurn(
        path,
        async () => {
          const st = await NodeFS.promises.lstat(path).catch(() => null);
          const { size } = input;
          if (st?.isFile()) {
            if (await hasSameContent(path, st.size, input)) return { state: "same", size } as const;
            // Nothing but the box's mark counts: mserv's copy has the time it arrived here, so it
            // looks newer than a file that was just unpacked on the box with an old date.
            if (staysOnMserv(st, input.mtimeMs, input.fromBefore)) {
              return { state: "kept", size: st.size } as const;
            }
          }
          if (bytes === null) return { state: "needed", size } as const;
          await writeFileAtomically(path, bytes);
          const mtimeMs = await timeOf(path);
          if (mtimeMs !== null) input.written.push(["artifacts", normRel, size, mtimeMs]);
          return { state: "written", size } as const;
        },
        signal,
      );
      if (taken.state === "kept") noteKept(boxId, `~/artifacts/${normRel}`);
      return { ...taken, path };
    } catch (cause) {
      if (signal.aborted) throw cause;
      const reason = "failed writing artifact file";
      throw new RefusedFileError({ operation: "artifact-sync-write", boxId, reason, cause });
    }
  };

  const takePrivate = async (input: FileToTake, signal: AbortSignal) => {
    const { boxId } = input;
    const normRel = normalizeSafePrivateRelPath(input.relPath);
    if (normRel === null) {
      const reason = `rejected unsafe private path '${input.relPath}'`;
      throw new RefusedFileError({ operation: "private-sync", boxId, reason });
    }
    if (input.size > MAX_PRIVATE_SYNC_BYTES) {
      log("warning", "t4 session box rejected oversized ~/private sync file", {
        boxId,
        path: normRel,
        size: input.size,
        maxBytes: MAX_PRIVATE_SYNC_BYTES,
      });
      const reason = `private file '${normRel}' exceeds ${MAX_PRIVATE_SYNC_BYTES} byte limit (${input.size} bytes)`;
      throw new RefusedFileError({ operation: "private-sync-too-large", boxId, reason });
    }
    const actualSha = input.bytes === null ? input.sha256 : sha256Hex(input.bytes);
    if (actualSha !== input.sha256) {
      const reason = `sha256 mismatch (expected ${input.sha256}, got ${actualSha})`;
      throw new RefusedFileError({ operation: "private-sync", boxId, reason });
    }
    const noted = resends.get(boxId);
    // `false` says it is no old copy, but the box cannot tell a file T3 put there from its own.
    const mayBeCopy =
      noted?.placed.has(normRel) || (noted?.disk === "its own" && input.fromBefore !== false);
    const resend = mayBeCopy ? noted : undefined;
    const firstSha = resend?.firstSha.get(normRel);
    // The same content again: the box missed the answer, or asked before it sent the bytes.
    const isResent = resend !== undefined && (firstSha === undefined || firstSha === actualSha);
    resend?.firstSha.set(normRel, isResent ? actualSha : null);
    const outcome = await writeHomeFile(PRIVATE_FOLDER, homeDir, normRel, input, {
      mode: input.mode,
      mtimeMs: input.mtimeMs,
      keepNewer: isResent || input.fromBefore === true,
      signal,
    }).catch((cause: unknown) => {
      if (signal.aborted) throw cause;
      const reason = "failed writing private file";
      throw new RefusedFileError({ operation: "private-sync-write", boxId, reason, cause });
    });
    if (!outcome.ok) {
      const operation = outcome.kind === "validation" ? "private-sync" : "private-sync-write";
      throw new RefusedFileError({
        operation,
        boxId,
        reason: outcome.reason,
        cause: outcome.cause,
      });
    }
    // An error would make the box refuse to be saved; `PRIVATE_FOLDER` decides the last copy alike.
    if (outcome.state === "kept") noteKept(boxId, `~/private/${normRel}`);
    if (outcome.state === "written" && outcome.mtimeMs !== null) {
      input.written.push(["private", normRel, outcome.size, outcome.mtimeMs]);
    }
    return outcome;
  };

  const takeSingle = async (
    take: typeof takeArtifact | typeof takePrivate,
    { contentB64, ...sent }: Omit<FileToTake, "bytes" | "size"> & { readonly contentB64: string },
    signal: AbortSignal,
  ) => {
    const bytes = Buffer.from(contentB64, "base64");
    try {
      const { path, size } = await take({ ...sent, bytes, size: bytes.byteLength }, signal);
      return boxFilesAnswer({ ok: true, path, size });
    } catch (cause) {
      if (!isRefusedFile(cause)) throw cause;
      return boxFilesAnswer({ error: cause.message }, cause.status);
    }
  };

  const takeListed = async (
    boxId: string,
    { area, ...file }: BoxFile,
    written: Array<SentHomeFile>,
    signal: AbortSignal,
  ): Promise<BoxFileResult> => {
    const take = area === "private" ? takePrivate : takeArtifact;
    try {
      const { state } = await take({ ...file, boxId, written }, signal);
      if (state === "kept") return { state };
      if (state === "needed") return { state: "send" };
      return { state: file.bytes === null ? "have" : "ok" };
    } catch (cause) {
      if (!isRefusedFile(cause)) throw cause;
      return { state: "refused", status: cause.status, error: cause.message };
    }
  };

  const takeList = async (
    boxId: string,
    files: ReadonlyArray<BoxFile>,
    written: Array<SentHomeFile>,
    signal: AbortSignal,
  ): Promise<ReadonlyArray<BoxFileResult>> => {
    const startedAt = performance.now();
    const results: Array<BoxFileResult> = [];
    let next = 0;
    const takeNext = async () => {
      while (next < files.length) {
        const at = next;
        next += 1;
        results[at] =
          performance.now() - startedAt >= startLimitMs
            ? { state: "later" }
            : await takeListed(boxId, files[at]!, written, signal);
      }
    };
    // More would only wait in the line for a copy slot, ahead of other boxes.
    const ended = await Promise.allSettled(Array.from({ length: COPY_WRITES_AT_ONCE }, takeNext));
    for (const one of ended) if (one.status === "rejected") throw one.reason;
    return results;
  };

  /** Also notes what a request wrote that failed or gave up: the box finds it here the next time. */
  const noteWritten = async <T>(
    boxId: string,
    takeAll: (written: Array<SentHomeFile>) => Promise<T>,
  ): Promise<T> => {
    const written: Array<SentHomeFile> = [];
    try {
      return await takeAll(written);
    } finally {
      await lists.noteSent(boxId, written);
    }
  };

  return {
    lists,

    /**
     * Rejects when `signal` ended the wait for a turn, once every write that began is done: whoever
     * asked gets no answer then.
     */
    take: async (
      route: BoxFileRoute,
      body: Buffer,
      signal: AbortSignal,
    ): Promise<BoxFilesAnswer> => {
      if (route === "file-sync") {
        const sent = parseFileSyncBody(body);
        if (sent === null) return invalidAnswer(route);
        const results = await noteWritten(sent.boxId, (written) =>
          takeList(sent.boxId, sent.files, written, signal),
        );
        return boxFilesAnswer({ ok: true, results });
      }
      const text = body.toString("utf8");
      if (route === "artifact-sync") {
        const sent = decodeArtifact(text);
        return Option.isNone(sent)
          ? invalidAnswer(route)
          : noteWritten(sent.value.boxId, (written) =>
              takeSingle(takeArtifact, { ...sent.value, written }, signal),
            );
      }
      const sent = decodePrivate(text);
      return Option.isNone(sent)
        ? invalidAnswer(route)
        : noteWritten(sent.value.boxId, (written) =>
            takeSingle(takePrivate, { ...sent.value, written }, signal),
          );
    },

    boxStarts: (boxId: string, { disk, placed }: BoxStart) => {
      resends.set(boxId, { disk, placed: new Set(placed), firstSha: new Map() });
    },

    /** T3 puts these files on the box, so their next content is no change made there. */
    placing: (boxId: string, rels: ReadonlyArray<string>) => {
      const resend = resends.get(boxId);
      if (resend === undefined) return;
      for (const rel of rels) {
        resend.placed.add(rel);
        resend.firstSha.delete(rel);
      }
    },

    boxGone: (boxId: string) => {
      resends.delete(boxId);
    },

    /** Logs what waits for its minute. */
    logKept: () => {
      for (const boxId of kept.keys()) logKept(boxId);
    },
  };
}
