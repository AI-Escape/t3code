import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import type * as FileSystem from "effect/FileSystem";
import type * as Path from "effect/Path";
import * as EffectAcpErrors from "effect-acp/errors";
import type * as EffectAcpSchema from "effect-acp/compat";

// t4 fork (AI-770): remote Session Box `/fs/read` support for Antigravity readTextFile.
import * as T4SessionBoxManager from "../../t4/remote/T4SessionBoxManager.ts";

const CLIENT_FILE_MAX_BYTES = 8 * 1024 * 1024;

function isInsideRoot(path: Path.Path, root: string, candidate: string): boolean {
  const relative = path.relative(root, candidate);
  return (
    relative === "" ||
    (relative !== ".." && !relative.startsWith(`..${path.sep}`) && !path.isAbsolute(relative))
  );
}

/** Resolve all symlinks, including the final component, before checking workspace containment. */
const resolveClientFilePath = Effect.fn("AntigravityClientFiles.resolveClientFilePath")(
  function* (input: {
    readonly fileSystem: FileSystem.FileSystem;
    readonly path: Path.Path;
    readonly cwd?: string | null;
    readonly allowedRoots: ReadonlyArray<string>;
    readonly requestPath: string;
  }) {
    const { path } = input;
    const outside = EffectAcpErrors.AcpRequestError.invalidParams(
      `Path '${input.requestPath}' is outside the session workspace.`,
    );
    let resolved: string;
    if (path.isAbsolute(input.requestPath)) {
      resolved = path.resolve(input.requestPath);
    } else if (input.cwd !== null && input.cwd !== undefined) {
      resolved = path.resolve(input.cwd, input.requestPath);
    } else {
      return yield* outside;
    }
    // Canonicalize the deepest existing ancestor, so a link above missing directories cannot escape.
    let candidate = resolved;
    const missingSuffix: Array<string> = [];
    let real: string;
    while (true) {
      const canonical = yield* input.fileSystem.realPath(candidate).pipe(Effect.option);
      if (Option.isSome(canonical)) {
        real = path.join(canonical.value, ...missingSuffix);
        break;
      }
      // Walk up only past missing entries, never dangling or unreadable links.
      const entryExists = yield* input.fileSystem.readLink(candidate).pipe(
        Effect.as(true),
        Effect.catch(() => input.fileSystem.exists(candidate)),
        Effect.orElseSucceed(() => true),
      );
      const parent = path.dirname(candidate);
      if (entryExists || parent === candidate) return yield* outside;
      missingSuffix.unshift(path.basename(candidate));
      candidate = parent;
    }
    const roots = yield* Effect.forEach(input.allowedRoots, (root) =>
      input.fileSystem.realPath(root).pipe(Effect.orElseSucceed(() => root)),
    );
    if (!roots.some((root) => isInsideRoot(path, root, real))) {
      return yield* outside;
    }
    return real;
  },
);

export const readAntigravityClientTextFile = Effect.fn("AntigravityClientFiles.readTextFile")(
  function* (input: {
    readonly fileSystem: FileSystem.FileSystem;
    readonly path: Path.Path;
    readonly cwd?: string | null;
    readonly allowedRoots: ReadonlyArray<string>;
    readonly request: EffectAcpSchema.ReadTextFileRequest;
  }): Effect.fn.Return<EffectAcpSchema.ReadTextFileResponse, EffectAcpErrors.AcpError> {
    // t4 fork (AI-770): read client files over `/fs/read` when cwd belongs to a Session Box.
    const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
    if (Option.isSome(boxesOpt) && input.cwd) {
      const box = yield* boxesOpt.value.getBoxForPath(input.cwd);
      if (box !== null && box.state !== "terminated") {
        const outside = EffectAcpErrors.AcpRequestError.invalidParams(
          `Path '${input.request.path}' is outside the session workspace.`,
        );
        const requested = input.path.isAbsolute(input.request.path)
          ? input.path.resolve(input.request.path)
          : input.path.resolve(input.cwd, input.request.path);
        const resolvedRoots = input.allowedRoots.map((root) => input.path.resolve(root));
        const isInsideAllowed = (candidate: string) =>
          resolvedRoots.some((root) => isInsideRoot(input.path, root, candidate));
        if (!isInsideAllowed(requested)) {
          return yield* outside;
        }
        const stat = yield* boxesOpt.value
          .fsStat(box, requested)
          .pipe(
            Effect.mapError(() =>
              EffectAcpErrors.AcpRequestError.resourceNotFound(
                `File '${input.request.path}' not found.`,
              ),
            ),
          );
        if (stat === null || !stat.exists) {
          return yield* EffectAcpErrors.AcpRequestError.resourceNotFound(
            `File '${input.request.path}' not found.`,
          );
        }
        if (stat.realPath !== undefined && stat.realPath.length > 0) {
          const canonical = input.path.isAbsolute(stat.realPath)
            ? input.path.resolve(stat.realPath)
            : input.path.resolve(input.cwd, stat.realPath);
          if (!isInsideAllowed(canonical)) {
            return yield* outside;
          }
        }
        if (stat.type !== "file" || (stat.size ?? 0) > CLIENT_FILE_MAX_BYTES) {
          return yield* EffectAcpErrors.AcpRequestError.invalidParams(
            `File '${input.request.path}' is not a readable text file under ${CLIENT_FILE_MAX_BYTES} bytes.`,
          );
        }
        const readRes = yield* boxesOpt.value
          .fsRead(box, { path: requested, offset: 0, maxBytes: CLIENT_FILE_MAX_BYTES })
          .pipe(
            Effect.mapError(() =>
              EffectAcpErrors.AcpRequestError.internalError(
                `Could not read '${input.request.path}'.`,
              ),
            ),
          );
        if (readRes === null) {
          return yield* EffectAcpErrors.AcpRequestError.resourceNotFound(
            `File '${input.request.path}' not found.`,
          );
        }
        if (readRes.realPath.length > 0) {
          const readCanonical = input.path.isAbsolute(readRes.realPath)
            ? input.path.resolve(readRes.realPath)
            : input.path.resolve(input.cwd, readRes.realPath);
          if (!isInsideAllowed(readCanonical)) {
            return yield* outside;
          }
        }
        const text = yield* Effect.try({
          try: () => new TextDecoder("utf-8", { fatal: true }).decode(readRes.bytes),
          catch: () =>
            EffectAcpErrors.AcpRequestError.invalidParams(
              `File '${input.request.path}' is not a UTF-8 text file.`,
            ),
        });
        if (text.includes("\0")) {
          return yield* EffectAcpErrors.AcpRequestError.invalidParams(
            `File '${input.request.path}' contains binary data.`,
          );
        }
        const line = input.request.line ?? undefined;
        const limit = input.request.limit ?? undefined;
        if (line === undefined && limit === undefined) {
          return { content: text };
        }
        const lines = text.split("\n");
        const start = Math.max(0, (line ?? 1) - 1);
        const end = limit === undefined ? lines.length : Math.min(lines.length, start + limit);
        return { content: lines.slice(start, end).join("\n") };
      }
    }

    const filePath = yield* resolveClientFilePath({ ...input, requestPath: input.request.path });
    const info = yield* input.fileSystem
      .stat(filePath)
      .pipe(
        Effect.mapError(() =>
          EffectAcpErrors.AcpRequestError.resourceNotFound(
            `File '${input.request.path}' not found.`,
          ),
        ),
      );
    if (info.type !== "File" || Number(info.size) > CLIENT_FILE_MAX_BYTES) {
      return yield* EffectAcpErrors.AcpRequestError.invalidParams(
        `File '${input.request.path}' is not a readable text file under ${CLIENT_FILE_MAX_BYTES} bytes.`,
      );
    }
    const bytes = yield* input.fileSystem
      .readFile(filePath)
      .pipe(
        Effect.mapError(() =>
          EffectAcpErrors.AcpRequestError.internalError(`Could not read '${input.request.path}'.`),
        ),
      );
    const text = yield* Effect.try({
      try: () => new TextDecoder("utf-8", { fatal: true }).decode(bytes),
      catch: () =>
        EffectAcpErrors.AcpRequestError.invalidParams(
          `File '${input.request.path}' is not a UTF-8 text file.`,
        ),
    });
    if (text.includes("\0")) {
      return yield* EffectAcpErrors.AcpRequestError.invalidParams(
        `File '${input.request.path}' contains binary data.`,
      );
    }
    const line = input.request.line ?? undefined;
    const limit = input.request.limit ?? undefined;
    if (line === undefined && limit === undefined) {
      return { content: text };
    }
    // ACP lines are 1-indexed. `limit` is a line count.
    const lines = text.split("\n");
    const start = Math.max(0, (line ?? 1) - 1);
    const end = limit === undefined ? lines.length : Math.min(lines.length, start + limit);
    return { content: lines.slice(start, end).join("\n") };
  },
);
