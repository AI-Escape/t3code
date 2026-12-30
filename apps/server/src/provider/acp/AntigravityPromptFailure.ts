import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { AcpProcessExitedError } from "effect-acp/errors";

const isStorageFullExit = Schema.is(
  Schema.TaggedStruct("AcpProcessExitedError", {
    cause: Schema.Struct({ reason: Schema.Literal("storageFull") }),
  }),
);

const ANTIGRAVITY_EXIT_LOG_TAIL_BYTES = 256 * 1024;

function isAntigravityDiskFullLog(log: string): boolean {
  const abort = log.lastIndexOf("\nSIGABRT: abort");
  const end = abort >= 0 ? abort : log.length;
  return /^[EW]\d{4} .*\.go:\d+\] .*: (?:no space left on device|database or disk is full)$/mu.test(
    log.slice(Math.max(0, end - 8192), end),
  );
}

// agy redirects diagnostics to its per-process log. A Go stack dump can follow the abort, and
// when the log shares the full disk, writes stop before the abort is recorded.
const diskFullBeforeExit = Effect.fnUntraced(
  function* (logFile: string) {
    const fs = yield* FileSystem.FileSystem;
    const file = yield* fs.open(logFile);
    const size = Number((yield* file.stat).size);
    const limit = ANTIGRAVITY_EXIT_LOG_TAIL_BYTES;
    const bytes = yield* file.readAlloc(limit, { position: BigInt(Math.max(0, size - limit)) });
    if (Option.isNone(bytes)) return false;
    return isAntigravityDiskFullLog(new TextDecoder().decode(bytes.value));
  },
  Effect.scoped,
  Effect.orElseSucceed(() => false),
);

export const diagnoseAntigravityExit = Effect.fnUntraced(function* (
  error: AcpProcessExitedError,
  logFile: string | undefined,
  readRemoteLogTail?: () => Effect.Effect<string | undefined>,
) {
  if (error.code !== 2) return yield* error;
  const isDiskFull =
    readRemoteLogTail !== undefined
      ? yield* readRemoteLogTail().pipe(
          Effect.map((log) => (log !== undefined ? isAntigravityDiskFullLog(log) : false)),
          Effect.orElseSucceed(() => false),
        )
      : logFile !== undefined && (yield* diskFullBeforeExit(logFile));
  if (!isDiskFull) return yield* error;
  return yield* new AcpProcessExitedError({
    ...error,
    cause: { reason: "storageFull", cause: error.cause },
  });
});

export const antigravityPromptFailure = (cause: unknown) =>
  isStorageFullExit(cause)
    ? makeProviderFailure({
        class: "provider_error",
        code: "provider_storage_full",
        message:
          "Antigravity could not save the turn because its disk or database was full. Check free space on the machine running T3 Code before retrying.",
        retryable: false,
      })
    : undefined;
