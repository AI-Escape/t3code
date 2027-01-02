/**
 * t4 fork (AI-912): the body of `/api/t4/internal/file-sync`, one line of JSON that lists the files
 * and then their bytes. As base64 inside JSON, T3 made about five copies of each file, and those
 * buffers started a full memory clean-up every few seconds.
 */
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import type { BoxFileContent } from "./sessionBoxHomeFiles.ts";

/** A file as a box sends it. */
export interface BoxFile extends BoxFileContent {
  readonly area: "artifacts" | "private";
  readonly relPath: string;
  readonly mode?: number | null | undefined;
  readonly mtimeMs?: number | null | undefined;
  /**
   * The box has no record of having sent it, and it was on its disk before this boot (AI-905). An
   * older box sends only `true`, or nothing at all.
   */
  readonly fromBefore?: boolean | undefined;
}

const MAX_FILES = 500;
const MAX_FILES_WITH_BYTES = 32;

// Not from `@t3tools/contracts`, which would triple what the thread for these files loads (AI-923).
export const TrimmedText = Schema.Trim.check(Schema.isMinLength(1));
export const Count = Schema.Number.check(Schema.isInt(), Schema.isGreaterThanOrEqualTo(0));
const decodeList = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Struct({
      v: Schema.Literal(1),
      boxId: TrimmedText,
      files: Schema.Array(
        Schema.Struct({
          area: Schema.Literals(["artifacts", "private"]),
          // Trimmed like on the older routes. One bad path is that file's own answer.
          relPath: Schema.Trim,
          size: Count,
          sha256: TrimmedText,
          mode: Schema.optional(Schema.NullOr(Count)),
          mtimeMs: Schema.optional(Schema.NullOr(Schema.Number)),
          fromBefore: Schema.optional(Schema.Boolean),
          bytes: Schema.Boolean,
        }),
      ).check(Schema.isMaxLength(MAX_FILES)),
    }),
  ),
);

/** The files in `body`, each with its bytes as a view of it. Null when the list does not fit. */
export function parseFileSyncBody(
  body: Buffer,
): { readonly boxId: string; readonly files: ReadonlyArray<BoxFile> } | null {
  const lineEnd = body.indexOf("\n");
  if (lineEnd < 0) return null;
  const list = Option.getOrNull(decodeList(body.toString("utf8", 0, lineEnd)));
  if (list === null) return null;
  if (list.files.filter((file) => file.bytes).length > MAX_FILES_WITH_BYTES) return null;
  let at = lineEnd + 1;
  const files = list.files.map((file): BoxFile => {
    if (!file.bytes) return { ...file, bytes: null };
    const bytes = body.subarray(at, at + file.size);
    at += file.size;
    return { ...file, bytes };
  });
  return at === body.byteLength ? { boxId: list.boxId, files } : null;
}
