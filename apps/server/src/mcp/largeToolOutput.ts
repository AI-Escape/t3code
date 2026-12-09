import * as Clock from "effect/Clock";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schedule from "effect/Schedule";
import { McpSchema } from "effect/ai";

import * as ServerConfig from "../config.ts";
import type { McpInvocationScope } from "./McpInvocationContext.ts";

export const MAX_INLINE_TOOL_OUTPUT_BYTES = 30_000;
const TTL_MS = 24 * 60 * 60 * 1_000;

export const SPILLED_TOOL_NAMES = new Set([
  "pull_request_read",
  "preview_snapshot",
  "t3_thread_read",
  "t3_thread_list",
  "ci_logs",
  "t3_decisions",
  "release_queue",
]);

export const canReadToolOutputFile = (scope: McpInvocationScope | undefined) =>
  scope?.thread !== undefined && scope.client === undefined;

const storedOutput = (value: unknown) => `${JSON.stringify(value, null, 2)}\n`;

// Explicitly requested image blocks keep their existing delivery contract.
export const inlineToolOutputBytes = (result: McpSchema.CallToolResult) =>
  Buffer.byteLength(
    JSON.stringify({
      ...result,
      content: result.content.filter((block) => block.type === "text"),
    }),
  );

const outputDirectory = Effect.gen(function* () {
  const config = yield* ServerConfig.ServerConfig;
  const path = yield* Path.Path;
  return path.resolve(config.stateDir, "mcp-tool-output");
});

export interface SavedOutput {
  readonly path: string;
  readonly bytes: number;
  readonly lines: number;
}

const save = Effect.fn("McpOutput.save")(function* (tool: string, text: string) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const random = yield* SecureRandom.SecureRandom;
  const dir = yield* outputDirectory;
  yield* fs.makeDirectory(dir, { recursive: true, mode: 0o700 });
  const file = path.join(dir, `${tool}-${yield* random.uuidV4()}.txt`);
  yield* fs.writeFileString(file, text, { mode: 0o600, flag: "wx" });
  return {
    path: file,
    bytes: Buffer.byteLength(text),
    lines: text.split("\n").length - 1,
  } satisfies SavedOutput;
});

const saveOrLog = (tool: string, text: string) =>
  save(tool, text).pipe(
    Effect.catch((error) =>
      Effect.logWarning("Could not save full MCP tool output", {
        tool,
        reason: error._tag,
      }).pipe(Effect.as(undefined)),
    ),
  );

export const saveFullToolOutput = (tool: string, value: unknown) =>
  saveOrLog(tool, storedOutput(value));

export const fullOutputNotice = (saved: SavedOutput) =>
  `Full output (${saved.bytes} bytes, ${saved.lines} lines) is saved at ${saved.path}. The file is kept for 24 hours.`;

export const previewSavedToolOutput = (
  result: McpSchema.CallToolResult,
  value: unknown,
  fullOutput: SavedOutput,
) => {
  const text = storedOutput(value);
  let characters = Math.min(text.length, 12_000);
  let preview = text.slice(0, characters).toWellFormed();
  const make = () =>
    new McpSchema.CallToolResult({
      ...result,
      structuredContent: { truncated: true, fullOutput, preview },
      content: [
        { type: "text", text: `${fullOutputNotice(fullOutput)}\n\n${preview}` },
        ...result.content.filter((block) => block.type !== "text"),
      ],
    });
  let output = make();
  while (inlineToolOutputBytes(output) > MAX_INLINE_TOOL_OUTPUT_BYTES && characters > 0) {
    characters = Math.floor(characters / 2);
    preview = text.slice(0, characters).toWellFormed();
    output = make();
  }
  return output;
};

export const spillOversizedToolOutput = Effect.fn("McpOutput.spillOversizedToolOutput")(function* (
  tool: string,
  result: McpSchema.CallToolResult,
) {
  if (inlineToolOutputBytes(result) <= MAX_INLINE_TOOL_OUTPUT_BYTES) return result;
  // Toolkit tools encode the same value in text and structuredContent.
  const value = result.structuredContent ?? result.content;
  const saved = yield* saveFullToolOutput(tool, value);
  return saved === undefined ? result : previewSavedToolOutput(result, value, saved);
});

const reap = Effect.fn("McpOutput.reap")(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const dir = yield* outputDirectory;
  const cutoff = (yield* Clock.currentTimeMillis) - TTL_MS;
  const files = yield* fs.readDirectory(dir).pipe(Effect.orElseSucceed(() => []));
  yield* Effect.forEach(
    files,
    (name) =>
      Effect.gen(function* () {
        if (!/^[a-z_]+-[\da-f-]{36}\.txt$/u.test(name)) return;
        const file = path.join(dir, name);
        const stat = yield* fs.lstat(file);
        if (
          stat.type === "File" &&
          Option.isSome(stat.mtime) &&
          stat.mtime.value.getTime() <= cutoff
        ) {
          yield* fs.remove(file);
        }
      }).pipe(Effect.ignore),
    { discard: true },
  );
});

export const layerOutputReaper = Layer.effectDiscard(
  reap().pipe(Effect.repeat(Schedule.spaced("1 hour")), Effect.forkScoped),
);
