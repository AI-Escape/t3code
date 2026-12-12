// t4 fork (AI-352): resolve the container mounts once, but read the files on each list or search.
// A provider can reopen a session with the same MCP credential after the dashboard saves an edit.
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

const decode = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Schema.Record(Schema.String, Schema.Unknown)),
);

export const makeDescriptionReader = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const defaults = yield* Config.String("T4_DEFAULTS_DIR").pipe(Effect.orElseSucceed(() => ""));
  const client = yield* Config.String("T4_CLIENT_DIR").pipe(Effect.orElseSucceed(() => ""));
  const read = (file: string) =>
    fs.readFileString(file).pipe(
      Effect.flatMap(decode),
      Effect.orElseSucceed(() => ({})),
    );

  return Effect.all(
    [
      read(path.join(defaults.trim() || "/defaults", "private", "tool-descriptions.json")),
      read(path.join(client.trim() || "/client", "tool-descriptions.json")),
    ],
    { concurrency: 2 },
  ).pipe(
    Effect.map((layers) => {
      const descriptions = new Map<string, string>();
      for (const entries of layers) {
        for (const [name, text] of Object.entries(entries)) {
          if (typeof text === "string" && text.trim()) descriptions.set(name, text);
        }
      }
      return descriptions;
    }),
  );
});
