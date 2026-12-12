import * as Predicate from "effect/Predicate";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { McpSchema } from "effect/ai";
import { HttpBody, HttpServerResponse } from "effect/http";

import { compactAntigravityTools } from "./advertisedJsonSchema.ts";

const json = Schema.fromJsonString(Schema.Unknown);
const decodeJson = Schema.decodeUnknownResult(json);
const encodeJson = Schema.encodeSync(json);
const decodeTools = Schema.decodeUnknownResult(Schema.Array(McpSchema.Tool));

// t4 fork: reuse the transport's JSON and SSE handling for ordinary agent lists as well.
const rewriteReply = (
  value: unknown,
  overrides: ReadonlyMap<string, string>,
  compact: boolean,
): unknown => {
  if (Array.isArray(value)) return value.map((entry) => rewriteReply(entry, overrides, compact));
  if (!Predicate.isObject(value) || !Predicate.isObject(value.result)) return value;
  const tools = decodeTools(value.result.tools);
  if (Result.isFailure(tools)) return value;
  return {
    ...value,
    result: {
      ...value.result,
      tools: compact
        ? compactAntigravityTools(tools.success, overrides)
        : tools.success.map((tool) => {
            const description = overrides.get(tool.name);
            return description === undefined ? tool : { ...tool, description };
          }),
    },
  };
};

const decoder = new TextDecoder();
const encoder = new TextEncoder();

/** The MCP transport emits whole JSON replies, one per SSE data line when it streams. */
export const agentToolListing = (
  response: HttpServerResponse.HttpServerResponse,
  overrides: ReadonlyMap<string, string>,
  compact: boolean,
) => {
  const { body } = response;
  if (body._tag !== "Uint8Array" && body._tag !== "Stream") return response;
  const contentType = body.contentType;
  const sse = contentType.startsWith("text/event-stream");
  const rewriteLine = (line: string) => {
    const decoded = decodeJson(line);
    if (Result.isFailure(decoded)) return line;
    const rewritten = rewriteReply(decoded.success, overrides, compact);
    return rewritten === decoded.success ? line : encodeJson(rewritten);
  };
  const rewrite = (data: Uint8Array) => {
    const text = decoder.decode(data);
    return encoder.encode(
      sse
        ? text.replace(/^data: (.+)$/gmu, (_, line: string) => `data: ${rewriteLine(line)}`)
        : rewriteLine(text),
    );
  };
  if (body._tag === "Uint8Array") {
    return HttpServerResponse.setBody(
      response,
      HttpBody.uint8Array(rewrite(body.body), contentType),
    );
  }
  if (body._tag === "Stream" && sse) {
    return HttpServerResponse.setBody(
      response,
      HttpBody.stream(body.stream.pipe(Stream.map(rewrite)), contentType),
    );
  }
  return response;
};
