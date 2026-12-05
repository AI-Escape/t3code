import * as Predicate from "effect/Predicate";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { McpSchema } from "effect/ai";
import { HttpBody, HttpServerResponse } from "effect/http";

import { compactAntigravityTool } from "./advertisedJsonSchema.ts";

const json = Schema.fromJsonString(Schema.Unknown);
const decodeJson = Schema.decodeUnknownResult(json);
const encodeJson = Schema.encodeSync(json);
const decodeTool = Schema.decodeUnknownResult(McpSchema.Tool);

const compactReply = (value: unknown): unknown => {
  if (Array.isArray(value)) return value.map(compactReply);
  if (!Predicate.isObject(value) || !Predicate.isObject(value.result)) return value;
  const { tools } = value.result;
  if (!Array.isArray(tools)) return value;
  return {
    ...value,
    result: {
      ...value.result,
      tools: tools.map((entry) => {
        const tool = decodeTool(entry);
        return Result.isSuccess(tool) ? compactAntigravityTool(tool.success) : entry;
      }),
    },
  };
};

const compactLine = (line: string) => {
  const decoded = decodeJson(line);
  if (Result.isFailure(decoded)) return line;
  const compacted = compactReply(decoded.success);
  return compacted === decoded.success ? line : encodeJson(compacted);
};

const decoder = new TextDecoder();
const encoder = new TextEncoder();

/** The MCP transport emits whole JSON replies, one per SSE data line when it streams. */
export const compactAntigravityListing = (response: HttpServerResponse.HttpServerResponse) => {
  const { body } = response;
  if (body._tag !== "Uint8Array" && body._tag !== "Stream") return response;
  const contentType = body.contentType;
  const sse = contentType.startsWith("text/event-stream");
  const compact = (data: Uint8Array) => {
    const text = decoder.decode(data);
    return encoder.encode(
      sse
        ? text.replace(/^data: (.+)$/gmu, (_, line: string) => `data: ${compactLine(line)}`)
        : compactLine(text),
    );
  };
  if (body._tag === "Uint8Array") {
    return HttpServerResponse.setBody(
      response,
      HttpBody.uint8Array(compact(body.body), contentType),
    );
  }
  if (body._tag === "Stream" && sse) {
    return HttpServerResponse.setBody(
      response,
      HttpBody.stream(body.stream.pipe(Stream.map(compact)), contentType),
    );
  }
  return response;
};
