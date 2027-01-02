import * as Predicate from "effect/Predicate";
import * as SchemaAST from "effect/SchemaAST";
import { McpSchema, Tool } from "effect/ai";

declare module "effect/Schema" {
  namespace Annotations {
    interface Annotations {
      /** On an optional tool parameter: `null` means something other than omitting it, so advertise it. */
      readonly advertiseNull?: boolean | undefined;
    }
  }
}

type Json = unknown;
type JsonObject = { [key: string]: Json };

const isNullSchema = (value: Json) =>
  Predicate.isObject(value) && value.type === "null" && Object.keys(value).length === 1;

const isBareAnyOf = (value: Json): value is { anyOf: Array<Json> } =>
  Predicate.isObject(value) && Array.isArray(value.anyOf) && Object.keys(value).length === 1;

// A `Schema.fromJsonString` fallback. Advertised beside object shapes, it invites stringified input.
// t4 fork (AI-889): a date for `schedule_task` is `at` in every text; `runAt` says the same.
const isRunAtForm = (schema: unknown) =>
  Predicate.isObject(schema) &&
  Predicate.isObject(schema.properties) &&
  "runAt" in schema.properties;

const isJsonStringSchema = (value: Json) =>
  Predicate.isObject(value) &&
  value.type === "string" &&
  value.contentMediaType === "application/json";

const SAFE_INTEGER_BOUNDS: Record<string, number> = {
  maximum: Number.MAX_SAFE_INTEGER,
  minimum: Number.MIN_SAFE_INTEGER,
};

// Gemini rejects function declarations whose enums hold anything but strings.
const isNonStringEnum = (key: string, value: Json) =>
  key === "enum" && Array.isArray(value) && value.some((item) => typeof item !== "string");

const tagOf = (branch: JsonObject, key: string): Json => {
  const property = Predicate.isObject(branch.properties) ? branch.properties[key] : undefined;
  return Predicate.isObject(property) && Array.isArray(property.enum) && property.enum.length === 1
    ? property.enum[0]
    : undefined;
};

/** One object for a tagged union of objects: each property once, the tag listing every value. */
const mergeTaggedObjects = (branches: ReadonlyArray<Json>): JsonObject | undefined => {
  if (branches.length < 2) return undefined;
  const objects = branches.filter(
    (branch): branch is JsonObject & { properties: JsonObject } =>
      Predicate.isObject(branch) &&
      branch.type === "object" &&
      Predicate.isObject(branch.properties),
  );
  if (objects.length !== branches.length) return undefined;
  const tag = Object.keys(objects[0]!.properties).find((key) => {
    const values = objects.map((object) => tagOf(object, key));
    return values.every((value) => value !== undefined) && new Set(values).size === values.length;
  });
  if (tag === undefined) return undefined;
  const properties: JsonObject = {
    [tag]: { type: "string", enum: objects.map((object) => tagOf(object, tag)) },
  };
  for (const object of objects) {
    for (const [name, property] of Object.entries(object.properties)) {
      if (name === tag) continue;
      const seen = properties[name];
      if (seen === undefined) properties[name] = property;
      else if (JSON.stringify(seen) !== JSON.stringify(property)) {
        const options = Predicate.isObject(seen) && isBareAnyOf(seen) ? seen.anyOf : [seen];
        if (!options.some((option) => JSON.stringify(option) === JSON.stringify(property)))
          properties[name] = { anyOf: [...options, property] };
      }
    }
  }
  const [first = [], ...others] = objects.map((object) =>
    Array.isArray(object.required) ? object.required : [],
  );
  const requiredByAll = first.filter(
    (name) => name !== tag && others.every((required) => required.includes(name)),
  );
  return { type: "object", properties, required: [tag, ...requiredByAll] };
};

const isObjectMap = (branch: Json): branch is JsonObject =>
  Predicate.isObject(branch) &&
  branch.type === "object" &&
  (branch.properties === undefined ||
    (Predicate.isObject(branch.properties) && Object.keys(branch.properties).length === 0));

const isArrayOfObjects = (branch: Json) =>
  Predicate.isObject(branch) &&
  branch.type === "array" &&
  Predicate.isObject(branch.items) &&
  branch.items.type === "object";

/** Cursor's CallDynamicTool strips or corrupts a nested array-or-object union. Advertise the object map. */
const preferObjectMapOverItemArray = (branches: ReadonlyArray<Json>): JsonObject | undefined => {
  if (branches.length !== 2) return undefined;
  const objectMap = branches.find(isObjectMap);
  const itemArray = branches.find(isArrayOfObjects);
  return objectMap && itemArray ? objectMap : undefined;
};

const compact = (
  schema: Json,
  optional: boolean,
  keepsNull: ReadonlySet<string> = new Set(),
): Json => {
  if (Array.isArray(schema)) return schema.map((item) => compact(item, false));
  if (!Predicate.isObject(schema)) return schema;
  const required = new Set(Array.isArray(schema.required) ? schema.required : []);
  let result: JsonObject = {};
  for (const [key, value] of Object.entries(schema)) {
    if (key === "additionalProperties" && value === true) continue;
    if (SAFE_INTEGER_BOUNDS[key] === value) continue;
    if (isNonStringEnum(key, value)) continue;
    result[key] =
      key === "properties" && Predicate.isObject(value)
        ? Object.fromEntries(
            Object.entries(value).map(([name, property]) => [
              name,
              compact(property, !required.has(name) && !keepsNull.has(name)),
            ]),
          )
        : compact(value, false);
  }
  if (Array.isArray(result.anyOf)) {
    const branches = result.anyOf
      .flatMap((branch) => (isBareAnyOf(branch) ? branch.anyOf : [branch]))
      .filter(
        (branch) =>
          !(optional && isNullSchema(branch)) &&
          !isJsonStringSchema(branch) &&
          !isRunAtForm(branch),
      )
      .filter(
        (branch, index, all) =>
          all.findIndex((other) => JSON.stringify(other) === JSON.stringify(branch)) === index,
      );
    const { anyOf: _anyOf, ...rest } = result;
    const only =
      branches.length === 1
        ? branches[0]
        : (mergeTaggedObjects(branches) ?? preferObjectMapOverItemArray(branches));
    result = Predicate.isObject(only) ? { ...only, ...rest } : { ...rest, anyOf: branches };
  }
  return result;
};

/**
 * The input schema T3 advertises for a tool, without JSON noise every thread pays for. Optional
 * properties lose their `null` branch unless annotated `advertiseNull`. Tagged unions become one
 * object, array-or-object maps the object map. Decoding still uses the full schema.
 */
export const advertisedJsonSchema = (tool: Tool.Any) => {
  const parameters = tool.parametersSchema.ast;
  const keepsNull = new Set(
    SchemaAST.isObjects(parameters)
      ? parameters.propertySignatures
          .filter((property) => property.type.context?.annotations?.advertiseNull === true)
          .map((property) => String(property.name))
      : [],
  );
  return compact(Tool.getJsonSchema(tool), false, keepsNull) as ReturnType<
    typeof Tool.getJsonSchema
  >;
};

// agy caches this envelope with Go's JSON encoder, which also escapes HTML characters.
export const antigravityToolBytes = ({ name, description, inputSchema }: McpSchema.Tool) =>
  Buffer.byteLength(
    JSON.stringify({ name, description: description ?? "", parameters: inputSchema }).replace(
      /[<>&\u2028\u2029]/gu,
      (character) => `\\u${character.charCodeAt(0).toString(16).padStart(4, "0")}`,
    ),
  );

const ANTIGRAVITY_TOOL_BYTES = 950;
// ACP makes every tool eager. Leave room in Antigravity's shared customization budget for
// the wrapper it adds to each tool and for workspace instructions.
const ANTIGRAVITY_CATALOG_BYTES = 32_000;
const SHAPE_KEYS = new Set([
  "type",
  "required",
  "items",
  "anyOf",
  "oneOf",
  "allOf",
  "enum",
  "const",
  "additionalProperties",
  "$ref",
  "$defs",
  "properties",
]);

const shapeOnly = (value: Json, keepEnums = true): Json => {
  if (Array.isArray(value)) return value.map((item) => shapeOnly(item, keepEnums));
  if (!Predicate.isObject(value)) return value;
  const shape: JsonObject = {};
  for (const [key, entry] of Object.entries(value)) {
    if (!SHAPE_KEYS.has(key) || (key === "enum" && !keepEnums)) continue;
    shape[key] =
      (key === "properties" || key === "$defs") && Predicate.isObject(entry)
        ? Object.fromEntries(
            Object.entries(entry).map(([name, property]) => [name, shapeOnly(property, keepEnums)]),
          )
        : shapeOnly(entry, keepEnums);
  }
  if (Array.isArray(shape.anyOf)) {
    const branches = [
      ...new Map(shape.anyOf.map((branch) => [JSON.stringify(branch), branch])).values(),
    ];
    const { anyOf: _anyOf, ...rest } = shape;
    if (branches.length === 1 && Predicate.isObject(branches[0])) {
      return { ...branches[0], ...rest };
    }
    shape.anyOf = branches;
  }
  return shape;
};

const objectShape = { type: "object" } as const;
const objectArrayShape = { type: "array", items: objectShape } as const;
type ToolProperties = NonNullable<McpSchema.ToolJson["properties"]>;
type ToolProperty = ToolProperties[string];

// Keep the wake variants and timings visible. The handler still checks the fields each type needs.
const scheduleShape = (schema: ToolProperty | undefined): ToolProperty => {
  if (!Predicate.isObject(schema) || !Array.isArray(schema.anyOf)) return schema ?? objectShape;
  const branches = schema.anyOf.filter(
    (branch): branch is { properties: JsonObject } =>
      Predicate.isObject(branch) && Predicate.isObject(branch.properties),
  );
  if (branches.length !== schema.anyOf.length) return schema;
  const types = [...new Set(branches.map((branch) => tagOf(branch, "type")))];
  return {
    ...objectShape,
    properties: {
      ...Object.assign({}, ...branches.map((branch) => branch.properties)),
      type: { type: "string", enum: types },
      dedupe: objectShape,
      filters: objectArrayShape,
      signature: objectShape,
    },
    required: ["type"],
  };
};

const launchShape = (properties: ToolProperties): ToolProperties => ({
  ...properties,
  attachments: objectArrayShape,
  delegatedFrom: objectShape,
  modelSelection: objectShape,
  workflowRun: objectShape,
  workspaceStrategy: objectShape,
});

// t4 fork (AI-708): preserve delegate_task's role enum + concise description inside Antigravity's
// 950-byte per-tool cap so Antigravity stops inventing invalid roles rejected by the server.
const delegateTaskRoleProperty = (
  originalProperties: ToolProperties | undefined,
  fallback: ToolProperty | undefined,
): ToolProperty | undefined => {
  const source = originalProperties?.role;
  if (!Predicate.isObject(source)) return fallback;
  const role: JsonObject = { type: "string" };
  if (Array.isArray(source.enum)) role.enum = source.enum;
  if (typeof source.description === "string" && source.description.length > 0) {
    role.description = source.description;
  }
  return role;
};

const stripPropertyEnums = (properties: ToolProperties): ToolProperties =>
  Object.fromEntries(
    Object.entries(properties).map(([name, property]) => [name, shapeOnly(property, false)]),
  ) as ToolProperties;

const delegateTaskShape = (
  properties: ToolProperties,
  originalProperties: ToolProperties | undefined,
): ToolProperties => {
  const target = properties.target;
  const compactTarget =
    Predicate.isObject(target) && Predicate.isObject(target.properties)
      ? {
          ...objectShape,
          properties: {
            ...stripPropertyEnums(target.properties as ToolProperties),
            options: objectShape,
          },
        }
      : target;
  const role = delegateTaskRoleProperty(originalProperties, properties.role);
  return {
    ...stripPropertyEnums(properties),
    ...(compactTarget === undefined ? {} : { target: compactTarget }),
    ...(role === undefined ? {} : { role }),
    ...(properties.isolation === undefined ? {} : { isolation: properties.isolation }),
    ...(properties.mode === undefined ? {} : { mode: properties.mode }),
  };
};

const preserveDelegateTaskRole = (
  tool: McpSchema.Tool,
  schema: McpSchema.ToolJson,
  originalProperties: ToolProperties | undefined,
): McpSchema.ToolJson => {
  if (tool.name !== "delegate_task" || schema.properties === undefined) return schema;
  const role = delegateTaskRoleProperty(originalProperties, schema.properties.role);
  if (role === undefined) return schema;
  return { ...schema, properties: { ...schema.properties, role } };
};

const antigravityDescriptions: Readonly<Record<string, string>> = {
  create_threads: "Create threads in this checkout. Use t3_thread_launch for a separate worktree.",
  delegate_task:
    "Start a child with only task. Use isolation 'worktree' for a separate checkout. Keep taskId for task_status or task_cancel. Keep secrets out of task.",
  html_render: "Render an HTML preview, file, or inline HTML as a visual in this thread.",
  preview_open:
    "Open a preview tab in this thread. Reuse the existing tab unless asked to open a new one.",
  release_queue: "stopWaiting mirrors waitFor.",
  schedule_task: "A wake: schedule.type 'once' with delayMs or at. Update by id.",
  t3_handoff:
    "Send a handoff. Omit to to hand finished work to the release manager (queues PR). With to (even an RM), sends a direct message (done/ask/fyi) without queuing. Use check to find the RM.",
  t3_thread_launch:
    "Launch a thread with its task in message; workspaceStrategy: {type:'worktree', baseRef, branch}.",
  t3_thread_list:
    "List threads newest first. Use allProjects to search every project, cursor for the next page, and detail for model and timestamps. The t4 field includes state, handoffs, and linked issues.",
  t3_thread_organize:
    "Settle at the end of finished work after answering handoffs. Omit threadId for your own thread. Snooze needs snoozedUntil. Use keep_open or allow_settle only when the user asks.",
  t3_thread_read:
    "Read a thread by id. Use messages for conversation or activity for the full timeline. Limit each read. Use beforePosition for older items and itemId with textOffset to continue a truncated item.",
  wait_for_reply:
    "After asking someone, watch for their reply and end the turn. Use email for the user's mailbox or check for a local command. The same who replaces a watch. Use follow for ongoing replies or cancel to stop.",
};

const withAntigravityDescription = (
  tool: McpSchema.Tool,
  description: string,
  maxBytes: number,
) => {
  let kept = "";
  for (const word of description.split(/\s+/u)) {
    const next = kept === "" ? word : `${kept} ${word}`;
    if (antigravityToolBytes(new McpSchema.Tool({ ...tool, description: next })) > maxBytes) break;
    kept = next;
  }
  return new McpSchema.Tool({ ...tool, description: kept });
};

/** Compact only the Antigravity declaration. The server still decodes every call normally. */
export function compactAntigravityTool(
  original: McpSchema.Tool,
  override?: string,
): McpSchema.Tool {
  // t4 fork: count edited text against both budgets before considering a built-in summary.
  const tool =
    override === undefined ? original : new McpSchema.Tool({ ...original, description: override });
  if (antigravityToolBytes(tool) <= ANTIGRAVITY_TOOL_BYTES) return tool;

  let schema = shapeOnly(tool.inputSchema, tool.name !== "t3_thread_launch") as McpSchema.ToolJson;
  const properties = schema.properties;
  if (properties !== undefined) {
    if (tool.name === "delegate_task") {
      schema = {
        ...schema,
        properties: delegateTaskShape(properties, tool.inputSchema.properties),
      };
    } else if (tool.name === "schedule_task") {
      schema = {
        ...schema,
        properties: { ...properties, schedule: scheduleShape(properties.schedule) },
      };
    } else if (tool.name === "t3_thread_launch") {
      schema = { ...schema, properties: launchShape(properties) };
    } else if (tool.name === "release_queue") {
      // t4 fork: stopWaiting takes the same reference as waitFor.
      schema = { ...schema, properties: { ...properties, stopWaiting: objectShape } };
    } else if (tool.name === "t3_mcp_server_update" && "server" in properties) {
      schema = { ...schema, properties: { ...properties, server: objectShape } };
    }
  }
  let compact = new McpSchema.Tool({ ...tool, inputSchema: schema, description: "" });
  if (antigravityToolBytes(compact) > ANTIGRAVITY_TOOL_BYTES - 40) {
    schema = preserveDelegateTaskRole(
      tool,
      shapeOnly(schema, false) as McpSchema.ToolJson,
      tool.inputSchema.properties,
    );
    compact = new McpSchema.Tool({ ...compact, inputSchema: schema });
  }

  const description = override ?? antigravityDescriptions[tool.name] ?? tool.description ?? "";
  return withAntigravityDescription(compact, description, ANTIGRAVITY_TOOL_BYTES);
}

export function compactAntigravityTools(
  tools: ReadonlyArray<McpSchema.Tool>,
  overrides?: ReadonlyMap<string, string>,
): ReadonlyArray<McpSchema.Tool> {
  const compact = tools.map((tool) => compactAntigravityTool(tool, overrides?.get(tool.name)));
  const bytes = compact.reduce((sum, tool) => sum + antigravityToolBytes(tool), 0);
  if (bytes <= ANTIGRAVITY_CATALOG_BYTES) return compact;

  const schemas = compact.map(
    (tool, index) =>
      new McpSchema.Tool({
        ...tool,
        inputSchema: preserveDelegateTaskRole(
          tool,
          shapeOnly(tool.inputSchema, false) as McpSchema.ToolJson,
          tools[index]?.inputSchema.properties,
        ),
        description: "",
      }),
  );
  const schemaBytes = schemas.map(antigravityToolBytes);
  const headroom = ANTIGRAVITY_CATALOG_BYTES - schemaBytes.reduce((sum, size) => sum + size, 0);
  const descriptionBytes = Math.max(0, Math.floor(headroom / schemas.length));
  return schemas.map((tool, index) =>
    withAntigravityDescription(
      tool,
      overrides?.get(tool.name) ??
        antigravityDescriptions[tool.name] ??
        compact[index]?.description ??
        "",
      Math.min(ANTIGRAVITY_TOOL_BYTES, schemaBytes[index]! + descriptionBytes),
    ),
  );
}
